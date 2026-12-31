package disk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/storage/blockfile"
)

// ErrDamaged identifies a stored body or undo data that fails its checks. A
// valid copy can replace the body, and the state can be rebuilt without undo
// data. Damage to the database itself never matches this error.
var ErrDamaged = errors.New("stored block data is damaged")

// damageError converts a corrupt record into ErrDamaged and names the block.
// It returns other errors unchanged.
func damageError(part string, id Hash, err error) error {
	if !errors.Is(err, blockfile.ErrCorrupt) {
		return err
	}
	return fmt.Errorf("%w: %s of block %x: %w", ErrDamaged, part, id, err)
}

// damagedBodies has its own lock because concurrent readers detect damage
// while they share the store lock. It is always the last lock taken.
type damagedBodies struct {
	mu  sync.Mutex
	ids map[Hash]bool
}

// add registers a block and reports whether it was new.
func (d *damagedBodies) add(id Hash) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ids[id] {
		return false
	}
	if d.ids == nil {
		d.ids = make(map[Hash]bool)
	}
	d.ids[id] = true
	return true
}

// remove deletes a block from the list.
func (d *damagedBodies) remove(id Hash) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.ids, id)
}

// has reports whether a block is on the list.
func (d *damagedBodies) has(id Hash) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ids[id]
}

// damagedBody lists a block until Repair or pruning settles it. The caller
// holds the store lock, so the failed read used the published reference.
func (s *Store) damagedBody(id Hash, err error) error {
	if errors.Is(err, blockfile.ErrCorrupt) && s.damaged.add(id) {
		s.revision.Add(1)
		s.log().Warn("[storage-disk] Damaged block body detected", "block_id", hashValue(id))
	}
	return damageError("body", id, err)
}

// readBody reads a body and registers the block if it is damaged.
func (s *Store) readBody(id Hash, ref blockfile.Ref) ([]byte, error) {
	raw, err := s.files.Read(ref)
	return raw, s.damagedBody(id, err)
}

// Damaged returns the blocks whose body failed a read since the store opened.
func (s *Store) Damaged() []Hash {
	s.damaged.mu.Lock()
	defer s.damaged.mu.Unlock()
	ids := make([]Hash, 0, len(s.damaged.ids))
	for id := range s.damaged.ids {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	return ids
}

// IsDamaged reports whether a block is waiting for a valid body.
func (s *Store) IsDamaged(id Hash) bool { return s.damaged.has(id) }

// Repair replaces a body listed by Damaged and does nothing for other blocks.
// The caller must have verified the complete frame. The reference changes in
// one synced batch, so a crash leaves either the damaged or the valid body.
func (s *Store) Repair(f *Frame) (result error) {
	if f == nil || f.raw == nil {
		return block.ErrFormat
	}
	id := f.b.Hash
	if !s.damaged.has(id) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return ErrClosed
	}
	if err := s.retryAppendRollback(); err != nil {
		return err
	}
	r, err := s.record(id)
	if err != nil {
		return err
	}
	if r.Header != f.b.Header {
		return block.ErrHash
	}
	// The body was pruned in the meantime, so there is nothing to repair.
	if r.Body.Length == 0 {
		s.damaged.remove(id)
		return nil
	}
	// Read again to confirm the damage before replacing the reference.
	if _, err = s.files.Read(r.Body); !errors.Is(err, blockfile.ErrCorrupt) {
		if err == nil {
			s.damaged.remove(id)
		}
		return err
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if err = s.index(batch, &f.b, false); err != nil {
		return err
	}
	if err = s.finishIndexes(batch, id); err != nil {
		return err
	}
	const entryHeader = 1 + 2*binary.MaxVarintLen32
	encoded, err := r.encode()
	if err != nil {
		return err
	}
	required := uint64(len(f.raw) + blockfile.HeaderSize + batch.Len() + entryHeader + 1 + len(id) + len(encoded))
	if err = s.checkSpace(required); err != nil {
		return err
	}
	commitAttempted := false
	c := s.checkpointAppends()
	defer func() {
		if result != nil && !commitAttempted {
			result = errors.Join(result, s.abortAppends(c))
		}
	}()
	// Keep repaired history out of the segments of new active blocks.
	if !s.segmentKnown || !s.segmentSide {
		s.files.Rotate()
		s.undo.Rotate()
	}
	s.segmentKnown, s.segmentSide = true, true
	if r.Body, err = s.files.AppendMeasured(f.raw, &s.persistence.Body); err != nil {
		return s.writeError(err, required)
	}
	if encoded, err = r.encode(); err != nil {
		return err
	}
	if err = batch.Set(key('B', id), encoded, nil); err != nil {
		return err
	}
	commitAttempted = true
	if err = s.commitDurable("repair body", batch, required, nil); err != nil {
		return err
	}
	delete(s.unindexed, id)
	s.damaged.remove(id)
	s.replaceRecord(id, r)
	s.log().Info("[storage-disk] Damaged block body repaired", "height", r.Header.Height, "block_id", hashValue(id))
	return nil
}

// DiscardUndo removes the reference to damaged undo data, which has no source.
// Missing undo data already selects a replay or a full generation. It does
// nothing if the data can be read.
func (s *Store) DiscardUndo(id Hash) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return ErrClosed
	}
	return s.discardUndo(id)
}

// discardUndo is DiscardUndo for callers that hold the lock.
func (s *Store) discardUndo(id Hash) error {
	r, err := s.record(id)
	if err != nil || len(r.Undo) == 0 {
		return err
	}
	if _, err = s.readUndo(r.Undo); !errors.Is(err, blockfile.ErrCorrupt) {
		return err
	}
	r.Undo = nil
	encoded, err := r.encode()
	if err != nil {
		return err
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if err = batch.Set(key('B', id), encoded, nil); err != nil {
		return err
	}
	if err = s.commitDurable("discard undo", batch, 0, nil); err != nil {
		return err
	}
	s.replaceRecord(id, r)
	s.log().Warn("[storage-disk] Damaged undo data discarded", "height", r.Header.Height, "block_id", hashValue(id))
	return nil
}

// replaceRecord publishes new references of a live record after their commit.
// Its former segments must be compacted.
func (s *Store) replaceRecord(id Hash, r Record) {
	old := s.live[id]
	s.track(id, r)
	if _, side := s.alternatives[id]; side {
		s.alternatives[id] = s.live[id]
	}
	if r.Header.Height != 0 {
		s.used += r.Size() - old.size
	}
	if old.body != r.Body {
		s.dirty[segment{false, old.body.File}] = true
	}
	if len(r.Undo) == 0 {
		for _, ref := range old.undo {
			s.dirty[segment{true, ref.File}] = true
		}
	}
	s.revision.Add(1)
}

// A scan reads at most this many index rows before it releases the store.
const indexRowBatch = 4096

// indexRows finds the index rows of a block without its body. Both row types
// end with the block hash. It never returns nil without an error and holds no
// iterator while the pass is suspended.
func (s *Store) indexRows(id Hash, b *pruneBudget) ([][]byte, error) {
	rows := [][]byte{}
	for _, prefix := range []byte{'T', 'A'} {
		for start := []byte{prefix}; start != nil; {
			it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: []byte{prefix + 1}})
			if err != nil {
				return nil, err
			}
			start = nil
			visited := 0
			for valid := it.First(); valid; valid = it.Next() {
				if visited == indexRowBatch {
					start = bytes.Clone(it.Key())
					break
				}
				visited++
				if bytes.HasSuffix(it.Key(), id[:]) {
					rows = append(rows, bytes.Clone(it.Key()))
				}
			}
			if err = errors.Join(it.Error(), it.Close()); err != nil {
				return nil, err
			}
			if !b.pause() {
				return nil, ErrClosed
			}
		}
	}
	return rows, nil
}
