package disk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
)

// commitBuild commits part of a generation and measures it.
func (s *Store) commitBuild(batch *pebble.Batch) error {
	start := time.Now()
	err := s.commitDurable("build generation", batch, 0, nil)
	s.persistence.Build += time.Since(start)
	s.persistence.Builds++
	return err
}

// discard deletes the state and height map of a generation.
func (s *Store) discard(g byte) error {
	b := s.db.NewBatch()
	defer b.Close()
	for _, p := range []byte{'H' + g, 'D' + g} {
		if err := b.DeleteRange([]byte{p}, []byte{p + 1}, nil); err != nil {
			return err
		}
	}
	if err := s.commitBuild(b); err != nil {
		return err
	}
	return nil
}

// Pebble can expose a batch before the WAL sync completes. Detach the
// handle under mu so all users see a closed store until the owner drains
// in-flight work and closes the actual database.
func (s *Store) quarantine(err error) error {
	if err := s.PersistenceError(); err != nil {
		return err
	}
	failure := fmt.Errorf("%w: %w", ErrUncertain, err)
	s.quarantined, s.db = s.db, nil
	s.activationErr.Store(&failure)
	if s.logger != nil {
		s.logger.Error("[storage-disk] Storage quarantined after uncertain persistence")
	} else {
		log.Printf("[storage-disk] storage %s: %v", s.root, failure)
	}
	return failure
}

// storeRecord adds the new value of a state entry, or its deletion, to a
// batch.
func storeRecord(b *pebble.Batch, g byte, r state.Record) error {
	k := append([]byte{'D' + g}, r.Key...)
	if !r.Present {
		return b.Delete(k, nil)
	}
	return b.Set(k, r.Value[:], nil)
}

// Extensions and small forks use one synchronous batch. Larger forks build a
// separate generation in bounded batches. "current" is the commit record:
// recovery discards the other generation on either side of the atomic switch.
func (s *Store) Activate(previous Hash, v *state.View) error {
	return s.activate(previous, v, nil)
}

// activate chooses the cheapest way to reach the new state and publishes it
// with one commit.
func (s *Store) activate(previous Hash, v *state.View, commit func(*pebble.Batch, *pebble.WriteOptions) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.PersistenceError(); err != nil {
		return err
	}
	if s.db == nil {
		return ErrClosed
	}
	if previous != s.tip || v == nil || v.Config() != s.net {
		return state.ErrParent
	}
	if err := s.checkSpace(0); err != nil {
		return err
	}
	tip, err := s.record(v.Tip())
	if err != nil {
		return err
	}
	if tip.Body.Length == 0 {
		return ErrMissing
	}
	g := s.generation
	var alternatives map[Hash]liveRecord
	var delta *forkDelta
	// The new tip does not extend the current one, so this is a
	// reorganization.
	if s.initialized && tip.Header.PreviousBlockHash != previous {
		delta, err = s.planFork(v.Tip())
		if err != nil {
			return err
		}
	}
	batch := s.db.NewBatch()
	defer func() { batch.Close() }()
	// Extension: write only the entries changed by the block.
	if s.initialized && tip.Header.PreviousBlockHash == previous {
		for _, k := range v.ChangedKeys() {
			if err = storeRecord(batch, g, v.Record(k)); err != nil {
				return err
			}
		}
		id := v.Tip()
		if err = batch.Set(at('H'+g, v.Height()), id[:], nil); err != nil {
			return err
		}
	} else if delta != nil {
		// Short fork: write the entries touched by either branch, and correct
		// the height map.
		for k := range delta.keys {
			if err = storeRecord(batch, g, v.Record(k)); err != nil {
				return err
			}
		}
		for _, id := range delta.detached {
			if h := s.live[id].height; h > v.Height() {
				if err = batch.Delete(at('H'+g, h), nil); err != nil {
					return err
				}
			}
		}
		for _, id := range delta.attached {
			if err = batch.Set(at('H'+g, s.live[id].height), id[:], nil); err != nil {
				return err
			}
		}
	} else {
		// Long fork or first activation: build the complete state in the
		// other generation.
		g = 1 - g
		alternatives = make(map[Hash]liveRecord)
		for id, r := range s.live {
			alternatives[id] = r
		}
		if err = s.discard(g); err != nil {
			return err
		}
		// The inactive generation holds rows after a switch or a failed build.
		s.stale = s.initialized
		// Commit in parts of about 16 MiB to limit the memory used.
		flush := func() error {
			if batch.Len() < 16<<20 {
				return nil
			}
			if e := s.checkSpace(uint64(batch.Len())); e != nil {
				return e
			}
			if e := s.commitBuild(batch); e != nil {
				return e
			}
			batch.Close()
			batch = s.db.NewBatch()
			return nil
		}
		// The first activation only stores the genesis state.
		stage := StageRecovering
		if !s.initialized {
			stage = StageOpening
		}
		writing, entries := s.stageProgress(stage, "[storage-disk] Writing a new state generation", "entries"), uint64(0)
		if err = v.Walk(func(r state.Record) error {
			if e := s.Interrupted(); e != nil {
				return e
			}
			entries++
			writing.step(entries, 0)
			if e := storeRecord(batch, g, r); e != nil {
				return e
			}
			return flush()
		}); err != nil {
			return err
		}
		writing = s.stageProgress(stage, "[storage-disk] Writing the active heights", "heights")
		for h := uint64(0); ; h++ {
			if err = s.Interrupted(); err != nil {
				return err
			}
			writing.step(h, v.Height()+1)
			header, ok := v.Header(h)
			if !ok {
				return state.ErrContext
			}
			id, e := header.Hash()
			if e != nil {
				return e
			}
			delete(alternatives, id)
			if e = batch.Set(at('H'+g, h), id[:], nil); e != nil {
				return e
			}
			if e = flush(); e != nil {
				return e
			}
			if h == v.Height() {
				break
			}
		}
	}
	// From here on, the final batch. The tip stops waiting for activation.
	if _, waiting := s.locals[v.Tip()]; waiting {
		if err = batch.Delete(key('L', v.Tip()), nil); err != nil {
			return err
		}
	}
	if err = batch.Delete(key('J', v.Tip()), nil); err != nil {
		return err
	}
	// This marker makes everything above visible.
	marker := append([]byte{g}, v.Metadata()...)
	if err = batch.Set([]byte("current"), marker, nil); err != nil {
		return err
	}
	if err = s.checkSpace(uint64(batch.Len())); err != nil {
		return err
	}
	size := uint64(batch.Len())
	start := time.Now()
	err = s.commitDurable("activate tip", batch, size, commit)
	elapsed := time.Since(start)
	s.persistence.Activation += elapsed
	s.persistence.Activations++
	if err != nil {
		return err
	}
	// The switch is durable. Update the state in memory.
	start = time.Now()
	s.recovered = nil
	mode := "extension"
	if alternatives != nil {
		mode = "generation"
		s.alternatives = alternatives
	} else if delta != nil {
		mode = "fork"
		for _, id := range delta.detached {
			s.alternatives[id] = s.live[id]
		}
		for _, id := range delta.attached {
			delete(s.alternatives, id)
		}
	} else {
		delete(s.alternatives, v.Tip())
	}
	if alternatives != nil || delta != nil {
		s.forkRevision++
	}
	s.revision.Add(1)
	s.tip = v.Tip()
	s.initialized = true
	s.generation = g
	s.forgetLocal(s.tip)
	delete(s.intents, s.tip)
	if s.cursor != nil && s.historyRefs[s.tip] == 0 {
		delete(s.cursor.added, s.tip)
	}
	if alternatives != nil || delta != nil && delta.fork < s.earliest {
		s.updateEarliest()
	}
	s.persistence.ActivePublish += time.Since(start)
	s.persistence.PublishedTips++
	s.log().Debug("[storage-disk] Tip activated", "height", v.Height(), "block_id", hashValue(s.tip), "mode", mode, "batch_bytes", size, "commit_time", elapsed)
	return nil
}

// Restore returns the state of the active tip. The first call after opening
// returns the view that the recovery already loaded.
func (s *Store) Restore() (*state.View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.PersistenceError(); err != nil {
		return nil, err
	}
	if s.recovered != nil {
		v := s.recovered
		s.recovered = nil
		return v, nil
	}
	if !s.initialized {
		return nil, ErrMissing
	}
	meta, err := s.get([]byte("current"))
	if err != nil {
		return nil, err
	}
	if len(meta) != 1+state.MetadataSize || meta[0] != s.generation || Hash(meta[9:73]) != s.tip {
		return nil, blockfile.ErrCorrupt
	}
	// The amounts of the state are 16-byte values.
	v, err := s.restore(meta[1:], func(visit func(state.Record) error) error {
		loading, entries := s.stageProgress(StageRestoring, "[storage-disk] Loading state entries", "entries"), uint64(0)
		return s.scan([]byte{'D' + s.generation}, func(k, data []byte) error {
			entries++
			loading.step(entries, 0)
			if len(data) != 16 {
				return blockfile.ErrCorrupt
			}
			return visit(state.Record{Key: string(k[1:]), Value: state.Amount(data), Present: true})
		})
	})
	if errors.Is(err, ErrMissing) {
		return nil, blockfile.ErrCorrupt
	}
	return v, err
}

// restore rebuilds a view from the height map and the state entries. It reads
// the heights with one iterator, which is faster than a lookup for each one.
func (s *Store) restore(meta []byte, scan func(func(state.Record) error) error) (*state.View, error) {
	prefix := 'H' + s.generation
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte{prefix}, UpperBound: []byte{prefix + 1}})
	if err != nil {
		return nil, err
	}
	var previous Hash
	// The metadata starts with the height of the tip.
	restoring, heights := s.stageProgress(StageRestoring, "[storage-disk] Restoring the chain state", "heights"), binary.BigEndian.Uint64(meta)+1
	v, err := state.Restore(s.net, meta, func(h uint64) (block.Header, error) {
		if e := s.Interrupted(); e != nil {
			return block.Header{}, e
		}
		restoring.step(h, heights)
		var valid bool
		if h == 0 {
			valid = it.First()
		} else {
			valid = it.Next()
		}
		if !valid || !bytes.Equal(it.Key(), at(prefix, h)) || len(it.Value()) != len(Hash{}) {
			return block.Header{}, errors.Join(blockfile.ErrCorrupt, it.Error())
		}
		r, e := s.record(Hash(it.Value()))
		if e == nil && (r.Header.Height != h || h == 0 && Hash(it.Value()) != s.net.GenesisBlockHash || h > 0 && r.Header.PreviousBlockHash != previous) {
			return block.Header{}, fmt.Errorf("active header at %d: %w", h, blockfile.ErrCorrupt)
		}
		previous = Hash(it.Value())
		return r.Header, e
	}, scan)
	if err == nil && previous != s.tip {
		err = fmt.Errorf("active height index ends at %x, expected %x: %w", previous, s.tip, blockfile.ErrCorrupt)
	}
	return v, errors.Join(err, it.Close())
}

// forkDelta describes a short reorganization: blocks to detach and attach,
// from the tip down, the common height and the state keys that either branch
// changes.
type forkDelta struct {
	detached, attached []Hash
	fork               uint64
	keys               map[string]struct{}
}

// planFork reads both paths before touching the batch. Missing history, damaged
// undo data and excessive work select the generation switch.
func (s *Store) planFork(target Hash) (*forkDelta, error) {
	const maxSteps = 32
	remaining := uint64(8 << 20)
	d := &forkDelta{keys: make(map[string]struct{})}
	a, b := s.tip, target
	// Walk back from both tips to the common ancestor.
	for a != b {
		left, lok := s.live[a]
		right, rok := s.live[b]
		if !lok || !rok || len(d.detached)+len(d.attached) >= maxSteps {
			return nil, nil
		}
		if left.height >= right.height {
			d.detached = append(d.detached, a)
			a = left.parent
		} else {
			d.attached = append(d.attached, b)
			b = right.parent
		}
	}
	common, ok := s.live[a]
	if !ok {
		return nil, nil
	}
	// The undo data of both paths names every key that can differ.
	d.fork = common.height
	for _, path := range [][]Hash{d.detached, d.attached} {
		for i, id := range path {
			r := s.live[id]
			if r.height != d.fork+uint64(len(path)-i) {
				return nil, blockfile.ErrCorrupt
			}
			if len(r.undo) == 0 {
				return nil, nil
			}
			for _, ref := range r.undo {
				if ref.Length > remaining {
					return nil, nil
				}
				remaining -= ref.Length
			}
			data, err := s.readUndo(r.undo)
			if errors.Is(err, blockfile.ErrCorrupt) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if err = state.DecodeUndo(data, func(r state.Record) error { d.keys[r.Key] = struct{}{}; return nil }); err != nil {
				return nil, err
			}
		}
	}
	return d, nil
}
