package disk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/transaction"
)

// transactionFees returns the total fees paid in a block.
func transactionFees(b *block.Block) (state.Amount, error) { return transaction.TotalFees(b.Body) }

// addresses returns every address that a transaction affects, without
// repetitions.
func addresses(tx transaction.Transaction) map[state.Address]bool {
	a := make(map[state.Address]bool)
	switch t := tx.(type) {
	case *transaction.Transfer:
		a[identity.DeriveAddress(t.SenderPublicKey)] = true
		a[t.RecipientAddress] = true
	case *transaction.BatchTransfer:
		a[identity.DeriveAddress(t.SenderPublicKey)] = true
		for _, r := range t.Recipients {
			a[r.RecipientAddress] = true
		}
	case *transaction.StakeDeposit:
		a[identity.DeriveAddress(t.SenderPublicKey)] = true
	case *transaction.GenesisWithdrawal:
		a[t.RecipientAddress] = true
	case *transaction.BlockSubsidy:
		a[t.RecipientAddress] = true
	case *transaction.FeePayment:
		a[t.RecipientAddress] = true
	}
	return a
}

// The ordered address index uses big-endian height and wire offset, then
// transaction ID and block hash to distinguish payments on competing forks.
func movementKey(a state.Address, height uint64, offset uint32, id state.ID, hash Hash) []byte {
	k := append([]byte{'A'}, a[:]...)
	k = binary.BigEndian.AppendUint64(k, height)
	k = binary.BigEndian.AppendUint32(k, offset)
	k = append(k, id[:]...)
	return append(k, hash[:]...)
}

// movementRevision reads the counter that expires history cursors.
func (s *Store) movementRevision() (uint64, error) {
	data, err := s.get([]byte("movementRevision"))
	if err != nil {
		return 0, err
	}
	if len(data) != 8 {
		return 0, blockfile.ErrCorrupt
	}
	return binary.BigEndian.Uint64(data), nil
}

// Update coverage in the same batch as the address keys. A change to a
// different branch does not invalidate an active-chain cursor.
func (s *Store) advanceMovements(batch *pebble.Batch) error {
	revision, err := s.movementRevision()
	if err != nil && !errors.Is(err, ErrMissing) {
		return err
	}
	return batch.Set([]byte("movementRevision"), binary.BigEndian.AppendUint64(nil, revision+1), nil)
}

// index adds or removes the index entries of a block and expires the cursors
// if the block is on the active chain.
func (s *Store) index(batch *pebble.Batch, b *block.Block, remove bool) error {
	if err := s.changeCoverage(batch, b.Hash, b.Header.Height); err != nil {
		return err
	}
	return s.writeIndexes(batch, b, remove)
}

// changeCoverage expires the address cursors when the body of an active block
// appears or disappears.
func (s *Store) changeCoverage(batch *pebble.Batch, id Hash, height uint64) error {
	if s.cfg.AddressIndex && s.initialized && height <= s.live[s.tip].height {
		active, err := s.active(height)
		if err != nil {
			return err
		}
		if active == id {
			return s.advanceMovements(batch)
		}
	}
	return nil
}

// writeIndexes adds or removes one row per transaction and per affected
// address. Each value holds the offset and length of the transaction within
// the frame.
func (s *Store) writeIndexes(batch *pebble.Batch, b *block.Block, remove bool) error {
	if !s.cfg.TxIndex && !s.cfg.AddressIndex {
		return nil
	}
	ctx := b.Header.Context(s.net.ChainID)
	// The body starts after the block hash and the header.
	offset := uint32(block.HashSize + block.HeaderSize)
	for _, tx := range b.Body {
		id, err := ctx.Hash(tx)
		if err != nil {
			return err
		}
		raw, err := transaction.Marshal(tx)
		if err != nil {
			return err
		}
		loc := binary.BigEndian.AppendUint32(nil, offset)
		loc = binary.BigEndian.AppendUint32(loc, uint32(len(raw)))
		add := func(k []byte) error {
			if remove {
				return batch.Delete(k, nil)
			}
			return batch.Set(k, loc, nil)
		}
		if s.cfg.TxIndex {
			if err = add(append(append([]byte{'T'}, id[:]...), b.Hash[:]...)); err != nil {
				return err
			}
		}
		if s.cfg.AddressIndex {
			for a := range addresses(tx) {
				if err = add(movementKey(a, b.Header.Height, offset, id, b.Hash)); err != nil {
					return err
				}
			}
		}
		offset += uint32(len(raw))
	}
	return nil
}

// indexFlags encodes the enabled indexes and the layout of their keys.
func (s *Store) indexFlags() byte {
	flags := byte(0)
	if s.cfg.TxIndex {
		flags |= 1
	}
	if s.cfg.AddressIndex {
		// Bit 2 distinguishes ordered keys from the legacy address/hash/ID
		// layout. A legacy marker forces the restartable rebuild below.
		flags |= 2 | 4
	}
	return flags
}

// indexCheckpoint is the key of the last block indexed by an unfinished rebuild,
// after the enabled indexes. It lies inside the range of the transaction rows,
// so that any version that starts a rebuild from scratch also deletes it.
var indexCheckpoint = []byte{'T'}

// A rebuild writes a checkpoint with each batch. These limits bound the memory
// of the batch and the work that a crash can lose.
const (
	indexBatchBytes    = 16 << 20
	indexBatchInterval = 5 * time.Second
)

// readCheckpoint returns the last block of an unfinished rebuild of the same
// indexes.
func (s *Store) readCheckpoint(flags byte) (id Hash, found bool, err error) {
	data, err := s.get(indexCheckpoint)
	if errors.Is(err, ErrMissing) {
		return id, false, nil
	}
	if err != nil || len(data) != 1+len(id) || data[0] != flags {
		return id, false, err
	}
	return Hash(data[1:]), true, nil
}

// Rebuilding after configuration changes is restartable. Publish the options
// marker last so an interrupted rebuild is never mistaken for a complete one.
// Disabling every index only frees space, so it does not depend on the reserve.
func (s *Store) ensureIndexes() error {
	flags := s.indexFlags()
	prev, e := s.get([]byte("indexes"))
	if e == nil && len(prev) == 1 && prev[0] == flags {
		return nil
	}
	if e != nil && !errors.Is(e, ErrMissing) {
		return e
	}
	var last Hash
	resumed := false
	// With a marker, the rows belong to other options.
	if e != nil && flags != 0 {
		if last, resumed, e = s.readCheckpoint(flags); e != nil {
			return e
		}
	}
	if !resumed {
		if e = s.resetIndexes(flags); e != nil {
			return e
		}
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if flags != 0 {
		complete, e := s.rebuildIndexes(flags, last, resumed)
		if e != nil || !complete {
			return e
		}
		if e = batch.Delete(indexCheckpoint, nil); e != nil {
			return e
		}
		if e = s.checkSpace(uint64(len("indexes") + 1)); e != nil {
			return fmt.Errorf("publish indexes: %w", e)
		}
	}
	if e = batch.Set([]byte("indexes"), []byte{flags}, nil); e != nil {
		return e
	}
	return s.commitDurable("publish indexes", batch, 0, nil)
}

// resetIndexes removes the marker and the old rows in one batch.
func (s *Store) resetIndexes(flags byte) (e error) {
	batch := s.db.NewBatch()
	defer batch.Close()
	if s.cfg.AddressIndex {
		if e = s.advanceMovements(batch); e != nil {
			return e
		}
	}
	if e = batch.Delete([]byte("indexes"), nil); e != nil {
		return e
	}
	for _, prefix := range []byte{'T', 'A'} {
		if e = batch.DeleteRange([]byte{prefix}, []byte{prefix + 1}, nil); e != nil {
			return e
		}
	}
	if flags != 0 {
		if e = s.checkSpace(uint64(batch.Len())); e != nil {
			return fmt.Errorf("reset indexes: %w", e)
		}
	}
	return s.commitDurable("reset indexes", batch, 0, nil)
}

// rebuildIndexes writes the rows of every stored body, in the order of the
// block hashes. With resumed, it starts after last. It returns false if it had
// to skip a damaged body.
func (s *Store) rebuildIndexes(flags byte, last Hash, resumed bool) (complete bool, e error) {
	skipped := make(map[Hash]bool)
	rebuilding, done, total := s.stageProgress(StageIndexing, "[storage-disk] Rebuilding indexes", "blocks"), uint64(0), uint64(len(s.live))
	start := []byte{'B'}
	if resumed {
		// The first key after the last block.
		start = append(key('B', last), 0)
		for id := range s.live {
			if bytes.Compare(id[:], last[:]) <= 0 {
				done++
			}
		}
	}
	if total != 0 {
		s.log().Info("[storage-disk] Index rebuild started", "blocks", total, "already_indexed", done, "tx_index", s.cfg.TxIndex, "address_index", s.cfg.AddressIndex)
	}
	batch, saved := s.db.NewBatch(), time.Now()
	defer func() { batch.Close() }()
	flush := func() error {
		if batch.Empty() {
			return nil
		}
		// The next start must read the skipped bodies again, so the checkpoint
		// stays before the first one.
		if len(skipped) == 0 {
			if err := batch.Set(indexCheckpoint, append([]byte{flags}, last[:]...), nil); err != nil {
				return err
			}
		}
		if err := s.checkSpace(uint64(batch.Len())); err != nil {
			return fmt.Errorf("rebuild indexes: %w", err)
		}
		if err := s.commitDurable("rebuild indexes", batch, 0, nil); err != nil {
			return err
		}
		batch.Close()
		batch, saved = s.db.NewBatch(), time.Now()
		return nil
	}
	e = s.scanFrom(start, []byte{'B'}, func(k, v []byte) error {
		r, err := decode(v)
		if err != nil || r.Body.Length == 0 {
			return err
		}
		rebuilding.step(done, total)
		done++
		id := Hash(k[1:])
		data, err := s.readBody(id, r.Body)
		if errors.Is(err, ErrDamaged) {
			// The rows collected so far do not depend on this body.
			if err = flush(); err == nil {
				skipped[id] = true
			}
			return err
		}
		if err != nil {
			return err
		}
		var b block.Block
		if err = b.UnmarshalWithRules(data, block.RulesFor(s.net)); err != nil {
			return err
		}
		if err = s.writeIndexes(batch, &b, false); err != nil {
			return err
		}
		last = id
		if batch.Len() < indexBatchBytes && time.Since(saved) < indexBatchInterval {
			return nil
		}
		return flush()
	})
	// A cancelled rebuild also keeps what it has done.
	if e == nil || s.Interrupted() != nil {
		e = errors.Join(e, flush())
	}
	if e != nil {
		return false, e
	}
	if len(skipped) != 0 {
		// Without the marker the next start repeats the rebuild, unless every
		// skipped body is repaired or pruned before.
		s.unindexed = skipped
		s.log().Warn("[storage-disk] Index rebuild incomplete; damaged bodies skipped", "blocks", done, "skipped", len(skipped))
		return false, nil
	}
	if total != 0 {
		s.log().Info("[storage-disk] Index rebuild completed", "blocks", done, "duration", time.Since(rebuilding.start).Round(time.Millisecond))
	}
	return true, nil
}

// finishIndexes adds the marker to the batch that settles the last body
// skipped by a rebuild. The caller removes the entry after the commit.
func (s *Store) finishIndexes(batch *pebble.Batch, id Hash) error {
	if !s.unindexed[id] || len(s.unindexed) != 1 {
		return nil
	}
	if err := batch.Delete(indexCheckpoint, nil); err != nil {
		return err
	}
	return batch.Set([]byte("indexes"), []byte{s.indexFlags()}, nil)
}

// Location gives the position of an indexed transaction within its block.
type Location struct {
	Block          Hash
	Height         uint64
	ID             state.ID
	Offset, Length uint32
}

// locations returns the entries of the transaction index that belong to the
// active chain, sorted by position.
func (s *Store) locations(prefix []byte) ([]Location, error) {
	var out []Location
	err := s.scan(prefix, func(k, v []byte) error {
		if len(v) != 8 || len(k) != 113 {
			return blockfile.ErrCorrupt
		}
		var loc Location
		loc.ID = state.ID(k[1:49])
		loc.Block = Hash(k[49:113])
		r, e := s.record(loc.Block)
		if e != nil {
			return e
		}
		loc.Height = r.Header.Height
		active, e := s.active(loc.Height)
		if errors.Is(e, ErrMissing) {
			return nil
		}
		if e != nil {
			return e
		}
		// The row belongs to an alternative branch.
		if active != loc.Block {
			return nil
		}
		loc.Offset = binary.BigEndian.Uint32(v)
		loc.Length = binary.BigEndian.Uint32(v[4:])
		out = append(out, loc)
		return nil
	})
	sort.Slice(out, func(i, j int) bool {
		if out[i].Height != out[j].Height {
			return out[i].Height < out[j].Height
		}
		return out[i].Offset < out[j].Offset
	})
	return out, err
}

// MaxMovementsPerPage is the largest page that a caller can request.
const MaxMovementsPerPage = 256

// Errors specific to paginated history queries.
var (
	ErrMovementLimit = errors.New("invalid movement page size")
	ErrInvalidCursor = errors.New("invalid movement cursor")
	ErrCursorExpired = errors.New("movement history changed, restart pagination")
)

// MovementCursor identifies the last returned active entry. Pass it back
// unchanged for the same address. It holds no database snapshot.
type MovementCursor struct {
	Address          state.Address
	Tip, Block       Hash
	Height, Revision uint64
	Offset           uint32
	ID               state.ID
}

// MovementsPage returns the retained active entries of an address, oldest
// first. Start with a nil cursor and stop when the returned cursor is nil.
// Pruned bodies are absent.
func (s *Store) MovementsPage(a state.Address, after *MovementCursor, limit int) ([]Location, *MovementCursor, error) {
	return s.MovementsPageFrom(a, 0, after, limit)
}

// MovementsPageFrom is MovementsPage without the entries below a height. The
// height only applies to the first page, which has a nil cursor.
func (s *Store) MovementsPageFrom(a state.Address, height uint64, after *MovementCursor, limit int) (out []Location, next *MovementCursor, err error) {
	if limit < 1 || limit > MaxMovementsPerPage {
		return nil, nil, ErrMovementLimit
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.cfg.AddressIndex {
		return nil, nil, ErrIndex
	}
	revision, err := s.movementRevision()
	if err != nil {
		return nil, nil, err
	}
	// The cursor is only valid for the same query and the same chain.
	if after != nil {
		if after.Address != a {
			return nil, nil, ErrInvalidCursor
		}
		if after.Tip != s.tip || after.Revision != revision {
			return nil, nil, ErrCursorExpired
		}
	}
	// Calculate the exclusive upper bound of the address prefix.
	prefix := append([]byte{'A'}, a[:]...)
	end := bytes.Clone(prefix)
	for end[len(end)-1] == 255 {
		end = end[:len(end)-1]
	}
	end[len(end)-1]++
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: end})
	if err != nil {
		return nil, nil, err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	var valid bool
	// Resume just after the last entry returned, which must still exist.
	if after == nil {
		valid = it.SeekGE(binary.BigEndian.AppendUint64(bytes.Clone(prefix), height))
	} else {
		key := movementKey(a, after.Height, after.Offset, after.ID, after.Block)
		if !it.SeekGE(key) || !bytes.Equal(it.Key(), key) {
			if err = it.Error(); err != nil {
				return nil, nil, err
			}
			return nil, nil, ErrInvalidCursor
		}
		active, e := s.active(after.Height)
		if e != nil && !errors.Is(e, ErrMissing) {
			return nil, nil, e
		}
		if e != nil || active != after.Block {
			return nil, nil, ErrInvalidCursor
		}
		valid = it.Next()
	}
	// Consecutive rows often share the height, so remember the active hash.
	height = 0
	var active Hash
	var known bool
	for ; valid; valid = it.Next() {
		k := it.Key()[len(prefix):]
		if len(k) != 12+len(state.ID{})+len(Hash{}) {
			return nil, nil, blockfile.ErrCorrupt
		}
		loc := Location{Height: binary.BigEndian.Uint64(k), Offset: binary.BigEndian.Uint32(k[8:]), ID: state.ID(k[12:]), Block: Hash(k[12+len(state.ID{}):])}
		if !known || height != loc.Height {
			height = loc.Height
			active, err = s.active(height)
			if errors.Is(err, ErrMissing) {
				// A retained alternative can extend beyond the current tip.
				if s.initialized && height <= s.live[s.tip].height {
					return nil, nil, blockfile.ErrCorrupt
				}
				known = false
				continue
			}
			if err != nil {
				return nil, nil, err
			}
			known = true
		}
		// Skip the entries of alternative branches.
		if active != loc.Block {
			continue
		}
		// Look ahead by one active row so the last full page needs no retry.
		if len(out) == limit {
			last := out[len(out)-1]
			return out, &MovementCursor{Address: a, Tip: s.tip, Block: last.Block, Height: last.Height, Revision: revision, Offset: last.Offset, ID: last.ID}, nil
		}
		value, e := it.ValueAndErr()
		if e != nil {
			return nil, nil, e
		}
		if len(value) != 8 || binary.BigEndian.Uint32(value) != loc.Offset {
			return nil, nil, blockfile.ErrCorrupt
		}
		loc.Length = binary.BigEndian.Uint32(value[4:])
		out = append(out, loc)
	}
	return out, nil, it.Error()
}

// Transaction returns a transaction of the active chain by its identifier. It
// requires the transaction index.
func (s *Store) Transaction(id state.ID) (transaction.Transaction, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.cfg.TxIndex {
		return nil, ErrIndex
	}
	matches, e := s.locations(append([]byte{'T'}, id[:]...))
	if e != nil {
		return nil, e
	}
	if len(matches) == 0 {
		return nil, ErrMissing
	}
	l := matches[0]
	r, e := s.record(l.Block)
	if e != nil {
		return nil, e
	}
	data, e := s.files.Slice(r.Body, uint64(l.Offset), uint64(l.Length))
	if e != nil {
		return nil, s.damagedBody(l.Block, e)
	}
	ctx := r.Header.Context(s.net.ChainID)
	tx, e := checkedTransaction(&ctx, id, data)
	if e != nil {
		return nil, s.damagedBody(l.Block, errors.Join(blockfile.ErrCorrupt, e))
	}
	return tx, nil
}

// Slice does not verify the record checksum and the identifier excludes the
// signature. Check both to detect a change in any byte.
func checkedTransaction(ctx *transaction.Context, id state.ID, data []byte) (transaction.Transaction, error) {
	tx, err := transaction.Unmarshal(data)
	if err != nil {
		return nil, err
	}
	got, err := ctx.Hash(tx)
	if err != nil {
		return nil, err
	}
	if got != id {
		return nil, blockfile.ErrCorrupt
	}
	switch t := tx.(type) {
	case *transaction.Transfer:
		err = ctx.Verify(t, t.SenderPublicKey)
	case *transaction.BatchTransfer:
		err = ctx.Verify(t, t.SenderPublicKey)
	case *transaction.StakeDeposit:
		err = ctx.Verify(t, t.SenderPublicKey)
	}
	if err != nil {
		return nil, err
	}
	return tx, nil
}
