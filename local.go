package disk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/chain"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
)

// L || block hash -> big-endian uint64 arrival order || signed wire frame.
// The header already contains the parent. Only metadata stays in memory.
type LocalCandidate struct {
	ID, Parent        Hash
	Order, Activation uint64
	Work              [80]byte
	size              uint64
}

func localCandidate(id Hash, order uint64, raw []byte) (LocalCandidate, error) {
	if order == 0 || order == ^uint64(0) || len(raw) < block.FixedSize || len(raw) > block.MaxBlockSize {
		return LocalCandidate{}, block.ErrFormat
	}
	var h block.Header
	if err := h.UnmarshalBinary(raw[block.HashSize : block.HashSize+block.HeaderSize]); err != nil {
		return LocalCandidate{}, err
	}
	hash, err := h.Hash()
	if err != nil || hash != id || Hash(raw[:block.HashSize]) != id || h.Height == 0 {
		return LocalCandidate{}, block.ErrHash
	}
	work, err := chain.BlockWork(h.Height, h.PowTarget)
	if err != nil {
		return LocalCandidate{}, err
	}
	c := LocalCandidate{ID: id, Parent: h.PreviousBlockHash, Order: order, Activation: h.ActivationTimestamp, size: uint64(len(raw))}
	work.FillBytes(c.Work[:])
	return c, nil
}

var ErrLocalCapacity = errors.New("local candidate storage limit reached")

func (c LocalCandidate) Size() uint64 { return c.size }

// LocalLimitError reports inherited excess, not a full but valid budget.
func (s *Store) LocalLimitError() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	limits := s.cfg.Validation
	if len(s.locals) > limits.MaxPendingBlocks || s.localBytes > limits.MaxPendingBlocksMemory {
		return fmt.Errorf("%w: %d/%d candidates, %d/%d bytes", ErrLocalCapacity, len(s.locals), limits.MaxPendingBlocks, s.localBytes, limits.MaxPendingBlocksMemory)
	}
	return nil
}

func (s *Store) checkLocal(size uint64) error {
	limits := s.cfg.Validation
	if len(s.locals) >= limits.MaxPendingBlocks || s.localBytes > limits.MaxPendingBlocksMemory || size > limits.MaxPendingBlocksMemory-s.localBytes {
		return ErrLocalCapacity
	}
	return nil
}

func (s *Store) trackLocal(c LocalCandidate) {
	s.locals[c.ID] = c
	s.localRevision++
	s.localBytes += c.size
	s.retainHistory(c.Parent)
}

func (s *Store) forgetLocal(id Hash) {
	if c, ok := s.locals[id]; ok {
		delete(s.locals, id)
		s.localRevision++
		s.localBytes -= c.size
		s.releaseHistory(c.Parent)
	}
}

func (s *Store) loadLocals() error {
	s.locals = make(map[Hash]LocalCandidate)
	return s.scan([]byte{'L'}, func(k, v []byte) error {
		if len(k) != 1+int(block.HashSize) || len(v) < 8 {
			return blockfile.ErrCorrupt
		}
		c, err := localCandidate(Hash(k[1:]), binary.BigEndian.Uint64(v), v[8:])
		if err != nil || !s.initialized {
			return blockfile.ErrCorrupt
		}
		// Existing records remain valid after the admission limits change.
		s.trackLocal(c)
		return nil
	})
}

// SaveLocal runs after full validation and before queue admission. A retry
// of the same signed block keeps its first durable arrival order.
func (s *Store) SaveLocal(id Hash, order uint64, raw []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return 0, ErrClosed
	}
	c, err := localCandidate(id, order, raw)
	if err != nil {
		return 0, err
	}
	if c.Parent != s.tip || !s.initialized {
		return 0, state.ErrParent
	}
	if old, ok := s.locals[id]; ok {
		frame, err := s.localFrame(old)
		if err != nil {
			return 0, err
		}
		if !bytes.Equal(frame, raw) {
			return 0, block.ErrHash
		}
		return old.Order, nil
	}
	if err = s.checkLocal(c.size); err != nil {
		return 0, err
	}
	needed := c.size + 8 + 1 + uint64(block.HashSize)
	if err = s.checkSpace(needed); err != nil {
		return 0, err
	}
	value := append(binary.BigEndian.AppendUint64(nil, order), raw...)
	if err = s.db.Set(key('L', id), value, pebble.Sync); err != nil {
		return 0, s.writeError(err, needed)
	}
	s.trackLocal(c)
	return order, nil
}

func (s *Store) LocalCandidates() []LocalCandidate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.localCandidates()
}

// LocalCandidatesSince returns a consistent revision and metadata snapshot.
// No allocation or enumeration is needed when the caller is up to date.
func (s *Store) LocalCandidatesSince(revision uint64) (uint64, []LocalCandidate) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if revision == s.localRevision {
		return revision, nil
	}
	return s.localRevision, s.localCandidates()
}

func (s *Store) localCandidates() []LocalCandidate {
	out := make([]LocalCandidate, 0, len(s.locals))
	for _, c := range s.locals {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Order < out[j].Order })
	return out
}

func (s *Store) localFrame(c LocalCandidate) ([]byte, error) {
	v, err := s.get(key('L', c.ID))
	if err != nil {
		return nil, err
	}
	if uint64(len(v)) != c.size+8 || binary.BigEndian.Uint64(v) != c.Order {
		return nil, blockfile.ErrCorrupt
	}
	return v[8:], nil
}

func (s *Store) LocalFrame(id Hash) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return nil, ErrClosed
	}
	c, ok := s.locals[id]
	if !ok {
		return nil, ErrMissing
	}
	return s.localFrame(c)
}

func (s *Store) dropLocal(id Hash) error {
	if _, ok := s.locals[id]; !ok {
		return nil
	}
	if err := s.db.Delete(key('L', id), pebble.Sync); err != nil {
		return err
	}
	s.forgetLocal(id)
	return nil
}

// DropLocal only removes the waiting record. A separate adoption may own J.
func (s *Store) DropLocal(id Hash) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return ErrClosed
	}
	return s.dropLocal(id)
}
