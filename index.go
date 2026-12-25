package disk

import (
	"encoding/binary"
	"errors"
	"sort"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/transaction"
)

func transactionFees(b *block.Block) (state.Amount, error) { return transaction.TotalFees(b.Body) }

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

func (s *Store) index(batch *pebble.Batch, b *block.Block, remove bool) error {
	if !s.cfg.TxIndex && !s.cfg.AddressIndex {
		return nil
	}
	ctx := b.Header.Context(s.net.ChainID)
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
		offset += uint32(len(raw))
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
				k := append(append([]byte{'A'}, a[:]...), b.Hash[:]...)
				if err = add(append(k, id[:]...)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Rebuilding after configuration changes is restartable. Publish the options
// marker last so an interrupted rebuild is never mistaken for a complete one.
func (s *Store) ensureIndexes() error {
	flags := byte(0)
	if s.cfg.TxIndex {
		flags |= 1
	}
	if s.cfg.AddressIndex {
		flags |= 2
	}
	prev, e := s.get([]byte("indexes"))
	if e == nil && len(prev) == 1 && prev[0] == flags {
		return nil
	}
	if e != nil && !errors.Is(e, ErrMissing) {
		return e
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if e = batch.Delete([]byte("indexes"), nil); e != nil {
		return e
	}
	for _, prefix := range []byte{'T', 'A'} {
		if e = batch.DeleteRange([]byte{prefix}, []byte{prefix + 1}, nil); e != nil {
			return e
		}
	}
	if e = batch.Commit(pebble.Sync); e != nil {
		return e
	}
	if flags != 0 {
		e = s.scan([]byte{'B'}, func(k, v []byte) error {
			r, err := decode(v)
			if err != nil || r.Body.Length == 0 {
				return err
			}
			data, err := s.files.Read(r.Body)
			if err != nil {
				return err
			}
			var b block.Block
			if err = b.UnmarshalBinary(data); err != nil {
				return err
			}
			current := s.db.NewBatch()
			defer current.Close()
			if err = s.index(current, &b, false); err != nil {
				return err
			}
			return current.Commit(pebble.Sync)
		})
		if e != nil {
			return e
		}
	}
	return s.db.Set([]byte("indexes"), []byte{flags}, pebble.Sync)
}

type Location struct {
	Block          Hash
	Height         uint64
	ID             state.ID
	Offset, Length uint32
}

func (s *Store) locations(prefix []byte) ([]Location, error) {
	var out []Location
	err := s.scan(prefix, func(k, v []byte) error {
		if len(v) != 8 || len(k) < 113 {
			return blockfile.ErrCorrupt
		}
		var loc Location
		if k[0] == 'A' {
			if len(k) != 161 {
				return blockfile.ErrCorrupt
			}
			loc.ID = state.ID(k[113:])
		} else {
			loc.ID = state.ID(k[1:49])
		}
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

// Movements returns entries in the retained portion of the active chain.
func (s *Store) Movements(a state.Address) ([]Location, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.cfg.AddressIndex {
		return nil, ErrIndex
	}
	return s.locations(append([]byte{'A'}, a[:]...))
}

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
		return nil, e
	}
	tx, e := transaction.Unmarshal(data)
	if e != nil {
		return nil, e
	}
	ctx := r.Header.Context(s.net.ChainID)
	got, e := ctx.Hash(tx)
	if e != nil || got != id {
		return nil, blockfile.ErrCorrupt
	}
	return tx, nil
}
