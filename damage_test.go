// Detection, repair and pruning of damaged data.

package disk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/crypto"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/mempool"
	"galben.org/node/internal/mining"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

type damageFixture struct {
	key       *identity.PrivateKey
	net       protocol.NetworkConfig
	cfg       config.Config
	genesis   *block.Block
	initial   *state.View
	source    state.ID
	validator *validation.Validator
}

// branch holds the frames of a chain. The view at index i is their parent.
type branch struct {
	frames [][]byte
	ids    []Hash
	views  []*state.View
}

func setupDamage(t *testing.T, options map[string]string) *damageFixture {
	key := must(identity.GenerateKey())
	id := block.ChainID{1}
	g := must(genesis.CreateGenesisBlock(id, 0, key))
	net := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: id, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 2, DifficultyGrowthInterval: 105120}}
	settings := map[string]string{"GALBEN_DATA_DIR": t.TempDir(), "GALBEN_MIN_FREE_DISK_GIB": "0", "GALBEN_DB_CACHE_MIB": "4"}
	maps.Copy(settings, options)
	cfg := must(config.Load(settings))
	ctx := g.Header.Context(id)
	return &damageFixture{key, net, cfg, g, must(genesis.InitializeGenesisState(net, must(g.MarshalBinary()))), must(ctx.Hash(g.Body[0])), must(validation.New(cfg.Validation))}
}

// mine extends the initial state. The producer receives genesis funds first,
// so the second block can carry the given payments.
func (f *damageFixture) mine(t *testing.T, depth int, key *identity.PrivateKey, payments ...transaction.Transaction) branch {
	t.Helper()
	v := f.initial
	b := branch{views: []*state.View{v}}
	pool := mempool.New(f.validator, v, 32*config.MiB)
	own := identity.DeriveAddress(key.PublicKey())
	funds := transaction.Recipient{RecipientAddress: own, Amount: must(monetary.ParseGLB("0.1"))}
	if r := pool.Add(must(transaction.NewGenesisWithdrawal(0, 20, f.source, funds)), 0); r.Status != validation.Valid {
		t.Fatal(r)
	}
	for i := range depth {
		now := uint64(i) * block.MinimumBlockInterval
		if i == 1 {
			for _, tx := range payments {
				if r := pool.Add(tx, now); r.Status != validation.Valid {
					t.Fatal(r)
				}
			}
		}
		var stakes []*transaction.StakeDeposit
		if i >= 10 {
			stake := must(transaction.NewStakeDeposit(key.PublicKey(), must(monetary.ParseGLB("5")), must(monetary.ParseGLB("0.00001"))))
			ctx := transaction.Context{ChainID: f.net.ChainID, PreviousBlockHash: v.Tip(), PublicKey: key.PublicKey()}
			check(t, ctx.Sign(stake, key))
			stakes = append(stakes, stake)
		}
		job := must(mining.Build(v, pool, key.PublicKey(), own, stakes, now))
		challenge := job.Challenge()
		var nonce mining.Nonce
		for k := uint64(0); ; k++ {
			binary.BigEndian.PutUint64(nonce[8:], k)
			hash := crypto.SHA3Sum512(append(challenge[:], nonce[:]...))
			if bytes.Compare(hash[:], challenge[len(challenge)-block.TargetSize:]) < 0 {
				break
			}
		}
		raw := must(job.Complete(nonce, v, f.validator, key, now))
		r := f.validator.ValidateBytes(v, raw, now+block.MinimumBlockInterval)
		if r.Status != validation.Valid {
			t.Fatal(i, r)
		}
		v = r.View()
		pool.Rebase(v, nil, now+block.MinimumBlockInterval)
		b.frames, b.ids, b.views = append(b.frames, raw), append(b.ids, v.Tip()), append(b.views, v)
	}
	return b
}

func (b branch) stage(t *testing.T, s *Store, i int, complete bool) {
	t.Helper()
	check(t, s.StageFrame(must(DecodeFrame(b.frames[i])), b.views[i], b.views[i+1], complete))
}

func (f *damageFixture) open(t *testing.T, b branch) *Store {
	t.Helper()
	s := must(Open(f.cfg, f.net))
	t.Cleanup(func() { s.Close() })
	check(t, s.Save(f.genesis, nil, f.initial))
	check(t, s.Activate(Hash{}, f.initial))
	for i := range b.frames {
		b.stage(t, s, i, true)
		check(t, s.Activate(b.views[i].Tip(), b.views[i+1]))
	}
	return s
}

// reopen restores every invariant that an open store relies on.
func (f *damageFixture) reopen(t *testing.T, s *Store) *Store {
	t.Helper()
	check(t, s.Close())
	s = must(Open(f.cfg, f.net))
	t.Cleanup(func() { s.Close() })
	check(t, must(s.Restore()).Audit())
	return s
}

func flipByte(t *testing.T, path string, offset uint64) {
	t.Helper()
	file := must(os.OpenFile(path, os.O_RDWR, 0))
	defer func() { check(t, file.Close()) }()
	var b [1]byte
	must(file.ReadAt(b[:], int64(offset)))
	b[0] ^= 1
	must(file.WriteAt(b[:], int64(offset)))
}

func (s *Store) segmentPath(undo bool, r blockfile.Ref) string {
	if undo {
		return filepath.Join(s.root, "undo", fmt.Sprintf("rev%06d.dat", r.File))
	}
	return filepath.Join(s.root, "blocks", fmt.Sprintf("blk%06d.dat", r.File))
}

func damageBody(t *testing.T, s *Store, id Hash) {
	t.Helper()
	r := must(s.Record(id))
	flipByte(t, s.segmentPath(false, r.Body), r.Body.Offset+blockfile.HeaderSize+r.Body.Length/2)
}

func damageUndo(t *testing.T, s *Store, id Hash) {
	t.Helper()
	r := must(s.Record(id))
	flipByte(t, s.segmentPath(true, r.Undo[0]), r.Undo[0].Offset+blockfile.HeaderSize)
}

func rowsOf(t *testing.T, s *Store, prefixes ...byte) map[string]string {
	t.Helper()
	rows := make(map[string]string)
	for _, prefix := range prefixes {
		check(t, s.scan([]byte{prefix}, func(k, v []byte) error {
			rows[string(k)] = string(v)
			return nil
		}))
	}
	return rows
}

// checkUsage compares the counters with the records that they summarize.
func checkUsage(t *testing.T, s *Store) {
	t.Helper()
	var used uint64
	for id, r := range s.live {
		stored := must(s.Record(id))
		if r.body != stored.Body || r.size != stored.Size() || len(r.undo) != len(stored.Undo) {
			t.Fatal("memory differs from the stored record")
		}
		if side, ok := s.alternatives[id]; ok && side.body != r.body {
			t.Fatal("stale alternative")
		}
		if r.height != 0 {
			used += r.size
		}
	}
	if used != s.used {
		t.Fatal("wrong usage", used, s.used)
	}
}

func storeFiles(t *testing.T, s *Store) map[string]string {
	t.Helper()
	files := make(map[string]string)
	for _, dir := range []string{"blocks", "undo"} {
		for _, entry := range must(os.ReadDir(filepath.Join(s.root, dir))) {
			path := filepath.Join(s.root, dir, entry.Name())
			files[path] = string(must(os.ReadFile(path)))
		}
	}
	return files
}

func editRecord(t *testing.T, s *Store, id Hash, edit func(*Record)) {
	t.Helper()
	db := must(pebble.Open(filepath.Join(s.root, "database"), &pebble.Options{}))
	defer func() { check(t, db.Close()) }()
	data, closer, err := db.Get(key('B', id))
	check(t, err)
	r := must(decode(bytes.Clone(data)))
	check(t, closer.Close())
	edit(&r)
	check(t, db.Set(key('B', id), must(r.encode()), pebble.Sync))
}

func TestStoreDirectories(t *testing.T) {
	f := setupDamage(t, nil)
	s := f.open(t, branch{})
	var names []string
	for _, entry := range must(os.ReadDir(s.root)) {
		names = append(names, entry.Name())
	}
	if fmt.Sprint(names) != "[blocks database undo]" {
		t.Fatal("unexpected directories", names)
	}
}

func TestInconsistentReferenceKeepsBytes(t *testing.T) {
	f := setupDamage(t, nil)
	chain := f.mine(t, 2, f.key)
	for _, scenario := range []string{"genesis", "body", "undo"} {
		t.Run(scenario, func(t *testing.T) {
			f.cfg.DataDir = t.TempDir()
			var s *Store
			id := f.genesis.Hash
			if scenario == "genesis" {
				// The genesis record can exist before the first activation.
				s = must(Open(f.cfg, f.net))
				check(t, s.Save(f.genesis, nil, f.initial))
			} else {
				s, id = f.open(t, chain), chain.ids[1]
			}
			good := must(s.Record(id))
			before := storeFiles(t, s)
			check(t, s.Close())
			editRecord(t, s, id, func(r *Record) {
				if scenario == "undo" {
					r.Undo[0].Length--
				} else {
					r.Body.Length--
				}
			})
			for range 2 {
				s = must(Open(f.cfg, f.net))
				var err error
				if scenario == "undo" {
					_, err = s.Undo(id)
				} else {
					_, err = s.Block(id)
				}
				check(t, s.Close())
				if !errors.Is(err, ErrDamaged) || !maps.Equal(before, storeFiles(t, s)) {
					t.Fatal("recovery removed published bytes", err)
				}
			}
			editRecord(t, s, id, func(r *Record) { *r = good })
			s = must(Open(f.cfg, f.net))
			defer s.Close()
			if len(must(s.Block(id))) == 0 || scenario == "undo" && len(must(s.Undo(id))) == 0 {
				t.Fatal("original record lost")
			}
		})
	}
	t.Run("both families", func(t *testing.T) {
		f.cfg.DataDir = t.TempDir()
		s := f.open(t, chain)
		// A valid tail in one family must survive a rejected end in the other.
		tail := must(os.OpenFile(s.segmentPath(false, must(s.Record(chain.ids[1])).Body), os.O_APPEND|os.O_WRONLY, 0))
		must(tail.Write([]byte("tail")))
		check(t, tail.Close())
		before := storeFiles(t, s)
		check(t, s.Close())
		editRecord(t, s, chain.ids[1], func(r *Record) { r.Undo[0].Length += 1000 })
		for range 2 {
			if _, err := Open(f.cfg, f.net); !errors.Is(err, blockfile.ErrCorrupt) || !maps.Equal(before, storeFiles(t, s)) {
				t.Fatal("rejected recovery changed a segment", err)
			}
		}
	})
}

func TestTransactionChecksEveryByte(t *testing.T) {
	f := setupDamage(t, map[string]string{"GALBEN_TX_INDEX": "true"})
	ctx := transaction.Context{ChainID: f.net.ChainID}
	pay := func(address byte) transaction.Recipient {
		return transaction.Recipient{RecipientAddress: identity.Address{address}, Amount: must(monetary.ParseGLB("0.01"))}
	}
	fee := must(monetary.ParseGLB("0.00001"))
	transfer := must(transaction.NewTransfer(0, 20, f.key.PublicKey(), pay(1), fee))
	batch := must(transaction.NewBatchTransfer(1, 20, f.key.PublicKey(), []transaction.Recipient{pay(2), pay(3)}, fee))
	for _, tx := range []transaction.Transaction{transfer, batch} {
		check(t, ctx.Sign(tx, f.key))
	}
	chain := f.mine(t, 11, f.key, transfer, batch)
	s := f.open(t, chain)
	seen := make(map[string]bool)
	for _, height := range []int{1, 2, 11} {
		var b block.Block
		check(t, b.UnmarshalBinary(chain.frames[height-1]))
		header := b.Header.Context(f.net.ChainID)
		record := must(s.Record(b.Hash))
		path := s.segmentPath(false, record.Body)
		for _, tx := range b.Body {
			id, wire := must(header.Hash(tx)), must(transaction.Marshal(tx))
			if !bytes.Equal(must(transaction.Marshal(must(s.Transaction(id)))), wire) {
				t.Fatal("wrong transaction")
			}
			name := fmt.Sprintf("%T", tx)
			if seen[name] {
				continue
			}
			seen[name] = true
			location := must(s.locations(append([]byte{'T'}, id[:]...)))[0]
			start := record.Body.Offset + blockfile.HeaderSize + uint64(location.Offset)
			step := max(1, len(wire)/150)
			for i := 0; i < len(wire); i += step {
				flipByte(t, path, start+uint64(i))
				if got, err := s.Transaction(id); got != nil || !errors.Is(err, blockfile.ErrCorrupt) || !errors.Is(err, ErrDamaged) {
					t.Fatal("altered transaction returned", name, i, err)
				}
				flipByte(t, path, start+uint64(i))
			}
			must(s.Transaction(id))
			if got := s.Damaged(); len(got) != 1 || got[0] != b.Hash {
				t.Fatal("damage not listed", got)
			}
			// The body is valid again, so there is nothing to replace.
			check(t, s.Repair(must(DecodeFrame(chain.frames[height-1]))))
			if len(s.Damaged()) != 0 || must(s.Record(b.Hash)).Body != record.Body {
				t.Fatal("valid body replaced")
			}
		}
	}
	if len(seen) != 6 {
		t.Fatal("transaction types without coverage", seen)
	}
	id := must(ctx.Hash(transfer))
	check(t, s.drop(chain.ids[1]))
	if _, err := s.Transaction(id); !errors.Is(err, ErrMissing) {
		t.Fatal("pruned transaction", err)
	}
	s.cfg.TxIndex = false
	if _, err := s.Transaction(id); !errors.Is(err, ErrIndex) {
		t.Fatal("disabled index", err)
	}
}

func TestIndexRebuildReserve(t *testing.T) {
	f := setupDamage(t, nil)
	chain := f.mine(t, 3, f.key)
	for _, options := range [][2]bool{{true, false}, {false, true}, {true, true}} {
		f.cfg.DataDir = t.TempDir()
		f.cfg.TxIndex, f.cfg.AddressIndex = options[0], options[1]
		want := rowsOf(t, f.open(t, chain), 'T', 'A')
		f.cfg.DataDir = t.TempDir()
		f.cfg.TxIndex, f.cfg.AddressIndex = false, false
		s := f.open(t, chain)
		marker := must(s.get([]byte("indexes")))
		s.cfg.TxIndex, s.cfg.AddressIndex = options[0], options[1]
		s.cfg.MinFreeDiskGiB = 1
		// One reset, one batch per block and one marker need space in turn.
		for allowed := range 6 {
			probes, commits := 0, 0
			s.available = func(string) (uint64, error) {
				probes++
				if probes > allowed {
					return s.reserve(), nil
				}
				return 2 * config.GiB, nil
			}
			s.commit = func(b *pebble.Batch, o *pebble.WriteOptions) error {
				commits++
				return b.Commit(o)
			}
			err := s.ensureIndexes()
			if !errors.Is(err, blockfile.ErrSpace) || errors.Is(err, ErrUncertain) || commits != allowed || s.PersistenceError() != nil {
				t.Fatal("rejected batch reached the commit", allowed, commits, err)
			}
			stored, err := s.get([]byte("indexes"))
			if allowed == 0 && !bytes.Equal(stored, marker) || allowed != 0 && !errors.Is(err, ErrMissing) {
				t.Fatal("wrong marker after a rejected rebuild", allowed, stored, err)
			}
		}
		s.available = func(string) (uint64, error) { return 0, syscall.EIO }
		if err := s.ensureIndexes(); !errors.Is(err, syscall.EIO) || s.PersistenceError() != nil {
			t.Fatal("wrong measurement failure", err)
		}
		s.available = func(string) (uint64, error) { return 2 * config.GiB, nil }
		for range 2 {
			check(t, s.ensureIndexes())
			if !maps.Equal(rowsOf(t, s, 'T', 'A'), want) {
				t.Fatal("incomplete rebuild")
			}
		}
		// Disabling the indexes frees space, even below the reserve.
		s.cfg.TxIndex, s.cfg.AddressIndex = false, false
		s.available = func(string) (uint64, error) { return 0, nil }
		check(t, s.ensureIndexes())
		if len(rowsOf(t, s, 'T', 'A')) != 0 {
			t.Fatal("disabled index retained")
		}
	}
}

func TestDamagedBodyPruning(t *testing.T) {
	indexed := map[string]string{"GALBEN_TX_INDEX": "true", "GALBEN_ADDRESS_INDEX": "true", "GALBEN_PRUNE_GIB": "5"}
	t.Run("indexed victim", func(t *testing.T) {
		f := setupDamage(t, indexed)
		chain := f.mine(t, 8, f.key)
		reference := f.open(t, chain)
		limit := reference.used / 2
		check(t, reference.prune(limit, nil))
		f.cfg.DataDir = t.TempDir()
		s := f.open(t, chain)
		revision := must(s.movementRevision())
		damageBody(t, s, chain.ids[0])
		check(t, s.prune(limit, nil))
		if len(s.live) != len(reference.live) || s.Earliest() != reference.Earliest() || !maps.Equal(rowsOf(t, s, 'T', 'A'), rowsOf(t, reference, 'T', 'A')) {
			t.Fatal("damage changed the pruning result", len(s.live), s.Earliest())
		}
		if len(s.Damaged()) != 0 || len(s.dirty) != 0 || must(s.movementRevision()) == revision {
			t.Fatal("unfinished cleanup")
		}
		checkUsage(t, s)
		s = f.reopen(t, s)
		if _, err := s.Block(chain.ids[0]); !errors.Is(err, ErrMissing) {
			t.Fatal("damaged body retained", err)
		}
	})
	t.Run("low volume", func(t *testing.T) {
		f := setupDamage(t, indexed)
		chain := f.mine(t, 6, f.key)
		s := f.open(t, chain)
		s.cfg.MinFreeDiskGiB = 1
		damageBody(t, s, chain.ids[0])
		s.available = func(string) (uint64, error) {
			if s.stats.SegmentsFreed != 0 {
				return 2 * config.GiB, nil
			}
			return s.reserve() + spaceMargin - 1, nil
		}
		s.requestSpace(1)
		check(t, s.prune(s.cfg.PruneGiB*config.GiB, nil))
		if s.volume.low || s.stats.SegmentsFreed == 0 {
			t.Fatal("damage prevented reclamation", s.stats)
		}
		checkUsage(t, s)
		check(t, must(s.Restore()).Audit())
	})
	t.Run("unreadable segment", func(t *testing.T) {
		f := setupDamage(t, indexed)
		chain := f.mine(t, 4, f.key)
		s := f.open(t, chain)
		path := s.segmentPath(false, must(s.Record(chain.ids[0])).Body)
		check(t, os.Rename(path, path+".saved"))
		check(t, os.Mkdir(path, 0700))
		err := s.prune(1, nil)
		if err == nil || errors.Is(err, ErrDamaged) || s.stats.BlocksRemoved != 0 || len(s.Damaged()) != 0 {
			t.Fatal("read failure treated as damage", err)
		}
		check(t, os.Remove(path))
		check(t, os.Rename(path+".saved", path))
		check(t, s.prune(1, nil))
	})
	t.Run("survivor", func(t *testing.T) {
		f := setupDamage(t, indexed)
		chain := f.mine(t, 8, f.key)
		s := f.open(t, chain)
		s.files.Rotate()
		tip := chain.ids[7]
		damageBody(t, s, tip)
		limit := s.used / 2
		check(t, s.prune(limit, nil))
		if s.stats.SegmentsFreed == 0 || len(s.dirty) != 1 || s.stats.Blocked == "" {
			t.Fatal("damage blocked the other segments", s.stats, len(s.dirty))
		}
		// Nothing changed, so maintenance must rest until the repair.
		if more, err := s.pruneStep(limit, true); more || err != nil || s.cursor != nil {
			t.Fatal("idle maintenance repeated the pass", err)
		}
		check(t, s.Repair(must(DecodeFrame(chain.frames[7]))))
		check(t, s.prune(s.cfg.PruneGiB*config.GiB, nil))
		if len(s.dirty) != 0 || !bytes.Equal(must(s.Block(tip)), chain.frames[7]) {
			t.Fatal("repair did not release the segment")
		}
		checkUsage(t, s)
		s = f.reopen(t, s)
		if usage := must(s.Usage()); !bytes.Equal(must(s.Block(tip)), chain.frames[7]) || usage.PendingSegments != 0 {
			t.Fatal("repair lost on reopening", usage)
		}
	})
}

func TestRepairBoundaries(t *testing.T) {
	f := setupDamage(t, map[string]string{"GALBEN_TX_INDEX": "true", "GALBEN_ADDRESS_INDEX": "true"})
	chain := f.mine(t, 3, f.key)
	id := chain.ids[1]
	frame := must(DecodeFrame(chain.frames[1]))
	for _, outcome := range []string{"before", "absent", "visible"} {
		t.Run(outcome, func(t *testing.T) {
			f.cfg.DataDir = t.TempDir()
			s := f.open(t, chain)
			rows := rowsOf(t, s, 'T', 'A')
			// Undamaged blocks are never read or rewritten.
			before := must(s.Record(id))
			check(t, s.Repair(frame))
			damageBody(t, s, id)
			if _, err := s.Block(id); !errors.Is(err, ErrDamaged) || !s.IsDamaged(id) {
				t.Fatal("damage not listed", err)
			}
			files := storeFiles(t, s)
			failure := errors.New("injected failure")
			if outcome == "before" {
				s.cfg.MinFreeDiskGiB = 1
				s.available = func(string) (uint64, error) { return s.reserve(), nil }
				if err := s.Repair(frame); !errors.Is(err, blockfile.ErrSpace) || !s.IsDamaged(id) || !maps.Equal(files, storeFiles(t, s)) {
					t.Fatal("rejected repair changed the store", err)
				}
				s.available = func(string) (uint64, error) { return 2 * config.GiB, nil }
			} else {
				s.commit = func(b *pebble.Batch, o *pebble.WriteOptions) error {
					if !o.Sync {
						t.Fatal("unsynced repair")
					}
					if outcome == "visible" {
						check(t, b.Commit(o))
					}
					return failure
				}
				if err := s.Repair(frame); !errors.Is(err, ErrUncertain) {
					t.Fatal("uncertain repair", err)
				}
				s.Close()
				s = must(Open(f.cfg, f.net))
				defer s.Close()
			}
			if outcome == "visible" {
				if must(s.Record(id)).Body == before.Body {
					t.Fatal("published repair lost")
				}
			} else {
				if _, err := s.Block(id); !errors.Is(err, ErrDamaged) {
					t.Fatal("unpublished repair visible", err)
				}
				check(t, s.Repair(frame))
			}
			if !bytes.Equal(must(s.Block(id)), chain.frames[1]) || len(must(s.Undo(id))) == 0 || !maps.Equal(rowsOf(t, s, 'T', 'A'), rows) || len(s.Damaged()) != 0 {
				t.Fatal("incomplete repair")
			}
			check(t, s.prune(0, nil))
			checkUsage(t, s)
			if s.Earliest() != 0 || len(s.dirty) != 0 {
				t.Fatal("damaged segment retained")
			}
		})
	}
}

func TestIndexRebuildSkipsDamage(t *testing.T) {
	f := setupDamage(t, nil)
	chain := f.mine(t, 5, f.key)
	f.cfg.TxIndex, f.cfg.AddressIndex = true, true
	want := rowsOf(t, f.open(t, chain), 'T', 'A')
	for _, settle := range []string{"repair", "prune"} {
		t.Run(settle, func(t *testing.T) {
			f.cfg.DataDir = t.TempDir()
			f.cfg.TxIndex, f.cfg.AddressIndex = false, false
			s := f.open(t, chain)
			for _, id := range chain.ids[:2] {
				damageBody(t, s, id)
			}
			f.cfg.TxIndex, f.cfg.AddressIndex = true, true
			for range 2 {
				s = f.reopen(t, s)
				if _, err := s.get([]byte("indexes")); !errors.Is(err, ErrMissing) || len(s.Damaged()) != 2 {
					t.Fatal("incomplete rebuild published", err)
				}
			}
			for i, raw := range chain.frames[:2] {
				if settle == "repair" {
					check(t, s.Repair(must(DecodeFrame(raw))))
				} else {
					check(t, s.dropRows(chain.ids[i], [][]byte{}))
				}
				if _, err := s.get([]byte("indexes")); (err == nil) != (i == 1) {
					t.Fatal("marker published at the wrong time", i, err)
				}
			}
			if settle == "repair" && !maps.Equal(rowsOf(t, s, 'T', 'A'), want) {
				t.Fatal("repaired body not indexed")
			}
			rows := rowsOf(t, s, 'T', 'A')
			s = f.reopen(t, s)
			if len(s.unindexed) != 0 || !maps.Equal(rowsOf(t, s, 'T', 'A'), rows) {
				t.Fatal("rebuild repeated or changed the rows")
			}
		})
	}
}

// Settle a block while a search for its rows or a compaction is suspended.
func TestRepairDuringPruning(t *testing.T) {
	f := setupDamage(t, map[string]string{"GALBEN_TX_INDEX": "true", "GALBEN_ADDRESS_INDEX": "true", "GALBEN_PRUNE_GIB": "5"})
	chain := f.mine(t, 6, f.key)
	for turn := range 24 {
		f.cfg.DataDir = t.TempDir()
		s := f.open(t, chain)
		for _, id := range []Hash{chain.ids[0], chain.ids[4]} {
			damageBody(t, s, id)
			if _, err := s.Block(id); !errors.Is(err, ErrDamaged) {
				t.Fatal(err)
			}
		}
		limit := s.used / 2
		for step, more := 0, true; more; step++ {
			if step == turn {
				check(t, s.Repair(must(DecodeFrame(chain.frames[0]))))
				check(t, s.Repair(must(DecodeFrame(chain.frames[4]))))
			}
			var err error
			more, err = s.pruneStep(limit, true)
			check(t, err)
			if step > 1000 {
				t.Fatal("pruning did not settle")
			}
		}
		checkUsage(t, s)
		blocks := make(map[string]bool)
		for id := range s.live {
			blocks[string(id[:])] = true
		}
		for row := range rowsOf(t, s, 'T', 'A') {
			if !blocks[row[len(row)-len(Hash{}):]] {
				t.Fatal("orphan index row", turn)
			}
		}
		s = f.reopen(t, s)
		for i, id := range chain.ids {
			raw, err := s.Block(id)
			if err == nil && !bytes.Equal(raw, chain.frames[i]) || err != nil && !errors.Is(err, ErrMissing) && !errors.Is(err, ErrDamaged) {
				t.Fatal("wrong body", turn, i, err)
			}
		}
	}
}

func TestDamagedUndoData(t *testing.T) {
	f := setupDamage(t, nil)
	chain := f.mine(t, 3, f.key)
	side := f.mine(t, 4, must(identity.GenerateKey()))
	for _, family := range []string{"active", "candidate"} {
		t.Run(family, func(t *testing.T) {
			f.cfg.DataDir = t.TempDir()
			s := f.open(t, chain)
			for i := range side.frames {
				side.stage(t, s, i, true)
			}
			id := chain.ids[1]
			if family == "candidate" {
				id = side.ids[1]
			}
			damageUndo(t, s, id)
			if _, err := s.Undo(id); !errors.Is(err, ErrDamaged) || !errors.Is(err, blockfile.ErrCorrupt) || len(s.Damaged()) != 0 {
				t.Fatal("wrong classification", err)
			}
			check(t, s.Activate(chain.views[3].Tip(), side.views[4]))
			s = f.reopen(t, s)
			if got := must(s.Restore()); got.Tip() != side.ids[3] || !bytes.Equal(got.Metadata(), side.views[4].Metadata()) {
				t.Fatal("wrong branch activated")
			}
			check(t, s.DiscardUndo(id))
			if _, err := s.Undo(id); !errors.Is(err, ErrMissing) {
				t.Fatal("damaged undo data retained", err)
			}
			// Readable data is never discarded.
			healthy := side.ids[2]
			check(t, s.DiscardUndo(healthy))
			must(s.Undo(healthy))
			check(t, s.prune(0, nil))
			checkUsage(t, s)
			if len(s.dirty) != 0 {
				t.Fatal("damaged segment retained")
			}
			check(t, must(f.reopen(t, s).Restore()).Audit())
		})
	}
	t.Run("compaction", func(t *testing.T) {
		f.cfg.DataDir = t.TempDir()
		s := f.open(t, chain)
		damageUndo(t, s, chain.ids[1])
		check(t, s.drop(chain.ids[0]))
		check(t, s.prune(0, nil))
		if _, err := s.Undo(chain.ids[1]); !errors.Is(err, ErrMissing) || len(s.dirty) != 0 {
			t.Fatal("compaction stopped", err, len(s.dirty))
		}
		if len(must(s.Undo(chain.ids[2]))) == 0 || !bytes.Equal(must(s.Block(chain.ids[1])), chain.frames[1]) {
			t.Fatal("lost a surviving record")
		}
		checkUsage(t, s)
		check(t, must(f.reopen(t, s).Restore()).Audit())
	})
}

func TestInactiveGenerationRemoved(t *testing.T) {
	f := setupDamage(t, nil)
	// More than 32 steps force a new generation.
	chain := f.mine(t, 17, f.key)
	side := f.mine(t, 18, must(identity.GenerateKey()))
	for _, outcome := range []string{"complete", "absent", "visible", "failed build"} {
		t.Run(outcome, func(t *testing.T) {
			f.cfg.DataDir = t.TempDir()
			s := f.open(t, chain)
			check(t, s.prune(0, nil))
			for i := range side.frames {
				side.stage(t, s, i, true)
			}
			generation := s.generation
			inactive := func(s *Store) int {
				return len(rowsOf(t, s, 'H'+1-s.generation, 'D'+1-s.generation))
			}
			want := side.views[18]
			if outcome == "failed build" {
				want = chain.views[17]
				failure := errors.New("injected measurement failure")
				probes := 0
				s.cfg.MinFreeDiskGiB = 1
				s.available = func(string) (uint64, error) {
					if probes++; probes > 1 {
						return 0, failure
					}
					return 2 * config.GiB, nil
				}
				if err := s.Activate(chain.views[17].Tip(), side.views[18]); !errors.Is(err, failure) || !s.stale {
					t.Fatal("unexpected activation", err)
				}
				s.cfg.MinFreeDiskGiB = 0
				check(t, s.db.Set(at('H'+1-s.generation, 1), []byte("partial"), pebble.Sync))
			} else {
				check(t, s.Activate(chain.views[17].Tip(), side.views[18]))
				if s.generation == generation {
					t.Fatal("fixture did not switch generations")
				}
			}
			if inactive(s) == 0 {
				t.Fatal("removed with the switch")
			}
			if outcome == "absent" || outcome == "visible" {
				s.commit = func(b *pebble.Batch, o *pebble.WriteOptions) error {
					if outcome == "visible" {
						check(t, b.Commit(o))
					}
					return syscall.EIO
				}
				if _, err := s.pruneStep(0, true); !errors.Is(err, ErrUncertain) {
					t.Fatal("uncertain removal", err)
				}
				s.Close()
				s = must(Open(f.cfg, f.net))
				defer s.Close()
			} else {
				check(t, s.prune(0, nil))
			}
			if inactive(s) != 0 || s.stale {
				t.Fatal("inactive generation retained")
			}
			if got := must(s.Restore()); !bytes.Equal(got.Metadata(), want.Metadata()) {
				t.Fatal("wrong generation removed")
			}
		})
	}
}
