// Pruning, compaction and recovery after a process is killed.

package disk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"os"
	"os/exec"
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
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/validation"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// testSettings returns small storage settings for a directory.
func testSettings(dir string) config.Settings {
	s, _ := config.Defaults()
	s.DataDir, s.MinFreeDiskGiB, s.DBCacheMiB = dir, 0, 4
	return s
}

// Open opens a store without a logger.
func Open(c config.Config, net protocol.NetworkConfig) (*Store, error) {
	return OpenWithLogger(c, net, nil)
}

// Prune runs steps until there is no more work or busy returns true.
func (s *Store) Prune(busy func() bool) error {
	return s.prune(s.cfg.PruneGiB*config.GiB, busy)
}

// prune is Prune with an explicit limit.
func (s *Store) prune(limit uint64, busy func() bool) error {
	for busy == nil || !busy() {
		more, err := s.pruneStep(limit, false)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// PruneStats returns the current counters.
func (s *Store) PruneStats() PruneStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

// diskBytes returns the total size of the block and undo segments.
func diskBytes(s *Store) uint64 {
	var total uint64
	for _, dir := range []string{"blocks", "undo"} {
		for _, entry := range must(os.ReadDir(filepath.Join(s.root, dir))) {
			if !entry.IsDir() && filepath.Ext(entry.Name()) == ".dat" {
				total += uint64(must(entry.Info()).Size())
			}
		}
	}
	return total
}

func TestBudgetAndMixedSegments(t *testing.T) {
	key := must(identity.GenerateKey())
	id := block.ChainID{1}
	g := must(genesis.CreateGenesisBlock(id, 0, key))
	net := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: id, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 1000, DifficultyGrowthInterval: 105120}}
	net.Consensus.BaseDifficulty = 2
	settings := testSettings(t.TempDir())
	settings.TxIndex, settings.AddressIndex, settings.PruneGiB = true, true, 5
	c := must(settings.Resolve())
	s := must(Open(c, net))
	defer func() { s.Close() }()
	v := must(genesis.InitializeGenesisState(net, must(g.MarshalBinary())))
	check(t, s.Save(g, nil, v))
	check(t, s.Activate(Hash{}, v))
	validator := must(validation.New(c.Validation))
	pay := identity.Address{42}
	var ids []state.Hash
	views := []*state.View{v}
	var frames [][]byte
	mine := func(v *state.View, key *identity.PrivateKey, now uint64) []byte {
		j := must(mining.Build(v, mempool.New(validator, v, 1024), key.PublicKey(), pay, nil, now))
		p := j.Challenge()
		var n mining.Nonce
		for k := uint64(0); ; k++ {
			binary.BigEndian.PutUint64(n[8:], k)
			hash := crypto.SHA3Sum512(append(p[:], n[:]...))
			if bytes.Compare(hash[:], p[len(p)-block.TargetSize:]) < 0 {
				break
			}
		}
		return must(j.Seal(n, v, key, now))
	}
	for i := range 5 {
		now := uint64(i * block.MinimumBlockInterval)
		raw := mine(v, key, now)
		var b block.Block
		check(t, b.UnmarshalBinary(raw))
		next := validator.ValidateBlock(v, &b, now+block.MinimumBlockInterval).View()
		check(t, s.Save(&b, v, next))
		check(t, s.Activate(v.Tip(), next))
		ids = append(ids, next.Tip())
		views = append(views, next)
		frames = append(frames, raw)
		v = next
	}
	openVolume := func(t *testing.T, height int, cfg config.Config, available func(string) (uint64, error), split bool) *Store {
		t.Helper()
		cfg.DataDir = t.TempDir()
		store := must(Open(cfg, net))
		if available != nil {
			store.available = available
		}
		t.Cleanup(func() { check(t, store.Close()) })
		check(t, store.Save(g, nil, views[0]))
		check(t, store.Activate(Hash{}, views[0]))
		for i := range height {
			if split && i == height-1 {
				store.files.Rotate()
				store.undo.Rotate()
			}
			var b block.Block
			check(t, b.UnmarshalBinary(frames[i]))
			check(t, store.Save(&b, views[i], views[i+1]))
			check(t, store.Activate(views[i].Tip(), views[i+1]))
		}
		return store
	}
	openHistory := func(t *testing.T, height int) *Store {
		return openVolume(t, height, c, nil, false)
	}
	indexSnapshot := func(t *testing.T, store *Store) map[string]string {
		rows := make(map[string]string)
		for _, prefix := range []byte{'T', 'A'} {
			check(t, store.scan([]byte{prefix}, func(k, v []byte) error {
				rows[string(k)] = string(v)
				return nil
			}))
		}
		return rows
	}
	for _, cut := range []string{"before-body", "after-body", "after-undo", "before-record", "after-record", "before-activation", "after-activation"} {
		t.Run("history/"+cut, func(t *testing.T) {
			store := openHistory(t, 0)
			cfg := store.cfg
			check(t, store.Close())
			check(t, os.WriteFile(filepath.Join(cfg.DataDir, "genesis.bin"), must(g.MarshalBinary()), 0600))
			check(t, os.WriteFile(filepath.Join(cfg.DataDir, "frame.bin"), frames[0], 0600))
			cmd := exec.Command(os.Args[0], "-test.run=^TestHistoryCrashWorker$")
			cmd.Env = append(os.Environ(), "GALBEN_TEST_CRASH_DIR="+cfg.DataDir, "GALBEN_TEST_CRASH_POINT="+cut)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 73 {
				t.Fatalf("worker did not reach %s: %v %s", cut, err, output)
			}
			got := must(Open(cfg, net))
			defer got.Close()
			published := cut == "after-activation"
			staged := published || cut == "after-record" || cut == "before-activation"
			height := 0
			if published {
				height = 1
			}
			active := must(got.Restore())
			if !bytes.Equal(active.Metadata(), views[height].Metadata()) || must(got.ActiveHash(0)) != g.Hash {
				t.Fatal("wrong recovered tip or genesis")
			}
			check(t, active.Audit())
			id, err := got.ActiveHash(1)
			if published && (err != nil || id != ids[0]) || !published && !errors.Is(err, ErrMissing) {
				t.Fatal("wrong height mapping", id, err)
			}
			pending := got.Pending()
			if staged && !published {
				if len(pending) != 1 || pending[0] != ids[0] {
					t.Fatal("lost activation intent")
				}
			} else if len(pending) != 0 {
				t.Fatal("unexpected activation intent")
			}
			reference := openHistory(t, 0)
			if staged {
				check(t, reference.StageFrame(must(DecodeFrame(frames[0])), views[0], views[1], true))
				if !bytes.Equal(must(got.Block(ids[0])), frames[0]) || !bytes.Equal(must(got.Undo(ids[0])), must(reference.Undo(ids[0]))) {
					t.Fatal("incorrect body or undo")
				}
			} else if _, err := got.Record(ids[0]); !errors.Is(err, ErrMissing) {
				t.Fatal("uncommitted record survived", err)
			}
			if !maps.Equal(indexSnapshot(t, got), indexSnapshot(t, reference)) {
				t.Fatal("transaction or address index diverged")
			}
			if !published {
				if !staged {
					check(t, got.StageFrame(must(DecodeFrame(frames[0])), views[0], views[1], true))
				}
				check(t, got.Activate(g.Hash, views[1]))
			}
			final := must(got.Restore())
			if final.Tip() != ids[0] || len(got.Pending()) != 0 || must(got.ActiveHash(1)) != ids[0] {
				t.Fatal("resume diverged")
			}
			check(t, final.Audit())
		})
	}
	for _, visible := range []bool{false, true} {
		t.Run("uncertain record", func(t *testing.T) {
			cfg := c
			cfg.DataDir = t.TempDir()
			store := must(Open(cfg, net))
			defer store.Close()
			check(t, store.Save(g, nil, views[0]))
			check(t, store.Activate(Hash{}, views[0]))
			failure := errors.New("record sync failure")
			frame := must(DecodeFrame(frames[0]))
			err := store.stageWith(&frame.b, frame.raw, views[0], views[1], true, func(batch *pebble.Batch, opts *pebble.WriteOptions) error {
				if !opts.Sync {
					t.Fatal("unsynced record")
				}
				if visible {
					check(t, batch.Commit(opts))
				}
				return failure
			})
			if !errors.Is(err, ErrUncertain) || !errors.Is(err, failure) || len(store.Pending()) != 0 {
				t.Fatal("uncertain record published", err)
			}
			if !errors.Is(store.Activate(g.Hash, views[1]), failure) || !errors.Is(store.Resolve(ids[0]), ErrClosed) {
				t.Fatal("uncertain store accepted work")
			}
			if !errors.Is(store.Close(), failure) {
				t.Fatal("lost record error")
			}
			reopened := must(Open(cfg, net))
			defer reopened.Close()
			pending := reopened.Pending()
			if visible && (len(pending) != 1 || pending[0] != ids[0]) || !visible && len(pending) != 0 {
				t.Fatal("wrong recovered intent")
			}
			check(t, must(reopened.Restore()).Audit())
		})
	}
	for _, operation := range []string{"save local", "drop local", "resolve intent", "prune record", "relocate record"} {
		for _, visible := range []bool{false, true} {
			for _, failure := range []error{syscall.EIO, syscall.ENOSPC} {
				name := "durable failure/" + operation + "/" + failure.Error()
				if visible {
					name += "/committed"
				} else {
					name += "/not committed"
				}
				t.Run(name, func(t *testing.T) {
					cfg := c
					cfg.DataDir = t.TempDir()
					cfg.MinFreeDiskGiB = 1
					store := must(Open(cfg, net))
					defer store.Close()
					free := uint64(2 * config.GiB)
					store.available = func(string) (uint64, error) { return free, nil }
					check(t, store.Save(g, nil, views[0]))
					check(t, store.Activate(Hash{}, views[0]))
					height := 0
					if operation == "prune record" || operation == "relocate record" {
						height = 2
					}
					for i := range height {
						frame := must(DecodeFrame(frames[i]))
						check(t, store.StageFrame(frame, views[i], views[i+1], true))
						check(t, store.Activate(views[i].Tip(), views[i+1]))
					}
					switch operation {
					case "drop local":
						must(store.SaveLocal(ids[0], 1, frames[0]))
					case "resolve intent":
						check(t, store.StageFrame(must(DecodeFrame(frames[0])), views[0], views[1], true))
					case "relocate record":
						check(t, store.dropRows(ids[0], nil))
						// Force emergency compaction without violating the reserve.
						free = store.reserve() + config.MiB
						store.requestSpace(1)
					}
					localsBefore, pendingBefore := len(store.LocalCandidates()), len(store.Pending())
					usageBefore := store.used
					var old Record
					var undo []byte
					if height != 0 {
						old = must(store.Record(ids[1]))
						undo = must(store.Undo(ids[1]))
					}
					calls := 0
					store.commit = func(batch *pebble.Batch, opts *pebble.WriteOptions) error {
						calls++
						if !opts.Sync {
							t.Fatal("unsynced write")
						}
						if visible {
							check(t, batch.Commit(opts))
						}
						return failure
					}
					var err error
					switch operation {
					case "save local":
						_, err = store.SaveLocal(ids[0], 1, frames[0])
					case "drop local":
						err = store.DropLocal(ids[0])
					case "resolve intent":
						err = store.Resolve(ids[0])
					case "prune record", "relocate record":
						limit := uint64(1)
						if operation == "relocate record" {
							limit = cfg.PruneGiB * config.GiB
						}
						for more := true; more && err == nil; {
							more, err = store.pruneStep(limit, true)
							if errors.Is(err, ErrUncertain) && more {
								t.Fatal("uncertain pruning requested another step")
							}
						}
					}
					if calls != 1 || !errors.Is(err, ErrUncertain) || !errors.Is(err, failure) || errors.Is(err, blockfile.ErrSpace) != (failure == syscall.ENOSPC) {
						t.Fatal("missing durable failure classification", calls, err)
					}
					if store.used != usageBefore || len(store.LocalCandidates()) != localsBefore || len(store.Pending()) != pendingBefore || store.PruneStats().ReferencesMoved != 0 || store.PruneStats().BlocksRemoved != 0 {
						t.Fatal("unconfirmed write published in-memory state")
					}
					if height != 0 {
						if !bytes.Equal(must(store.files.Read(old.Body)), frames[1]) {
							t.Fatal("source body removed before confirmed commit")
						}
						for _, ref := range old.Undo {
							must(store.undo.Read(ref))
						}
					}
					if !errors.Is(store.PersistenceError(), failure) || !errors.Is(store.DropLocal(ids[0]), ErrClosed) || !errors.Is(store.Resolve(ids[0]), ErrClosed) || !errors.Is(store.Prune(nil), ErrClosed) || !errors.Is(store.Activate(views[height].Tip(), views[height]), failure) {
						t.Fatal("quarantined store accepted work or lost diagnosis")
					}
					if !errors.Is(store.Close(), failure) {
						t.Fatal("lost persistence error on close")
					}
					reopened := must(Open(cfg, net))
					defer reopened.Close()
					if reopened.PersistenceError() != nil || must(reopened.Restore()).Tip() != views[height].Tip() {
						t.Fatal("incorrect restored state")
					}
					switch operation {
					case "save local", "drop local":
						present := visible == (operation == "save local")
						if (len(reopened.LocalCandidates()) == 1) != present {
							t.Fatal("incorrect local recovery")
						}
						if present && !bytes.Equal(must(reopened.LocalFrame(ids[0])), frames[0]) {
							t.Fatal("changed local frame")
						}
					case "resolve intent":
						if (len(reopened.Pending()) == 0) != visible {
							t.Fatal("incorrect resolved intent")
						}
					case "relocate record":
						r := must(reopened.Record(ids[1]))
						if bytes.Equal(must(r.encode()), must(old.encode())) == visible {
							t.Fatal("incorrect recovered reference switch")
						}
					case "prune record":
						r := must(reopened.Record(ids[0]))
						if (r.Body.Length == 0) != visible {
							t.Fatal("incorrect recovered prune")
						}
						if !visible && !bytes.Equal(must(reopened.Block(ids[0])), frames[0]) {
							t.Fatal("uncommitted prune lost body")
						}
					}
					if height != 0 && (!bytes.Equal(must(reopened.Block(ids[1])), frames[1]) || !bytes.Equal(must(reopened.Undo(ids[1])), undo)) {
						t.Fatal("recovery lost protected record")
					}
					check(t, must(reopened.Restore()).Audit())
				})
			}
		}
	}
	t.Run("local preflight failure", func(t *testing.T) {
		cfg := c
		cfg.MinFreeDiskGiB = 1
		free := uint64(2 * config.GiB)
		store := openVolume(t, 0, cfg, func(string) (uint64, error) { return free, nil }, false)
		store.commit = func(batch *pebble.Batch, opts *pebble.WriteOptions) error {
			t.Fatal("rejected write reached commit")
			return nil
		}
		free = store.reserve()
		if _, err := store.SaveLocal(ids[0], 1, frames[0]); !errors.Is(err, blockfile.ErrSpace) || errors.Is(err, ErrUncertain) || store.PersistenceError() != nil {
			t.Fatal("recoverable space rejection quarantined store", err)
		}
		store.available = func(string) (uint64, error) { return 0, syscall.EIO }
		if _, err := store.SaveLocal(ids[0], 1, frames[0]); !errors.Is(err, syscall.EIO) || errors.Is(err, ErrUncertain) || store.PersistenceError() != nil {
			t.Fatal("pre-commit measurement error quarantined store", err)
		}
		store.commit = nil
		free = 2 * config.GiB
		store.available = func(string) (uint64, error) { return free, nil }
		must(store.SaveLocal(ids[0], 1, frames[0]))
		check(t, store.DropLocal(ids[0]))
		check(t, must(store.Restore()).Audit())
	})
	t.Run("movement coverage", func(t *testing.T) {
		store := openHistory(t, 4)
		_, cursor, err := store.MovementsPage(pay, nil, 1)
		check(t, err)
		if cursor == nil {
			t.Fatal("expected another page")
		}
		// Remove a later block so the cursor key itself still exists.
		check(t, store.dropRows(ids[1], nil))
		if _, _, err = store.MovementsPage(pay, cursor, 1); !errors.Is(err, ErrCursorExpired) {
			t.Fatal("cursor survived pruning", err)
		}
		page, next, err := store.MovementsPage(pay, nil, 6)
		check(t, err)
		if len(page) != 6 || next != nil || page[2].Height != 3 {
			t.Fatal("incorrect retained coverage")
		}
		_, cursor, err = store.MovementsPage(pay, nil, 1)
		check(t, err)
		var b block.Block
		check(t, b.UnmarshalBinary(frames[1]))
		check(t, store.Save(&b, views[1], views[2]))
		if _, _, err = store.MovementsPage(pay, cursor, 1); !errors.Is(err, ErrCursorExpired) {
			t.Fatal("cursor survived history restoration", err)
		}
	})
	t.Run("legacy address index migration", func(t *testing.T) {
		store := openHistory(t, 3)
		cfg := store.cfg
		old, _, err := store.MovementsPage(pay, nil, MaxMovementsPerPage)
		check(t, err)
		legacy := append(append([]byte{'A'}, pay[:]...), old[0].Block[:]...)
		legacy = append(legacy, old[0].ID[:]...)
		check(t, store.db.DeleteRange([]byte{'A'}, []byte{'B'}, pebble.Sync))
		check(t, store.db.Set(legacy, make([]byte, 8), pebble.Sync))
		check(t, store.db.Set([]byte("indexes"), []byte{3}, pebble.Sync))
		check(t, store.Close())
		reopened := must(Open(cfg, net))
		defer reopened.Close()
		if _, err := reopened.get(legacy); !errors.Is(err, ErrMissing) {
			t.Fatal("legacy key survived migration", err)
		}
		page, next, err := reopened.MovementsPage(pay, nil, MaxMovementsPerPage)
		check(t, err)
		if next != nil || len(page) != len(old) {
			t.Fatal("incomplete index rebuild")
		}
		for i := range page {
			if page[i] != old[i] {
				t.Fatal("migration changed a movement", i)
			}
		}
	})
	for _, mode := range []string{"incremental", "generation"} {
		for _, outcome := range []string{"before", "absent", "visible"} {
			t.Run(mode+"/"+outcome, func(t *testing.T) {
				cfg := c
				cfg.DataDir = t.TempDir()
				store := must(Open(cfg, net))
				defer store.Close()
				check(t, store.Save(g, nil, views[0]))
				check(t, store.Activate(Hash{}, views[0]))
				target := 1
				if mode == "generation" {
					target = 2
				}
				for i := range target {
					var b block.Block
					check(t, b.UnmarshalBinary(frames[i]))
					check(t, store.Stage(&b, views[i], views[i+1], i+1 == target))
				}
				next := views[target]
				if mode == "generation" {
					// Missing undo in the planner forces a full generation build.
					r := store.live[next.Tip()]
					r.undo = nil
					store.live[next.Tip()] = r
				}
				generation := store.generation
				failure := errors.New("injected sync failure")
				if outcome == "before" {
					store.available = func(string) (uint64, error) { return 0, failure }
					err := store.Activate(views[0].Tip(), next)
					if !errors.Is(err, failure) || errors.Is(err, ErrUncertain) || must(store.Restore()).Tip() != views[0].Tip() {
						t.Fatal("preflight error changed the activation", err)
					}
					check(t, store.Close())
				} else {
					err := store.activate(views[0].Tip(), next, func(batch *pebble.Batch, opts *pebble.WriteOptions) error {
						if !opts.Sync {
							t.Fatal("unsynced activation")
						}
						if outcome == "visible" {
							check(t, batch.Commit(opts))
							if !bytes.Equal(must(store.get([]byte("current")))[1:], next.Metadata()) {
								t.Fatal("marker not visible")
							}
						}
						return failure
					})
					if !errors.Is(err, ErrUncertain) || !errors.Is(err, failure) || store.tip != views[0].Tip() || store.generation != generation {
						t.Fatal("uncertain publication changed memory", err)
					}
					if _, err = store.Restore(); !errors.Is(err, failure) {
						t.Fatal("read through uncertain handle", err)
					}
					if _, err = store.PruneStep(true); !errors.Is(err, ErrClosed) || !errors.Is(store.Resolve(next.Tip()), ErrClosed) || !errors.Is(store.Activate(views[0].Tip(), next), failure) {
						t.Fatal("uncertain handle accepted work")
					}
					if err = store.Close(); !errors.Is(err, failure) {
						t.Fatal("lost original failure", err)
					}
				}
				reopened := must(Open(cfg, net))
				defer reopened.Close()
				want := views[0]
				pending := reopened.Pending()
				if outcome == "visible" {
					want = next
					if mode == "generation" {
						generation = 1 - generation
					}
					if len(pending) != 0 {
						t.Fatal("published intent survived")
					}
				} else if len(pending) != 1 || pending[0] != next.Tip() {
					t.Fatal("lost unpublished intent")
				}
				got := must(reopened.Restore())
				if reopened.generation != generation || !bytes.Equal(got.Metadata(), want.Metadata()) || must(reopened.ActiveHash(want.Height())) != want.Tip() {
					t.Fatal("partial activation recovered")
				}
				check(t, got.Audit())
			})
		}
	}
	for _, damage := range []string{"height", "intent", "state"} {
		t.Run("inconsistent "+damage, func(t *testing.T) {
			store := openHistory(t, 2)
			cfg := store.cfg
			id := views[2].Tip()
			switch damage {
			case "height":
				check(t, store.db.Set(at('H'+store.generation, 3), id[:], pebble.Sync))
			case "intent":
				check(t, store.db.Set(append([]byte{'J'}, id[:]...), binary.BigEndian.AppendUint64(nil, 1), pebble.Sync))
			case "state":
				check(t, store.db.Set([]byte{'D' + store.generation, 0}, []byte{1}, pebble.Sync))
			}
			check(t, store.Close())
			if reopened, err := Open(cfg, net); err == nil {
				reopened.Close()
				t.Fatal("inconsistent storage opened for writing")
			}
		})
	}
	t.Run("shared pending branch", func(t *testing.T) {
		store := openHistory(t, 4)
		check(t, store.Activate(views[4].Tip(), views[2]))
		parent := views[4]
		now := uint64(4 * block.MinimumBlockInterval)
		q := validator.NewPendingWithTimeout(func() uint64 { return now }, 0)
		q.SetHistoryProtector(store.ProtectHistory)
		sibling := mine(parent, must(identity.GenerateKey()), now)
		for _, raw := range [][]byte{frames[4], sibling} {
			if r := q.Submit(parent, raw); r.Status != validation.PendingActivation {
				t.Fatal(r)
			}
		}
		check(t, store.prune(1, nil))
		if store.historyRefs[parent.Tip()] != 2 || len(store.Pending()) != 0 {
			t.Fatal("incorrect admission count")
		}
		now += block.MinimumBlockInterval
		first, _, ok := q.Take(parent)
		if !ok {
			t.Fatal("missing first candidate")
		}
		q.Discard(first.View().Tip())
		check(t, store.prune(1, nil))
		if store.historyRefs[parent.Tip()] != 1 {
			t.Fatal("shared parent released early")
		}
		rebuilt := views[2]
		for _, id := range ids[2:4] {
			r := validator.ValidateBytes(rebuilt, must(store.Block(id)), now)
			if r.Status != validation.Valid {
				t.Fatal(r)
			}
			rebuilt = r.View()
		}
		next, raw, ok := q.Take(rebuilt)
		if !ok {
			t.Fatal("missing surviving candidate")
		}
		var b block.Block
		check(t, b.UnmarshalBinary(raw))
		// A failed write returns the claim without releasing its history.
		q.Release(b.Hash)
		check(t, store.prune(1, nil))
		if store.historyRefs[parent.Tip()] != 1 || len(must(store.Block(parent.Tip()))) == 0 {
			t.Fatal("lost protection during retry")
		}
		next, _, ok = q.Take(rebuilt)
		if !ok || next.View().Tip() != b.Hash {
			t.Fatal("lost candidate during retry")
		}
		check(t, store.Save(&b, rebuilt, next.View()))
		q.Saved(b.Hash)
		if len(store.historyRefs) != 0 || len(store.Pending()) != 1 {
			t.Fatal("missing durable handoff")
		}
		check(t, store.prune(1, nil))
		check(t, store.Activate(views[2].Tip(), next.View()))
		q.Confirm(b.Hash)
		check(t, store.prune(1, nil))
		if _, err := store.Block(parent.Tip()); !errors.Is(err, ErrMissing) {
			t.Fatal("parent retained after activation", err)
		}
		check(t, must(store.Restore()).Audit())
	})
	t.Run("admission during pruning", func(t *testing.T) {
		store := openHistory(t, 5)
		if !must(store.pruneStep(1, true)) {
			t.Fatal("missing continuation")
		}
		release := must(store.ProtectHistory(views[1].Tip()))
		check(t, store.prune(1, nil))
		for _, id := range ids[1:] {
			if len(must(store.Undo(id))) == 0 {
				t.Fatal("missing rollback data")
			}
		}
		release()
		check(t, store.prune(1, nil))
		if _, err := store.Undo(ids[1]); !errors.Is(err, ErrMissing) {
			t.Fatal("rollback data retained", err)
		}
	})
	t.Run("volume pressure below quota", func(t *testing.T) {
		cfg := c
		cfg.MinFreeDiskGiB = 1
		free := uint64(2 * config.GiB)
		var store *Store
		store = openVolume(t, 3, cfg, func(string) (uint64, error) {
			if store != nil && store.stats.SegmentsFreed != 0 {
				free = 2 * config.GiB
			}
			return free, nil
		}, true)
		before := diskBytes(store)
		if store.used >= cfg.PruneGiB*config.GiB {
			t.Fatal("fixture exceeds quota")
		}
		revision := store.PruneRevision()
		var b block.Block
		check(t, b.UnmarshalBinary(frames[3]))
		// The body fits but its undo and metadata do not.
		free = store.reserve() + uint64(len(frames[3])) + blockfile.HeaderSize
		if err := store.Save(&b, views[3], views[4]); !errors.Is(err, blockfile.ErrSpace) {
			t.Fatal("forecast ignored", err)
		}
		if store.PruneRevision() == revision || diskBytes(store) != before {
			t.Fatal("missing wakeup or partial append")
		}
		check(t, store.Prune(nil))
		stats := store.PruneStats()
		if stats.BlocksRemoved != 2 || stats.SegmentsFreed != 2 || stats.ReferencesMoved != 0 || store.volume.low {
			t.Fatal("unexpected reclamation", stats)
		}
		if must(store.Restore()).Tip() != views[3].Tip() {
			t.Fatal("confirmed tip changed")
		}
		check(t, store.Save(&b, views[3], views[4]))
		check(t, store.Activate(views[3].Tip(), views[4]))
		check(t, must(store.Restore()).Audit())
	})
	for _, cut := range []string{"undo", "before commit"} {
		for _, rotate := range []bool{false, true} {
			name := "incomplete append/" + cut
			if rotate {
				name += "/rotated"
			}
			t.Run(name, func(t *testing.T) {
				cfg := c
				cfg.MinFreeDiskGiB = 1
				free := uint64(2 * config.GiB)
				store := openVolume(t, 2, cfg, func(string) (uint64, error) { return free, nil }, false)
				if rotate {
					store.files.Rotate()
					store.undo.Rotate()
				}
				inventory := func(dir string) map[string]int64 {
					out := make(map[string]int64)
					for _, entry := range must(os.ReadDir(filepath.Join(store.root, dir))) {
						out[entry.Name()] = must(entry.Info()).Size()
					}
					return out
				}
				bodyBefore, undoBefore := inventory("blocks"), inventory("undo")
				liveBefore, segmentsBefore := store.used, diskBytes(store)
				indexBefore := indexSnapshot(t, store)
				frame := must(DecodeFrame(frames[2]))
				for range 3 {
					rootChecks := 0
					injected := false
					store.available = func(path string) (uint64, error) {
						if path == store.root {
							rootChecks++
						}
						if cut == "undo" && filepath.Base(path) == "undo" || cut == "before commit" && path == store.root && rootChecks == 2 {
							injected = true
							if maps.Equal(inventory("blocks"), bodyBefore) {
								t.Fatal("body was not appended before injection")
							}
							if (cut == "before commit") == maps.Equal(inventory("undo"), undoBefore) {
								t.Fatal("unexpected undo append state")
							}
							return store.reserve(), nil
						}
						return free, nil
					}
					err := store.StageFrame(frame, views[2], views[3], true)
					store.available = func(string) (uint64, error) { return free, nil }
					if !injected || !errors.Is(err, blockfile.ErrSpace) || errors.Is(err, ErrUncertain) {
						t.Fatal("expected a pre-commit space failure", err)
					}
					if !maps.Equal(inventory("blocks"), bodyBefore) || !maps.Equal(inventory("undo"), undoBefore) {
						t.Fatal("unpublished bytes survived failed append")
					}
					if diskBytes(store) != segmentsBefore || store.used != liveBefore || !maps.Equal(indexSnapshot(t, store), indexBefore) {
						t.Fatal("failed write changed durable usage or indexes")
					}
					if _, err := store.Record(ids[2]); !errors.Is(err, ErrMissing) || len(store.Pending()) != 0 || must(store.Restore()).Tip() != views[2].Tip() {
						t.Fatal("failed write published a record, intent or tip", err)
					}
					for i := range 2 {
						if !bytes.Equal(must(store.Block(ids[i])), frames[i]) || len(must(store.Undo(ids[i]))) == 0 {
							t.Fatal("rollback damaged published history")
						}
					}
				}
				check(t, store.Prune(nil))
				if store.volume.low || store.PruneStats().BlocksRemoved != 0 {
					t.Fatal("unpublished data caused unnecessary historical pruning")
				}
				check(t, store.StageFrame(frame, views[2], views[3], true))
				check(t, store.Activate(views[2].Tip(), views[3]))
				if !bytes.Equal(must(store.Block(ids[2])), frames[2]) || must(store.Restore()).Tip() != views[3].Tip() {
					t.Fatal("write did not recover without reopening")
				}
				check(t, must(store.Restore()).Audit())
			})
		}
	}
	t.Run("retry incomplete cleanup", func(t *testing.T) {
		cfg := c
		cfg.MinFreeDiskGiB = 1
		free := uint64(2 * config.GiB)
		store := openVolume(t, 2, cfg, func(string) (uint64, error) { return free, nil }, false)
		store.files.Rotate()
		store.undo.Rotate()
		dir := filepath.Join(store.root, "blocks")
		entries := must(os.ReadDir(dir))
		known := make(map[string]bool)
		for _, entry := range entries {
			known[entry.Name()] = true
		}
		before := diskBytes(store)
		frame := must(DecodeFrame(frames[2]))
		var obstacle string
		backup := filepath.Join(t.TempDir(), "unpublished")
		store.available = func(path string) (uint64, error) {
			if filepath.Base(path) == "undo" {
				for _, entry := range must(os.ReadDir(dir)) {
					if !known[entry.Name()] {
						obstacle = filepath.Join(dir, entry.Name())
						break
					}
				}
				if obstacle == "" {
					t.Fatal("no new body segment")
				}
				// Temporarily prevent unlinking of the unpublished segment.
				check(t, os.Rename(obstacle, backup))
				check(t, os.Mkdir(obstacle, 0700))
				check(t, os.WriteFile(filepath.Join(obstacle, "busy"), []byte{1}, 0600))
				return store.reserve(), nil
			}
			return free, nil
		}
		if err := store.StageFrame(frame, views[2], views[3], true); !errors.Is(err, blockfile.ErrSpace) || store.appendRollback == nil {
			t.Fatal("failed cleanup was not retained", err)
		}
		store.available = func(string) (uint64, error) { return free, nil }
		if err := store.StageFrame(frame, views[2], views[3], true); err == nil || store.appendRollback == nil {
			t.Fatal("write bypassed pending cleanup", err)
		}
		if _, err := store.Record(ids[2]); !errors.Is(err, ErrMissing) || len(store.Pending()) != 0 {
			t.Fatal("published during pending cleanup", err)
		}
		check(t, os.RemoveAll(obstacle))
		check(t, os.Rename(backup, obstacle))
		check(t, store.Prune(nil))
		if store.appendRollback != nil || diskBytes(store) != before || store.PruneStats().BlocksRemoved != 0 {
			t.Fatal("maintenance did not reclaim the unpublished tail")
		}
		check(t, store.StageFrame(frame, views[2], views[3], true))
		check(t, store.Activate(views[2].Tip(), views[3]))
		check(t, must(store.Restore()).Audit())
	})
	t.Run("incomplete compaction", func(t *testing.T) {
		cfg := c
		cfg.MinFreeDiskGiB = 1
		free := uint64(2 * config.GiB)
		store := openVolume(t, 2, cfg, func(string) (uint64, error) { return free, nil }, false)
		id := ids[1]
		r := must(store.Record(id))
		data := must(store.Undo(id))
		oldSize := r.Size()
		// Represent a valid undo as two fragments in one mixed segment.
		mid := len(data) / 2
		r.Undo = []blockfile.Ref{must(store.undo.Append(data[:mid])), must(store.undo.Append(data[mid:]))}
		if r.Undo[0].File != r.Undo[1].File {
			t.Fatal("fixture did not use one segment")
		}
		check(t, store.db.Set(append([]byte{'B'}, id[:]...), must(r.encode()), pebble.Sync))
		store.track(id, r)
		store.used += r.Size() - oldSize
		check(t, store.dropRows(ids[0], nil))
		store.files.Rotate()
		store.undo.Rotate()
		store.segmentKnown = false
		before := diskBytes(store)
		attempts := 0
		store.available = func(path string) (uint64, error) {
			if filepath.Base(path) == "undo" {
				attempts++
				if attempts == 2 {
					return store.reserve(), nil
				}
			}
			return free, nil
		}
		// Exercise the per-record relocation unit under its normal lock.
		relocating := must(store.Record(id))
		store.mu.Lock()
		err := store.relocateRecord(id, &relocating, segment{true, r.Undo[0].File}, store.undo)
		store.mu.Unlock()
		store.available = func(string) (uint64, error) { return free, nil }
		if !errors.Is(err, blockfile.ErrSpace) || attempts != 2 || diskBytes(store) != before {
			t.Fatal("partial relocation retained unreferenced bytes", err)
		}
		if !bytes.Equal(must(store.Undo(id)), data) || !bytes.Equal(must(store.Block(id)), frames[1]) {
			t.Fatal("relocation damaged published record")
		}
		check(t, store.Prune(nil))
		if len(store.dirty) != 0 || !bytes.Equal(must(store.Undo(id)), data) {
			t.Fatal("compaction did not resume")
		}
		check(t, must(store.Restore()).Audit())
	})
	t.Run("archive mode", func(t *testing.T) {
		cfg := c
		cfg.MinFreeDiskGiB, cfg.PruneGiB = 1, 0
		free := uint64(2 * config.GiB)
		store := openVolume(t, 3, cfg, func(string) (uint64, error) { return free, nil }, true)
		free = store.reserve() - 1
		check(t, store.CheckPressure())
		if err := store.Prune(nil); !errors.Is(err, blockfile.ErrSpace) || store.PruneStats().Blocked == "" {
			t.Fatal("missing archive diagnostic", err)
		}
		for i := range 3 {
			if !bytes.Equal(must(store.Block(ids[i])), frames[i]) {
				t.Fatal("archive body removed")
			}
		}
		if err := store.Activate(views[3].Tip(), views[2]); !errors.Is(err, blockfile.ErrSpace) || must(store.Restore()).Tip() != views[3].Tip() {
			t.Fatal("activation changed the confirmed tip", err)
		}
		free = 2 * config.GiB
		check(t, store.Prune(nil))
		check(t, must(store.Restore()).Audit())
	})
	t.Run("protected records and hysteresis", func(t *testing.T) {
		cfg := c
		cfg.MinFreeDiskGiB = 1
		free := uint64(2 * config.GiB)
		store := openVolume(t, 1, cfg, func(string) (uint64, error) { return free, nil }, false)
		free = store.reserve() - 1
		if err := store.Prune(nil); !errors.Is(err, blockfile.ErrSpace) || store.PruneStats().BlocksRemoved != 0 {
			t.Fatal("protected body eligible", err)
		}
		free = store.reserve() + spaceMargin - 1
		check(t, store.CheckPressure())
		if !store.volume.low {
			t.Fatal("pressure cleared early")
		}
		free++
		check(t, store.Prune(nil))
		if store.volume.low || store.PruneStats().Blocked != "" || must(store.Restore()).Tip() != views[1].Tip() {
			t.Fatal("stale pressure or changed tip")
		}
	})
	t.Run("mixed segment needs scratch space", func(t *testing.T) {
		cfg := c
		cfg.MinFreeDiskGiB = 1
		free := uint64(2 * config.GiB)
		store := openVolume(t, 3, cfg, func(string) (uint64, error) { return free, nil }, false)
		check(t, store.dropRows(ids[0], nil))
		before := diskBytes(store)
		free = store.reserve() + 1
		if err := store.Prune(nil); !errors.Is(err, blockfile.ErrSpace) {
			t.Fatal("missing compaction diagnostic", err)
		}
		if store.PruneStats().ReferencesMoved != 0 || diskBytes(store) != before {
			t.Fatal("unfunded compaction started")
		}
		free = 2 * config.GiB
		check(t, store.Prune(nil))
		if len(store.dirty) != 0 || store.PruneStats().SegmentsFreed == 0 {
			t.Fatal("compaction not resumed")
		}
		for _, id := range ids[1:3] {
			if len(must(store.Block(id))) == 0 || len(must(store.Undo(id))) == 0 {
				t.Fatal("lost surviving record")
			}
		}
		check(t, must(store.Restore()).Audit())
	})
	t.Run("bounded progress under load", func(t *testing.T) {
		store := openHistory(t, 3)
		limit := uint64(1)
		stop := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			for {
				select {
				case <-stop:
					done <- nil
					return
				default:
				}
				if _, err := store.Block(g.Hash); err != nil {
					done <- err
					return
				}
			}
		}()
		defer func() {
			close(stop)
			check(t, <-done)
		}()
		for turn := range 64 {
			before := store.PruneStats()
			more, err := store.pruneStep(limit, true)
			check(t, err)
			after := store.PruneStats()
			if after.BlocksRemoved-before.BlocksRemoved+after.ReferencesMoved-before.ReferencesMoved+after.SegmentsFreed-before.SegmentsFreed > 1 {
				t.Fatal("multiple publications in one turn")
			}
			if turn < 2 {
				i := turn + 3
				var b block.Block
				check(t, b.UnmarshalBinary(frames[i]))
				check(t, store.Save(&b, views[i], views[i+1]))
				check(t, store.Activate(views[i].Tip(), views[i+1]))
				if after.BlocksRemoved != uint64(turn+1) || after.SegmentsFreed != 0 {
					t.Fatal("no logical progress during extensions", after)
				}
			}
			if !more {
				if after.BlocksRemoved != 4 || after.SegmentsFreed == 0 || after.LastProgress.IsZero() || after.Blocked == "" || len(store.dirty) != 0 {
					t.Fatal("protected tip or unfinished cleanup", after)
				}
				check(t, must(store.Restore()).Audit())
				return
			}
		}
		t.Fatal("pruning did not settle")
	})
	t.Run("fork during pruning", func(t *testing.T) {
		store := openHistory(t, 5)
		if !must(store.pruneStep(1, true)) {
			t.Fatal("missing continuation")
		}
		check(t, store.Activate(views[5].Tip(), views[3]))
		var b block.Block
		check(t, b.UnmarshalBinary(frames[4]))
		check(t, store.Save(&b, views[4], views[5]))
		check(t, store.prune(1, nil))
		for _, view := range views[3:] {
			if len(must(store.Block(view.Tip()))) == 0 {
				t.Fatal("lost protected history")
			}
		}
		if store.PruneStats().Blocked == "" {
			t.Fatal("missing protection diagnostic")
		}
		check(t, store.Resolve(b.Hash))
		check(t, store.prune(1, nil))
		if _, err := store.Block(b.Hash); !errors.Is(err, ErrMissing) {
			t.Fatal("resolved branch retained", err)
		}
		check(t, must(store.Restore()).Audit())
	})
	if s.Earliest() != 0 {
		t.Fatal("initial suffix")
	}
	generation := s.generation
	check(t, s.Activate(v.Tip(), views[2]))
	if _, err := s.ActiveHash(3); !errors.Is(err, ErrMissing) || generation != s.generation || len(s.alternatives) != 3 {
		t.Fatal("short rollback")
	}
	check(t, s.Close())
	s = must(Open(c, net))
	restored := must(s.Restore())
	check(t, restored.Audit())
	if !bytes.Equal(restored.Metadata(), views[2].Metadata()) || len(s.alternatives) != 3 {
		t.Fatal("rollback recovery")
	}
	check(t, s.Activate(restored.Tip(), v))
	if generation != s.generation || len(s.alternatives) != 0 {
		t.Fatal("short extension")
	}
	check(t, must(s.Restore()).Audit())
	limit := s.used - 1
	check(t, s.prune(limit, func() bool { return true }))
	if s.used != limit+1 {
		t.Fatal("ignored foreground")
	}
	// Interrupt immediately after a durable move, then reopen before cleanup.
	original := make(map[Hash]liveRecord)
	for id, r := range s.live {
		original[id] = r
	}
	moved := false
	check(t, s.prune(limit, func() bool {
		for id, r := range s.live {
			old := original[id]
			if old.body != r.body || len(r.undo) > 0 && old.undo[0] != r.undo[0] {
				moved = true
				return true
			}
		}
		return false
	}))
	if !moved || s.PruneStats().ReferencesMoved == 0 || s.cursor == nil {
		t.Fatal("no surviving record moved")
	}
	check(t, s.Close())
	s = must(Open(c, net))
	check(t, must(s.Restore()).Audit())
	for id, r := range s.live {
		raw := must(s.Block(id))
		if len(raw) == 0 || r.height > 0 && !bytes.Equal(raw, frames[r.height-1]) {
			t.Fatal("body lost after move")
		}
		if len(r.undo) > 0 && len(must(s.Undo(id))) == 0 {
			t.Fatal("undo lost after move")
		}
	}
	check(t, s.prune(limit, nil))
	earliest := s.Earliest()
	if earliest == 0 || earliest > v.Height() {
		t.Fatal("pruned suffix", earliest)
	}
	for i, id := range ids {
		_, err := s.Block(id)
		if (err == nil) != (uint64(i+1) >= earliest) {
			t.Fatal(i, err)
		}
	}
	if s.used > limit*9/10 {
		t.Fatal("budget")
	}
	if _, err := s.Block(ids[0]); !errors.Is(err, ErrMissing) {
		t.Fatal("old body", err)
	}
	if _, err := s.Undo(ids[0]); !errors.Is(err, ErrMissing) {
		t.Fatal("old undo", err)
	}
	if must(s.Record(ids[0])).Header.Height != 1 || must(s.ActiveHash(1)) != ids[0] {
		t.Fatal("header or height lost")
	}
	rows, _, err := s.MovementsPage(pay, nil, MaxMovementsPerPage)
	check(t, err)
	if len(rows) != 2*(len(s.live)-1) {
		t.Fatal("index not pruned")
	}
	check(t, s.Close())
	c.PruneGiB = 0
	s = must(Open(c, net))
	if _, err := s.Block(ids[0]); !errors.Is(err, ErrMissing) {
		t.Fatal("pruning disabled restored history")
	}
	if s.Earliest() != earliest || must(s.Restore()).Tip() != v.Tip() {
		t.Fatal("recovery")
	}
	if must(v.Undo(must(s.Undo(v.Tip())))).Tip() != ids[3] {
		t.Fatal("undo")
	}
	for i := int(earliest) - 2; i >= 0; i-- {
		var b block.Block
		check(t, b.UnmarshalBinary(frames[i]))
		check(t, s.Save(&b, views[i], views[i+1]))
		if _, ok := s.alternatives[b.Hash]; ok {
			t.Fatal("active marked as alternative")
		}
	}
	if size := diskBytes(s); size < s.used {
		t.Fatal("segments smaller than the live data", size, s.used)
	}
	if s.Earliest() != 0 || len(s.Pending()) != 0 {
		t.Fatal("rehydrated suffix")
	}
	// Simulate an interrupted generation build and a database from version one.
	check(t, s.db.Set(at('H'+1-s.generation, 1), []byte("partial"), pebble.Sync))
	fingerprint := must(s.get([]byte("network")))
	copy(fingerprint, "GLB5:1")
	check(t, s.db.Set([]byte("network"), fingerprint, pebble.Sync))
	for range 2 {
		check(t, s.Close())
		s = must(Open(c, net))
		if !bytes.Equal(must(s.Restore()).Metadata(), v.Metadata()) || s.Earliest() != 0 {
			t.Fatal("migration changed state")
		}
		if _, err := s.get(at('H'+1-s.generation, 1)); !errors.Is(err, ErrMissing) {
			t.Fatal("inactive generation retained")
		}
	}
	for _, hash := range []Hash{v.Tip(), g.Hash} {
		if len(must(s.Block(hash))) == 0 {
			t.Fatal("protected body")
		}
	}
}

// Exit without closing Pebble or running deferred cleanup. The parent checks
// durable state, never the visibility of writes in this process.
func TestHistoryCrashWorker(t *testing.T) {
	dir := os.Getenv("GALBEN_TEST_CRASH_DIR")
	if dir == "" {
		t.Skip("subprocess only")
	}
	cut := os.Getenv("GALBEN_TEST_CRASH_POINT")
	stop := func(point string) {
		if cut == point {
			os.Exit(73)
		}
	}
	var g block.Block
	check(t, g.UnmarshalBinary(must(os.ReadFile(filepath.Join(dir, "genesis.bin")))))
	net := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 1000, DifficultyGrowthInterval: 105120}}
	net.Consensus.BaseDifficulty = 2
	settings := testSettings(dir)
	settings.TxIndex, settings.AddressIndex, settings.PruneGiB = true, true, 5
	cfg := must(settings.Resolve())
	store := must(Open(cfg, net))
	parent := must(store.Restore())
	frame := must(DecodeFrame(must(os.ReadFile(filepath.Join(dir, "frame.bin")))))
	next := frame.Validate(must(validation.New(cfg.Validation)), parent, block.MinimumBlockInterval).View()
	if next == nil {
		t.Fatal("invalid test frame")
	}
	stop("before-body")
	if cut == "after-body" || cut == "after-undo" {
		store.files.Rotate()
		must(store.files.Append(frame.raw))
		stop("after-body")
		must(store.undo.Append(must(next.UndoData(parent))))
		stop("after-undo")
	}
	barrier := func(name string) func(*pebble.Batch, *pebble.WriteOptions) error {
		return func(batch *pebble.Batch, opts *pebble.WriteOptions) error {
			if !opts.Sync {
				t.Fatal("unsynced commit", name)
			}
			stop("before-" + name)
			check(t, batch.Commit(opts))
			stop("after-" + name)
			return nil
		}
	}
	check(t, store.stageWith(&frame.b, frame.raw, parent, next, true, barrier("record")))
	check(t, store.activate(parent.Tip(), next, barrier("activation")))
	t.Fatal("unknown crash point", cut)
}
