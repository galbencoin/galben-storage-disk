// Progress and cancellation of an opening, and resumed index rebuilds.

package disk

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/identity"
)

// countdown is a context that is cancelled after a number of checks.
type countdown struct {
	context.Context
	left int
}

func (c *countdown) Err() error {
	if c.left == 0 {
		return context.Canceled
	}
	c.left--
	return nil
}

func TestIndexRebuildResumes(t *testing.T) {
	f := setupDamage(t, false, 0)
	chain := f.mine(t, 9, f.key)
	f.cfg.TxIndex, f.cfg.AddressIndex = true, true
	want := rowsOf(t, f.open(t, chain), 'T', 'A')

	f.cfg.DataDir = t.TempDir()
	f.cfg.TxIndex, f.cfg.AddressIndex = false, false
	s := f.open(t, chain)
	// Every check of the second opening is one row, so stop inside the rebuild.
	checks := &countdown{context.Background(), 1 << 30}
	check(t, s.Close())
	s = must(OpenWithProgress(checks, f.cfg, f.net, nil, nil))
	s.Opened()
	check(t, s.Close())
	used := 1<<30 - checks.left

	f.cfg.TxIndex, f.cfg.AddressIndex = true, true
	if _, err := OpenWithProgress(&countdown{context.Background(), used + 5}, f.cfg, f.net, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled rebuild", err)
	}
	db := must(pebble.Open(s.root+"/database", nil))
	partial := &Store{db: db, cfg: f.cfg}
	last, found, err := partial.readCheckpoint(partial.indexFlags())
	if err != nil || !found {
		t.Fatal("no checkpoint", err)
	}
	if _, err := partial.get([]byte("indexes")); !errors.Is(err, ErrMissing) {
		t.Fatal("incomplete rebuild published", err)
	}
	rows := rowsOf(t, partial, 'T', 'A')
	delete(rows, string(indexCheckpoint))
	if len(rows) == 0 || len(rows) >= len(want) {
		t.Fatal("wrong size of the first half", len(rows), len(want))
	}
	// A row of the first half stays missing if the rebuild does not repeat it.
	var removed []byte
	for k := range rows {
		if Hash([]byte(k[len(k)-len(Hash{}):])) == last {
			removed = []byte(k)
			break
		}
	}
	value := must(partial.get(removed))
	check(t, db.Delete(removed, pebble.Sync))
	check(t, db.Close())

	s = must(Open(f.cfg, f.net))
	defer s.Close()
	got := rowsOf(t, s, 'T', 'A')
	if _, ok := got[string(removed)]; ok {
		t.Fatal("the rebuild started again")
	}
	check(t, s.db.Set(removed, value, pebble.Sync))
	if !maps.Equal(rowsOf(t, s, 'T', 'A'), want) {
		t.Fatal("the resumed rebuild differs from a complete one")
	}
}

// Other options, or a complete reset by an earlier version, ignore a checkpoint.
func TestIndexCheckpointOptions(t *testing.T) {
	f := setupDamage(t, false, 0)
	chain := f.mine(t, 4, f.key)
	f.cfg.TxIndex = true
	want := rowsOf(t, f.open(t, chain), 'T', 'A')
	f.cfg.DataDir = t.TempDir()
	s := f.open(t, chain)
	// The checkpoint of both indexes says that every block is done.
	check(t, s.db.Delete([]byte("indexes"), pebble.Sync))
	check(t, s.db.DeleteRange([]byte{'T'}, []byte{'U'}, pebble.Sync))
	full := Hash{}
	for i := range full {
		full[i] = 0xff
	}
	check(t, s.db.Set(indexCheckpoint, append([]byte{7}, full[:]...), pebble.Sync))
	s = f.reopen(t, s)
	if !maps.Equal(rowsOf(t, s, 'T', 'A'), want) {
		t.Fatal("checkpoint of other options accepted")
	}
}

func TestOpeningCancelled(t *testing.T) {
	f := setupDamage(t, true, 0)
	chain := f.mine(t, 6, f.key)
	s := f.open(t, chain)
	rows, meta := rowsOf(t, s, 'T', 'A', 'B', 'H'+s.generation, 'D'+s.generation), must(s.get([]byte("current")))
	check(t, s.Close())
	complete := &countdown{context.Background(), 1 << 30}
	s = must(OpenWithProgress(complete, f.cfg, f.net, nil, nil))
	if s.Interrupted() != nil {
		t.Fatal("complete opening interrupted")
	}
	complete.left = 0
	if s.Interrupted() == nil {
		t.Fatal("the recovery of the caller ignores the cancellation")
	}
	s.Opened()
	if s.Interrupted() != nil || must(s.Restore()).Height() != 6 {
		t.Fatal("cancellation after the opening")
	}
	check(t, s.Close())
	stopped := 0
	for left := range 40 {
		s, err := OpenWithProgress(&countdown{context.Background(), left}, f.cfg, f.net, nil, nil)
		if err == nil {
			check(t, s.Close())
			continue
		}
		stopped++
		if !errors.Is(err, context.Canceled) {
			t.Fatal("wrong error", left, err)
		}
	}
	if stopped < 30 {
		t.Fatal("the opening checks the cancellation too few times", stopped)
	}
	s = must(Open(f.cfg, f.net))
	defer s.Close()
	if string(must(s.get([]byte("current")))) != string(meta) || !maps.Equal(rowsOf(t, s, 'T', 'A', 'B', 'H'+s.generation, 'D'+s.generation), rows) {
		t.Fatal("a cancelled opening changed the data")
	}
}

func TestOpeningStages(t *testing.T) {
	f := setupDamage(t, false, 0)
	chain := f.mine(t, 3, f.key)
	check(t, f.open(t, chain).Close())
	f.cfg.TxIndex = true
	var stages []string
	s := must(OpenWithProgress(t.Context(), f.cfg, f.net, nil, func(stage string, done, total uint64) {
		stages = append(stages, stage)
	}))
	defer s.Close()
	s.Report(StageRecovering, 0, 0)
	s.Opened()
	s.Report("ignored", 0, 0)
	if !slices.Equal(stages, []string{StageOpening, StageRestoring, StageIndexing, StageRecovering}) {
		t.Fatal(stages)
	}
}

func TestReportInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls []uint64
		o := &opening{ctx: t.Context(), progress: func(_ string, done, _ uint64) { calls = append(calls, done) }}
		for i := range uint64(100) {
			o.report("one", i, 100)
			time.Sleep(20 * time.Millisecond)
		}
		if !slices.Equal(calls, []uint64{0, 25, 50, 75}) {
			t.Fatal(calls)
		}
		o.report("two", 1, 1)
		if len(calls) != 5 {
			t.Fatal("change of stage delayed")
		}
	})
}

func TestMovementsPageFrom(t *testing.T) {
	f := setupDamage(t, true, 0)
	chain := f.mine(t, 7, f.key)
	s := f.open(t, chain)
	address := identity.DeriveAddress(f.key.PublicKey())
	all, _, err := s.MovementsPage(address, nil, MaxMovementsPerPage)
	check(t, err)
	for from := range uint64(9) {
		want := slices.DeleteFunc(slices.Clone(all), func(l Location) bool { return l.Height < from })
		var got []Location
		var cursor *MovementCursor
		for {
			page, next, err := s.MovementsPageFrom(address, from, cursor, 2)
			check(t, err)
			got = append(got, page...)
			if cursor = next; cursor == nil {
				break
			}
		}
		if !slices.Equal(got, want) {
			t.Fatal("wrong entries", from, len(got), len(want))
		}
	}
}
