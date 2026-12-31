package disk

import (
	"container/heap"
	"errors"
	"iter"
	"slices"
	"sync"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/storage/blockfile"
)

// ErrBusy reports that another operation holds the store. Try again later.
var ErrBusy = errors.New("foreground access in progress")

// liveRecord is the data that pruning needs about a block with a body.
type liveRecord struct {
	height, size uint64
	parent       Hash
	body         blockfile.Ref
	undo         []blockfile.Ref
}

// track registers a block that has a body.
func (s *Store) track(id Hash, r Record) {
	if r.Body.Length != 0 {
		s.live[id] = liveRecord{r.Header.Height, r.Size(), r.Header.PreviousBlockHash, r.Body, r.Undo}
	}
}

// victim is a block that pruning can remove.
type victim struct {
	id            Hash
	height        uint64
	side, expired bool
}

// victims is a heap that returns the best block to remove first.
type victims []victim

func (v victims) Len() int           { return len(v) }
func (v victims) Swap(i, j int)      { v[i], v[j] = v[j], v[i] }
func (v victims) Less(i, j int) bool { return v[i].before(v[j]) }

// before sorts expired branches first, then other alternative blocks, then
// active blocks from the oldest one.
func (a victim) before(b victim) bool {
	if a.expired != b.expired {
		return a.expired
	}
	if a.side != b.side {
		return a.side
	}
	return a.height < b.height
}
func (v *victims) Push(x any) { *v = append(*v, x.(victim)) }
func (v *victims) Pop() any {
	n := len(*v) - 1
	x := (*v)[n]
	*v = (*v)[:n]
	return x
}

// PruneStats counts the work of pruning since the store was opened. Blocked
// explains why the last pass could not continue.
type PruneStats struct {
	BlocksRemoved, SegmentsFreed, ReferencesMoved uint64
	LastProgress                                  time.Time
	Blocked                                       string
}

// pruneBatch is the number of entries examined before releasing the lock.
const pruneBatch = 256

// The suspended iterator owns only in-memory selection and grouping data.
// Resume and stop always run under the store lock, never across an open batch.
type pruneCursor struct {
	next     func() (struct{}, bool)
	stop     func()
	limit    uint64
	revision uint64
	added    map[Hash]bool
	err      error
	start    time.Time
	before   PruneStats
}

// pruneBudget suspends a pass after a limited number of steps.
type pruneBudget struct {
	yield func(struct{}) bool
	steps int
}

// visit counts one step and suspends the pass when the batch is complete. It
// returns false if the pass must end.
func (b *pruneBudget) visit() bool {
	b.steps++
	if b.steps <= pruneBatch {
		return true
	}
	if !b.pause() {
		return false
	}
	b.steps = 1
	return true
}

// pause suspends the pass immediately, usually after a durable change.
func (b *pruneBudget) pause() bool {
	b.steps = 0
	return b.yield(struct{}{})
}

// PruneRevision returns a counter that changes when pruning could progress.
func (s *Store) PruneRevision() uint64 { return s.revision.Load() }

// PruneStep scans a bounded batch or publishes one durable change. A reserved
// turn queues behind existing readers instead of repeatedly losing TryLock.
func (s *Store) PruneStep(reserved bool) (bool, error) {
	return s.pruneStep(s.cfg.PruneGiB*config.GiB, reserved)
}

// pruneStep starts or resumes a pass for the given limit in bytes.
func (s *Store) pruneStep(limit uint64, reserved bool) (bool, error) {
	if reserved {
		s.mu.Lock()
	} else if !s.mu.TryLock() {
		return true, ErrBusy
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return false, ErrClosed
	}
	// Finish an interrupted cleanup before anything else.
	if err := s.retryAppendRollback(); err != nil {
		return false, err
	}
	if !s.initialized {
		return false, nil
	}
	if err := s.measureSpace(); err != nil {
		return false, err
	}
	// The switch of generations is already durable. Remove the former one here,
	// never in the batch that publishes the current marker.
	if s.stale {
		if err := s.discard(1 - s.generation); err != nil {
			return false, err
		}
		s.stale = false
		return true, nil
	}
	// A different limit invalidates the selection made so far.
	if s.cursor != nil && s.cursor.limit != limit {
		s.cursor.stop()
		s.cursor = nil
	}
	// Do not repeat a blocked pass until something changes.
	if s.cursor == nil {
		unchanged := s.blockedRevision == s.PruneRevision() && s.blockedLimit == limit
		if unchanged && s.volume.blockedErr != nil && s.volume.free == s.volume.blockedFree {
			return false, s.volume.blockedErr
		}
		s.volume.blockedErr = nil
		if unchanged && !s.volume.low && s.stats.Blocked != "" && len(s.dirty) == s.held {
			return false, nil
		}
		c := &pruneCursor{limit: limit, revision: s.PruneRevision(), start: time.Now(), before: s.stats}
		// Run the pass as a coroutine. Each call to next continues it until
		// its next pause.
		c.next, c.stop = iter.Pull(func(yield func(struct{}) bool) {
			c.err = s.prunePass(limit, &pruneBudget{yield: yield})
		})
		s.cursor = c
		s.stats.Blocked = ""
	}
	c := s.cursor
	if _, more := c.next(); more {
		return true, s.measureSpace()
	}
	s.cursor = nil
	defer s.reportPass(c)
	if errors.Is(c.err, ErrUncertain) {
		return false, c.err
	}
	if errors.Is(c.err, blockfile.ErrSpace) {
		// A change during a suspended scan can expose another reclaimable file.
		if c.revision != s.PruneRevision() {
			return true, nil
		}
		s.stats.Blocked = c.err.Error()
		s.blockedLimit, s.blockedRevision = limit, s.PruneRevision()
		s.volume.blockedFree, s.volume.blockedErr = s.volume.free, c.err
		return false, c.err
	}
	more := c.revision != s.PruneRevision() || len(s.dirty) != s.held || s.volume.low
	if more || c.err != nil {
		s.stats.Blocked = ""
	} else if s.stats.Blocked != "" {
		s.blockedLimit, s.blockedRevision = limit, c.revision
	}
	return more, c.err
}

// ProtectHistory retains the path from a validated candidate's parent to
// the active chain. Resolve the fork on each pass since the tip may change.
func (s *Store) ProtectHistory(parent Hash) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, ErrClosed
	}
	s.retainHistory(parent)
	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.releaseHistory(parent)
	}), nil
}

// retainHistory adds one reference to the history of a parent.
func (s *Store) retainHistory(parent Hash) {
	if s.historyRefs == nil {
		s.historyRefs = make(map[Hash]int)
	}
	s.historyRefs[parent]++
	if s.historyRefs[parent] == 1 {
		if s.cursor != nil && s.cursor.added != nil {
			s.cursor.added[parent] = true
		}
		s.revision.Add(1)
	}
}

// releaseHistory removes one reference.
func (s *Store) releaseHistory(parent Hash) {
	if s.historyRefs[parent] > 1 {
		s.historyRefs[parent]--
	} else if s.historyRefs[parent] == 1 {
		delete(s.historyRefs, parent)
		if s.cursor != nil && s.intents[parent] == 0 {
			delete(s.cursor.added, parent)
		}
		s.revision.Add(1)
	}
}

// Keep pins until the end of the pass. Releasing a pin late is safe and a
// revision change schedules another pass. New intents and parent pins must be
// incorporated before the next deletion, including arrivals during a walk.
type prunePins struct {
	pinned      map[Hash]bool
	retainAfter uint64
}

// include protects the path from a block to the active chain, and the active
// blocks above the fork point, whose undo data a reorganization would need.
func (p *prunePins) include(s *Store, id Hash, b *pruneBudget) error {
	for !p.pinned[id] {
		if !b.visit() {
			return ErrClosed
		}
		r, e := s.record(id)
		if e != nil {
			return e
		}
		active, e := s.active(r.Header.Height)
		if e != nil && !errors.Is(e, ErrMissing) {
			return e
		}
		if active == id {
			p.retainAfter = min(p.retainAfter, r.Header.Height)
			break
		}
		if r.Header.Height == 0 {
			return blockfile.ErrCorrupt
		}
		p.pinned[id] = true
		id = r.Header.PreviousBlockHash
	}
	return nil
}

// refresh adds the protections created since the last call.
func (p *prunePins) refresh(s *Store, b *pruneBudget) error {
	c := s.cursor
	if c.added == nil {
		c.added = make(map[Hash]bool)
		for id := range s.historyRefs {
			if !b.visit() {
				return ErrClosed
			}
			if err := p.include(s, id, b); err != nil {
				return err
			}
		}
		for id := range s.intents {
			if !b.visit() {
				return ErrClosed
			}
			if err := p.include(s, id, b); err != nil {
				return err
			}
		}
	}
	for len(c.added) != 0 {
		for id := range c.added {
			delete(c.added, id)
			if !b.visit() {
				return ErrClosed
			}
			if s.intents[id] != 0 || s.historyRefs[id] != 0 {
				if err := p.include(s, id, b); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// prunePass selects the blocks to remove, removes them one at a time and then
// compacts their segments.
func (s *Store) prunePass(limit uint64, b *pruneBudget) error {
	if s.volume.low {
		return s.reclaim(limit, b)
	}
	generation, fork := s.generation, s.forkRevision
	tip := s.live[s.tip].height
	// Alternative blocks expire even without a budget. Active blocks are only
	// considered when the budget is exceeded.
	var candidates victims
	pressure := limit != 0 && (s.used > limit || s.shrinking)
	s.shrinking = pressure
	target := limit / 100 * config.PruneTargetPercent
	records := s.alternatives
	pruning, excess := s.progress("[storage-disk] Pruning blocks", "bytes"), uint64(0)
	if pressure {
		records = s.live
		excess = s.used - min(s.used, target)
	}
	expiredByID := make(map[Hash]bool)
	for id, r := range records {
		if !b.visit() {
			return ErrClosed
		}
		if r.height == 0 || id == s.tip {
			continue
		}
		_, side := s.alternatives[id]
		expired := false
		// Walk down the branch to its fork point to find out if it has
		// expired. The result is stored for every block on the way.
		if side {
			h, parent := r.height-1, r.parent
			var path []Hash
			for {
				if !b.visit() {
					return ErrClosed
				}
				if known, ok := expiredByID[parent]; ok {
					expired = known
					break
				}
				path = append(path, parent)
				if h < tip && tip-h > config.MaxAlternativeBranchDepth {
					expired = true
					break
				}
				hash, e := s.active(h)
				if e != nil && !errors.Is(e, ErrMissing) {
					return e
				}
				if hash == parent {
					break
				}
				if h == 0 {
					return blockfile.ErrCorrupt
				}
				prev, e := s.record(parent)
				if e != nil {
					return e
				}
				parent = prev.Header.PreviousBlockHash
				h--
			}
			for _, hash := range path {
				if !b.visit() {
					return ErrClosed
				}
				expiredByID[hash] = expired
			}
		}
		if expired || pressure {
			heap.Push(&candidates, victim{id, r.height, side, expired})
		}
	}
	// Remove the selected blocks, checking the protections before each one.
	protected := false
	rows := make(map[Hash][][]byte)
	pins := prunePins{pinned: make(map[Hash]bool), retainAfter: ^uint64(0)}
	for len(candidates) > 0 {
		if !b.visit() {
			return ErrClosed
		}
		v := heap.Pop(&candidates).(victim)
		if !v.expired && s.used <= target {
			break
		}
		if err := pins.refresh(s, b); err != nil {
			return err
		}
		// Extensions preserve expiry and order. A fork can change both, even
		// when it reuses the same height-index generation.
		if s.volume.low {
			return nil
		}
		if generation != s.generation || fork != s.forkRevision {
			return s.compact(b)
		}
		r, live := s.live[v.id]
		_, side := s.alternatives[v.id]
		if !live || v.id == s.tip || r.height == 0 || side != v.side {
			continue
		}
		if pins.pinned[v.id] || !side && r.height > pins.retainAfter {
			protected = true
			continue
		}
		if err := s.dropRows(v.id, rows[v.id]); errors.Is(err, ErrDamaged) {
			// The search yields, so check the block again before removing it.
			if rows[v.id], err = s.indexRows(v.id, b); err != nil {
				return err
			}
			heap.Push(&candidates, v)
			continue
		} else if err != nil {
			return err
		}
		delete(rows, v.id)
		s.stats.BlocksRemoved++
		s.stats.LastProgress = time.Now()
		if excess != 0 {
			pruning.step(excess-min(excess, s.used-min(s.used, target)), excess)
		}
		if !b.pause() {
			return ErrClosed
		}
	}
	s.shrinking = pressure && s.used > target
	if s.cursor.revision == s.PruneRevision() {
		if protected && (s.shrinking || !pressure) {
			s.stats.Blocked = "pending activation protects branch history or active undo data"
		} else if s.shrinking {
			s.stats.Blocked = "only the protected active tip and genesis remain"
		}
	}
	return s.compact(b)
}

// dropRows removes the body and undo data of a block. It needs the body to
// derive its index rows, unless the caller already found them with indexRows.
// ErrDamaged requests that search.
func (s *Store) dropRows(id Hash, rows [][]byte) error {
	r, err := s.record(id)
	if err != nil {
		return err
	}
	b := s.db.NewBatch()
	defer b.Close()
	if rows != nil {
		for _, k := range rows {
			if err = b.Delete(k, nil); err != nil {
				return err
			}
		}
		if err = s.changeCoverage(b, id, r.Header.Height); err != nil {
			return err
		}
	} else if s.cfg.TxIndex || s.cfg.AddressIndex {
		raw, e := s.readBody(id, r.Body)
		if e != nil {
			return e
		}
		var body block.Block
		if e = body.UnmarshalWithRules(raw, block.RulesFor(s.net)); e != nil {
			return e
		}
		if e = s.index(b, &body, true); e != nil {
			return e
		}
	}
	// Update the index marker, the record and the rows in the same batch.
	if err = s.finishIndexes(b, id); err != nil {
		return err
	}
	old := s.live[id]
	r.Body = blockfile.Ref{}
	r.Undo = nil
	encoded, err := r.encode()
	if err != nil {
		return err
	}
	if err = b.Set(key('B', id), encoded, nil); err != nil {
		return err
	}
	if err = s.commitDurable("prune record", b, 0, nil); err != nil {
		return err
	}
	if _, side := s.alternatives[id]; !side {
		s.earliest = max(s.earliest, old.height+1)
	}
	delete(s.live, id)
	delete(s.alternatives, id)
	delete(s.unindexed, id)
	s.damaged.remove(id)
	s.used -= old.size
	s.dirty[segment{false, old.body.File}] = true
	for _, ref := range old.undo {
		s.dirty[segment{true, ref.File}] = true
	}
	s.log().Debug("[storage-disk] Block pruned", "height", old.height, "block_id", hashValue(id), "bytes", old.size, "used_bytes", s.used)
	return nil
}

// segment identifies a file of either family.
type segment struct {
	undo bool
	file uint64
}

// releaseSegment deletes a segment without live records.
func (s *Store) releaseSegment(seg segment, b *pruneBudget) error {
	f := s.files
	if seg.undo {
		f = s.undo
	}
	removed, err := f.RemoveExisting(seg.file)
	if removed {
		s.stats.SegmentsFreed++
		s.stats.LastProgress = time.Now()
	}
	if err != nil {
		return err
	}
	delete(s.dirty, seg)
	if !b.pause() {
		return ErrClosed
	}
	return nil
}

// A physical pass works on one reclaimable segment at a time. Charge the
// records that must survive before removing any historical references. A
// damaged survivor cannot move, so its segment cannot be freed.
type spacePlan struct {
	total, protected uint64
	first            victim
	held             bool
}

// reclaim frees disk space when the volume is below its reserve. It works on
// one segment, chosen to preserve as few protected records as possible.
func (s *Store) reclaim(limit uint64, b *pruneBudget) error {
	start := s.volume.free
	// Try the pending compaction first. It might free enough space.
	if len(s.dirty) != 0 {
		freed := s.stats.SegmentsFreed
		err := s.compact(b)
		if err != nil && (errors.Is(err, ErrUncertain) || !errors.Is(err, blockfile.ErrSpace)) {
			return err
		}
		if !s.volume.low {
			return err
		}
		if s.volume.free > start {
			return nil
		}
		if s.stats.SegmentsFreed != freed {
			return s.spaceError("no measured space gain after cleanup", s.volume.needed)
		}
	}
	if limit == 0 {
		return s.spaceError("archive mode preserves active history", s.volume.needed)
	}
	generation, fork := s.generation, s.forkRevision
	pins := prunePins{pinned: make(map[Hash]bool), retainAfter: ^uint64(0)}
	if err := pins.refresh(s, b); err != nil {
		return err
	}
	// Calculate what each segment contains and what must be preserved.
	plans := make(map[segment]*spacePlan)
	for id, r := range s.live {
		if !b.visit() {
			return ErrClosed
		}
		_, side := s.alternatives[id]
		keep := id == s.tip || r.height == 0 || pins.pinned[id] || !side && r.height > pins.retainAfter
		held := keep && s.damaged.has(id)
		add := func(seg segment, size uint64) {
			p := plans[seg]
			if p == nil {
				p = &spacePlan{}
				plans[seg] = p
			}
			p.total += size
			if keep {
				p.protected += size
				p.held = p.held || held && !seg.undo
			} else if p.first.height == 0 || r.height < p.first.height {
				p.first = victim{id: id, height: r.height, side: side}
			}
		}
		add(segment{false, r.body.File}, r.body.Length+blockfile.HeaderSize)
		for _, u := range r.undo {
			add(segment{true, u.File}, u.Length+blockfile.HeaderSize)
		}
	}
	// Choose the segment with the fewest protected bytes.
	var chosen segment
	var best *spacePlan
	for seg, p := range plans {
		if !b.visit() {
			return ErrClosed
		}
		if p.first.height == 0 || p.held {
			continue
		}
		if best == nil || p.protected < best.protected || p.protected == best.protected && p.first.before(best.first) {
			chosen, best = seg, p
		}
	}
	if !s.volume.low || generation != s.generation || fork != s.forkRevision {
		return nil
	}
	if best == nil {
		return s.spaceError("all remaining history is protected", s.volume.needed)
	}
	if best.protected != 0 && !s.fits(best.protected) {
		return s.spaceError("insufficient temporary space for protected records", best.protected)
	}
	// Seal the source before the final inventory. A concurrent extension
	// cannot add a reference to this file after the scan has passed it.
	s.files.Rotate()
	s.undo.Rotate()
	s.segmentKnown = false
	var queue victims
	var remaining uint64
	for id, r := range s.live {
		if !b.visit() {
			return ErrClosed
		}
		size := segmentBytes(r, chosen)
		if size == 0 {
			continue
		}
		remaining += size
		_, side := s.alternatives[id]
		if id != s.tip && r.height != 0 && !pins.pinned[id] && (side || r.height <= pins.retainAfter) {
			heap.Push(&queue, victim{id: id, height: r.height, side: side})
		}
	}
	// The segment changed during the scan, so start again in another pass.
	if remaining != best.total {
		return nil
	}
	reclaiming := s.progress("[storage-disk] Reclaiming a segment", "bytes")
	rows := make(map[Hash][][]byte)
	for len(queue) != 0 {
		if !b.visit() {
			return ErrClosed
		}
		if err := pins.refresh(s, b); err != nil {
			return err
		}
		if !s.volume.low || generation != s.generation || fork != s.forkRevision {
			return nil
		}
		v := heap.Pop(&queue).(victim)
		if v.id == s.tip || pins.pinned[v.id] || !v.side && v.height > pins.retainAfter {
			return nil
		}
		if best.protected != 0 && !s.fits(best.protected) {
			return s.spaceError("temporary space changed during pruning", best.protected)
		}
		size := segmentBytes(s.live[v.id], chosen)
		if size == 0 {
			// A repair moved the record while this pass was suspended.
			return nil
		}
		if err := s.dropRows(v.id, rows[v.id]); errors.Is(err, ErrDamaged) {
			if rows[v.id], err = s.indexRows(v.id, b); err != nil {
				return err
			}
			heap.Push(&queue, v)
			continue
		} else if err != nil {
			return err
		}
		delete(rows, v.id)
		remaining -= size
		reclaiming.step(best.total-remaining, best.total)
		s.stats.BlocksRemoved++
		s.stats.LastProgress = time.Now()
		if !b.pause() {
			return ErrClosed
		}
		if !s.volume.low || remaining == 0 {
			break
		}
		// Stop as soon as the freed space covers the deficit.
		deficit := s.reserve() + s.volume.needed + spaceMargin - s.volume.free
		if s.fits(remaining) && best.total-remaining >= deficit {
			break
		}
	}
	err := s.compact(b)
	if s.volume.low && s.volume.free > start && !errors.Is(err, ErrUncertain) && errors.Is(err, blockfile.ErrSpace) {
		return nil
	}
	if err == nil && s.volume.low && s.volume.free <= start {
		return s.spaceError("no measured space gain after reclamation", s.volume.needed)
	}
	return err
}

// segmentBytes returns the bytes of a record that are stored in a segment.
func segmentBytes(r liveRecord, seg segment) uint64 {
	var size uint64
	if seg.undo {
		for _, u := range r.undo {
			if u.File == seg.file {
				size += u.Length + blockfile.HeaderSize
			}
		}
	} else if r.body.File == seg.file {
		size = r.body.Length + blockfile.HeaderSize
	}
	return size
}

// relocation is a segment that still has live records to move.
type relocation struct {
	seg  segment
	size uint64
}

// relocations is a heap that returns the smallest job first.
type relocations []relocation

func (r relocations) Len() int           { return len(r) }
func (r relocations) Less(i, j int) bool { return r[i].size < r[j].size }
func (r relocations) Swap(i, j int)      { r[i], r[j] = r[j], r[i] }
func (r *relocations) Push(x any)        { *r = append(*r, x.(relocation)) }
func (r *relocations) Pop() any {
	n := len(*r) - 1
	x := (*r)[n]
	*r = (*r)[:n]
	return x
}

// Move surviving records before unlinking a mixed segment. Each reference
// switch is durable, so a crash leaves only unreferenced bytes to reclaim. A
// damaged body holds its own segment until a repair, never the other ones.
func (s *Store) compact(b *pruneBudget) error {
	s.cursor.added = nil
	s.held = 0
	if len(s.dirty) == 0 {
		return nil
	}
	// Seal the dirty files before yielding. Foreground appends and restored
	// bodies can only reference newer files throughout this scan.
	s.files.Rotate()
	s.undo.Rotate()
	s.segmentKnown = false
	// Group the live records of each dirty segment.
	groups := make(map[segment][]Hash)
	sizes := make(map[segment]uint64)
	for id, r := range s.live {
		if !b.visit() {
			return ErrClosed
		}
		add := func(seg segment) {
			if s.dirty[seg] {
				ids := groups[seg]
				if len(ids) == 0 || ids[len(ids)-1] != id {
					groups[seg] = append(ids, id)
					sizes[seg] += segmentBytes(r, seg)
				}
			}
		}
		add(segment{false, r.body.File})
		for _, u := range r.undo {
			add(segment{true, u.File})
		}
	}
	// Reclaim empty files first, before allocating space for mixed files.
	var mixed relocations
	for seg := range s.dirty {
		if !b.visit() {
			return ErrClosed
		}
		if len(groups[seg]) != 0 {
			heap.Push(&mixed, relocation{seg, sizes[seg]})
			continue
		}
		if err := s.releaseSegment(seg, b); err != nil {
			return err
		}
	}
	// Move the records of the mixed segments, starting with the smallest job.
	compacting, jobs := s.progress("[storage-disk] Compacting segments", "segments"), uint64(len(mixed))
	for len(mixed) != 0 {
		compacting.step(jobs-uint64(len(mixed)), jobs)
		if !b.visit() {
			return ErrClosed
		}
		job := heap.Pop(&mixed).(relocation)
		seg := job.seg
		f := s.files
		if seg.undo {
			f = s.undo
		}
		held := !seg.undo && slices.ContainsFunc(groups[seg], s.damaged.has)
		for _, id := range groups[seg] {
			if held {
				break
			}
			if !b.visit() {
				return ErrClosed
			}
			size := segmentBytes(s.live[id], seg)
			if size == 0 {
				// A repair moved the record while this pass was suspended.
				continue
			}
			if (s.reserve() != 0 || s.cfg.PruneGiB != 0) && !s.fits(job.size) {
				return s.spaceError("insufficient temporary space for segment compaction", job.size)
			}
			r, err := s.record(id)
			if err != nil {
				return err
			}
			err = s.relocateRecord(id, &r, seg, f)
			if errors.Is(err, ErrDamaged) && s.appendRollback == nil {
				if !seg.undo {
					held = true
					break
				}
				if err = s.discardUndo(id); err != nil {
					return err
				}
				job.size -= size
				if !b.pause() {
					return ErrClosed
				}
				continue
			}
			if err != nil {
				return err
			}
			job.size -= size
			s.track(id, r)
			if _, ok := s.alternatives[id]; ok {
				s.alternatives[id] = s.live[id]
			}
			s.stats.ReferencesMoved++
			s.stats.LastProgress = time.Now()
			if !b.pause() {
				return ErrClosed
			}
		}
		if held {
			s.held++
			continue
		}
		if err := s.releaseSegment(seg, b); err != nil {
			return err
		}
	}
	if s.held != 0 {
		s.stats.Blocked = "damaged block bodies hold their segments until repaired"
	}
	return nil
}

// Relocation may append several undo fragments before switching references.
// Only failures known to precede the reference write can be rolled back.
func (s *Store) relocateRecord(id Hash, r *Record, seg segment, f *blockfile.Files) (result error) {
	c := s.checkpointAppends()
	commitAttempted := false
	defer func() {
		if result != nil && !commitAttempted {
			result = errors.Join(result, s.abortAppends(c))
		}
	}()
	// move copies one record to the current segment and updates its
	// reference.
	move := func(ref *blockfile.Ref) error {
		data, err := f.Read(*ref)
		if err != nil {
			if seg.undo {
				return damageError("undo data", id, err)
			}
			return s.damagedBody(id, err)
		}
		*ref, err = f.Append(data)
		return s.writeError(err, uint64(len(data))+blockfile.HeaderSize)
	}
	if seg.undo {
		for i, u := range r.Undo {
			if u.File == seg.file {
				if err := move(&r.Undo[i]); err != nil {
					return err
				}
			}
		}
	} else if r.Body.File != seg.file {
		return blockfile.ErrCorrupt
	} else if err := move(&r.Body); err != nil {
		return err
	}
	encoded, err := r.encode()
	if err != nil {
		return err
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if err = batch.Set(key('B', id), encoded, nil); err != nil {
		return s.writeError(err, uint64(batch.Len()))
	}
	commitAttempted = true
	return s.commitDurable("relocate record", batch, 0, nil)
}

// Earliest returns the beginning of the continuous, locally available suffix.
func (s *Store) Earliest() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.earliest
}

// updateEarliest walks back from the tip to the first missing body.
func (s *Store) updateEarliest() {
	s.earliest = 0
	id := s.tip
	for {
		r, ok := s.live[id]
		if !ok || r.height == 0 {
			return
		}
		if _, ok = s.live[r.parent]; !ok {
			s.earliest = r.height
			return
		}
		id = r.parent
	}
}
