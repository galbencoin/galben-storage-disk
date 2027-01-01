// Package disk publishes file references only after the referenced records have
// been synced. The active state and height map share a Pebble generation.
package disk

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/chain"
	"galben.org/node/internal/config"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/validation"
)

// Errors that callers classify with errors.Is.
var (
	ErrMissing = errors.New("historical data not available locally")
	ErrIndex   = errors.New("optional index is disabled")
	ErrClosed  = errors.New("database closed")
	ErrNetwork = errors.New("storage version or network mismatch")
)

// ErrUncertain reports a commit whose result is unknown. The store stops
// accepting operations until it is opened again.
var ErrUncertain = errors.New("storage durability uncertain, close and reopen storage")

// Hash is a block hash.
type Hash = state.Hash

// Record is the database entry of one block. An empty Body or Undo means that
// the data was pruned or never stored. The header is kept permanently.
type Record struct {
	Header block.Header
	Work   [80]byte
	Fees   state.Amount
	Body   blockfile.Ref
	Undo   []blockfile.Ref
}

// AccumulatedWork returns the total work of the branch up to this block.
func (r Record) AccumulatedWork() *big.Int { return new(big.Int).SetBytes(r.Work[:]) }

// Size returns the bytes that the block uses in the segments.
func (r Record) Size() uint64 {
	var total uint64
	if r.Body.Length != 0 {
		total = r.Body.Length + blockfile.HeaderSize
	}
	for _, u := range r.Undo {
		total += u.Length + blockfile.HeaderSize
	}
	return total
}

// encode serializes the record. The undo references go last because their
// number varies.
func (r Record) encode() ([]byte, error) {
	data := new(bytes.Buffer)
	for _, x := range []any{r.Header, r.Work, r.Fees, r.Body, r.Undo} {
		if err := binary.Write(data, binary.BigEndian, x); err != nil {
			return nil, err
		}
	}
	return data.Bytes(), nil
}

// decode reverses encode.
func decode(raw []byte) (Record, error) {
	var r Record
	reader := bytes.NewReader(raw)
	for _, x := range []any{&r.Header, &r.Work, &r.Fees, &r.Body} {
		if err := binary.Read(reader, binary.BigEndian, x); err != nil {
			return r, err
		}
	}
	// Each reference takes 24 bytes, so the rest must contain whole
	// references.
	if reader.Len()%24 != 0 {
		return r, blockfile.ErrCorrupt
	}
	r.Undo = make([]blockfile.Ref, reader.Len()/24)
	return r, binary.Read(reader, binary.BigEndian, r.Undo)
}

// PersistenceStats is cumulative per open store. Commit times include WAL
// waits. Publication measures only in-memory work after a successful commit.
type PersistenceStats struct {
	Body, Undo                      blockfile.AppendStats
	Records, Activations, Builds    uint64
	Record, Activation, Build       time.Duration
	RecordPublish, ActivePublish    time.Duration
	PublishedRecords, PublishedTips uint64
}

// PersistenceStats returns the counters accumulated since the store was
// opened.
func (s *Store) PersistenceStats() PersistenceStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.persistence
}

// Store is the persistent storage of one network. The mutex protects every
// field except the atomic ones.
//
// The live map contains each block that still has a body, and alternatives
// contains those outside the active chain. The bytes in used count toward the
// pruning budget. A segment in dirty has space to recover. The intents are
// stored blocks that wait for activation, and locals are blocks mined by this
// node. The generation selects the prefix of the active state and height map.
// The cursor holds a suspended pruning pass, and revision changes whenever a
// new pass could make progress. After an uncertain commit, db moves to
// quarantined. The opening is nil once the store is in use.
type Store struct {
	opening                   *opening
	logger                    *slog.Logger
	persistence               PersistenceStats
	available                 func(string) (uint64, error)
	commit                    func(*pebble.Batch, *pebble.WriteOptions) error
	volume                    volumeState
	cursor                    *pruneCursor
	stats                     PruneStats
	revision                  atomic.Uint64
	forkRevision              uint64
	blockedLimit              uint64
	blockedRevision           uint64
	segmentKnown, segmentSide bool
	mu                        sync.RWMutex
	db                        *pebble.DB
	quarantined               *pebble.DB
	activationErr             atomic.Pointer[error]
	recovered                 *state.View
	root                      string
	cfg                       config.Config
	net                       protocol.NetworkConfig
	files, undo               *blockfile.Files
	appendRollback            *appendCheckpoint
	generation                byte
	tip                       Hash
	initialized               bool
	used                      uint64
	live                      map[Hash]liveRecord
	alternatives              map[Hash]liveRecord
	dirty                     map[segment]bool
	shrinking                 bool
	earliest, sequence        uint64
	intents                   map[Hash]uint64
	historyRefs               map[Hash]int
	locals                    map[Hash]LocalCandidate
	localBytes, localRevision uint64
	damaged                   damagedBodies
	unindexed                 map[Hash]bool
	held                      int
	stale                     bool
	blockedReason             string
}

// key and at build database keys from a one-byte prefix and a block hash or a
// height.
func key(prefix byte, h Hash) []byte  { return append([]byte{prefix}, h[:]...) }
func at(prefix byte, h uint64) []byte { return binary.BigEndian.AppendUint64([]byte{prefix}, h) }

// get returns a copy of a value, or ErrMissing if the key does not exist.
func (s *Store) get(k []byte) ([]byte, error) {
	if s.db == nil {
		return nil, ErrClosed
	}
	data, closer, err := s.db.Get(k)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, ErrMissing
	}
	if err != nil {
		return nil, err
	}
	return bytes.Clone(data), closer.Close()
}

// scan visits the keys with the given prefix in ascending order. The slices
// are only valid during the call to fn.
func (s *Store) scan(prefix []byte, fn func(k, v []byte) error) error {
	return s.scanFrom(prefix, prefix, fn)
}

// scanFrom is scan without the keys below start. It ends early if the opening
// is cancelled.
func (s *Store) scanFrom(start, prefix []byte, fn func(k, v []byte) error) (result error) {
	if s.db == nil {
		return ErrClosed
	}
	// Calculate the exclusive upper bound of the prefix.
	end := bytes.Clone(prefix)
	for len(end) > 0 && end[len(end)-1] == 255 {
		end = end[:len(end)-1]
	}
	end[len(end)-1]++
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, it.Close()) }()
	for valid := it.First(); valid; valid = it.Next() {
		if err = s.Interrupted(); err != nil {
			return err
		}
		if err = fn(it.Key(), it.Value()); err != nil {
			return err
		}
	}
	return it.Error()
}

// record reads the entry of a block. The caller holds the lock.
func (s *Store) record(h Hash) (Record, error) {
	data, err := s.get(key('B', h))
	if err != nil {
		return Record{}, err
	}
	return decode(data)
}

// Record returns the database entry of a block.
func (s *Store) Record(h Hash) (Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.record(h)
}

// active returns the hash of the active block at height. The caller holds the
// lock.
func (s *Store) active(height uint64) (Hash, error) {
	data, err := s.get(at('H'+s.generation, height))
	if err != nil {
		return Hash{}, err
	}
	if len(data) != 64 {
		return Hash{}, blockfile.ErrCorrupt
	}
	return Hash(data), nil
}

// ActiveHash returns the hash of the active block at height.
func (s *Store) ActiveHash(height uint64) (Hash, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.active(height)
}

// RetainedPath checks the live body references under one pruning snapshot.
// The common ancestor itself can be a pruned active header.
func (s *Store) RetainedPath(id Hash, height uint64, ancestor Hash, fork uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil || height < fork {
		return false
	}
	for height > fork {
		r, ok := s.live[id]
		if !ok || r.body.Length == 0 || r.height != height {
			return false
		}
		id = r.parent
		height--
	}
	return id == ancestor
}

// Block returns the complete frame of a stored block. It fails with
// ErrMissing if the body was pruned.
func (s *Store) Block(hash Hash) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, err := s.record(hash)
	if err != nil {
		return nil, err
	}
	if r.Body.Length == 0 {
		return nil, ErrMissing
	}
	return s.readBody(hash, r.Body)
}

// Undo returns the undo data of a stored block.
func (s *Store) Undo(hash Hash) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, err := s.record(hash)
	if err != nil {
		return nil, err
	}
	data, err := s.readUndo(r.Undo)
	return data, damageError("undo data", hash, err)
}

// readUndo joins the fragments of the undo data.
func (s *Store) readUndo(refs []blockfile.Ref) ([]byte, error) {
	if len(refs) == 0 {
		return nil, ErrMissing
	}
	var data []byte
	for _, ref := range refs {
		part, e := s.undo.Read(ref)
		if e != nil {
			return nil, e
		}
		data = append(data, part...)
	}
	return data, nil
}

// OpenWithLogger opens or creates the store of a network and recovers its last
// complete state. The optional logger receives the diagnostics of the store.
func OpenWithLogger(c config.Config, net protocol.NetworkConfig, logger *slog.Logger) (*Store, error) {
	s, err := OpenWithProgress(context.Background(), c, net, logger, nil)
	if err != nil {
		return nil, err
	}
	s.Opened()
	return s, nil
}

// OpenWithProgress is OpenWithLogger with cancellation and an optional report
// of the advance. A cancelled opening leaves data that the next one can use.
//
// Both also apply to the recovery that the caller makes with the open store.
// The caller must then call Opened, before sharing the store.
func OpenWithProgress(ctx context.Context, c config.Config, net protocol.NetworkConfig, logger *slog.Logger, progress Progress) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if err := net.Validate(); err != nil {
		return nil, err
	}
	if err := block.ValidateRules(block.RulesFor(net)); err != nil {
		return nil, err
	}
	root := c.Directory(net.Mode)
	if err := os.MkdirAll(filepath.Join(root, "database"), 0700); err != nil {
		return nil, err
	}
	cache := pebble.NewCache(int64(c.DBCacheMiB * config.MiB))
	defer cache.Unref()
	options := &pebble.Options{Cache: cache}
	if logger != nil {
		logger = logger.With("component", "storage")
		options.Logger = pebbleLogger{logger}
		logger.Info("[storage-disk] Opening storage", "prune_gib", c.PruneGiB, "prune_mib", c.PruneMiB, "min_free_disk_gib", c.MinFreeDiskGiB, "db_cache_mib", c.DBCacheMiB, "tx_index", c.TxIndex, "address_index", c.AddressIndex)
	}
	start := time.Now()
	current := &opening{ctx: ctx, progress: progress}
	current.report(StageOpening, 0, 0)
	db, err := pebble.Open(filepath.Join(root, "database"), options)
	if err != nil {
		return nil, err
	}
	s := &Store{opening: current, logger: logger, available: blockfile.Available, intents: make(map[Hash]uint64), alternatives: make(map[Hash]liveRecord), live: make(map[Hash]liveRecord), dirty: make(map[segment]bool), root: root, cfg: c, net: net, db: db}
	s.log().Debug("[storage-disk] Database opened", "duration", time.Since(start).Round(time.Millisecond))
	if err = s.recover(); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	s.log().Info("[storage-disk] Storage opened", "blocks", len(s.live), "alternatives", len(s.alternatives), "used_bytes", s.used, "earliest", s.earliest,
		"pending_activations", len(s.intents), "local_candidates", len(s.locals), "duration", time.Since(start).Round(time.Millisecond))
	return s, nil
}

// recover checks the database against the network, restores the active state
// and removes the data that was never published.
func (s *Store) recover() error {
	var fingerprint bytes.Buffer
	fingerprint.WriteString("GLB5:2")
	// Preserve the exact GLB5:2 layout. Runtime block rules are never persisted.
	for _, field := range []any{s.net.Mode, s.net.ChainID, s.net.GenesisBlockHash, s.net.Consensus} {
		if err := binary.Write(&fingerprint, binary.BigEndian, field); err != nil {
			return err
		}
	}
	// Version 1 databases did not record intents. They are upgraded below.
	legacy := false
	stored, err := s.get([]byte("network"))
	if errors.Is(err, ErrMissing) {
		// Never claim a different database or silently discard existing data files.
		for _, dir := range []string{"blocks", "undo"} {
			entries, e := os.ReadDir(filepath.Join(s.root, dir))
			if e != nil && !os.IsNotExist(e) {
				return e
			}
			if len(entries) > 0 {
				return ErrNetwork
			}
		}
		if err = s.setDurable("write network fingerprint", []byte("network"), fingerprint.Bytes(), 0); err != nil {
			return err
		}
		s.log().Info("[storage-disk] New database created")
	} else if err != nil {
		return err
	} else if bytes.Equal(stored, append([]byte("GLB5:1"), fingerprint.Bytes()[6:]...)) {
		legacy = true
		s.log().Info("[storage-disk] Upgrading the database format")
	} else if !bytes.Equal(stored, fingerprint.Bytes()) {
		return ErrNetwork
	}
	// Load the marker that selects the active generation.
	p, err := s.get([]byte("current"))
	var heights uint64
	if err == nil {
		if len(p) != 1+state.MetadataSize || p[0] > 1 {
			return blockfile.ErrCorrupt
		}
		s.generation = p[0]
		s.tip = Hash(p[9:73])
		s.initialized = true
		// The metadata starts with the height of the tip.
		heights = binary.BigEndian.Uint64(p[1:]) + 1
	} else if !errors.Is(err, ErrMissing) {
		return err
	}
	available := func(path string) (uint64, error) { return s.available(path) }
	s.files, err = blockfile.OpenWithLogger(s.root, false, s.reserve(), available, s.logger)
	if err != nil {
		return err
	}
	s.undo, err = blockfile.OpenWithLogger(s.root, true, s.reserve(), available, s.logger)
	if err != nil {
		return err
	}
	// Load the intents of stored blocks that were not activated.
	if err = s.scan([]byte{'J'}, func(k, v []byte) error {
		if len(k) != 65 || len(v) != 8 {
			return blockfile.ErrCorrupt
		}
		seq := binary.BigEndian.Uint64(v)
		if seq == 0 {
			return blockfile.ErrCorrupt
		}
		s.intents[Hash(k[1:])] = seq
		s.sequence = max(s.sequence, seq)
		return nil
	}); err != nil {
		return err
	}
	if !s.initialized && len(s.intents) != 0 {
		return fmt.Errorf("activation intents without current: %w", blockfile.ErrCorrupt)
	}
	// The tip is active, so it cannot have an intent.
	for id := range s.intents {
		if id == s.tip {
			return fmt.Errorf("current tip %x still has an activation intent: %w", id, blockfile.ErrCorrupt)
		}
		if _, e := s.record(id); e != nil {
			return fmt.Errorf("activation intent %x: %w", id, errors.Join(blockfile.ErrCorrupt, e))
		}
	}
	var current Record
	if legacy && s.initialized {
		current, err = s.record(s.tip)
		if err != nil {
			return err
		}
	}
	// Read every block record. Collect the end of each segment, the space
	// used and the bodies that do not belong to the active chain.
	endsCheck, revCheck := map[uint64]uint64{}, map[uint64]uint64{}
	ends, rev := map[uint64]blockfile.Ref{}, map[uint64]blockfile.Ref{}
	candidates := make(map[Hash]struct{})
	reading, records := s.stageProgress(StageOpening, "[storage-disk] Reading block records", "records"), uint64(0)
	err = s.scan([]byte{'B'}, func(k, v []byte) error {
		records++
		// Alternative blocks can exceed the number of active heights.
		reading.step(records, max(heights, records+1))
		r, e := decode(v)
		if e != nil {
			return e
		}
		if len(k) != 65 {
			return blockfile.ErrCorrupt
		}
		hash, e := r.Header.Hash()
		if e != nil || hash != Hash(k[1:]) {
			return blockfile.ErrCorrupt
		}
		if !s.initialized && r.Header.Height != 0 {
			return fmt.Errorf("block at height %d without current: %w", r.Header.Height, blockfile.ErrCorrupt)
		}
		if r.Body.Length != 0 {
			trackLast(ends, r.Body)
		}
		for _, u := range r.Undo {
			trackLast(rev, u)
		}
		// The upgrade creates the intents for blocks that outrank the current
		// tip.
		if legacy && s.initialized && (bytes.Compare(r.Work[:], current.Work[:]) > 0 || r.Work == current.Work && r.Header.Height > current.Header.Height) {
			s.sequence++
			if e = s.setDurable("recover intent", key('J', hash), binary.BigEndian.AppendUint64(nil, s.sequence), 0); e != nil {
				return e
			}
			s.intents[hash] = s.sequence
		}
		s.track(hash, r)
		if r.Header.Height != 0 {
			s.used += r.Size()
			if r.Body.Length != 0 {
				candidates[hash] = struct{}{}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.log().Debug("[storage-disk] Block records read", "records", records, "used_bytes", s.used, "duration", time.Since(reading.start).Round(time.Millisecond))
	// Stream the active height index once instead of a lookup per body.
	if s.initialized {
		var height uint64
		checking := s.stageProgress(StageOpening, "[storage-disk] Checking active heights", "heights")
		if err = s.scan([]byte{'H' + s.generation}, func(k, data []byte) error {
			if len(k) != 9 || len(data) != len(Hash{}) {
				return blockfile.ErrCorrupt
			}
			if binary.BigEndian.Uint64(k[1:]) != height {
				return fmt.Errorf("active height gap at %d: %w", height, blockfile.ErrCorrupt)
			}
			height++
			checking.step(height, heights)
			id := Hash(data)
			if r, ok := s.live[id]; ok && r.height != binary.BigEndian.Uint64(k[1:]) {
				return blockfile.ErrCorrupt
			}
			delete(candidates, id)
			return nil
		}); err != nil {
			return err
		}
		// Validate the selected generation before destructive recovery or replay.
		v, e := s.Restore()
		if e != nil {
			return fmt.Errorf("restore generation %d: %w", s.generation, e)
		}
		if height == 0 || height-1 != v.Height() || v.Tip() != s.tip || !bytes.Equal(p[1:], v.Metadata()) {
			return fmt.Errorf("current disagrees with active heights or state: %w", blockfile.ErrCorrupt)
		}
		tip, e := s.record(s.tip)
		if e != nil || tip.Body.Length == 0 || tip.AccumulatedWork().Cmp(v.Work()) != 0 {
			return fmt.Errorf("active tip %x: %w", s.tip, errors.Join(blockfile.ErrCorrupt, e))
		}
		if e = v.Audit(); e != nil {
			return fmt.Errorf("audit generation %d: %w", s.generation, errors.Join(blockfile.ErrCorrupt, e))
		}
		s.recovered = v
		s.log().Debug("[storage-disk] Active state verified", "height", v.Height(), "block_id", hashValue(s.tip), "duration", time.Since(checking.start).Round(time.Millisecond))
	}
	// What is left has a body but is not in the active height map.
	for id := range candidates {
		s.alternatives[id] = s.live[id]
	}
	// Add up the live records of each segment. If the sum is lower than the
	// segment end, it has gaps to recover.
	for _, r := range s.live {
		endsCheck[r.body.File] += r.body.Length + blockfile.HeaderSize
		for _, u := range r.undo {
			revCheck[u.File] += u.Length + blockfile.HeaderSize
		}
	}
	bodyEnds, err := publishedEnds(s.files, ends)
	if err != nil {
		return err
	}
	undoEnds, err := publishedEnds(s.undo, rev)
	if err != nil {
		return err
	}
	for n, end := range bodyEnds {
		if endsCheck[n] != end {
			s.dirty[segment{false, n}] = true
		}
	}
	for n, end := range undoEnds {
		if revCheck[n] != end {
			s.dirty[segment{true, n}] = true
		}
	}
	// Trim the segments only now that the database is known to be consistent.
	if err = blockfile.RecoverBoth(s.files, s.undo, bodyEnds, undoEnds); err != nil {
		return err
	}
	// The other generation is a former one or an unfinished build.
	if err = s.discard(1 - s.generation); err != nil {
		return err
	}
	s.updateEarliest()
	if legacy {
		if err = s.setDurable("write network fingerprint", []byte("network"), fingerprint.Bytes(), 0); err != nil {
			return err
		}
	}
	if err = s.loadLocals(); err != nil {
		return err
	}
	return s.ensureIndexes()
}

// trackLast keeps the record that determines the end of each segment.
func trackLast(last map[uint64]blockfile.Ref, r blockfile.Ref) {
	if known, ok := last[r.File]; !ok || r.End() > known.End() {
		last[r.File] = r
	}
}

// publishedEnds returns the end of the published data in each segment.
func publishedEnds(f *blockfile.Files, last map[uint64]blockfile.Ref) (map[uint64]uint64, error) {
	ends := make(map[uint64]uint64, len(last))
	for n, r := range last {
		end, err := f.PublishedEnd(r)
		if err != nil {
			return nil, err
		}
		ends[n] = end
	}
	return ends, nil
}

// Close stops the pending work and closes the database. It returns the
// persistence error if there was one.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	db := s.db
	if db == nil {
		db = s.quarantined
		if db == nil {
			return s.PersistenceError()
		}
	}
	if s.cursor != nil {
		s.cursor.stop()
		s.cursor = nil
	}
	s.historyRefs = nil
	s.db, s.quarantined, s.recovered = nil, nil, nil
	s.log().Debug("[storage-disk] Closing storage", "records_written", s.persistence.Records, "record_time", s.persistence.Record, "activations", s.persistence.Activations, "activation_time", s.persistence.Activation)
	return errors.Join(s.PersistenceError(), db.Close())
}

// Keep a margin after a failed write so that the next small write does not
// immediately restart reclamation. The reserve itself is never spent on copies.
const spaceMargin = 16 * config.MiB

// volumeState tracks the free space of the volume and the space requested by
// the last write that did not fit.
type volumeState struct {
	free, needed uint64
	low          bool
	blockedFree  uint64
	blockedErr   error
}

// reserve returns the free space that writes must not use, in bytes.
func (s *Store) reserve() uint64 { return s.cfg.MinFreeDiskGiB * config.GiB }

// fits reports whether n more bytes leave the reserve intact, using the last
// measurement.
func (s *Store) fits(n uint64) bool {
	return s.volume.free >= s.reserve() && s.volume.free-s.reserve() >= n
}

// requestSpace records a write that did not fit, so that pruning frees space.
func (s *Store) requestSpace(n uint64) {
	v := &s.volume
	if !v.low || n > v.needed {
		if !v.low {
			s.log().Warn("[storage-disk] Free disk space below the reserve", "free_bytes", v.free, "reserve_bytes", s.reserve(), "needed_bytes", max(n, v.needed))
		}
		v.low = true
		v.needed = max(n, v.needed)
		v.blockedErr = nil
		s.revision.Add(1)
	}
}

// measureSpace updates the free space and decides whether pruning must
// continue.
func (s *Store) measureSpace() error {
	if s.cfg.PruneBytes() == 0 && s.reserve() == 0 && !s.volume.low {
		return nil
	}
	free, err := s.available(s.root)
	if err != nil {
		return err
	}
	v := &s.volume
	v.free = free
	if !s.fits(v.needed) {
		s.requestSpace(v.needed)
	} else if v.low && (s.cfg.PruneBytes() == 0 || free-s.reserve()-v.needed >= spaceMargin) {
		s.log().Info("[storage-disk] Free disk space recovered", "free_bytes", free, "reserve_bytes", s.reserve())
		v.low, v.needed, v.blockedErr = false, 0, nil
		s.revision.Add(1)
	}
	return nil
}

// CheckPressure also observes changes caused by other users of the volume.
func (s *Store) CheckPressure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return ErrClosed
	}
	return s.measureSpace()
}

// spaceError builds an ErrSpace error with the current measurements.
func (s *Store) spaceError(reason string, needed uint64) error {
	return fmt.Errorf("%w: %s (available %d, reserve %d, required %d bytes)", blockfile.ErrSpace, reason, s.volume.free, s.reserve(), needed)
}

// checkSpace verifies before a write that n bytes fit.
func (s *Store) checkSpace(n uint64) error {
	if s.cfg.PruneBytes() == 0 && s.reserve() == 0 {
		return nil
	}
	if err := s.measureSpace(); err != nil {
		return s.writeError(err, n)
	}
	if !s.fits(n) {
		s.requestSpace(n)
		return s.spaceError("write deferred", n)
	}
	return nil
}

// The volume may fill between the forecast and the actual append.
func (s *Store) writeError(err error, needed uint64) error {
	if errors.Is(err, blockfile.ErrSpace) {
		s.requestSpace(needed)
	} else if noSpace(err) {
		s.requestSpace(needed)
		return errors.Join(blockfile.ErrSpace, err)
	}
	return err
}

// Batch construction and space checks precede the commit boundary. Once a
// synchronous commit is attempted, even ENOSPC cannot prove that the batch
// was not published. Keep both the original error and the space diagnosis.
func (s *Store) commitDurable(operation string, batch *pebble.Batch, needed uint64, commit func(*pebble.Batch, *pebble.WriteOptions) error) error {
	if commit == nil {
		commit = s.commit
	}
	if commit == nil {
		commit = (*pebble.Batch).Commit
	}
	needed = max(needed, uint64(batch.Len()))
	if err := commit(batch, pebble.Sync); err != nil {
		return s.quarantine(fmt.Errorf("%s: %w", operation, s.writeError(err, needed)))
	}
	return nil
}

// setDurable writes one key in its own synced batch.
func (s *Store) setDurable(operation string, key, value []byte, needed uint64) error {
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := batch.Set(key, value, nil); err != nil {
		return s.writeError(err, needed)
	}
	return s.commitDurable(operation, batch, needed, nil)
}

// deleteDurable deletes one key in its own synced batch.
func (s *Store) deleteDurable(operation string, key []byte) error {
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := batch.Delete(key, nil); err != nil {
		return s.writeError(err, uint64(batch.Len()))
	}
	return s.commitDurable(operation, batch, 0, nil)
}

// PersistenceError retains the first uncertain commit until the store is reopened.
func (s *Store) PersistenceError() error {
	if err := s.activationErr.Load(); err != nil {
		return *err
	}
	return nil
}

// The store lock excludes publication and rotation while appends are owned
// by a single record. If cleanup fails, retain the checkpoint and retry it
// before any subsequent append or pruning pass.
type appendCheckpoint struct {
	body, undo                blockfile.Checkpoint
	segmentKnown, segmentSide bool
}

// checkpointAppends records the append position of both families.
func (s *Store) checkpointAppends() appendCheckpoint {
	return appendCheckpoint{s.files.Checkpoint(), s.undo.Checkpoint(), s.segmentKnown, s.segmentSide}
}

// abortAppends removes the records appended by a failed operation.
func (s *Store) abortAppends(c appendCheckpoint) error {
	s.appendRollback = &c
	err := s.retryAppendRollback()
	if err != nil {
		// Wake maintenance only for unfinished cleanup. Repeated failures
		// with no actual space gain must not keep a prune pass spinning.
		s.revision.Add(1)
	}
	return err
}

// retryAppendRollback completes a cleanup that failed earlier.
func (s *Store) retryAppendRollback() error {
	c := s.appendRollback
	if c == nil {
		return nil
	}
	if err := errors.Join(s.files.Rollback(c.body), s.undo.Rollback(c.undo)); err != nil {
		return fmt.Errorf("rollback unpublished appends: %w", err)
	}
	s.segmentKnown, s.segmentSide = c.segmentKnown, c.segmentSide
	s.appendRollback = nil
	return nil
}

// Frame binds an immutable wire snapshot to its decoding. No caller can
// supply a different body for indexing or replace the bytes before append.
type Frame struct {
	raw []byte
	b   block.Block
}

// DecodeFrame decodes a frame with the compiled rules.
func DecodeFrame(raw []byte) (*Frame, error) {
	return DecodeFrameWithRules(raw, block.DefaultRules())
}

// DecodeFrameWithRules copies and decodes a frame with explicit rules.
func DecodeFrameWithRules(raw []byte, rules block.Rules) (*Frame, error) {
	if len(raw) < block.FixedSize || len(raw) > block.MaxBlockSize {
		return nil, block.ErrFormat
	}
	f := &Frame{raw: bytes.Clone(raw)}
	if err := f.b.UnmarshalWithRules(f.raw, rules); err != nil {
		return nil, err
	}
	return f, nil
}

// Header, Hash and CheckHash give access to the decoded header.
func (f *Frame) Header() block.Header { return f.b.Header }
func (f *Frame) Hash() Hash           { return f.b.Hash }
func (f *Frame) CheckHash() error     { return f.b.CheckHash() }

// Verify checks the producer signature and the body against the header alone.
func (f *Frame) Verify(id block.ChainID, rules block.Rules) error {
	return f.b.VerifyWithRules(id, rules)
}

// Validate runs the complete validation without decoding the frame again.
func (f *Frame) Validate(v *validation.Validator, parent *state.View, now uint64) validation.Result {
	return v.ValidateBlock(parent, &f.b, now)
}

// StageFrame borrows the frame until the synchronous write returns.
func (s *Store) StageFrame(f *Frame, parent, next *state.View, complete bool) error {
	if f == nil || f.raw == nil {
		return block.ErrFormat
	}
	return s.stage(&f.b, f.raw, parent, next, complete)
}

// Save writes a validated candidate, independently of whether it wins selection.
func (s *Store) Save(b *block.Block, parent, next *state.View) error {
	return s.Stage(b, parent, next, true)
}

// Stage records an intent only for a complete unit of adoption.
func (s *Store) Stage(b *block.Block, parent, next *state.View, complete bool) error {
	return s.stage(b, nil, parent, next, complete)
}

// stage is the common path of Save, Stage and StageFrame.
func (s *Store) stage(b *block.Block, raw []byte, parent, next *state.View, complete bool) error {
	return s.stageWith(b, raw, parent, next, complete, nil)
}

// stageWith appends the missing data, then publishes the references in a
// single synced batch. The commit parameter lets tests simulate failures.
func (s *Store) stageWith(b *block.Block, raw []byte, parent, next *state.View, complete bool, commit func(*pebble.Batch, *pebble.WriteOptions) error) (result error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return ErrClosed
	}
	if err := s.retryAppendRollback(); err != nil {
		return err
	}
	if b == nil || next == nil || next.Config() != s.net || next.Tip() != b.Hash {
		return ErrNetwork
	}
	// Without the original bytes, encode the block again.
	if raw == nil {
		var err error
		raw, err = b.MarshalWithRules(block.RulesFor(s.net))
		if err != nil {
			return err
		}
	}
	r, err := s.record(b.Hash)
	// A known block may only need its undo data or an intent.
	fresh := errors.Is(err, ErrMissing)
	if err != nil && !fresh {
		return err
	}
	oldSize := r.Size()
	if fresh {
		r.Header = b.Header
		next.Work().FillBytes(r.Work[:])
		r.Fees, err = transactionFees(b)
		if err != nil {
			return err
		}
	}
	active, e := s.active(b.Header.Height)
	if e != nil && !errors.Is(e, ErrMissing) {
		return e
	}
	// A complete unit that is not active yet needs an intent, so that a
	// restart can finish the activation.
	intent := complete && s.initialized && active != b.Hash && s.intents[b.Hash] == 0
	// Everything is already stored.
	if !intent && !fresh && r.Body.Length != 0 && (parent == nil || len(r.Undo) != 0) {
		if complete {
			if err = s.dropLocal(b.Hash); err != nil {
				return err
			}
		}
		return nil
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	// Account for every frame and undo fragment before publishing any bytes.
	var data []byte
	var required uint64
	if r.Body.Length == 0 {
		required = uint64(len(raw)) + blockfile.HeaderSize
		if err = s.index(batch, b, false); err != nil {
			return err
		}
	}
	if parent != nil && len(r.Undo) == 0 {
		data, err = next.UndoData(parent)
		if err != nil {
			return err
		}
		const payload = config.MaxUndoFileSize - blockfile.HeaderSize
		chunks := (len(data) + payload - 1) / payload
		required += uint64(len(data) + chunks*(blockfile.HeaderSize+binary.Size(blockfile.Ref{})))
	}
	// Include index entries and an upper bound for the two encoded batch
	// entry headers. Pebble can allocate additional space during a flush.
	const entryHeader = 1 + 2*binary.MaxVarintLen32
	recordSize := block.HeaderSize + len(r.Work) + len(r.Fees) + (1+len(r.Undo))*binary.Size(blockfile.Ref{})
	required += uint64(batch.Len() + entryHeader + len(b.Hash) + 1 + recordSize)
	if intent {
		required += uint64(entryHeader + len(b.Hash) + 1 + 8)
	}
	if err = s.checkSpace(required); err != nil {
		return err
	}
	commitAttempted := false
	if r.Body.Length == 0 || parent != nil && len(r.Undo) == 0 {
		c := s.checkpointAppends()
		defer func() {
			if result != nil && !commitAttempted {
				result = errors.Join(result, s.abortAppends(c))
			}
		}()
		// Keep active and alternative blocks in different segments. This
		// makes it easier to free the segments of abandoned branches.
		side := b.Header.PreviousBlockHash != s.tip
		if !s.segmentKnown || side != s.segmentSide || b.Header.Height == 0 {
			s.files.Rotate()
			s.undo.Rotate()
		}
		s.segmentKnown, s.segmentSide = b.Header.Height != 0, side
	}
	if r.Body.Length == 0 {
		r.Body, err = s.files.AppendMeasured(raw, &s.persistence.Body)
		if err != nil {
			return s.writeError(err, required)
		}
	}
	// Large undo data is split into several records.
	for len(data) > 0 {
		n := min(len(data), config.MaxUndoFileSize-blockfile.HeaderSize)
		ref, e := s.undo.AppendMeasured(data[:n], &s.persistence.Undo)
		if e != nil {
			return s.writeError(e, required)
		}
		r.Undo = append(r.Undo, ref)
		data = data[n:]
	}
	encoded, err := r.encode()
	if err != nil {
		return err
	}
	if err = batch.Set(key('B', b.Hash), encoded, nil); err != nil {
		return err
	}
	// Replace the waiting record and publish the intent in one synced batch.
	_, waiting := s.locals[b.Hash]
	if complete && waiting {
		if err = batch.Delete(key('L', b.Hash), nil); err != nil {
			return err
		}
	}
	if intent {
		s.sequence++
		if err = batch.Set(key('J', b.Hash), binary.BigEndian.AppendUint64(nil, s.sequence), nil); err != nil {
			return err
		}
	}
	if err = s.checkSpace(uint64(batch.Len())); err != nil {
		return s.writeError(err, required)
	}
	// Once Pebble is called, the references may be durable even on error.
	// Quarantine rather than removing possibly published data.
	commitAttempted = true
	start := time.Now()
	err = s.commitDurable("publish record", batch, required, commit)
	elapsed := time.Since(start)
	s.persistence.Record += elapsed
	s.persistence.Records++
	if err != nil {
		return err
	}
	start = time.Now()
	if intent {
		s.intents[b.Hash] = s.sequence
		if s.cursor != nil && s.cursor.added != nil {
			s.cursor.added[b.Hash] = true
		}
	}
	// The commit is durable. Update the state in memory.
	s.revision.Add(1)
	if complete && waiting {
		s.forgetLocal(b.Hash)
	}
	s.track(b.Hash, r)
	if r.Header.Height != 0 {
		s.used += r.Size() - oldSize
		if active == b.Hash {
			if r.Header.Height+1 == s.earliest {
				s.updateEarliest()
			}
		} else if oldSize == 0 {
			s.alternatives[b.Hash] = s.live[b.Hash]
		}
	}
	s.persistence.RecordPublish += time.Since(start)
	s.persistence.PublishedRecords++
	s.log().Debug("[storage-disk] Block stored", "height", r.Header.Height, "block_id", hashValue(b.Hash), "bytes", r.Size(), "pending_activation", intent, "used_bytes", s.used, "commit_time", elapsed)
	return nil
}

// Pending returns the blocks with an activation intent, oldest first.
func (s *Store) Pending() []Hash {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]Hash, 0, len(s.intents))
	for id := range s.intents {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return s.intents[ids[i]] < s.intents[ids[j]] })
	return ids
}

// Resolve deletes an intent that is no longer needed.
func (s *Store) Resolve(id Hash) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return ErrClosed
	}
	if s.intents[id] == 0 {
		return nil
	}
	if err := s.deleteDurable("resolve intent", key('J', id)); err != nil {
		return err
	}
	delete(s.intents, id)
	if s.cursor != nil && s.historyRefs[id] == 0 {
		delete(s.cursor.added, id)
	}
	s.revision.Add(1)
	return nil
}

// HasPending reports whether a stored intent or a local candidate outranks the
// given tip. It counts any block whose rank cannot be read.
func (s *Store) HasPending(tip chain.Rank) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for id := range s.intents {
		r, err := s.record(id)
		if err != nil || chain.Better(chain.Rank{Work: r.AccumulatedWork(), Height: r.Header.Height}, tip) {
			return true
		}
	}
	for _, c := range s.locals {
		parent, err := s.record(c.Parent)
		if err != nil {
			return true
		}
		work := parent.AccumulatedWork()
		work.Add(work, new(big.Int).SetBytes(c.Work[:]))
		if chain.Better(chain.Rank{Work: work, Height: parent.Header.Height + 1}, tip) {
			return true
		}
	}
	return false
}
