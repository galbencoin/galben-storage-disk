package disk

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"os"
	"time"

	"galben.org/node/internal/storage/blockfile"
)

// Pebble's formatted arguments can contain filesystem paths or database
// contents. Preserve severity without exporting its unrestricted payloads.
type pebbleLogger struct{ logger *slog.Logger }

// Infof, Errorf and Fatalf implement the logger interface of Pebble. Fatalf
// must not return, because Pebble cannot continue after that call.
func (l pebbleLogger) Infof(string, ...interface{}) {
	l.logger.Debug("[storage-disk] Database diagnostic")
}
func (l pebbleLogger) Errorf(string, ...interface{}) {
	l.logger.Error("[storage-disk] Database error")
}
func (l pebbleLogger) Fatalf(string, ...interface{}) {
	l.logger.Error("[storage-disk] Fatal database error")
	os.Exit(1)
}

// discard receives the messages of a store without a logger.
var discard = slog.New(slog.DiscardHandler)

// log returns the logger of the store. It is never nil.
func (s *Store) log() *slog.Logger {
	if s.logger == nil {
		return discard
	}
	return s.logger
}

// hashValue formats a hash only if its message is written.
type hashValue Hash

// LogValue returns the hash in hexadecimal.
func (h hashValue) LogValue() slog.Value { return slog.StringValue(hex.EncodeToString(h[:])) }

// progressInterval separates two messages about the same operation. An
// operation that ends earlier adds none.
const progressInterval = 10 * time.Second

// progress reports the advance of a long operation.
type progress struct {
	log           *slog.Logger
	message, unit string
	start, last   time.Time
	opening       *opening
	stage         string
}

// progress starts to measure an operation. The message includes the prefix of
// this module.
func (s *Store) progress(message, unit string) *progress {
	now := time.Now()
	return &progress{log: s.log(), message: message, unit: unit, start: now, last: now}
}

// stageProgress is progress for an operation that is a stage of the opening.
// Outside an opening it only writes messages.
func (s *Store) stageProgress(stage, message, unit string) *progress {
	p := s.progress(message, unit)
	p.opening, p.stage = s.opening, stage
	p.opening.report(stage, 0, 0)
	return p
}

// step reports the units already processed if the interval has passed. A zero
// total means that the end is unknown.
func (p *progress) step(done, total uint64) {
	p.opening.report(p.stage, done, total)
	now := time.Now()
	if now.Sub(p.last) < progressInterval {
		return
	}
	p.last = now
	args := []any{"unit", p.unit, "done", done}
	if total != 0 {
		args = append(args, "total", total, "percent", percent(done, total))
	}
	p.log.Info(p.message, append(args, "elapsed", now.Sub(p.start).Round(time.Second))...)
}

// percent rounds down to two decimals, so that only a finished operation shows
// 100.
func percent(done, total uint64) float64 {
	if done >= total {
		return 100
	}
	return math.Floor(float64(done)/float64(total)*10000) / 100
}

// reportPass describes a finished pruning pass that changed something. It
// reports the reason of a blocked one only once until there is new progress.
func (s *Store) reportPass(c *pruneCursor) {
	removed := s.stats.BlocksRemoved - c.before.BlocksRemoved
	freed := s.stats.SegmentsFreed - c.before.SegmentsFreed
	moved := s.stats.ReferencesMoved - c.before.ReferencesMoved
	if removed != 0 || freed != 0 || moved != 0 {
		s.blockedReason = ""
		s.log().Info("[storage-disk] Pruning pass completed", "blocks_removed", removed, "segments_freed", freed, "records_moved", moved,
			"used_bytes", s.used, "limit_bytes", c.limit, "earliest", s.earliest, "duration", time.Since(c.start).Round(time.Millisecond))
	}
	reason, level := s.stats.Blocked, slog.LevelInfo
	if errors.Is(c.err, blockfile.ErrSpace) {
		// The complete error includes measurements that change in each pass.
		reason, level = blockfile.ErrSpace.Error(), slog.LevelWarn
	}
	if reason != "" && reason != s.blockedReason {
		s.blockedReason = reason
		s.log().Log(context.Background(), level, "[storage-disk] Pruning blocked", "reason", reason, "used_bytes", s.used, "limit_bytes", c.limit)
	}
}
