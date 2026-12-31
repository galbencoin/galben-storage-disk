package disk

import (
	"context"
	"time"
)

// Progress receives the advance of an opening: a stage, the units already
// processed and their total, which is zero while it is unknown. The calls are
// sequential. There are at most two per second, plus one when the stage changes.
type Progress func(stage string, done, total uint64)

// Stages of an opening. StageRecovering belongs to the recovery of the caller.
const (
	StageOpening    = "opening_storage"
	StageRestoring  = "restoring_state"
	StageIndexing   = "rebuilding_indexes"
	StageRecovering = "recovering_blocks"
)

// reportInterval separates two calls to Progress in the same stage.
const reportInterval = 500 * time.Millisecond

// opening holds the context and the report of a store that is being opened. A
// single goroutine uses it. A nil value reports nothing.
type opening struct {
	ctx      context.Context
	progress Progress
	stage    string
	last     time.Time
}

// report calls the progress function if the stage changes or the interval has
// passed.
func (o *opening) report(stage string, done, total uint64) {
	if o == nil || o.progress == nil {
		return
	}
	now := time.Now()
	if stage == o.stage && now.Sub(o.last) < reportInterval {
		return
	}
	o.stage, o.last = stage, now
	o.progress(stage, done, total)
}

// Report adds the recovery of the caller to the progress of the opening. It
// does nothing after Opened.
func (s *Store) Report(stage string, done, total uint64) { s.opening.report(stage, done, total) }

// Interrupted returns the error of a cancelled opening. It is always nil after
// Opened.
func (s *Store) Interrupted() error {
	if s.opening == nil {
		return nil
	}
	return s.opening.ctx.Err()
}

// Opened ends the opening started by OpenWithProgress.
func (s *Store) Opened() { s.opening = nil }
