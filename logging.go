package disk

import (
	"log/slog"
	"os"
)

// Pebble's formatted arguments can contain filesystem paths or database
// contents. Preserve severity without exporting its unrestricted payloads.
type pebbleLogger struct{ logger *slog.Logger }

func (l pebbleLogger) Infof(string, ...interface{}) {
	l.logger.Debug("Database diagnostic")
}
func (l pebbleLogger) Errorf(string, ...interface{}) {
	l.logger.Error("Database error")
}
func (l pebbleLogger) Fatalf(string, ...interface{}) {
	l.logger.Error("Fatal database error")
	os.Exit(1)
}
