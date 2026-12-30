// The log must not contain the text of the database messages.

package disk

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestStorageLogging(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := pebbleLogger{logger}
	p.Infof("password %s", "secret-one")
	p.Errorf("private key %s", "secret-two")
	s := &Store{logger: logger}
	s.quarantine(errors.New("credential secret-three"))
	logs := out.String()
	if strings.Contains(logs, "secret-") || !strings.Contains(logs, "Database diagnostic") ||
		!strings.Contains(logs, "Database error") || !strings.Contains(logs, "Storage quarantined") {
		t.Fatal(logs)
	}
}
