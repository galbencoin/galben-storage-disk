// The log must not contain the text of the database messages.

package disk

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"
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

func TestProgressLogging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		s := &Store{logger: slog.New(slog.NewJSONHandler(&out, nil))}
		p := s.progress("[storage-disk] Testing", "blocks")
		for done := range uint64(30) {
			time.Sleep(time.Second)
			p.step(done, 30)
		}
		time.Sleep(time.Minute)
		p.step(31, 0)
		// One message per interval, and no percentage without a total.
		d := json.NewDecoder(&out)
		for _, want := range []map[string]any{
			{"done": 9.0, "total": 30.0, "percent": 30.0},
			{"done": 19.0, "total": 30.0, "percent": 63.33},
			{"done": 29.0, "total": 30.0, "percent": 96.66},
			{"done": 31.0, "total": nil, "percent": nil},
		} {
			var row map[string]any
			if err := d.Decode(&row); err != nil {
				t.Fatal(err)
			}
			for key, value := range want {
				if row[key] != value {
					t.Fatal(key, value, row)
				}
			}
		}
		if d.More() {
			t.Fatal("unexpected message")
		}
	})
	// Only a finished operation shows 100.
	if percent(999999, 1000000) != 99.99 || percent(5, 5) != 100 || percent(0, 0) != 100 {
		t.Fatal("rounded percentage")
	}
}
