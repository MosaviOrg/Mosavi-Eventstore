package eventstore

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestDefaultLoggerFollowsSlogDefault(t *testing.T) {
	prev := slog.Default()
	defer slog.SetDefault(prev)
	l := DefaultLogger() // created before SetDefault
	var buf bytes.Buffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	l.Debug("hidden")
	l.Error("shown", "event_id", "e1")
	out := buf.String()
	if strings.Contains(out, "hidden") || !strings.Contains(out, `"level":"ERROR"`) || !strings.Contains(out, `"event_id":"e1"`) {
		t.Fatalf("output = %s", out)
	}
	var _ Logger = slog.Default()
}
