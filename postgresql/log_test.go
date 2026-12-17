package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"
)

type recLogger struct {
	mu    sync.Mutex
	lines []string
}

func (r *recLogger) add(level, msg string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	line := level + " " + msg
	for i := 0; i+1 < len(args); i += 2 {
		line += fmt.Sprintf(" %v=%v", args[i], args[i+1])
	}
	r.lines = append(r.lines, line)
}
func (r *recLogger) Debug(msg string, args ...any) { r.add("DEBUG", msg, args...) }
func (r *recLogger) Info(msg string, args ...any)  { r.add("INFO", msg, args...) }
func (r *recLogger) Warn(msg string, args ...any)  { r.add("WARN", msg, args...) }
func (r *recLogger) Error(msg string, args ...any) { r.add("ERROR", msg, args...) }
func (r *recLogger) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.lines...)
}

func traceCtx() context.Context {
	ctx := context.WithValue(context.Background(), traceIDContextKey, "t-1")
	return context.WithValue(ctx, rootTraceIDContextKey, "r-1")
}

func TestLogQueryErrLevels(t *testing.T) {
	rec := &recLogger{}
	b := &PostgresBackend{Logger: rec}
	ctx := traceCtx()
	b.logQueryErr(ctx, "m", fmt.Errorf("wrapped: %w", context.Canceled))
	b.logQueryErr(ctx, "m", context.DeadlineExceeded)
	b.logQueryErr(ctx, "m", errors.New(`dial "postgres://app:SECRET@db.example.com:5432/relay": refused`))
	got := rec.all()
	if len(got) != 3 || !strings.HasPrefix(got[0], "DEBUG") || !strings.HasPrefix(got[1], "WARN") || !strings.HasPrefix(got[2], "ERROR") {
		t.Fatalf("levels = %q", got)
	}
	for _, l := range got {
		if !strings.Contains(l, "trace_id=t-1") || !strings.Contains(l, "root_trace_id=r-1") {
			t.Fatalf("trace ids missing in %q", l)
		}
	}
	if strings.Contains(got[2], "SECRET") {
		t.Fatalf("DSN credentials in %q", got[2])
	}
}

func TestDefaultLoggerWhenUnset(t *testing.T) {
	b := &PostgresBackend{}
	if b.log() == nil {
		t.Fatal("log() must fall back to eventstore.DefaultLogger")
	}
}

// When the primary comparison query fails, the caller only sees an empty result: the failure must be one ERROR line
// with the trace ids and without the database address (the return path is unchanged).
func TestComparisonPrimaryFailureLogged(t *testing.T) {
	db, err := sqlx.Open("postgres", "postgres://u:SECRET@127.0.0.1:1/x?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rec := &recLogger{}
	b := &PostgresBackend{DB: db, Logger: rec, EnableQueryComparison: true}
	b.SetDefaultLimits()
	ch, err := b.QueryEvents(traceCtx(), nostr.Filter{Kinds: []int{1059}, Tags: nostr.TagMap{"k": {"14"}}})
	if err != nil {
		t.Fatalf("QueryEvents err = %v (return path must be unchanged)", err)
	}
	n := 0
	timeout := time.After(10 * time.Second)
	for done := false; !done; {
		select {
		case _, ok := <-ch:
			if !ok {
				done = true
			} else {
				n++
			}
		case <-timeout:
			t.Fatal("result channel not closed")
		}
	}
	if n != 0 {
		t.Fatalf("got %d events, want 0", n)
	}
	var errs []string
	for _, l := range rec.all() {
		if strings.HasPrefix(l, "ERROR") {
			errs = append(errs, l)
		}
		if strings.Contains(l, "SECRET") || strings.Contains(l, "127.0.0.1:1") {
			t.Fatalf("credentials or address in %q", l)
		}
	}
	if len(errs) != 1 || !strings.Contains(errs[0], "primary comparison query failed") || !strings.Contains(errs[0], "trace_id=t-1") {
		t.Fatalf("error lines = %q (all: %q)", errs, rec.all())
	}
}

// Saving events writes Debug lines only (one per event), never Info or above, and nothing to stdout.
func TestSaveEventsLogsDebugOnly(t *testing.T) {
	url := startTestPostgres(t)
	b := newBackend(t, url)
	rec := &recLogger{}
	b.Logger = rec
	if err := b.Init(); err != nil {
		t.Fatalf("Init: %v", err)
	}
	initLines := len(rec.all())
	ctx := traceCtx()
	evs := []*nostr.Event{
		{ID: "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1", PubKey: "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2",
			Kind: 1, CreatedAt: 100, Tags: nostr.Tags{{"expiration", "not-a-number"}}, Sig: "00"},
		{ID: "c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3", PubKey: "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2",
			Kind: 1, CreatedAt: 101, Tags: nostr.Tags{}, Sig: "00"},
	}
	if err := b.SaveEvents(ctx, evs); err != nil {
		t.Fatalf("SaveEvents: %v", err)
	}
	if err := b.SaveEvents(ctx, evs[:1]); err != nil { // duplicate
		t.Fatalf("SaveEvents dup: %v", err)
	}
	lines := rec.all()[initLines:]
	if len(lines) != 3 {
		t.Fatalf("lines = %q, want 2 saved + 1 already stored", lines)
	}
	for _, l := range lines {
		if !strings.HasPrefix(l, "DEBUG eventstore: event") || !strings.Contains(l, "trace_id=t-1") {
			t.Fatalf("unexpected line %q", l)
		}
	}
	for _, l := range rec.all()[:initLines] {
		if !strings.HasPrefix(l, "INFO eventstore: ") {
			t.Fatalf("start-up line not INFO: %q", l)
		}
	}
}
