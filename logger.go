package eventstore

import "log/slog"

// Logger is the leveled logger a backend writes its diagnostics to: a constant message and alternating key/value
// pairs (the log/slog style). *slog.Logger satisfies it, and so does the go-common log.KV() adapter.
//
// Level conventions: Error for a database failure the caller cannot see (a query whose error ends the result stream
// early), Warn for degraded or unexpected but handled conditions, Info for start-up and schema lines, Debug for
// per-event and per-query details. Lines carry event ids and trace ids, never event content, full public keys,
// DSNs or IP addresses.
type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

// DefaultLogger writes through slog.Default(), looked up at each call, so it follows the application's
// slog.SetDefault. Backends use it when no Logger is configured.
func DefaultLogger() Logger { return slogDefault{} }

type slogDefault struct{}

func (slogDefault) Debug(msg string, args ...any) { slog.Default().Debug(msg, args...) }
func (slogDefault) Info(msg string, args ...any)  { slog.Default().Info(msg, args...) }
func (slogDefault) Warn(msg string, args ...any)  { slog.Default().Warn(msg, args...) }
func (slogDefault) Error(msg string, args ...any) { slog.Default().Error(msg, args...) }
