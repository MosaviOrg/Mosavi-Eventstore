package postgresql

import (
	"sync"

	"github.com/MosaviOrg/Mosavi-Eventstore"
	"github.com/jmoiron/sqlx"
)

type PostgresBackend struct {
	sync.Mutex
	*sqlx.DB
	DatabaseURL       string
	QueryLimit        int
	QueryIDsLimit     int
	QueryAuthorsLimit int
	QueryKindsLimit   int
	QueryTagsLimit    int
	KeepRecentEvents  bool

	// Query comparison settings
	EnableQueryComparison bool // whether query comparison is enabled
	UseOldQuery           bool // which query result is returned during comparison: false = new query, true = old query

	// Logger receives the backend's diagnostics (see eventstore.Logger for the levels). When nil, lines go to
	// slog.Default() (eventstore.DefaultLogger).
	Logger eventstore.Logger
}

func (b *PostgresBackend) Close() {
	b.DB.Close()
}

// log returns the configured logger, or eventstore.DefaultLogger.
func (b *PostgresBackend) log() eventstore.Logger {
	if b.Logger != nil {
		return b.Logger
	}
	return eventstore.DefaultLogger()
}
