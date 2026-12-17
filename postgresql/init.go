package postgresql

import (
	"context"
	"os"
	"strconv"
	"time"

	"github.com/MosaviOrg/Mosavi-Eventstore"
	"github.com/jmoiron/sqlx"
	"github.com/jmoiron/sqlx/reflectx"
	_ "github.com/lib/pq"
)

const (
	queryLimit        = 100
	queryIDsLimit     = 500
	queryAuthorsLimit = 500
	queryKindsLimit   = 10
	queryTagsLimit    = 10
)

var _ eventstore.Store = (*PostgresBackend)(nil)

// SetDefaultLimits sets default query limits if not set
func (b *PostgresBackend) SetDefaultLimits() {
	if b.QueryLimit == 0 {
		b.QueryLimit = queryLimit
	}
	if b.QueryIDsLimit == 0 {
		b.QueryIDsLimit = queryIDsLimit
	}
	if b.QueryAuthorsLimit == 0 {
		b.QueryAuthorsLimit = queryAuthorsLimit
	}
	if b.QueryKindsLimit == 0 {
		b.QueryKindsLimit = queryKindsLimit
	}
	if b.QueryTagsLimit == 0 {
		b.QueryTagsLimit = queryTagsLimit
	}
}

// InitReadOnly initializes a read-only PostgresBackend (no DDL)
func (b *PostgresBackend) InitReadOnly() error {
	var err error
	var db *sqlx.DB
	if b.DB == nil {
		db, err = sqlx.Connect("postgres", b.DatabaseURL)
		if err != nil {
			return err
		}
		b.DB = db
	}
	// Connection pool parameters are configurable; the defaults are more conservative to reduce wait build-up
	maxOpen := 40
	maxIdle := 20
	idleSec := 120
	if v := os.Getenv("RELAY_DB_MAX_OPEN_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxOpen = n
		}
	}
	if v := os.Getenv("RELAY_DB_MAX_IDLE_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			maxIdle = n
		}
	}
	if v := os.Getenv("RELAY_DB_CONN_MAX_IDLE_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			idleSec = n
		}
	}
	b.DB.SetMaxOpenConns(maxOpen)
	b.DB.SetMaxIdleConns(maxIdle)
	b.DB.SetConnMaxIdleTime(time.Duration(idleSec) * time.Second)
	b.DB.Mapper = reflectx.NewMapperFunc("json", sqlx.NameMapper)
	b.SetDefaultLimits()
	return nil
}

func (b *PostgresBackend) Init() error {
	var err error
	var db *sqlx.DB

	if b.DB == nil {
		db, err = sqlx.Connect("postgres", b.DatabaseURL)
		if err != nil {
			return err
		}
		b.DB = db
	}
	// Connection pool parameters are configurable; the defaults are more conservative
	maxOpen := 40
	maxIdle := 20
	idleSec := 120
	if v := os.Getenv("RELAY_DB_MAX_OPEN_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxOpen = n
		}
	}
	if v := os.Getenv("RELAY_DB_MAX_IDLE_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			maxIdle = n
		}
	}
	if v := os.Getenv("RELAY_DB_CONN_MAX_IDLE_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			idleSec = n
		}
	}
	b.DB.SetMaxOpenConns(maxOpen)
	b.DB.SetMaxIdleConns(maxIdle)
	b.DB.SetConnMaxIdleTime(time.Duration(idleSec) * time.Second)

	b.DB.Mapper = reflectx.NewMapperFunc("json", sqlx.NameMapper)

	// Create tables / add columns / create indexes: check the system catalogs first and run DDL only for missing items (see migrate.go).
	// The original implementation ran the whole DDL on every start; even when the column already exists, ALTER TABLE takes an
	// ACCESS EXCLUSIVE lock on the event table, which cannot be acquired within lock_timeout on a large table, so startup failed.
	if _, err := b.ensureSchemaSteps(context.Background(), "event", eventSchemaSteps()); err != nil {
		return err
	}

	// Initialize disappearing messages schema
	err = b.EnsureDisappearingSchema()
	if err != nil {
		return err
	}

	if err := b.EnsureGroupCurrentMembers(); err != nil {
		return err
	}

	b.SetDefaultLimits()
	return nil
}
