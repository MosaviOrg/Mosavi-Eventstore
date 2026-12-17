package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Eventstore"
	"github.com/MosaviOrg/Mosavi-Eventstore/internal/logmask"
	"github.com/lib/pq"
)

// Table creation / column addition / index creation at startup (schema init).
//
// Background: the original implementation executed the whole DDL as a single multi-statement
// query on every start. Even when the column already exists, `ALTER TABLE event ADD COLUMN IF NOT EXISTS ...` must first
// acquire an ACCESS EXCLUSIVE lock on the event table; `CREATE INDEX IF NOT EXISTS` must first acquire a SHARE lock.
// A production event table is read and written continuously, so the lock can hardly be acquired within the short lock_timeout (e.g. 2s) set in DATABASE_URL,
// and a new task fails as soon as it starts; a queued ACCESS EXCLUSIVE request also blocks other queries while it waits.
//
// Current approach:
//  1. First check each item by only reading the system catalogs (pg_proc / pg_class / pg_attribute / pg_namespace),
//     without touching any lock on the event table. When everything is already in place, no DDL is executed at all.
//  2. Run DDL only for the missing items: one transaction per item, with SET LOCAL lock_timeout / statement_timeout
//     (adjustable through environment variables), and an advisory lock to serialize multiple instances; check again after the lock is acquired.
//     A lock that cannot be acquired (55P03) or a deadlock (40P01) is retried with backoff; when the attempts are used up an error is returned so that startup fails,
//     and a required migration is never skipped silently.
//  3. On a new database (tests / local) every item is missing and all are created in the original order, with the same result as the original implementation.

const (
	envInitLockTimeoutMS      = "RELAY_DB_INIT_LOCK_TIMEOUT_MS"
	envInitStatementTimeoutMS = "RELAY_DB_INIT_STATEMENT_TIMEOUT_MS"
	envInitDDLAttempts        = "RELAY_DB_INIT_DDL_ATTEMPTS"

	defaultInitLockTimeoutMS      = 5000
	defaultInitStatementTimeoutMS = 60000
	defaultInitDDLAttempts        = 6

	// schemaInitAdvisoryKey serializes the DDL when several instances start at the same time (an arbitrary fixed value, "evstinit").
	schemaInitAdvisoryKey int64 = 0x65767374696e6974

	maxInitBackoff = 8 * time.Second
)

// SQL function bodies. The DDL and the catalog comparison share the same text, so that what is created and what is checked are identical.
const (
	fnTagsToTagvaluesBody = `SELECT array_agg(t->>1) FROM (SELECT jsonb_array_elements($1) AS t)s WHERE length(t->>0) = 1;`
	fnExtractKTagBody     = `SELECT t->>1 FROM (SELECT jsonb_array_elements($1) AS t) s WHERE t->>0 = 'k' LIMIT 1;`
	fnExtractPTagBody     = `SELECT t->>1 FROM (SELECT jsonb_array_elements($1) AS t) s WHERE t->>0 = 'p' LIMIT 1;`
)

// schemaStep is a schema object that can be checked and executed independently.
type schemaStep struct {
	name        string // for logging
	presentSQL  string // returns bool: the object is already in the expected state
	presentArgs []any
	ddl         string
}

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (s schemaStep) present(ctx context.Context, q queryRower) (bool, error) {
	var ok bool
	if err := q.QueryRowContext(ctx, s.presentSQL, s.presentArgs...).Scan(&ok); err != nil {
		return false, fmt.Errorf("check %s: %w", s.name, err)
	}
	return ok, nil
}

func sqlLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// Function: it counts as ready only when it exists and its body / return type / IMMUTABLE / STRICT / language all match the expectation;
// otherwise CREATE OR REPLACE is executed (same result as the original "overwrite every time" behaviour).
func functionStep(name, rettype, body string) schemaStep {
	return schemaStep{
		name: "function " + name + "(jsonb)",
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_proc p
  WHERE p.oid = to_regprocedure($1)
    AND p.prosrc = $2
    AND p.prorettype = to_regtype($3)
    AND p.provolatile = 'i'
    AND p.proisstrict
    AND p.prolang = (SELECT oid FROM pg_language WHERE lanname = 'sql'))`,
		presentArgs: []any{name + "(jsonb)", body, rettype},
		ddl: fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s(jsonb) RETURNS %s
	AS %s
	LANGUAGE SQL
	IMMUTABLE
	RETURNS NULL ON NULL INPUT`, name, rettype, sqlLiteral(body)),
	}
}

// The unqualified event table is resolved through search_path, the same way the DDL itself resolves it.
func eventColumnStep(col, typ string) schemaStep {
	return schemaStep{
		name: "column event." + col,
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_attribute
  WHERE attrelid = to_regclass('event') AND attname = $1 AND NOT attisdropped)`,
		presentArgs: []any{col},
		ddl:         fmt.Sprintf(`ALTER TABLE event ADD COLUMN IF NOT EXISTS %s %s`, col, typ),
	}
}

// Index names are checked for duplicates within the schema of the table (the same rule as CREATE INDEX IF NOT EXISTS).
func eventIndexStep(index, ddl string) schemaStep {
	return schemaStep{
		name: "index " + index,
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_class c
  WHERE c.relname = $1
    AND c.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass('event')))`,
		presentArgs: []any{index},
		ddl:         ddl,
	}
}

func namespaceStep(schema string) schemaStep {
	return schemaStep{
		name:        "schema " + schema,
		presentSQL:  `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`,
		presentArgs: []any{schema},
		ddl:         fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s`, schema),
	}
}

func qualifiedRelStep(kind, schema, rel, ddl string) schemaStep {
	return schemaStep{
		name: kind + " " + schema + "." + rel,
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND c.relname = $2)`,
		presentArgs: []any{schema, rel},
		ddl:         ddl,
	}
}

// eventSchemaSteps corresponds to the whole DDL block of the original Init, in the same order.
func eventSchemaSteps() []schemaStep {
	return []schemaStep{
		functionStep("tags_to_tagvalues", "text[]", fnTagsToTagvaluesBody),
		// Tag extraction functions dedicated to kind=1059 events
		functionStep("extract_k_tag_value", "text", fnExtractKTagBody),
		functionStep("extract_p_tag_value", "text", fnExtractPTagBody),
		{
			name:       "table event",
			presentSQL: `SELECT to_regclass('event') IS NOT NULL`,
			ddl: `CREATE TABLE IF NOT EXISTS event (
  id text NOT NULL,
  pubkey text NOT NULL,
  created_at integer NOT NULL,
  kind integer NOT NULL,
  tags jsonb NOT NULL,
  content text NOT NULL,
  sig text NOT NULL,
  expiration_at bigint,
  ktag text,
  ptag text,

  tagvalues text[] GENERATED ALWAYS AS (tags_to_tagvalues(tags)) STORED
)`,
		},
		// Add the new columns (if they do not exist)
		eventColumnStep("ktag", "text"),
		eventColumnStep("ptag", "text"),
		eventIndexStep("ididx", `CREATE UNIQUE INDEX IF NOT EXISTS ididx ON event USING btree (id text_pattern_ops)`),
		eventIndexStep("pubkeyprefix", `CREATE INDEX IF NOT EXISTS pubkeyprefix ON event USING btree (pubkey text_pattern_ops)`),
		eventIndexStep("timeidx", `CREATE INDEX IF NOT EXISTS timeidx ON event (created_at DESC)`),
		eventIndexStep("kindidx", `CREATE INDEX IF NOT EXISTS kindidx ON event (kind)`),
		eventIndexStep("kindtimeidx", `CREATE INDEX IF NOT EXISTS kindtimeidx ON event(kind,created_at DESC)`),
		eventIndexStep("arbitrarytagvalues", `CREATE INDEX IF NOT EXISTS arbitrarytagvalues ON event USING gin (tagvalues)`),
		eventIndexStep("event_kind1059_ktag_created_idx", `CREATE INDEX IF NOT EXISTS event_kind1059_ktag_created_idx
ON event (ktag, created_at DESC)
WHERE kind = 1059 AND ktag IS NOT NULL`),
		eventIndexStep("event_kind1059_ptag_created_idx", `CREATE INDEX IF NOT EXISTS event_kind1059_ptag_created_idx
ON event (ptag, created_at DESC)
WHERE kind = 1059 AND ptag IS NOT NULL`),
		eventIndexStep("event_kind1059_ktag_ptag_created_idx", `CREATE INDEX IF NOT EXISTS event_kind1059_ktag_ptag_created_idx
ON event (ktag, ptag, created_at DESC)
WHERE kind = 1059 AND ktag IS NOT NULL AND ptag IS NOT NULL`),
	}
}

// disappearingSchemaSteps corresponds to the DDL of the original EnsureDisappearingSchema.
func disappearingSchemaSteps(schema string) []schemaStep {
	return []schemaStep{
		namespaceStep(schema),
		qualifiedRelStep("table", schema, "dismsg_messages", fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s.dismsg_messages (
		id int8 GENERATED BY DEFAULT AS IDENTITY( INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START 1 CACHE 1 NO CYCLE) NOT NULL,
		event_id varchar NOT NULL,
		ttl_seconds int8 NOT NULL,
		expiration timestamptz NOT NULL,
		created_at timestamptz NOT NULL,
		CONSTRAINT dismsg_messages_pkey PRIMARY KEY (id)
	)`, schema)),
		// Create indexes (consistent with the existing table structure)
		qualifiedRelStep("index", schema, "disappearingmessage_created_at", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS disappearingmessage_created_at ON %[1]s.dismsg_messages USING btree (created_at)`, schema)),
		qualifiedRelStep("index", schema, "disappearingmessage_event_id", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS disappearingmessage_event_id ON %[1]s.dismsg_messages USING btree (event_id)`, schema)),
		qualifiedRelStep("index", schema, "disappearingmessage_expiration", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS disappearingmessage_expiration ON %[1]s.dismsg_messages USING btree (expiration)`, schema)),
		qualifiedRelStep("index", schema, "dismsg_messages_event_id_key", fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS dismsg_messages_event_id_key ON %[1]s.dismsg_messages USING btree (event_id)`, schema)),
	}
}

// groupCurrentMembersSteps corresponds to the DDL of the original EnsureGroupCurrentMembers.
func groupCurrentMembersSteps(schema string) []schemaStep {
	return []schemaStep{
		namespaceStep(schema),
		qualifiedRelStep("table", schema, "group_current_members", fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s.group_current_members (
		id int8 GENERATED BY DEFAULT AS IDENTITY( INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START 1 CACHE 1 NO CYCLE) NOT NULL,
		group_id varchar NOT NULL,
		member_pubkey varchar NOT NULL,
		updated_at timestamptz NOT NULL,
		created_at timestamptz NOT NULL,
		CONSTRAINT group_current_members_pkey PRIMARY KEY (id)
	)`, schema)),
		qualifiedRelStep("index", schema, "groupcurrentmember_group_id", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS groupcurrentmember_group_id ON %[1]s.group_current_members USING btree (group_id)`, schema)),
		qualifiedRelStep("index", schema, "groupcurrentmember_group_id_member_pubkey", fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS groupcurrentmember_group_id_member_pubkey ON %[1]s.group_current_members USING btree (group_id, member_pubkey)`, schema)),
	}
}

type initDDLConfig struct {
	lockTimeout      time.Duration
	statementTimeout time.Duration
	attempts         int
}

func envPositiveInt(l eventstore.Logger, name string, def int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		l.Warn("eventstore: schema init: invalid setting ignored, using the default", "name", name, "value", v, "default", def)
		return def
	}
	return n
}

func loadInitDDLConfig(l eventstore.Logger) initDDLConfig {
	c := initDDLConfig{
		lockTimeout:      time.Duration(envPositiveInt(l, envInitLockTimeoutMS, defaultInitLockTimeoutMS)) * time.Millisecond,
		statementTimeout: time.Duration(envPositiveInt(l, envInitStatementTimeoutMS, defaultInitStatementTimeoutMS)) * time.Millisecond,
		attempts:         envPositiveInt(l, envInitDDLAttempts, defaultInitDDLAttempts),
	}
	// statement_timeout also counts the time spent waiting for locks; if it is shorter than lock_timeout, lock_timeout has no effect.
	if c.statementTimeout <= c.lockTimeout {
		c.statementTimeout = c.lockTimeout + 10*time.Second
	}
	return c
}

// isRetryableLockErr: lock not available / deadlock can be retried; other errors (including statement_timeout) are not retried.
func isRetryableLockErr(err error) bool {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return pqErr.Code == "55P03" || pqErr.Code == "40P01"
	}
	return false
}

// ensureSchemaSteps checks read-only first and runs DDL only for missing items. It returns the names of the items whose DDL was actually executed.
func (b *PostgresBackend) ensureSchemaSteps(ctx context.Context, label string, steps []schemaStep) ([]string, error) {
	var missing []schemaStep
	for _, s := range steps {
		ok, err := s.present(ctx, b.DB)
		if err != nil {
			return nil, fmt.Errorf("schema init (%s): %w", label, err)
		}
		if !ok {
			missing = append(missing, s)
		}
	}
	if len(missing) == 0 {
		b.log().Info("eventstore: schema init: all objects present, no DDL needed", "label", label, "objects", len(steps))
		return nil, nil
	}

	names := make([]string, len(missing))
	for i, s := range missing {
		names[i] = s.name
	}
	cfg := loadInitDDLConfig(b.log())
	b.log().Info("eventstore: schema init: objects missing, applying DDL", "label", label, "missing", len(missing),
		"objects", len(steps), "lock_timeout", cfg.lockTimeout.String(), "statement_timeout", cfg.statementTimeout.String(),
		"attempts", cfg.attempts, "names", strings.Join(names, ", "))

	var applied []string
	for _, s := range missing {
		did, err := b.applyStepWithRetry(ctx, label, s, cfg)
		if err != nil {
			return applied, err
		}
		if did {
			applied = append(applied, s.name)
		}
	}
	b.log().Info("eventstore: schema init: DDL applied", "label", label, "steps", len(applied))
	return applied, nil
}

func (b *PostgresBackend) applyStepWithRetry(ctx context.Context, label string, s schemaStep, cfg initDDLConfig) (bool, error) {
	backoff := time.Second
	var lastErr error
	for attempt := 1; attempt <= cfg.attempts; attempt++ {
		did, err := b.applyStepOnce(ctx, s, cfg)
		if err == nil {
			if did {
				b.log().Info("eventstore: schema init: object created", "label", label, "name", s.name)
			} else {
				b.log().Info("eventstore: schema init: object already present on re-check under lock, skipped", "label", label, "name", s.name)
			}
			return did, nil
		}
		lastErr = err
		if !isRetryableLockErr(err) {
			return false, fmt.Errorf("schema init (%s): %s: %w (if this is a statement timeout on a large table, create the object manually, e.g. CREATE INDEX CONCURRENTLY, or raise %s)",
				label, s.name, err, envInitStatementTimeoutMS)
		}
		if attempt == cfg.attempts {
			break
		}
		b.log().Warn("eventstore: schema init: lock not available, retrying", "label", label, "name", s.name,
			"attempt", attempt, "attempts", cfg.attempts, "err", logmask.Error(err), "retry_in", backoff.String())
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxInitBackoff {
			backoff = maxInitBackoff
		}
	}
	return false, fmt.Errorf("schema init (%s): %s: gave up after %d attempts (raise %s / %s, or apply the DDL manually): %w",
		label, s.name, cfg.attempts, envInitLockTimeoutMS, envInitDDLAttempts, lastErr)
}

// applyStepOnce: SET LOCAL timeouts inside a dedicated transaction (restored automatically after commit / rollback, so the connection pool is not polluted),
// take the advisory lock to serialize multiple instances, then run the DDL only if a second check still finds the item missing.
func (b *PostgresBackend) applyStepOnce(ctx context.Context, s schemaStep, cfg initDDLConfig) (bool, error) {
	tx, err := b.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", cfg.lockTimeout.Milliseconds())); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", cfg.statementTimeout.Milliseconds())); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaInitAdvisoryKey); err != nil {
		return false, err
	}
	ok, err := s.present(ctx, tx)
	if err != nil {
		return false, err
	}
	if ok {
		return false, tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, s.ddl); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
