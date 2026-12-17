package postgresql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/MosaviOrg/Mosavi-Eventstore"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"
)

func (b *PostgresBackend) SaveEvent(ctx context.Context, evt *nostr.Event) error {
	// Thin wrapper around SaveEvents
	return b.SaveEvents(ctx, []*nostr.Event{evt})
}

// func that saves a list of events into DB as a transaction, if event is a replace event, it will be replaced
func (b *PostgresBackend) SaveEvents(ctx context.Context, events []*nostr.Event) error {
	if len(events) == 0 {
		return nil
	}

	// Resolve tx: take the transaction from ctx, or use the DB if there is none
	tx, ok := eventstore.TxFrom(ctx)
	var exec sqlx.ExtContext = b.DB
	var needCommit bool

	if ok {
		// Use the transaction passed in from outside
		exec = tx
		needCommit = false
	} else {
		// Create a new transaction
		newTx, err := b.DB.BeginTxx(ctx, nil)
		if err != nil {
			return fmt.Errorf("failed to begin transaction: %w", err)
		}
		tx = newTx
		exec = tx
		needCommit = true
		defer func() {
			if needCommit {
				tx.Rollback() // make sure to roll back on error
			}
		}()
	}

	for _, evt := range events {
		if nostr.IsReplaceableKind(evt.Kind) || nostr.IsAddressableKind(evt.Kind) {
			shouldStore := true
			var prevCreatedAt nostr.Timestamp

			query := `SELECT id, created_at FROM event WHERE pubkey=$1 AND kind=$2`
			args := []interface{}{evt.PubKey, evt.Kind}

			if nostr.IsAddressableKind(evt.Kind) {
				// Addressable events need an extra d tag condition (NIP-33)
				// Exactly match, in the jsonb array [["k","v"], ...], the item whose key is 'd' and whose value equals the given dTag
				dTag := evt.Tags.GetD()
				query += ` AND EXISTS (
					SELECT 1 FROM jsonb_array_elements(tags) AS tag_elem
					WHERE jsonb_array_length(tag_elem) >= 2
					  AND tag_elem->>0 = 'd'
					  AND tag_elem->>1 = $3
				)`
				args = append(args, dTag)
			}
			query += ` ORDER BY created_at DESC, id DESC LIMIT 1`

			var prevID string
			row := tx.QueryRowxContext(ctx, query, args...)
			err := row.Scan(&prevID, &prevCreatedAt)
			if err == nil {
				// A previous event was found; compare the timestamps
				if prevCreatedAt >= evt.CreatedAt {
					b.log().Debug("eventstore: event older than the stored replaceable event, not saved", traceAttrs(ctx, "event_id", evt.ID)...)
					shouldStore = false
				} else {
					// Delete the old event
					if _, err := exec.ExecContext(ctx, `DELETE FROM event WHERE id = $1`, prevID); err != nil {
						if needCommit {
							tx.Rollback()
						}
						return fmt.Errorf("failed to delete event for replacing: %w", err)
					}
					b.log().Debug("eventstore: replaced older event", traceAttrs(ctx, "event_id", evt.ID, "replaced_id", prevID)...)
				}
			}
			// If err != nil, no previous event was found; continue with the insert

			if !shouldStore {
				continue
			}
		}

		sql, params, _ := saveEventSql(ctx, evt)
		res, err := exec.ExecContext(ctx, sql, params...)
		if err != nil {
			// Returned to the caller, which logs it where it handles it.
			if needCommit {
				tx.Rollback()
			}
			return fmt.Errorf("failed to execute SQL: %w", err)
		}

		nr, err := res.RowsAffected()
		if err != nil {
			if needCommit {
				tx.Rollback()
			}
			return fmt.Errorf("failed to get rows affected: %w", err)
		}

		if nr == 0 {
			b.log().Debug("eventstore: event already stored, not inserted", traceAttrs(ctx, "event_id", evt.ID)...)
			continue
		}

		b.log().Debug("eventstore: event saved", traceAttrs(ctx, "event_id", evt.ID)...)
	}

	// Commit only if we created the transaction ourselves
	if needCommit {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit transaction: %w", err)
		}
	}

	return nil
}
func (b *PostgresBackend) BeforeSave(ctx context.Context, evt *nostr.Event) {
	// do nothing
}

func (b *PostgresBackend) AfterSave(evt *nostr.Event) {
	if b.KeepRecentEvents {
		return
	}
	// delete all but the 100 most recent ones for each key
	b.DB.Exec(`DELETE FROM event WHERE pubkey = $1 AND kind = $2 AND created_at < (
      SELECT created_at FROM event WHERE pubkey = $1
      ORDER BY created_at DESC, id OFFSET 100 LIMIT 1
    )`, evt.PubKey, evt.Kind)
}

func saveEventSql(ctx context.Context, evt *nostr.Event) (string, []any, error) {
	// For kind=1059 events, extract the k and p tag values and store them in the dedicated columns
	if evt.Kind == 1059 {
		const query = `INSERT INTO event (
		id, pubkey, created_at, kind, tags, expiration_at, content, sig, ktag, ptag)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (id) DO NOTHING`

		var (
			tagsj, _ = json.Marshal(evt.Tags)
			expAt    = extractExpirationAt(evt.Tags)
			kTag     = extractFirstTagValue(evt.Tags, "k")
			pTag     = extractFirstTagValue(evt.Tags, "p")
			params   = []any{evt.ID, evt.PubKey, evt.CreatedAt, evt.Kind, tagsj, expAt, evt.Content, evt.Sig, kTag, pTag}
		)

		return query, params, nil
	} else {
		// For non-kind=1059 events, use the original logic
		const query = `INSERT INTO event (
		id, pubkey, created_at, kind, tags, expiration_at, content, sig)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (id) DO NOTHING`

		var (
			tagsj, _ = json.Marshal(evt.Tags)
			expAt    = extractExpirationAt(evt.Tags)
			params   = []any{evt.ID, evt.PubKey, evt.CreatedAt, evt.Kind, tagsj, expAt, evt.Content, evt.Sig}
		)

		return query, params, nil
	}
}

// Extract the first value of the given tag
func extractFirstTagValue(tags nostr.Tags, tagName string) sql.NullString {
	for _, tag := range tags {
		if len(tag) >= 2 && tag[0] == tagName {
			return sql.NullString{String: tag[1], Valid: true}
		}
	}
	return sql.NullString{Valid: false}
}

// extractExpirationAt returns the expiration tag value; an invalid value (client input) is stored as no expiration,
// without a log line.
func extractExpirationAt(tags nostr.Tags) sql.NullInt64 {
	for _, tag := range tags {
		if len(tag) < 2 || tag[0] != "expiration" {
			continue
		}
		value, err := strconv.ParseInt(tag[1], 10, 64)
		if err != nil {
			return sql.NullInt64{Valid: false}
		}
		return sql.NullInt64{Int64: value, Valid: true}
	}
	return sql.NullInt64{Valid: false}
}

// UpsertDisappearing inserts or updates a disappearing-message record
func (b *PostgresBackend) UpsertDisappearing(
	ctx context.Context,
	eventID string, ttlSeconds int64, expiration time.Time, createdAt time.Time,
) error {
	// As above, tx := TxFrom(ctx) decides the exec, so it runs in the same transaction
	tx, ok := eventstore.TxFrom(ctx)
	var exec sqlx.ExtContext = b.DB
	var needCommit bool

	if ok {
		// Use the transaction passed in from outside
		exec = tx
		needCommit = false
	} else {
		// Create a new transaction
		newTx, err := b.DB.BeginTxx(ctx, nil)
		if err != nil {
			return fmt.Errorf("failed to begin transaction: %w", err)
		}
		tx = newTx
		exec = tx
		needCommit = true
		defer func() {
			if needCommit {
				tx.Rollback()
			}
		}()
	}

	query := fmt.Sprintf(`INSERT INTO %s.dismsg_messages(event_id, ttl_seconds, expiration, created_at)
VALUES ($1,$2,$3,$4)
ON CONFLICT (event_id) DO UPDATE
  SET ttl_seconds=EXCLUDED.ttl_seconds,
      expiration=EXCLUDED.expiration,
      created_at=EXCLUDED.created_at`, groupMgmtSchema())

	_, err := exec.ExecContext(ctx, query, eventID, ttlSeconds, expiration, createdAt)
	if err != nil {
		if needCommit {
			tx.Rollback()
		}
		return fmt.Errorf("failed to upsert disappearing message: %w", err)
	}

	if needCommit {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit disappearing transaction: %w", err)
		}
	}

	b.log().Debug("eventstore: disappearing-message record saved", traceAttrs(ctx, "event_id", eventID)...)
	return nil
}

// EnsureDisappearingSchema makes sure the schema and tables for disappearing messages exist
func (b *PostgresBackend) EnsureDisappearingSchema() error {
	// The DDL is defined in migrate.go; it runs only for missing items and takes no table lock when they already exist.
	if _, err := b.ensureSchemaSteps(context.Background(), "dismsg_messages", disappearingSchemaSteps(groupMgmtSchema())); err != nil {
		return fmt.Errorf("failed to create schema and table: %w", err)
	}

	b.log().Info("eventstore: disappearing-message schema ready")
	return nil
}

// EnsureGroupCurrentMembers makes sure the current group members table exists
func (b *PostgresBackend) EnsureGroupCurrentMembers() error {
	// The DDL is defined in migrate.go; it runs only for missing items and takes no table lock when they already exist.
	if _, err := b.ensureSchemaSteps(context.Background(), "group_current_members", groupCurrentMembersSteps(groupMgmtSchema())); err != nil {
		return fmt.Errorf("failed to ensure group_current_members table: %w", err)
	}

	b.log().Info("eventstore: group_current_members table ready")
	return nil
}
