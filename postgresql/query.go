package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Eventstore/internal/logmask"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"
)

// logQueryErr logs a query error that the caller does not receive (it only sees the result stream end): Debug when
// the request was cancelled (the client went away), Warn when its deadline passed, Error otherwise.
func (b *PostgresBackend) logQueryErr(ctx context.Context, msg string, err error) {
	attrs := traceAttrs(ctx, "err", logmask.Error(err))
	switch {
	case errors.Is(err, context.Canceled):
		b.log().Debug(msg, attrs...)
	case errors.Is(err, context.DeadlineExceeded):
		b.log().Warn(msg, attrs...)
	default:
		b.log().Error(msg, attrs...)
	}
}

// debugSQLLog controls echoing of executed SQL statements to the log, at Debug level (the logger must run at debug
// too). Off by default; set EVENTSTORE_SQL_LOG=verbose to enable. Only placeholders and the parameter count are
// logged, never parameter values.
var debugSQLLog = func() bool {
	switch strings.ToLower(os.Getenv("EVENTSTORE_SQL_LOG")) {
	case "verbose", "debug", "on", "1", "true":
		return true
	}
	return false
}()

func (b *PostgresBackend) QueryEvents(ctx context.Context, filter nostr.Filter) (ch chan *nostr.Event, err error) {
	// Try to get the user pubkey from the context
	userPubkey := ""
	if pubkey, ok := ctx.Value("userPubkey").(string); ok {
		userPubkey = pubkey
	}

	// Check whether a comparison query is needed (only for queries with kind=1059 and a k tag)
	isKind1059Only := len(filter.Kinds) == 1 && filter.Kinds[0] == 1059
	kTagValues := filter.Tags["k"]
	needComparison := b.EnableQueryComparison && isKind1059Only && len(kTagValues) > 0

	if needComparison {
		// Run both queries and compare
		return b.queryWithComparison(ctx, filter, userPubkey)
	}

	// Normal query (uses the optimized path)
	query, params, err := b.queryEventsSql(filter, false, userPubkey, true)
	if err != nil {
		return nil, err
	}

	if debugSQLLog {
		b.log().Debug("eventstore: executing query", traceAttrs(ctx, "sql", query, "params", len(params))...)
	}

	rows, err := b.DB.QueryContext(ctx, query, params...)
	if err != nil && err != sql.ErrNoRows {
		return nil, fmt.Errorf("failed to fetch events using query %q: %w", query, err)
	}

	ch = make(chan *nostr.Event)
	go func() {
		defer rows.Close()
		defer close(ch)
		for rows.Next() {
			var evt nostr.Event
			var timestamp int64
			err := rows.Scan(&evt.ID, &evt.PubKey, &timestamp,
				&evt.Kind, &evt.Tags, &evt.Content, &evt.Sig)
			if err != nil {
				b.logQueryErr(ctx, "eventstore: reading a query result row failed, result truncated", err)
				return
			}
			evt.CreatedAt = nostr.Timestamp(timestamp)
			select {
			case ch <- &evt:
			case <-ctx.Done():
				return
			}
		}
		if err := rows.Err(); err != nil {
			b.logQueryErr(ctx, "eventstore: query result stream failed, result truncated", err)
		}
	}()

	return ch, nil
}

// queryWithComparison runs the new and old queries in parallel, returns the configured query result immediately and compares asynchronously
func (b *PostgresBackend) queryWithComparison(ctx context.Context, filter nostr.Filter, userPubkey string) (ch chan *nostr.Event, err error) {
	// Build the new and old queries
	newQuery, newParams, err := b.queryEventsSql(filter, false, userPubkey, true)
	if err != nil {
		return nil, fmt.Errorf("new query generation failed: %w", err)
	}

	oldQuery, oldParams, err := b.queryEventsSql(filter, false, userPubkey, false)
	if err != nil {
		return nil, fmt.Errorf("old query generation failed: %w", err)
	}

	if debugSQLLog {
		b.log().Debug("eventstore: executing comparison query (new)", traceAttrs(ctx, "sql", newQuery, "params", len(newParams))...)
		b.log().Debug("eventstore: executing comparison query (old)", traceAttrs(ctx, "sql", oldQuery, "params", len(oldParams))...)
	}

	// Create the result channels
	ch = make(chan *nostr.Event)

	// Run the two queries in parallel
	type queryResult struct {
		events []*nostr.Event
		err    error
		isNew  bool
	}

	resultCh := make(chan queryResult, 2)

	// Start the new query
	go func() {
		events, err := b.executeQuery(ctx, newQuery, newParams)
		resultCh <- queryResult{events: events, err: err, isNew: true}
	}()

	// Start the old query
	go func() {
		events, err := b.executeQuery(ctx, oldQuery, oldParams)
		resultCh <- queryResult{events: events, err: err, isNew: false}
	}()

	// Wait for the configured query to finish and return immediately
	go func() {
		defer close(ch)

		var primaryResult queryResult
		var secondaryResult queryResult
		var receivedPrimary bool = false
		var receivedSecondary bool = false

		// Wait for both results
		for i := 0; i < 2; i++ {
			result := <-resultCh

			// Determine which one is the primary result (the one to return immediately)
			isPrimary := (b.UseOldQuery && !result.isNew) || (!b.UseOldQuery && result.isNew)

			if isPrimary {
				primaryResult = result
				receivedPrimary = true

				// Send the primary result immediately
				if result.err != nil {
					// The caller only sees an empty result: this line is the only trace of the failure.
					b.logQueryErr(ctx, "eventstore: primary comparison query failed, no events returned", result.err)
					return
				}

				for _, evt := range result.events {
					select {
					case ch <- evt:
					case <-ctx.Done():
						return
					}
				}
			} else {
				secondaryResult = result
				receivedSecondary = true
			}

			// If both results have been received, handle the comparison asynchronously
			if receivedPrimary && receivedSecondary {
				// Compare asynchronously, without blocking the response
				go func() {
					if secondaryResult.err != nil {
						if errors.Is(secondaryResult.err, context.Canceled) {
							b.log().Debug("eventstore: secondary comparison query cancelled, comparison skipped", traceAttrs(ctx)...)
						} else {
							b.log().Warn("eventstore: secondary comparison query failed, comparison skipped",
								traceAttrs(ctx, "err", logmask.Error(secondaryResult.err))...)
						}
						return
					}

					var newEvents, oldEvents []*nostr.Event
					if primaryResult.isNew {
						newEvents = primaryResult.events
						oldEvents = secondaryResult.events
					} else {
						newEvents = secondaryResult.events
						oldEvents = primaryResult.events
					}

					if err := b.compareQueryResults(newEvents, oldEvents, ctx); err != nil {
						b.log().Warn("eventstore: query comparison mismatch",
							traceAttrs(ctx, "new_count", len(newEvents), "old_count", len(oldEvents), "err", err)...)
					} else {
						b.log().Debug("eventstore: query comparison matched", traceAttrs(ctx, "events", len(newEvents))...)
					}
				}()
				return
			}
		}
	}()

	return ch, nil
}

// executeQuery runs a single query and returns the list of events
func (b *PostgresBackend) executeQuery(ctx context.Context, query string, params []any) ([]*nostr.Event, error) {
	rows, err := b.DB.QueryContext(ctx, query, params...)
	if err != nil {
		if err == sql.ErrNoRows {
			return []*nostr.Event{}, nil
		}
		return nil, err
	}
	defer rows.Close()

	events := make([]*nostr.Event, 0)
	for rows.Next() {
		var evt nostr.Event
		var timestamp int64
		err := rows.Scan(&evt.ID, &evt.PubKey, &timestamp, &evt.Kind, &evt.Tags, &evt.Content, &evt.Sig)
		if err != nil {
			return nil, fmt.Errorf("scan failed: %w", err)
		}

		evt.CreatedAt = nostr.Timestamp(timestamp)
		events = append(events, &evt)
	}

	return events, nil
}

// compareQueryResults compares whether two query results are identical; the caller logs the returned mismatch once
func (b *PostgresBackend) compareQueryResults(newEvents, oldEvents []*nostr.Event, ctx context.Context) error {
	if len(newEvents) != len(oldEvents) {
		return fmt.Errorf("result count mismatch: new query returned %d events, old query returned %d events", len(newEvents), len(oldEvents))
	}

	// Build an ID-to-event map for the comparison
	newEventMap := make(map[string]*nostr.Event)
	oldEventMap := make(map[string]*nostr.Event)

	for _, evt := range newEvents {
		newEventMap[evt.ID] = evt
	}

	for _, evt := range oldEvents {
		oldEventMap[evt.ID] = evt
	}

	// Check for missing events
	for id := range newEventMap {
		if _, exists := oldEventMap[id]; !exists {
			return fmt.Errorf("event %s found in new query but missing in old query", id)
		}
	}

	for id := range oldEventMap {
		if _, exists := newEventMap[id]; !exists {
			return fmt.Errorf("event %s found in old query but missing in new query", id)
		}
	}

	return nil
}

func (b *PostgresBackend) CountEvents(ctx context.Context, filter nostr.Filter) (int64, error) {
	query, params, err := b.queryEventsSql(filter, true, "", true)
	if err != nil {
		return 0, err
	}

	// Log the SQL statement actually executed (parameter count only, no values)
	if debugSQLLog {
		b.log().Debug("eventstore: executing count query", traceAttrs(ctx, "sql", query, "params", len(params))...)
	}

	var count int64
	if err = b.DB.QueryRowContext(ctx, query, params...).Scan(&count); err != nil && err != sql.ErrNoRows {
		return 0, fmt.Errorf("failed to fetch events using query %q: %w", query, err)
	}
	return count, nil
}

func makePlaceHolders(n int) string {
	return strings.TrimRight(strings.Repeat("?,", n), ",")
}

// Tag filters follow NIP-01: "#x": [v1, v2] matches an event that has a tag
// named x whose value is v1 or v2. The tagvalues column (GIN-indexed) holds
// the values of every single-letter tag without their names, so a condition
// on it alone also matches the value under any other tag name (a value
// written under #e or #i would find events that carry it in a p tag). Every
// tag condition is therefore the tagvalues condition, which selects the
// candidates through the index, AND tagNameCondition, which checks the name
// on the stored tags of those candidates. Stored rows need no migration or
// reindex: the check reads the existing tags column.

// tagNameCondition is true when the event has a tag whose name is the first
// argument and whose value is one of the n following arguments (see
// tagNameArgs).
func tagNameCondition(n int) string {
	return `EXISTS (SELECT 1 FROM jsonb_array_elements(event.tags) AS tag_elem WHERE tag_elem->>0 = ? AND tag_elem->>1 IN (` + makePlaceHolders(n) + `))`
}

// tagNameArgs returns the arguments of tagNameCondition(len(values)).
func tagNameArgs(name string, values []string) []any {
	args := make([]any, 0, len(values)+1)
	args = append(args, name)
	for _, v := range values {
		args = append(args, v)
	}
	return args
}

// literalKTagCondition is tagNameCondition for one fixed k value, written
// inline; only for the constant disappearing-message markers.
func literalKTagCondition(v string) string {
	return `EXISTS (SELECT 1 FROM jsonb_array_elements(event.tags) AS tag_elem WHERE tag_elem->>0 = 'k' AND tag_elem->>1 = '` + v + `')`
}

var (
	TooManyIDs       = errors.New("too many ids")
	TooManyAuthors   = errors.New("too many authors")
	TooManyKinds     = errors.New("too many kinds")
	TooManyTagValues = errors.New("too many tag values")
	EmptyTagSet      = errors.New("empty tag set")
)

func (b *PostgresBackend) queryEventsSql(filter nostr.Filter, doCount bool, userPubkey string, useOptimizedPath bool) (string, []any, error) {
	conditions := make([]string, 0, 7)
	params := make([]any, 0, 20)
	buildOverlapCondition := func(placeholders []string) string {
		return `event.tagvalues && ARRAY[` + strings.Join(placeholders, ",") + `]`
	}
	buildOrContainsCondition := func(placeholders []string) string {
		if len(placeholders) == 1 {
			return `event.tagvalues @> ARRAY[` + placeholders[0] + `]`
		}
		parts := make([]string, 0, len(placeholders))
		for _, ph := range placeholders {
			parts = append(parts, `event.tagvalues @> ARRAY[`+ph+`]`)
		}
		return "(" + strings.Join(parts, " OR ") + ")"
	}

	disappearingKSet := map[string]struct{}{
		"3048": {},
		"3049": {},
		"3050": {},
	}
	var nowEpoch int64
	nowEpochReady := false
	getNowEpoch := func() int64 {
		if !nowEpochReady {
			nowEpoch = time.Now().Unix()
			nowEpochReady = true
		}
		return nowEpoch
	}

	// Determine whether the k tags contain a disappearing-message marker
	hasDisappearingK := false
	if kValues, ok := filter.Tags["k"]; ok {
		for _, tagValue := range kValues {
			if _, exists := disappearingKSet[tagValue]; exists {
				hasDisappearingK = true
				break
			}
		}
	}

	// Fine-grained check whether the join is needed: kind==106/1404/1405, or kind==1059 with a k tag containing a disappearing-message marker, always require the join
	needDisappearingJoin := false
	if len(filter.Kinds) > 0 {
		for _, kind := range filter.Kinds {
			if kind == 106 || kind == 1404 || kind == 1405 || (kind == 1059 && hasDisappearingK) {
				if userPubkey == "" {
					return "", nil, fmt.Errorf("user pubkey required for kinds 106/1404/1405 (or 1059 with k=3048/3049/3050)")
				}

				// Here schema is a VALUE, not an identifier: bind it with a placeholder instead of string interpolation.
				schema := groupMgmtSchema()
				var exists bool
				if err := b.DB.QueryRow(`
					SELECT EXISTS (
						SELECT FROM information_schema.tables 
						WHERE table_schema = $1 
					AND table_name = 'dismsg_user_status'
					)`, schema).Scan(&exists); err != nil {
					return "", nil, fmt.Errorf("failed to check %s.dismsg_user_status existence: %w", schema, err)
				}
				if !exists {
					return "", nil, fmt.Errorf("table %s.dismsg_user_status not found; required for kinds 106/1404/1405", schema)
				}

				needDisappearingJoin = true
				break
			}
		}
	}

	// If the join query is needed, add the userPubkey parameter first
	if needDisappearingJoin {
		params = append(params, userPubkey)
	}

	if len(filter.IDs) > 0 {
		if len(filter.IDs) > b.QueryIDsLimit {
			// too many ids, fail everything
			return "", nil, TooManyIDs
		}

		for _, v := range filter.IDs {
			params = append(params, v)
		}
		conditions = append(conditions, ` event.id IN (`+makePlaceHolders(len(filter.IDs))+`)`)
	}

	if len(filter.Authors) > 0 {
		if len(filter.Authors) > b.QueryAuthorsLimit {
			// too many authors, fail everything
			return "", nil, TooManyAuthors
		}

		for _, v := range filter.Authors {
			params = append(params, v)
		}
		conditions = append(conditions, ` event.pubkey IN (`+makePlaceHolders(len(filter.Authors))+`)`)
	}

	// The tag conditions are added to conditions further down, after the
	// kind=1059 k / p conditions; their arguments are kept apart and appended
	// to params at that point, so placeholders and arguments stay in the same
	// order whichever conditions are present.
	normalTagConditions := make([]string, 0)
	normalTagParams := make([]any, 0)
	kTagValues := []string{}
	pTagValues := []string{}

	// Check whether this is the optimized query path for kind=1059
	isKind1059Only := len(filter.Kinds) == 1 && filter.Kinds[0] == 1059

	for key, values := range filter.Tags {
		if len(values) == 0 {
			return "", nil, EmptyTagSet
		}
		if key == "k" {
			for _, tagValue := range values {
				kTagValues = append(kTagValues, tagValue)
			}
		} else if key == "p" && isKind1059Only {
			// For kind=1059, handle the p tag separately so that the dedicated index can be used
			for _, tagValue := range values {
				pTagValues = append(pTagValues, tagValue)
			}
		} else {
			tagPlaceholders := make([]string, 0, len(values))
			for _, tagValue := range values {
				normalTagParams = append(normalTagParams, tagValue)
				tagPlaceholders = append(tagPlaceholders, "?")
			}
			normalTagParams = append(normalTagParams, tagNameArgs(key, values)...)
			normalTagConditions = append(normalTagConditions,
				"("+buildOverlapCondition(tagPlaceholders)+" AND "+tagNameCondition(len(values))+")")
		}
	}

	// k tag handling (kTagParams: the arguments of kTagCondition, appended
	// together with it below)
	kTagCondition := ""
	kTagParams := make([]any, 0)
	splitKTags := len(kTagValues) > 1

	// pTagValues is turned into a ptag condition only in the kind=1059 optimized path (which requires #k).
	// In every other case (the old path, or the optimized path without #k) the tagvalues overlap condition must be added below,
	// otherwise the #p condition would be lost entirely.
	pTagConsumed := false

	// Optimized path for kind=1059: use the dedicated function indexes
	if useOptimizedPath && isKind1059Only && len(kTagValues) > 0 {
		pTagConsumed = true
		// Build the k tag conditions
		kConditions := make([]string, 0, len(kTagValues))
		for _, kValue := range kTagValues {
			// Check whether this is a disappearing-message tag, which needs special handling
			if _, isDisappearing := disappearingKSet[kValue]; isDisappearing && needDisappearingJoin {
				params = append(params, kValue)
				expClause := ""
				switch kValue {
				case "3048":
					expClause = " AND event.expiration_at > ?"
					params = append(params, getNowEpoch())
				case "3049", "3050":
					expClause = " AND (event.expiration_at IS NULL OR event.expiration_at > ?)"
					params = append(params, getNowEpoch())
				}

				kConditions = append(kConditions,
					`(event.ktag = ? AND (dus.burn_at IS NULL OR dus.burn_at > NOW())`+expClause+`)`)
			} else {
				// Ordinary k tag query
				params = append(params, kValue)
				kConditions = append(kConditions, `event.ktag = ?`)
			}
		}

		// If there are p tags, use the ptag column (suits the case where each event has only one p tag)
		if len(pTagValues) > 0 {
			pPlaceholders := make([]string, 0, len(pTagValues))
			for _, pValue := range pTagValues {
				params = append(params, pValue)
				pPlaceholders = append(pPlaceholders, "?")
			}
			pCondition := `event.ptag IN (` + strings.Join(pPlaceholders, ",") + `)`

			// Combine the k and p conditions: any k tag AND any p tag
			if len(kConditions) == 1 {
				conditions = append(conditions, kConditions[0]+" AND "+pCondition)
			} else {
				conditions = append(conditions, "("+strings.Join(kConditions, " OR ")+") AND "+pCondition)
			}
		} else {
			// Only k tags
			if len(kConditions) == 1 {
				conditions = append(conditions, kConditions[0])
			} else {
				conditions = append(conditions, "("+strings.Join(kConditions, " OR ")+")")
			}
		}

		// The kind=1059 optimized path is done; the k tag logic below does not need to run
		kTagCondition = "" // make sure the k tag condition is not added twice
	} else {
		// The original k tag handling
		if len(kTagValues) > 0 && !splitKTags {
			disappearingKValues := make([]string, 0)
			otherKValues := make([]string, 0)
			for _, v := range kTagValues {
				if _, ok := disappearingKSet[v]; ok {
					disappearingKValues = append(disappearingKValues, v)
					continue
				}
				otherKValues = append(otherKValues, v)
			}

			if needDisappearingJoin && len(disappearingKValues) > 0 {
				// There are disappearing-message k tags: non-disappearing k tags OR (disappearing-message k tags that have not expired)
				orParts := make([]string, 0)
				if len(otherKValues) > 0 {
					tagPlaceholders := make([]string, 0, len(otherKValues))
					for _, v := range otherKValues {
						kTagParams = append(kTagParams, v)
						tagPlaceholders = append(tagPlaceholders, "?")
					}
					kTagParams = append(kTagParams, tagNameArgs("k", otherKValues)...)
					orParts = append(orParts, "("+buildOrContainsCondition(tagPlaceholders)+" AND "+tagNameCondition(len(otherKValues))+")")
				}
				seen := make(map[string]struct{})
				for _, v := range disappearingKValues {
					if _, exists := seen[v]; exists {
						continue
					}
					seen[v] = struct{}{}
					expClause := ""
					switch v {
					case "3048":
						expClause = " AND event.expiration_at > ?"
						kTagParams = append(kTagParams, getNowEpoch())
					case "3049", "3050":
						expClause = " AND (event.expiration_at IS NULL OR event.expiration_at > ?)"
						kTagParams = append(kTagParams, getNowEpoch())
					}
					orParts = append(orParts, `(event.tagvalues @> ARRAY['`+v+`'] AND `+literalKTagCondition(v)+` AND (dus.burn_at IS NULL OR dus.burn_at > NOW())`+expClause+`)`)
				}
				kTagCondition = "(" + strings.Join(orParts, " OR ") + ")"
			} else {
				// No disappearing-message k tags: any of the k values matches
				tagPlaceholders := make([]string, 0, len(kTagValues))
				for _, tagValue := range kTagValues {
					kTagParams = append(kTagParams, tagValue)
					tagPlaceholders = append(tagPlaceholders, "?")
				}
				kTagParams = append(kTagParams, tagNameArgs("k", kTagValues)...)
				kTagCondition = "(" + buildOrContainsCondition(tagPlaceholders) + " AND " + tagNameCondition(len(kTagValues)) + ")"
			}
		}
	}

	// Merge the k tags with the other tags
	conditions = append(conditions, normalTagConditions...)
	params = append(params, normalTagParams...)
	if kTagCondition != "" {
		conditions = append(conditions, kTagCondition)
		params = append(params, kTagParams...)
	}

	// When the p tags of kind=1059 are not consumed by the optimized path (legacy logic, or the optimized path without #k), add the overlap condition
	if !pTagConsumed && len(pTagValues) > 0 {
		pPlaceholders := make([]string, 0, len(pTagValues))
		for _, pValue := range pTagValues {
			params = append(params, pValue)
			pPlaceholders = append(pPlaceholders, "?")
		}
		params = append(params, tagNameArgs("p", pTagValues)...)
		// The overlap condition (event.tagvalues && ARRAY[p1, p2, ...]) plus the tag name check
		conditions = append(conditions, "("+buildOverlapCondition(pPlaceholders)+" AND "+tagNameCondition(len(pTagValues))+")")
	}

	if filter.Since != nil && filter.Until != nil {
		conditions = append(conditions, `event.created_at BETWEEN ? AND ?`)
		params = append(params, filter.Since, filter.Until)
	} else {
		if filter.Since != nil {
			conditions = append(conditions, `event.created_at >= ?`)
			params = append(params, filter.Since)
		}
		if filter.Until != nil {
			conditions = append(conditions, `event.created_at <= ?`)
			params = append(params, filter.Until)
		}
	}
	if filter.Search != "" {
		conditions = append(conditions, `event.content LIKE ?`)
		params = append(params, `%`+strings.ReplaceAll(filter.Search, `%`, `\%`)+`%`)
	}

	if len(conditions) == 0 {
		// fallback
		conditions = append(conditions, `true`)
	}

	// Build the base FROM clause and the extra conditions
	fromClause := "event"
	extraConditions := make([]string, 0)

	if needDisappearingJoin {
		fromClause = fmt.Sprintf("event LEFT JOIN %s.dismsg_user_status dus ON event.id = dus.event_id AND dus.user_pubkey = ?", groupMgmtSchema())
	}

	normalKindConditions := make([]string, 0)
	disappearingConditions := make([]string, 0)
	var expNullKinds []int
	var expRequiredKinds []int
	for _, kind := range filter.Kinds {
		switch kind {
		case 106:
			expNullKinds = append(expNullKinds, 106)
		case 1404, 1405:
			expRequiredKinds = append(expRequiredKinds, kind)
		case 1059:
			// The tag conditions for 1059 were handled above; only the kind is added here
			normalKindConditions = append(normalKindConditions, "event.kind = 1059")
		default:
			normalKindConditions = append(normalKindConditions, fmt.Sprintf("event.kind = %d", kind))
		}
	}
	if len(expNullKinds) > 0 {
		parts := make([]string, 0, len(expNullKinds))
		for _, kind := range expNullKinds {
			parts = append(parts, fmt.Sprintf("event.kind = %d", kind))
		}
		disappearingConditions = append(disappearingConditions,
			"("+strings.Join(parts, " OR ")+") AND (dus.burn_at IS NULL OR dus.burn_at > NOW()) AND (event.expiration_at IS NULL OR event.expiration_at > ?)")
		params = append(params, getNowEpoch())
	}
	if len(expRequiredKinds) > 0 {
		parts := make([]string, 0, len(expRequiredKinds))
		for _, kind := range expRequiredKinds {
			parts = append(parts, fmt.Sprintf("event.kind = %d", kind))
		}
		disappearingConditions = append(disappearingConditions,
			"("+strings.Join(parts, " OR ")+") AND (dus.burn_at IS NULL OR dus.burn_at > NOW()) AND event.expiration_at > ?")
		params = append(params, getNowEpoch())
	}

	combinedConditions := make([]string, 0)
	if len(normalKindConditions) > 0 {
		combinedConditions = append(combinedConditions, "("+strings.Join(normalKindConditions, " OR ")+")")
	}
	if len(disappearingConditions) > 0 {
		combinedConditions = append(combinedConditions, "("+strings.Join(disappearingConditions, " OR ")+")")
	}
	if len(combinedConditions) > 0 {
		extraConditions = append(extraConditions, "("+strings.Join(combinedConditions, " OR ")+")")
	}

	// Merge all conditions
	allConditions := append(conditions, extraConditions...)
	baseWhere := strings.Join(allConditions, " AND ")
	baseParams := append([]any(nil), params...)

	var query string
	if splitKTags {
		seenK := make(map[string]struct{})
		subQueries := make([]string, 0, len(kTagValues))
		params = params[:0]
		for _, k := range kTagValues {
			if _, exists := seenK[k]; exists {
				continue
			}
			seenK[k] = struct{}{}

			kCondition := `event.tagvalues @> ARRAY[?] AND ` + tagNameCondition(1)
			kParams := append([]any{k}, tagNameArgs("k", []string{k})...)
			if needDisappearingJoin {
				if _, ok := disappearingKSet[k]; ok {
					kCondition += ` AND (dus.burn_at IS NULL OR dus.burn_at > NOW())`
					switch k {
					case "3048":
						kCondition += " AND event.expiration_at > ?"
						kParams = append(kParams, getNowEpoch())
					case "3049", "3050":
						kCondition += " AND (event.expiration_at IS NULL OR event.expiration_at > ?)"
						kParams = append(kParams, getNowEpoch())
					}
				}
			}

			subWhere := baseWhere + " AND " + kCondition
			if doCount {
				subQueries = append(subQueries, `SELECT 1 FROM `+fromClause+` WHERE `+subWhere)
			} else {
				subQueries = append(subQueries, `SELECT event.id, event.pubkey, event.created_at, event.kind, event.tags, event.content, event.sig FROM `+fromClause+` WHERE `+subWhere)
			}

			params = append(params, baseParams...)
			params = append(params, kParams...)
		}

		if doCount {
			query = sqlx.Rebind(sqlx.BindType("postgres"), `SELECT COUNT(*) FROM (`+strings.Join(subQueries, " UNION ALL ")+`) AS ev LIMIT ?`)
		} else {
			query = sqlx.Rebind(sqlx.BindType("postgres"), `SELECT ev.id, ev.pubkey, ev.created_at, ev.kind, ev.tags, ev.content, ev.sig FROM (`+strings.Join(subQueries, " UNION ALL ")+`) AS ev ORDER BY ev.created_at DESC, ev.id LIMIT ?`)
		}
	} else {
		if doCount {
			query = sqlx.Rebind(sqlx.BindType("postgres"), `SELECT
		  COUNT(*)
		FROM `+fromClause+` WHERE `+
				baseWhere+
				" LIMIT ?")
		} else {
			query = sqlx.Rebind(sqlx.BindType("postgres"), `SELECT
		  event.id, event.pubkey, event.created_at, event.kind, event.tags, event.content, event.sig
		FROM `+fromClause+` WHERE `+
				baseWhere+
				" ORDER BY event.created_at DESC, event.id LIMIT ?")
		}
		params = baseParams
	}

	if filter.Limit < 1 || filter.Limit > b.QueryLimit {
		params = append(params, b.QueryLimit)
	} else {
		params = append(params, filter.Limit)
	}

	return query, params, nil
}
