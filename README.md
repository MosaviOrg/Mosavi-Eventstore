# eventstore

A collection of reusable database connectors, wrappers and schemas that store Nostr events and expose a simple Go interface:

```go
type Store interface {
	// Init is called at the very beginning by [Server.Start], after [Relay.Init],
	// allowing a storage to initialize its internal resources.
	Init() error

	// Close must be called after you're done using the store, to free up resources and so on.
	Close()

	// QueryEvents is invoked upon a client's REQ as described in NIP-01.
	// it should return a channel with the events as they're recovered from a database.
	// the channel should be closed after the events are all delivered.
	QueryEvents(context.Context, nostr.Filter) (chan *nostr.Event, error)

	// DeleteEvent is used to handle deletion events, as per NIP-09.
	DeleteEvent(context.Context, *nostr.Event) error

	// SaveEvent is called once Relay.AcceptEvent reports true.
	SaveEvent(context.Context, *nostr.Event) error
}
```

[![Go Reference](https://pkg.go.dev/badge/github.com/MosaviOrg/Mosavi-Eventstore.svg)](https://pkg.go.dev/github.com/MosaviOrg/Mosavi-Eventstore)

```go
import "github.com/MosaviOrg/Mosavi-Eventstore/postgresql"
```

## About this fork

Mosavi-Eventstore is a fork of [fiatjaf/eventstore](https://github.com/fiatjaf/eventstore), used as the event store of
Mosavi-Relay-Service. The import path is `github.com/MosaviOrg/Mosavi-Eventstore`. Main differences from upstream:

- `dynamodb`: an additional backend (AWS DynamoDB, table `events`, AWS settings from the SDK's default configuration chain);
  also available in the command-line tool as `-t dynamodb`.
- `postgresql`:
  - group-management tables (`dismsg_messages`, `dismsg_user_status`, `group_current_members`) for disappearing messages and
    group membership, kept in a separate schema (see `GROUP_MGMT_SCHEMA` below). Queries for kinds 106 / 1404 / 1405, and kind 1059
    with a disappearing-message `k` tag, need the requesting user's pubkey in the context (`ctx.Value("userPubkey")`).
  - schema set-up that only reads the system catalogs when everything already exists, and otherwise runs each missing DDL step in its
    own transaction with a lock timeout, a statement timeout, an advisory lock and retries, so several instances can start at once.
  - tag filters match the tag name as NIP-01 requires: `"#e": ["x"]` matches only events with an `e` tag whose value is `x`. The
    GIN-indexed `tagvalues` column (values of every single-letter tag, without names) still selects the candidates, and the name is
    checked on the stored `tags` column. Existing rows need no migration or reindex. Upstream (and older versions of this fork)
    matched the value under any tag name. The `sqlite3` and `mysql` backends still match by substring of the tags JSON, as upstream.
  - connection-pool sizes and SQL logging configurable through environment variables.
- Leveled logging instead of `fmt.Print*` / the standard `log` package (see [Logging](#logging)); the `dynamodb`, `elasticsearch`
  and `mongo` backends return errors instead of exiting the process.
- The upstream `mmm` package is not included.

## Configuration (environment variables)

Read by the `postgresql` backend; all are optional.

| Variable | Default | Meaning |
|---|---|---|
| `GROUP_MGMT_SCHEMA` | - | Schema of the group-management tables. Must match `[a-z_][a-z0-9_]{0,62}` (start-up panics otherwise). |
| `RELAY_GROUP_SCHEMA` | - | Used when `GROUP_MGMT_SCHEMA` is empty. When both are empty the schema is `moss_api`, the schema of Mosavi-Api-Service, which owns these tables in a Mosavi deployment. Mosavi-Relay-Service resolves the schema with the same precedence. |
| `RELAY_DB_MAX_OPEN_CONNS` | 40 | Maximum open connections. |
| `RELAY_DB_MAX_IDLE_CONNS` | 20 | Maximum idle connections. |
| `RELAY_DB_CONN_MAX_IDLE_SECONDS` | 120 | Idle time before a connection is closed. |
| `RELAY_DB_INIT_LOCK_TIMEOUT_MS` | 5000 | `lock_timeout` of each schema set-up step. |
| `RELAY_DB_INIT_STATEMENT_TIMEOUT_MS` | 60000 | `statement_timeout` of each schema set-up step. |
| `RELAY_DB_INIT_DDL_ATTEMPTS` | 6 | Attempts per step when the lock cannot be taken or a deadlock occurs; start-up fails after the last one. |
| `EVENTSTORE_SQL_LOG` | off | `verbose` / `debug` / `on` / `1` / `true` logs every executed SQL statement (placeholders and the parameter count, never values) at Debug level; the logger must run at debug too. |

## Logging

`PostgresBackend.Logger` (type `eventstore.Logger`: `Debug` / `Info` / `Warn` / `Error(msg string, keysAndValues ...any)`, satisfied by
`*slog.Logger`) receives the backend's lines. When it is nil they go to `slog.Default()`, looked up at each call, so an application that
calls `slog.SetDefault` gets them with its handler and level. The other backends write to `slog.Default()`.

- Error: a database failure the caller cannot see, e.g. a query whose result stream ends early, or a failed primary query in comparison
  mode (the caller receives no events). A cancelled request is logged at Debug, a passed deadline at Warn.
- Warn: query comparison mismatches, a failed secondary comparison query, schema set-up retries, invalid settings that fall back to the default.
- Info: schema set-up at start-up.
- Debug: one line per saved, skipped or replaced event, and the SQL echo.

Lines carry event ids and the `trace_id` / `root_trace_id` of the context, never event content or full public keys; driver errors are
logged without URLs (scheme and host only) and without socket addresses. Errors that are returned to the caller are not logged again.

## Build and test

Requires the Go version declared in `go.mod` and a C toolchain (the `lmdb` and `sqlite3` backends use cgo).

```sh
go build ./...
go test ./...
```

The tests in `postgresql/` and `test/` start an embedded PostgreSQL ([fergusstrange/embedded-postgres](https://github.com/fergusstrange/embedded-postgres),
which downloads the PostgreSQL binaries on first use) on port 5432 (`test/`) and 54329 (`postgresql/`), so those ports must be free. `go test -short` skips the ones in `postgresql/`.

## command-line tool

There is an [`eventstore` command-line tool](cmd/eventstore) that can be used to query these databases directly.

## Trademarks

"Mosavi" and the Mosavi logo are trademarks and are not licensed under the AGPL. If you distribute a
modified version or run it as a public service, use your own name and logo so that it cannot be confused with the
official Mosavi service.

## License

Copyright (C) 2026 Mosavi

Mosavi-Eventstore is licensed under the [GNU Affero General Public License v3.0](LICENSE).
Third-party source code included in this repository is listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
