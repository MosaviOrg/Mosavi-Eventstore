package postgresql

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
)

// groupMgmtSchemaDefault is the fallback value when nothing is configured.
//
// moss_api is the schema of Mosavi-Api-Service, which owns these tables in a Mosavi deployment. This schema name used to be
// hard-coded in this package, so without the environment variables the behaviour is unchanged. Documented in README.md.
const groupMgmtSchemaDefault = "moss_api"

// schemaNamePattern restricts the character set of schema names.
//
// The schema name is concatenated into SQL -- identifiers cannot be bound with placeholders, only interpolated as strings,
// so it must be restricted at the entry point. On a mismatch it panics instead of silently falling back to the default:
// a fallback would make a configuration error show up as "connected to a different schema", which is much harder to diagnose than a failed start.
var schemaNamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

var (
	groupMgmtSchemaOnce  sync.Once
	groupMgmtSchemaValue string
)

// groupMgmtSchema returns the schema that holds the group management tables (dismsg_messages / dismsg_user_status /
// group_current_members).
//
// The precedence is the same as in Mosavi-Relay-Service (main.go); both places share the same names and meaning, so a change in one must be mirrored in the other:
//
//	GROUP_MGMT_SCHEMA → RELAY_GROUP_SCHEMA → moss_api
//
// Background: these table names used to be hard-coded with moss_api. A deployment that reuses the same code with its own
// separate database would get a schema with that fixed name inside its database,
// and it would not be the same place as the schema that GROUP_MGMT_SCHEMA points to on the service side --
// tables would be created at the hard-coded location while the service side assumes another schema, so reads and writes on the two sides would miss each other.
func groupMgmtSchema() string {
	groupMgmtSchemaOnce.Do(func() {
		v := strings.TrimSpace(os.Getenv("GROUP_MGMT_SCHEMA"))
		if v == "" {
			v = strings.TrimSpace(os.Getenv("RELAY_GROUP_SCHEMA"))
		}
		if v == "" {
			v = groupMgmtSchemaDefault
		}
		if !schemaNamePattern.MatchString(v) {
			panic(fmt.Sprintf("eventstore: invalid schema name %q, only [a-z_][a-z0-9_]{0,62} is allowed", v))
		}
		groupMgmtSchemaValue = v
	})
	return groupMgmtSchemaValue
}
