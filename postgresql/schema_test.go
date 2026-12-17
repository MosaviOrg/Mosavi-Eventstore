package postgresql

import (
	"os"
	"strings"
	"sync"
	"testing"
)

// reset lets every case read the environment variables again (the production path uses sync.Once and reads them only once).
func reset() {
	groupMgmtSchemaOnce = sync.Once{}
	groupMgmtSchemaValue = ""
}

func TestGroupMgmtSchema(t *testing.T) {
	cases := []struct {
		name  string
		group string
		relay string
		want  string
	}{
		{"falls back to the default when neither is set, keeping the existing mosavi production behaviour", "", "", "moss_api"},
		{"GROUP_MGMT_SCHEMA takes effect", "other_api", "", "other_api"},
		{"RELAY_GROUP_SCHEMA is used when it is the only one set", "", "legacy_api", "legacy_api"},
		{"GROUP_MGMT_SCHEMA takes precedence over RELAY_GROUP_SCHEMA", "other_api", "legacy_api", "other_api"},
		{"a blank string is treated as unset", "   ", "", "moss_api"},
		{"surrounding whitespace is trimmed", "  other_api  ", "", "other_api"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			reset()
			t.Setenv("GROUP_MGMT_SCHEMA", c.group)
			t.Setenv("RELAY_GROUP_SCHEMA", c.relay)
			if got := groupMgmtSchema(); got != c.want {
				t.Fatalf("got %q, want %q", got, c.want)
			}
		})
	}
}

// The schema name is concatenated into SQL, so invalid input must blow up at the entry point
// instead of silently falling back -- a fallback would make a configuration error show up as "connected to a different schema".
func TestGroupMgmtSchemaRejectsInjection(t *testing.T) {
	bad := []string{
		`public; DROP TABLE event; --`,
		`"moss_api"`,
		`moss api`,
		`moss-api`,
		`MossAPI`,
		`1abc`,
		strings.Repeat("a", 64),
	}
	for _, v := range bad {
		t.Run(v, func(t *testing.T) {
			reset()
			os.Setenv("GROUP_MGMT_SCHEMA", v)
			defer os.Unsetenv("GROUP_MGMT_SCHEMA")
			defer func() {
				if recover() == nil {
					t.Fatalf("%q should panic instead of being accepted", v)
				}
			}()
			_ = groupMgmtSchema()
		})
	}
}

// Read only once: on the production path, changing the environment variable must not affect the value already resolved.
func TestGroupMgmtSchemaCachedOnce(t *testing.T) {
	reset()
	t.Setenv("GROUP_MGMT_SCHEMA", "other_api")
	first := groupMgmtSchema()
	t.Setenv("GROUP_MGMT_SCHEMA", "other_api")
	if second := groupMgmtSchema(); second != first {
		t.Fatalf("the first result %q should be cached, but got %q", first, second)
	}
}
