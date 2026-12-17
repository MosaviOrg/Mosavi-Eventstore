package postgresql

import (
	"context"

	"github.com/nbd-wtf/go-nostr"
)

func (b *PostgresBackend) ReplaceEvent(ctx context.Context, evt *nostr.Event) error {
	// Internally calls SaveEvents directly (keeps the semantics, simplifies branching)
	return b.SaveEvents(ctx, []*nostr.Event{evt})
}
