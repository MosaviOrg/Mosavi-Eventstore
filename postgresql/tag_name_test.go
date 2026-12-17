package postgresql

import (
	"context"
	"sort"
	"testing"

	"github.com/nbd-wtf/go-nostr"
)

// Tag filters match the tag name (NIP-01) on a real database: a value written
// under #e or #i must not find events that carry it in a p tag. Before, the
// store compared only the values (tagvalues), so naming a channel, group or
// user id under #e / #i read events addressed to it.
func TestTagFilterMatchesTagName(t *testing.T) {
	url := startTestPostgres(t)
	b := newBackend(t, url)
	if err := b.Init(); err != nil {
		t.Fatalf("Init: %v", err)
	}
	ctx := context.Background()

	// fresh test values (not taken from any other source)
	const (
		target  = "5e1f0c9a3b7d42e8a1c6f0b9d3e7a2c45e1f0c9a3b7d42e8a1c6f0b9d3e7a2c4" // a channel / group / user id
		convo   = "c0ffee11c0ffee11c0ffee11c0ffee11c0ffee11c0ffee11c0ffee11c0ffee11" // an i tag value
		gen     = "9a8b7c6d5e4f30219a8b7c6d5e4f30219a8b7c6d5e4f30219a8b7c6d5e4f3021" // a group key
		ref     = "77aa55cc77aa55cc77aa55cc77aa55cc77aa55cc77aa55cc77aa55cc77aa55cc" // an event reference
		author  = "1b2c3d4e5f60718293a4b5c6d7e8f9011b2c3d4e5f60718293a4b5c6d7e8f901"
		someone = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0"
	)
	events := []*nostr.Event{
		{ID: "ev-p", Kind: 4001, Tags: nostr.Tags{{"p", target}}},
		{ID: "ev-e", Kind: 4001, Tags: nostr.Tags{{"e", target, "", "quote"}}},
		{ID: "ev-i", Kind: 104, Tags: nostr.Tags{{"i", convo}, {"p", author}, {"p", someone}}},
		{ID: "ev-gw", Kind: 1059, Tags: nostr.Tags{{"p", gen}, {"k", "3042"}}},
		{ID: "ev-gw-ref", Kind: 1059, Tags: nostr.Tags{{"p", gen}, {"k", "3042"}, {"e", ref}}},
		{ID: "ev-gw-14", Kind: 1059, Tags: nostr.Tags{{"p", gen}, {"k", "14"}}},
		// k values only in other tags: must not match #k
		{ID: "ev-k-decoy", Kind: 1059, Tags: nostr.Tags{{"p", gen}, {"e", "3042"}, {"t", "14"}}},
	}
	for i, ev := range events {
		ev.PubKey = author
		ev.CreatedAt = nostr.Timestamp(1700000000 + i)
		ev.Content = "test"
		ev.Sig = "sig"
		if err := b.SaveEvent(ctx, ev); err != nil {
			t.Fatalf("save %s: %v", ev.ID, err)
		}
	}

	cases := []struct {
		name   string
		filter nostr.Filter
		want   []string
	}{
		{"#e with a p-tag value", nostr.Filter{Kinds: []int{4001}, Tags: nostr.TagMap{"e": {target}}}, []string{"ev-e"}},
		{"#i with a p-tag value", nostr.Filter{Kinds: []int{4001}, Tags: nostr.TagMap{"i": {target}}}, nil},
		{"#e without kinds", nostr.Filter{Tags: nostr.TagMap{"e": {target}}}, []string{"ev-e"}},
		{"#p", nostr.Filter{Kinds: []int{4001}, Tags: nostr.TagMap{"p": {target}}}, []string{"ev-p"}},
		{"#p with an i-tag value", nostr.Filter{Kinds: []int{104}, Tags: nostr.TagMap{"p": {convo}}}, nil},
		{"#i", nostr.Filter{Kinds: []int{104}, Tags: nostr.TagMap{"i": {convo}}}, []string{"ev-i"}},
		{"#i and #p", nostr.Filter{Kinds: []int{104}, Tags: nostr.TagMap{"i": {convo}, "p": {someone}}}, []string{"ev-i"}},
		{"multi-letter tag name", nostr.Filter{Tags: nostr.TagMap{"ee": {target}}}, nil},
		// kind 1059: optimized path (ktag / ptag), with and without another tag
		{"1059 #p #k", nostr.Filter{Kinds: []int{1059}, Tags: nostr.TagMap{"p": {gen}, "k": {"3042"}}}, []string{"ev-gw", "ev-gw-ref"}},
		{"1059 #p #k #e", nostr.Filter{Kinds: []int{1059}, Tags: nostr.TagMap{"p": {gen}, "k": {"3042"}, "e": {ref}}}, []string{"ev-gw-ref"}},
		{"1059 #p two #k", nostr.Filter{Kinds: []int{1059}, Tags: nostr.TagMap{"p": {gen}, "k": {"3042", "14"}}}, []string{"ev-gw", "ev-gw-14", "ev-gw-ref"}},
		{"1059 #p without #k", nostr.Filter{Kinds: []int{1059}, Tags: nostr.TagMap{"p": {gen}}}, []string{"ev-gw", "ev-gw-14", "ev-gw-ref", "ev-k-decoy"}},
		// #k on the generic path (more than one kind)
		{"#k generic path", nostr.Filter{Kinds: []int{1059, 1}, Tags: nostr.TagMap{"k": {"3042"}}}, []string{"ev-gw", "ev-gw-ref"}},
		{"two #k generic path", nostr.Filter{Kinds: []int{1059, 1}, Tags: nostr.TagMap{"k": {"3042", "14"}}}, []string{"ev-gw", "ev-gw-14", "ev-gw-ref"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ch, err := b.QueryEvents(ctx, tc.filter)
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			var got []string
			for ev := range ch {
				got = append(got, ev.ID)
			}
			sort.Strings(got)
			if !equalStrings(got, tc.want) {
				t.Fatalf("query %v = %v, want %v", tc.filter, got, tc.want)
			}
			n, err := b.CountEvents(ctx, tc.filter)
			if err != nil {
				t.Fatalf("count: %v", err)
			}
			if int(n) != len(tc.want) {
				t.Fatalf("count %v = %d, want %d", tc.filter, n, len(tc.want))
			}
		})
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
