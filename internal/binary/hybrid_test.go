package binary

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/nbd-wtf/go-nostr"
)

// A truncated record makes Unmarshal recover from a panic; the returned error may be logged, so it must carry only
// the shortened author key.
func TestUnmarshalErrorMasksPubkey(t *testing.T) {
	data := make([]byte, 100) // shorter than the 136-byte header
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	full := hex.EncodeToString(data[32:64])
	var evt nostr.Event
	err := Unmarshal(data, &evt)
	if err == nil {
		t.Fatal("truncated record must fail")
	}
	if strings.Contains(err.Error(), full) {
		t.Fatalf("full pubkey in error: %v", err)
	}
	if !strings.Contains(err.Error(), full[:4]+"..."+full[len(full)-4:]) {
		t.Fatalf("shortened pubkey missing: %v", err)
	}
}
