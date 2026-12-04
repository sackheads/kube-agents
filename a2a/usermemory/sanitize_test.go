package usermemory

import (
	"encoding/json"
	"os"
	"testing"
)

const goldenEntries = "testdata/memory_entries.json"

// A file-mode store keeps entries cleaned the way the Hermes file provider
// cleaned the files they're imported from, so an entry reads the same on
// either side and a smuggled character or delimiter is stopped on both.
// testdata/memory_entries.json is sanitize_memory_entry's output
// (agents/chat/scripts/test_multiuser_memory.py holds the Python side to the
// same file).
func TestSanitizeEntryMatchesTheHermesProviderByteForByte(t *testing.T) {
	raw, err := os.ReadFile(goldenEntries)
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Input     string `json:"input"`
		Sanitized string `json:"sanitized"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no golden cases")
	}
	for _, c := range cases {
		if got := SanitizeEntry(c.Input); got != c.Sanitized {
			t.Errorf("SanitizeEntry(%q) = %q, want %q", c.Input, got, c.Sanitized)
		}
	}
}
