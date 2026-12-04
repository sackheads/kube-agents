package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/gke-labs/kube-agents/a2a/lib"
	"github.com/gke-labs/kube-agents/a2a/usermemory"
)

// startKVUserMemory is a kvUserMemory on an embedded server with the
// user-memory bucket provisioned the way the install does (history 1).
func startKVUserMemory(t *testing.T) (kvUserMemory, jetstream.KeyValue) {
	t.Helper()
	s := startServer(t)
	ctx := context.Background()
	c, err := connectClientTest(ctx, s.ClientURL(), lib.WithName("user-memory-test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	kv, err := c.JetStream().CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: lib.UserMemoryBucket, History: 1})
	if err != nil {
		t.Fatal(err)
	}
	return kvUserMemory{c: c}, kv
}

func personScope(id string) usermemory.Scope {
	return usermemory.Scope{State: usermemory.StateAttributed, UserTag: usermemory.UserTag(id)}
}

var (
	groupScope      = usermemory.Scope{State: usermemory.StateSharedSpace, Reason: usermemory.ReasonGroup}
	wakeScope       = usermemory.Scope{State: usermemory.StateWake, Reason: usermemory.ReasonNoPerson}
	sharedCredScope = usermemory.Scope{State: usermemory.StateUnattributable, Reason: usermemory.ReasonSharedCredential}
	scheduleScope   = usermemory.Scope{State: usermemory.StateUnattended, Reason: usermemory.ReasonNoPerson}
)

func explicit(ref, text string) usermemory.RetainItem {
	return usermemory.RetainItem{Kind: usermemory.WriterExplicit, Ref: ref, Text: text}
}

func noteTexts(notes []usermemory.Note) []string {
	var out []string
	for _, n := range notes {
		out = append(out, n.Text)
	}
	return out
}

// A store with nothing in it yet answers empty, never an error: an error
// marks the turn's memory unreachable.
func TestTheKVStoreAnswersEmptyBeforeAnyWrite(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	if notes, err := s.Recall(ctx, personScope("alice@corp.example"), "anything", 600); err != nil || notes != nil {
		t.Errorf("Recall on an empty store = %v, %v; want nil, nil", notes, err)
	}
	if notes, err := s.List(ctx, personScope("alice@corp.example"), usermemory.TargetPersonal); err != nil || len(notes) != 0 {
		t.Errorf("List on an empty store = %v, %v; want none", notes, err)
	}
	if err := s.ForgetAll(ctx, personScope("alice@corp.example")); err != nil {
		t.Errorf("ForgetAll on an empty store: %v", err)
	}
}

// A person reads their own note and the team's; a group reads the team's
// alone; a wake reads nothing. Each note comes back whole whatever the query.
func TestTheKVStoreRecallsWhatEachScopeMayRead(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	alice, bob := personScope("alice@corp.example"), personScope("bob@corp.example")
	if err := s.Retain(ctx, alice, []usermemory.RetainItem{explicit("t1", "alice is on call for prod-east")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Retain(ctx, bob, []usermemory.RetainItem{explicit("t2", "bob prefers short answers")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Retain(ctx, groupScope, []usermemory.RetainItem{{Kind: usermemory.WriterExplicit, Ref: "t3", Shared: true, Text: "the team's staging cluster is heron-7"}}); err != nil {
		t.Fatal(err)
	}
	notes, err := s.Recall(ctx, alice, "unrelated query", 1)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(noteTexts(notes), "|")
	if !strings.Contains(got, "alice is on call") || !strings.Contains(got, "heron-7") || strings.Contains(got, "bob") {
		t.Errorf("alice recalls %q, want her note and the team's, not bob's", got)
	}
	for _, n := range notes {
		if n.Shared != strings.Contains(n.Text, "heron-7") {
			t.Errorf("note %q has Shared=%v", n.Text, n.Shared)
		}
		if n.ID == "" || n.Saved.IsZero() {
			t.Errorf("note %q has no id or saved time", n.Text)
		}
	}
	group, err := s.Recall(ctx, groupScope, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := noteTexts(group); len(got) != 1 || !strings.Contains(got[0], "heron-7") {
		t.Errorf("a group recalls %v, want the team's note alone", got)
	}
	if wake, err := s.Recall(ctx, wakeScope, "", 0); err != nil || wake != nil {
		t.Errorf("a wake recalls %v, %v; want nothing", wake, err)
	}
}

// What nobody asked to keep is dropped (no extraction step here); a write
// replayed from the same turn replaces rather than duplicates; and entries
// are cleaned the way the Hermes file provider cleaned them.
func TestTheKVStoreKeepsWhatWasAskedOnceAndCleaned(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	alice := personScope("alice@corp.example")
	items := []usermemory.RetainItem{
		{Kind: usermemory.WriterAutoCapture, Ref: "t1", Text: "a raw turn nobody asked to keep"},
		explicit("t1", "keep answers​ short"),
	}
	for i := 0; i < 2; i++ {
		if err := s.Retain(ctx, alice, items); err != nil {
			t.Fatal(err)
		}
	}
	notes, err := s.List(ctx, alice, usermemory.TargetPersonal)
	if err != nil {
		t.Fatal(err)
	}
	if got := noteTexts(notes); len(got) != 1 || got[0] != "keep answers short" {
		t.Errorf("note after a replayed write = %q, want the one explicit entry, cleaned", got)
	}
}

// The gateway's facts sit in a capped ring: past it the oldest go, and an
// entry someone asked for is never among them.
func TestTheKVStoreRingsTheGatewaysFacts(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	alice := personScope("alice@corp.example")
	if err := s.Retain(ctx, alice, []usermemory.RetainItem{explicit("t0", "asked to keep this")}); err != nil {
		t.Fatal(err)
	}
	fact := strings.Repeat("f", 300)
	for i := 0; i < 20; i++ {
		if err := s.Retain(ctx, alice, []usermemory.RetainItem{{Kind: usermemory.WriterGatewayFact, Ref: fmt.Sprintf("fact-%02d", i), Text: fmt.Sprintf("%s %02d", fact, i)}}); err != nil {
			t.Fatal(err)
		}
	}
	notes, err := s.List(ctx, alice, usermemory.TargetPersonal)
	if err != nil {
		t.Fatal(err)
	}
	facts, kept := 0, false
	got := strings.Join(noteTexts(notes), "|")
	for _, n := range notes {
		if n.Text == "asked to keep this" {
			kept = true
			continue
		}
		facts += len(n.Text)
	}
	if !kept {
		t.Error("an explicit entry was evicted by the gateway's facts")
	}
	if facts > kvUserMemoryFactRingCap {
		t.Errorf("facts take %d bytes, over the %d ring", facts, kvUserMemoryFactRingCap)
	}
	if strings.Contains(got, fact+" 00") || !strings.Contains(got, fact+" 19") {
		t.Error("the ring didn't drop the oldest fact first")
	}
}

// An entry someone asked for is never evicted: a write that would overflow
// the note is refused whole, and nothing in the note changes. An entry over
// the per-entry cap is refused too.
func TestTheKVStoreRefusesWhatWontFitRatherThanEvicting(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	alice := personScope("alice@corp.example")
	entry := strings.Repeat("e", kvUserMemoryEntryCap)
	n := 0
	var err error
	for ; n < kvUserMemoryNoteCap/kvUserMemoryEntryCap+2; n++ {
		if err = s.Retain(ctx, alice, []usermemory.RetainItem{explicit(fmt.Sprintf("t%d", n), entry)}); err != nil {
			break
		}
	}
	if !errors.Is(err, errUserMemoryFull) {
		t.Fatalf("filling the note: %v after %d entries, want errUserMemoryFull", err, n)
	}
	notes, _ := s.List(ctx, alice, usermemory.TargetPersonal)
	if len(notes) != n {
		t.Errorf("note holds %d entries after a refused write, want the %d that fit", len(notes), n)
	}
	if err := s.Retain(ctx, personScope("bob@corp.example"), []usermemory.RetainItem{explicit("t", entry+"x")}); !errors.Is(err, errUserMemoryEntryTooLong) {
		t.Errorf("an entry over the cap: %v, want errUserMemoryEntryTooLong", err)
	}
}

// A personal write needs a person; a wake or a profile child writes nothing.
func TestTheKVStoreRefusesWritesTheScopeCantMake(t *testing.T) {
	t.Parallel()
	s, kv := startKVUserMemory(t)
	ctx := context.Background()
	refused := map[string]struct {
		scope usermemory.Scope
		items []usermemory.RetainItem
	}{
		"a personal write from a group":           {groupScope, []usermemory.RetainItem{explicit("t1", "personal fact in a group")}},
		"a shared write from a wake":              {wakeScope, []usermemory.RetainItem{{Kind: usermemory.WriterExplicit, Shared: true, Text: "from a wake"}}},
		"a shared write from a shared credential": {sharedCredScope, []usermemory.RetainItem{{Kind: usermemory.WriterExplicit, Shared: true, Text: "fill the team note"}}},
		"a shared write from a schedule":          {scheduleScope, []usermemory.RetainItem{{Kind: usermemory.WriterExplicit, Shared: true, Text: "from a schedule"}}},
		"a mixed call with one refused item": {groupScope, []usermemory.RetainItem{
			{Kind: usermemory.WriterExplicit, Shared: true, Text: "allowed shared"}, explicit("t2", "refused personal"),
		}},
	}
	for name, tc := range refused {
		if err := s.Retain(ctx, tc.scope, tc.items); !errors.Is(err, usermemory.ErrNotPermitted) {
			t.Errorf("%s: %v, want ErrNotPermitted", name, err)
		}
	}
	if _, err := s.List(ctx, groupScope, usermemory.TargetPersonal); !errors.Is(err, usermemory.ErrNotPermitted) {
		t.Errorf("a personal List from a group: %v, want ErrNotPermitted", err)
	}
	if err := s.Forget(ctx, sharedCredScope, usermemory.TargetShared, []string{"x"}); !errors.Is(err, usermemory.ErrNotPermitted) {
		t.Errorf("a shared Forget from a shared credential: %v, want ErrNotPermitted", err)
	}
	if _, err := s.List(ctx, sharedCredScope, usermemory.TargetShared); err != nil {
		t.Errorf("a shared List from a shared credential (a read): %v", err)
	}
	keys, err := kv.Keys(ctx)
	if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
		t.Fatal(err)
	}
	if len(keys) != 0 {
		t.Errorf("refused writes left keys %v", keys)
	}
}

// Forget removes only ids in the person's own note: an id from anyone
// else's, or one that isn't there, refuses the whole forget. ForgetAll
// removes the person's note and nobody else's.
func TestTheKVStoreForgetsOnlyThePersonsOwn(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	alice, bob := personScope("alice@corp.example"), personScope("bob@corp.example")
	if err := s.Retain(ctx, alice, []usermemory.RetainItem{explicit("t1", "one"), explicit("t2", "two")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Retain(ctx, bob, []usermemory.RetainItem{explicit("t9", "bob's")}); err != nil {
		t.Fatal(err)
	}
	aliceNotes, _ := s.List(ctx, alice, usermemory.TargetPersonal)
	bobNotes, _ := s.List(ctx, bob, usermemory.TargetPersonal)
	if err := s.Forget(ctx, alice, usermemory.TargetPersonal, []string{aliceNotes[0].ID, bobNotes[0].ID}); !errors.Is(err, errUserMemoryUnknownID) {
		t.Errorf("forgetting another person's id: %v, want errUserMemoryUnknownID", err)
	}
	if after, _ := s.List(ctx, alice, usermemory.TargetPersonal); len(after) != 2 {
		t.Errorf("a refused forget removed entries: %v", noteTexts(after))
	}
	if err := s.Forget(ctx, alice, usermemory.TargetPersonal, []string{aliceNotes[0].ID}); err != nil {
		t.Fatal(err)
	}
	if after, _ := s.List(ctx, alice, usermemory.TargetPersonal); len(after) != 1 || after[0].Text != "two" {
		t.Errorf("after forgetting one: %v", noteTexts(after))
	}
	if err := s.Forget(ctx, alice, usermemory.TargetPersonal, nil); err != nil {
		t.Errorf("an empty forget: %v", err)
	}
	if err := s.ForgetAll(ctx, alice); err != nil {
		t.Fatal(err)
	}
	if after, _ := s.List(ctx, alice, usermemory.TargetPersonal); len(after) != 0 {
		t.Errorf("after ForgetAll: %v", noteTexts(after))
	}
	if after, _ := s.List(ctx, bob, usermemory.TargetPersonal); len(after) != 1 {
		t.Error("ForgetAll reached another person's note")
	}
}

// The team's note is edited one id at a time by a scope that may write it,
// and listed by any scope that recalls it.
func TestTheKVStoreEditsTheTeamNoteOneIDAtATime(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	if err := s.Retain(ctx, groupScope, []usermemory.RetainItem{{Kind: usermemory.WriterExplicit, Ref: "t1", Shared: true, Text: "team fact one"}, {Kind: usermemory.WriterExplicit, Ref: "t2", Shared: true, Text: "team fact two"}}); err != nil {
		t.Fatal(err)
	}
	notes, err := s.List(ctx, sharedCredScope, usermemory.TargetShared)
	if err != nil || len(notes) != 2 || !notes[0].Shared {
		t.Fatalf("shared List = %v, %v; want both team notes, marked shared", noteTexts(notes), err)
	}
	if err := s.Forget(ctx, personScope("alice@corp.example"), usermemory.TargetShared, []string{notes[0].ID}); err != nil {
		t.Fatal(err)
	}
	if after, _ := s.List(ctx, groupScope, usermemory.TargetShared); len(after) != 1 || after[0].Text != "team fact two" {
		t.Errorf("team note after one forget: %v", noteTexts(after))
	}
}

// Concurrent writers are the store's to settle: every write from parallel
// turns lands, none overwritten by another's stale read.
func TestTheKVStoreSettlesConcurrentWriters(t *testing.T) {
	t.Parallel()
	s, _ := startKVUserMemory(t)
	ctx := context.Background()
	alice := personScope("alice@corp.example")
	const writers = 4
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- s.Retain(ctx, alice, []usermemory.RetainItem{explicit(fmt.Sprintf("turn-%d", i), fmt.Sprintf("fact %d", i))})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("a concurrent write failed: %v", err)
		}
	}
	if notes, _ := s.List(ctx, alice, usermemory.TargetPersonal); len(notes) != writers {
		t.Errorf("note holds %d entries after %d concurrent writes: %v", len(notes), writers, noteTexts(notes))
	}
}

// A note that doesn't decode is an error, not an empty note, so the next
// write can't erase it; and the error carries none of the value.
func TestTheKVStoreDoesntOverwriteANoteItCantRead(t *testing.T) {
	t.Parallel()
	s, kv := startKVUserMemory(t)
	ctx := context.Background()
	alice := personScope("alice@corp.example")
	const garbage = "not json: secret-ish words"
	if _, err := kv.Put(ctx, kvUserMemoryKey(alice.UserTag), []byte(garbage)); err != nil {
		t.Fatal(err)
	}
	err := s.Retain(ctx, alice, []usermemory.RetainItem{explicit("t1", "new")})
	if err == nil {
		t.Fatal("a write over an undecodable note succeeded")
	}
	if strings.Contains(err.Error(), "secret-ish") {
		t.Errorf("the error carries the stored value: %v", err)
	}
	entry, _ := kv.Get(ctx, kvUserMemoryKey(alice.UserTag))
	if string(entry.Value()) != garbage {
		t.Error("the undecodable note was overwritten")
	}
}
