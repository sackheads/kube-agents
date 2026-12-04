package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/gke-labs/kube-agents/a2a/lib"
	"github.com/gke-labs/kube-agents/a2a/usermemory"
)

// kvUserMemory is per-user memory kept in the gateway's own KV bucket
// (lib.UserMemoryBucket), for installs that keep memory in files rather than
// Hindsight. Each person has one note, and the team one shared note. Each
// note is a list of entries loaded whole on every recall, the way the Hermes
// file provider loads a person's file.
//
// There's no extraction step, so a raw turn kept without anyone asking
// (usermemory.WriterAutoCapture) is dropped. What's kept is what the model
// chose to remember and the gateway's own facts, which sit in a capped ring
// so they never crowd out an entry someone asked for. An entry someone asked
// for is never evicted: a write that would overflow the note is refused with
// errUserMemoryFull, and the gateway says it couldn't save it.
type kvUserMemory struct {
	c *lib.Client
}

var _ usermemory.Store = kvUserMemory{}

const (
	// kvUserMemoryNoteCap bounds the text of one note's entries together, in
	// bytes. It's the userMemory part's own budget, so a whole note always
	// fits one turn's part.
	kvUserMemoryNoteCap = lib.UserMemoryTextCap
	// kvUserMemoryEntryCap bounds one entry's text, in bytes: an entry over
	// the part's per-item cap would never reach the model, so it's refused
	// rather than kept.
	kvUserMemoryEntryCap = lib.UserMemoryItemTextCap
	// kvUserMemoryFactRingCap bounds the gateway's own facts within a note,
	// in bytes; past it the oldest go first.
	kvUserMemoryFactRingCap = 2048
	// kvUserMemoryWriteAttempts bounds a write's revision races: each loss
	// re-reads the note and applies the change again.
	kvUserMemoryWriteAttempts = 5
	// kvUserMemoryVersion is the note format's version.
	kvUserMemoryVersion = 1
	// kvUserMemoryKeyPrefix keys a person's note: user.<token>, the token
	// being their user tag mapped onto one KV token.
	kvUserMemoryKeyPrefix = "user."
	// kvUserMemorySharedKey keys the team's note.
	kvUserMemorySharedKey = "shared"
	// kvUserMemoryIDBytes is how much of the id hash an entry's id keeps,
	// in bytes, within lib.UserMemoryItemIDMax once hex-encoded.
	kvUserMemoryIDBytes = 6
)

var (
	// errUserMemoryFull refuses a write that would overflow a note. It
	// carries no text.
	errUserMemoryFull = errors.New("user memory note is full")
	// errUserMemoryEntryTooLong refuses an entry over kvUserMemoryEntryCap.
	errUserMemoryEntryTooLong = errors.New("user memory entry is over the per-entry cap")
	// errUserMemoryUnknownID refuses a forget naming an id the person's note
	// doesn't hold.
	errUserMemoryUnknownID = errors.New("user memory id not in this person's note")
)

// kvUserMemoryNote is one note as stored.
type kvUserMemoryNote struct {
	Version int                 `json:"v"`
	Entries []kvUserMemoryEntry `json:"entries"`
}

type kvUserMemoryEntry struct {
	ID    string                `json:"id"`
	Kind  usermemory.WriterKind `json:"kind"`
	Ref   string                `json:"ref,omitempty"`
	Saved time.Time             `json:"saved"`
	Text  string                `json:"text"`
}

// kvUserMemoryKey maps a user tag onto its note's key, one KV token. A tag
// is already "user:" plus a sanitized id with its own digest (UserTag), so
// only the prefix's ':' falls outside the token charset; mapping every such
// character to '_' is one fixed substitution, and distinct tags stay
// distinct.
func kvUserMemoryKey(userTag string) string {
	return kvUserMemoryKeyPrefix + strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		}
		return '_'
	}, userTag)
}

// kvUserMemoryEntryID is an entry's stable id: the same writer, turn and
// position always name the same entry, so a replayed write replaces it.
func kvUserMemoryEntryID(kind usermemory.WriterKind, ref string, n int) string {
	sum := sha256.Sum256([]byte(string(kind) + "\x00" + ref + "\x00" + strconv.Itoa(n)))
	return hex.EncodeToString(sum[:kvUserMemoryIDBytes])
}

func (s kvUserMemory) kv(ctx context.Context) (jetstream.KeyValue, error) {
	return s.c.KV(ctx, lib.UserMemoryBucket)
}

// read returns the note under key and its revision; a key never written is
// an empty note at revision 0. A value that doesn't decode is an error, not
// an empty note: treating it as empty would let the next write erase it.
func (s kvUserMemory) read(ctx context.Context, kv jetstream.KeyValue, key string) (kvUserMemoryNote, uint64, error) {
	entry, err := kv.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return kvUserMemoryNote{Version: kvUserMemoryVersion}, 0, nil
	}
	if err != nil {
		return kvUserMemoryNote{}, 0, fmt.Errorf("user memory read: %w", err)
	}
	var note kvUserMemoryNote
	if err := json.Unmarshal(entry.Value(), &note); err != nil {
		return kvUserMemoryNote{}, 0, errors.New("user memory note doesn't decode")
	}
	return note, entry.Revision(), nil
}

// update applies change to the note under key with revision compare-and-set,
// re-reading and re-applying on a lost race. change returns false to write
// nothing. An empty note after the change deletes the key.
func (s kvUserMemory) update(ctx context.Context, key string, change func(*kvUserMemoryNote) (bool, error)) error {
	kv, err := s.kv(ctx)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < kvUserMemoryWriteAttempts; attempt++ {
		note, rev, err := s.read(ctx, kv, key)
		if err != nil {
			return err
		}
		write, err := change(&note)
		if err != nil || !write {
			return err
		}
		switch {
		case len(note.Entries) == 0 && rev == 0:
			return nil
		case len(note.Entries) == 0:
			err = kv.Delete(ctx, key, jetstream.LastRevision(rev))
		default:
			note.Version = kvUserMemoryVersion
			data, merr := json.Marshal(note)
			if merr != nil {
				return merr
			}
			if rev == 0 {
				_, err = kv.Create(ctx, key, data)
			} else {
				_, err = kv.Update(ctx, key, data, rev)
			}
		}
		if err == nil {
			return nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) && !isRevisionConflict(err) {
			return fmt.Errorf("user memory write: %w", err)
		}
	}
	return errors.New("user memory write lost every revision race")
}

// Recall returns the whole of every note scope may read: the person's and
// the team's when attributed, the team's alone in the shared states, and
// nothing for a wake or a profile child. The query and the token hint are
// ignored, since a note is loaded whole.
func (s kvUserMemory) Recall(ctx context.Context, scope usermemory.Scope, _ string, _ int) ([]usermemory.Note, error) {
	tags := scope.RecallTags()
	if len(tags) == 0 {
		return nil, nil
	}
	kv, err := s.kv(ctx)
	if err != nil {
		return nil, err
	}
	var notes []usermemory.Note
	for _, tag := range tags {
		key, shared := kvUserMemorySharedKey, true
		if tag != usermemory.SharedTag {
			key, shared = kvUserMemoryKey(tag), false
		}
		note, _, err := s.read(ctx, kv, key)
		if err != nil {
			return nil, err
		}
		for _, e := range note.Entries {
			notes = append(notes, usermemory.Note{ID: e.ID, Shared: shared, Saved: e.Saved, Text: e.Text})
		}
	}
	return notes, nil
}

// Retain files items under scope: the shared ones in the team's note, the
// rest in the person's. Auto-captured turns are dropped. Each note's change
// is all or nothing: one entry that won't fit refuses the note's whole
// write.
func (s kvUserMemory) Retain(ctx context.Context, scope usermemory.Scope, items []usermemory.RetainItem) error {
	var personal, shared []kvUserMemoryEntry
	seen := map[string]int{}
	now := time.Now().UTC()
	for _, it := range items {
		if it.Kind == usermemory.WriterAutoCapture {
			continue
		}
		text := usermemory.SanitizeEntry(it.Text)
		if text == "" {
			continue
		}
		if len(text) > kvUserMemoryEntryCap {
			return errUserMemoryEntryTooLong
		}
		slot := string(it.Kind) + "\x00" + it.Ref
		n := seen[slot]
		seen[slot]++
		e := kvUserMemoryEntry{ID: kvUserMemoryEntryID(it.Kind, it.Ref, n), Kind: it.Kind, Ref: it.Ref, Saved: now, Text: text}
		if it.Shared {
			shared = append(shared, e)
		} else {
			personal = append(personal, e)
		}
	}
	// Refuse before writing anything, so a call that mixes a permitted and a
	// refused item changes neither note.
	if (len(personal) > 0 && !scope.Personal()) || (len(shared) > 0 && !scope.MayWriteShared()) {
		return usermemory.ErrNotPermitted
	}
	if len(personal) > 0 {
		if err := s.update(ctx, kvUserMemoryKey(scope.UserTag), kvUserMemoryMerge(personal)); err != nil {
			return err
		}
	}
	if len(shared) > 0 {
		if err := s.update(ctx, kvUserMemorySharedKey, kvUserMemoryMerge(shared)); err != nil {
			return err
		}
	}
	return nil
}

// kvUserMemoryMerge replaces entries by id and appends the new ones, trims
// the gateway's facts to their ring, and refuses a note past its cap.
func kvUserMemoryMerge(add []kvUserMemoryEntry) func(*kvUserMemoryNote) (bool, error) {
	return func(note *kvUserMemoryNote) (bool, error) {
		for _, e := range add {
			replaced := false
			for i := range note.Entries {
				if note.Entries[i].ID == e.ID {
					note.Entries[i], replaced = e, true
					break
				}
			}
			if !replaced {
				note.Entries = append(note.Entries, e)
			}
		}
		facts := 0
		for _, e := range note.Entries {
			if e.Kind == usermemory.WriterGatewayFact {
				facts += len(e.Text)
			}
		}
		for i := 0; facts > kvUserMemoryFactRingCap && i < len(note.Entries); {
			if note.Entries[i].Kind != usermemory.WriterGatewayFact {
				i++
				continue
			}
			facts -= len(note.Entries[i].Text)
			note.Entries = append(note.Entries[:i], note.Entries[i+1:]...)
		}
		total := 0
		for _, e := range note.Entries {
			total += len(e.Text)
		}
		if total > kvUserMemoryNoteCap {
			return false, errUserMemoryFull
		}
		return true, nil
	}
}

// List returns every entry in target's note: the person's needs a person,
// and the team's only a scope that recalls it, since listing is a read.
func (s kvUserMemory) List(ctx context.Context, scope usermemory.Scope, target usermemory.Target) ([]usermemory.Note, error) {
	key, shared, ok := kvUserMemoryTarget(scope, target, false)
	if !ok {
		return nil, usermemory.ErrNotPermitted
	}
	kv, err := s.kv(ctx)
	if err != nil {
		return nil, err
	}
	note, _, err := s.read(ctx, kv, key)
	if err != nil {
		return nil, err
	}
	notes := make([]usermemory.Note, 0, len(note.Entries))
	for _, e := range note.Entries {
		notes = append(notes, usermemory.Note{ID: e.ID, Shared: shared, Saved: e.Saved, Text: e.Text})
	}
	return notes, nil
}

// kvUserMemoryTarget is target's note key for scope, whether it's the
// team's, and whether scope may reach it: to read (write false) the person's
// note needs a person and the team's a scope that recalls it; to change it
// the team's needs MayWriteShared.
func kvUserMemoryTarget(scope usermemory.Scope, target usermemory.Target, write bool) (key string, shared, ok bool) {
	switch target {
	case usermemory.TargetPersonal:
		return kvUserMemoryKey(scope.UserTag), false, scope.Personal()
	case usermemory.TargetShared:
		if write {
			return kvUserMemorySharedKey, true, scope.MayWriteShared()
		}
		for _, tag := range scope.RecallTags() {
			if tag == usermemory.SharedTag {
				return kvUserMemorySharedKey, true, true
			}
		}
		return kvUserMemorySharedKey, true, false
	}
	return "", false, false
}

// Forget removes the entries with these ids from target's note. A person's
// note is their own key, so an id from anyone else's can't match; any id
// the note doesn't hold refuses the whole forget, with nothing removed.
func (s kvUserMemory) Forget(ctx context.Context, scope usermemory.Scope, target usermemory.Target, ids []string) error {
	key, _, ok := kvUserMemoryTarget(scope, target, true)
	if !ok {
		return usermemory.ErrNotPermitted
	}
	if len(ids) == 0 {
		return nil
	}
	return s.update(ctx, key, func(note *kvUserMemoryNote) (bool, error) {
		drop := map[string]bool{}
		for _, id := range ids {
			drop[id] = true
		}
		kept := note.Entries[:0:0]
		for _, e := range note.Entries {
			if drop[e.ID] {
				delete(drop, e.ID)
				continue
			}
			kept = append(kept, e)
		}
		if len(drop) > 0 {
			return false, errUserMemoryUnknownID
		}
		note.Entries = kept
		return true, nil
	})
}

// ForgetAll removes the person's whole note. The team's note has no such
// form: its entries go one id at a time.
func (s kvUserMemory) ForgetAll(ctx context.Context, scope usermemory.Scope) error {
	if !scope.Personal() {
		return usermemory.ErrNotPermitted
	}
	return s.update(ctx, kvUserMemoryKey(scope.UserTag), func(note *kvUserMemoryNote) (bool, error) {
		note.Entries = nil
		return true, nil
	})
}
