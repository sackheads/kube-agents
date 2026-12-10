package hermesbridge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

// The handoff's count of filed cards (#8909) is the board's: the cards the
// task's session filed since the task started, or 0 when the board can't
// say, which leaves the count off.
func TestTheHandoffCountsTheCardsTheBoardShows(t *testing.T) {
	prev := kanbanCardsReader
	t.Cleanup(func() { kanbanCardsReader = prev })
	b := &Bridge{cfg: Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}}
	started := time.Now().Add(-time.Minute)
	var askedSince int64
	var askedSession string
	kanbanCardsReader = func(_ *Bridge, _ context.Context, sessionID string, sinceUnix int64, _ []string) ([]kanbanCardRow, error) {
		askedSession, askedSince = sessionID, sinceUnix
		return []kanbanCardRow{{ID: "t_1"}, {ID: "t_2"}, {ID: "t_3"}}, nil
	}
	if got := b.handoffFiledCards(context.Background(), &activityState{sessionID: "s-1", startedAt: started}); got != 3 {
		t.Fatalf("count = %d, want 3", got)
	}
	if askedSession != "s-1" || askedSince != started.Unix()-kanbanStartGraceSeconds {
		t.Fatalf("board read for %q since %d, want s-1 since the task's start less the grace", askedSession, askedSince)
	}
	kanbanCardsReader = func(*Bridge, context.Context, string, int64, []string) ([]kanbanCardRow, error) {
		return nil, errors.New("store down")
	}
	if got := b.handoffFiledCards(context.Background(), &activityState{sessionID: "s-1", startedAt: started}); got != 0 {
		t.Fatalf("count on a failed read = %d, want 0", got)
	}
	if got := b.handoffFiledCards(context.Background(), &activityState{startedAt: started}); got != 0 {
		t.Fatalf("count with no session = %d, want 0", got)
	}
}
