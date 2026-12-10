package gateway

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kube-agents/a2a/lib"
)

// The held wake (#8909). A session turn that delegated to platform, where
// platform handed the work to Cluster Agent cards, gets platform's terminal
// at once: on a chat route the hermes-bridge ends the task at its
// acknowledgement and each card reports into the conversation later,
// through chat.notify (hermes-bridge waitsForCardsInTurn). Waking the
// session on that terminal hands it the acknowledgement as the result, and
// it answers without the reports. So the gateway holds the wake on the
// session record and starts it when the cards have reported: as many
// report posts (lib.NotifyRequest.Report) as the handoff says the task
// filed (lib.HandoffFiled), or the first one when the handoff carries no
// count (an older bridge), or a report whose AnswerTo says it settled the
// ask's plan (Slack with KAGE_SLACK_UX, where the kanban notifier tracks
// plans). Past heldWakeHold the wake starts with what came, saying how many
// of how many arrived.
//
// Only a report that may be the child's counts (matchHeldWakeReport): one
// naming the child (reply_to, on the console and inject routes), or naming
// no task on a chat route, where the bridge records none, unless its plan
// key is bound to another chain. A report that names no task can't be told
// from another card's that lands in the same thread, so a wake any such
// report counted toward may not delegate. A report that lands before the
// child's terminal is relayed is kept for a short window, keyed by the
// child it names (earlyCardReports).
//
// A human turn drops the held wake: the person has moved on, and the cards'
// reports still post on their own. On a chat route that is all it does; a
// chain behind a door also hears its end (observeChildEnd), as one with no
// wake does. An older gateway after a rollback ignores the field, and its
// next write of the record drops it.
//
// Redaction is upstream of this path: the reports reach the gateway already
// posted into the conversation, as the platform's and the worker's own
// scrubs left them. The wake fences and caps them as it does a child's
// result (fenceWakeBody) and redacts nothing further.

// HeldWake is what a held wake needs to start later: the child whose
// terminal it follows, that terminal's outcome as the wake would have read
// it, when it was held and until when, how many cards the child filed (0
// when the handoff did not say), how many reports have counted, the reports
// themselves (bounded), and whether any counted report named no task.
type HeldWake struct {
	Child        string        `json:"child"`
	State        lib.TaskState `json:"state"`
	Turns        []string      `json:"turns,omitempty"`
	Result       string        `json:"result,omitempty"`
	Reason       string        `json:"reason,omitempty"`
	ResultPosted bool          `json:"resultPosted,omitempty"`
	Since        time.Time     `json:"since"`
	Until        time.Time     `json:"until"`
	Filed        int           `json:"filed,omitempty"`
	Received     int           `json:"received,omitempty"`
	Reports      []string      `json:"reports,omitempty"`
	Untied       bool          `json:"untied,omitempty"`
}

// heldWakeCap bounds how long a wake is held for its cards' reports. The
// cards' own deadline is not the gateway's to read (the bridge gives a
// platform task up to two hours), and a conversation held that long answers
// nobody: thirty minutes is also the gateway's default task deadline, the
// longest it otherwise waits on a task, and past it the reports post on
// their own.
const heldWakeCap = 30 * time.Minute

// heldWakeReportsMax bounds the reports a held wake keeps on the record. The
// wake's text is capped anyway (fenceWakeBody); this keeps a plan with many
// cards from growing the record without bound. Received still counts past
// it.
const heldWakeReportsMax = 8

// heldWakeEarlyWindow is how long a report that names a child whose terminal
// has not been relayed yet is kept for that child's held wake: the relay
// lags the notify route by seconds, or by a restart's replay.
const heldWakeEarlyWindow = 2 * time.Minute

// heldWakeHold is how long a wake is held: the gateway's task deadline,
// capped at heldWakeCap.
func (g *Gateway) heldWakeHold() time.Duration {
	if d := g.cfg.TaskDeadline; d > 0 && d < heldWakeCap {
		return d
	}
	return heldWakeCap
}

// holdsWake reports whether the wake that follows a child's terminal is held
// for its cards' reports rather than started: a completed child whose work
// went to cards (cardsPending or handedOff), on a conversation where the
// child ended at its acknowledgement (cardsReportInTurn says where it did
// not).
func holdsWake(conversation string, state lib.TaskState, toCards bool) bool {
	return state == lib.StateCompleted && toCards && !cardsReportInTurn(conversation)
}

// cardsReportInTurn mirrors the hermes-bridge's waitsForCardsInTurn: on a
// console (or MCP) conversation, or the A2A door's, the bridge holds the
// task open while its cards run and ends it with their answer, so the
// child's result is already the report and its wake starts at once. Every
// other route ends the task at the acknowledgement and the cards report
// later, through chat.notify.
func cardsReportInTurn(conversation string) bool {
	return isConsoleConversation(conversation) || strings.HasPrefix(conversation, a2aKeyPrefix)
}

// heldWakeComplete reports whether held has every report it waits for: as
// many as the child filed, or one when the handoff gave no count.
func heldWakeComplete(held *HeldWake) bool {
	want := held.Filed
	if want <= 0 {
		want = 1
	}
	return held.Received >= want
}

// countHeldWakeReport counts one report toward held, keeping its text
// within the bounds.
func countHeldWakeReport(held *HeldWake, report string, untied bool) {
	held.Received++
	if untied {
		held.Untied = true
	}
	report = strings.TrimSpace(report)
	if report == "" || len(held.Reports) >= heldWakeReportsMax {
		return
	}
	if len(report) > lib.DelegateTextCap {
		report = truncateRunes(report, lib.DelegateTextCap-len("…"))
	}
	held.Reports = append(held.Reports, report)
}

// holdWake records the wake on rec instead of starting it, with filed the
// handoff's count of the cards the child filed. Called under the session
// lock, where wakeSession would have been; the caller writes the record
// back. Reports the child's cards posted before this terminal was relayed
// count now, and when they are all there the wake starts here, as
// wakeSession would have. A wake already held is replaced: one wake follows
// one child, and a newer child's end is the one the session now owes an
// answer for.
func (g *Gateway) holdWake(ctx context.Context, rec *SessionRecord, child TaskRef, state lib.TaskState, turns []string, result, reason string, resultPosted bool, filed int) {
	now := time.Now().UTC()
	if prev := rec.HeldWake; prev != nil && prev.Child != child.ID {
		g.log.Info("held wake replaced by a newer child's", "conversation", rec.Key, "previous", prev.Child, "child", child.ID)
	}
	held := &HeldWake{
		Child: child.ID, State: state, Turns: turns, Result: result, Reason: reason,
		ResultPosted: resultPosted, Since: now, Until: now.Add(g.heldWakeHold()), Filed: max(filed, 0),
	}
	rec.HeldWake = held
	for _, early := range g.earlyReports.take(rec.Key, child.ID) {
		countHeldWakeReport(held, early, false)
	}
	g.log.Info("wake held for the cards' reports", "conversation", rec.Key, "child", child.ID,
		"filed", held.Filed, "early", held.Received, "until", held.Until)
	if heldWakeComplete(held) {
		rec.HeldWake = nil
		g.fireHeldWake(ctx, rec, held, false, !held.Untied)
	}
}

// dropHeldWake clears a held wake, logging why. On a chat route that is all:
// the cards are still running and their reports post on their own, so the
// ask's mark and the chain stay as they are. A chain whose answer goes to a
// program behind a door hears its end, as one with no wake does
// (observeChildEnd), since nothing else will end its root. It reports
// whether there was one; the caller writes the record.
func (g *Gateway) dropHeldWake(rec *SessionRecord, why string) bool {
	held := rec.HeldWake
	if held == nil {
		return false
	}
	g.log.Info("held wake dropped", "conversation", rec.Key, "child", held.Child, "why", why)
	rec.HeldWake = nil
	child, ok := rec.TaskRefFor(held.Child)
	if !ok {
		return true
	}
	if root, ok := rec.TaskRefFor(child.rootID()); ok && wakeToDoor(&root) {
		g.observeChildEnd(rec, child, held.State, TerminalFromExecutor, held.Reason, why)
	}
	return true
}

// reportMatch is how surely a conversation notify reports on a held wake's
// child. A report's text is untrusted, and a notify into a conversation is
// not only the card's: so only a report tied to the child may count toward
// a wake that can delegate.
type reportMatch int

const (
	// reportNotThisChild: it names another task, or a plan bound to another
	// chain. It changes nothing.
	reportNotThisChild reportMatch = iota
	// reportUntied names no task and no plan bound to a chain: a chat
	// thread's card report (the bridge records a task id on a console or
	// inject route only, hermes-bridge routeForWith). It counts, and the
	// wake it starts may not delegate.
	reportUntied
	// reportTied names the child (reply_to, on the console and inject
	// routes), or a plan key bound to the child's chain (notifyChainIndex).
	reportTied
)

// matchHeldWakeReport says how surely a report with replyTo and answerTo
// reports on rec's held wake.
func matchHeldWakeReport(rec *SessionRecord, replyTo, answerTo string) reportMatch {
	held := rec.HeldWake
	if held == nil {
		return reportNotThisChild
	}
	if replyTo != "" {
		if replyTo == held.Child {
			return reportTied
		}
		return reportNotThisChild
	}
	if i := rec.notifyChainIndex(answerTo); i >= 0 {
		child, ok := rec.TaskRefFor(held.Child)
		if ok && rec.Tasks[i].rootID() == child.rootID() {
			return reportTied
		}
		return reportNotThisChild
	}
	return reportUntied
}

// claimHeldWake takes rec's held wake off the record and writes that, with
// the revision rec was read at (#8836), before anything starts: a write that
// loses to another writer (a human turn, another replica) starts nothing,
// and one that wins means no later pass finds the same held wake to start
// again. The caller holds the session lock and writes rec again after.
func (g *Gateway) claimHeldWake(ctx context.Context, rec *SessionRecord) (*HeldWake, bool) {
	held := rec.HeldWake
	if held == nil {
		return nil, false
	}
	rec.HeldWake = nil
	if err := g.reg.Put(ctx, rec); err != nil {
		g.log.Warn("held wake not started: the record changed under it", "conversation", rec.Key, "child", held.Child, "err", err)
		return nil, false
	}
	return held, true
}

// fireHeldWake starts held, whose child is on rec. Called under the session
// lock; the caller writes the record back. When no wake starts it announces
// the chain's end as wakeSession's callers do.
func (g *Gateway) fireHeldWake(ctx context.Context, rec *SessionRecord, held *HeldWake, timedOut, tied bool) {
	child, ok := rec.TaskRefFor(held.Child)
	if !ok {
		g.log.Warn("held wake dropped: its child is no longer on the record", "conversation", rec.Key, "child", held.Child)
		return
	}
	if woken, why := g.startHeldWake(ctx, rec, child, held, timedOut, tied); !woken {
		g.observeChildEnd(rec, child, held.State, TerminalFromExecutor, held.Reason, why)
	}
}

// startHeldWake is wakeSession for a held wake: the same refusals, then the
// held wake's text in place of wakeText's.
func (g *Gateway) startHeldWake(ctx context.Context, rec *SessionRecord, child TaskRef, held *HeldWake, timedOut, tied bool) (bool, string) {
	log := g.log.With("child", child.ID, "conversation", rec.Key, "timedOut", timedOut)
	if child.Canceled {
		log.Info("no wake: the child was stopped by its requester")
		return false, ""
	}
	if rec.ActiveTask != nil {
		log.Info("no wake: another task holds the conversation", "active", rec.ActiveTask.TaskID)
		return false, "another task holds the conversation"
	}
	parent, authority, why, ok := g.wakeParent(rec, child, log)
	if !ok {
		return false, why
	}
	// With the reports in, none is still to come, so the wake may delegate
	// as any wake may (#6861), when every report counted was tied to the
	// child: an untied one may be another notify's, so its wake may not. A
	// wake whose hold ran out is still owed reports, so it may not either
	// (#2819).
	mayDelegate := tied && g.wakeMayDelegate(parent, child, timedOut)
	full := wakeNeedsFullAnswer(&parent, held.ResultPosted)
	text := heldWakeText(child.ID, parent.Request, held, timedOut, g.heldWakeHold(), full, mayDelegate)
	var steered TaskRef
	steered.carrySteerAuthors(parent)
	steered.carrySteerAuthors(child)
	log.Info("held wake starting", "filed", held.Filed, "received", held.Received, "tied", tied)
	return g.startWake(ctx, rec, child, parent, authority, steered, text, mayDelegate, log)
}

// The held wake's lines and guides. In a chat the cards' reports are posted
// above, so the wake answers from them without pasting them again, except
// where the format the person asked for quotes them (#8908: a format whose
// lines copy the report's cells loses them to a plain "don't repeat").
// Behind a door the person sees only the reply, so the wake gives the whole
// answer, as wakeReplyGuideDoor says. A wake whose hold ran out says how
// many reports came of how many were filed, so a partial answer reads as
// one.
const (
	heldWakeArrived      = "It handed the work to a Cluster Agent card, and the card's report is posted in this conversation."
	heldWakeArrivedMany  = "It handed the work to %d Cluster Agent cards, and their reports are posted in this conversation."
	heldWakeGuideChat    = "Answer the person's question from the report, in the format they asked for; where that format quotes the report, quote it. Otherwise don't repeat the report: refer to it (\"the report above\"). If the report doesn't answer the question, say what is missing."
	heldWakeTimedOutFmt  = "It handed the work to a Cluster Agent card, and no report from that card arrived within %d minutes. It may still post in this conversation on its own."
	heldWakePartialFmt   = "It handed the work to %d Cluster Agent cards, and %d of %d card reports arrived within %d minutes. The rest may still post in this conversation on their own."
	heldWakeGuideLate    = "Tell the person in one plain line that the card's report hasn't arrived yet and will post here when it does. Answer only what you can from what is above; don't guess the rest."
	heldWakeGuidePartial = "Answer only what the reports above cover, in the format the person asked for, and say in one plain line that the answer is partial: %d of %d card reports arrived, and the rest will post here when they do."
)

// heldWakeText is a held wake's text: the person's ask fenced as wakeText
// fences it, the line saying what became of the cards, the reports fenced
// as delegated data (the platform's acknowledgement is not among them: it
// is not the result), and the guide.
func heldWakeText(childID, ask string, held *HeldWake, timedOut bool, hold time.Duration, fullAnswer, mayDelegate bool) string {
	var text string
	if ask = strings.TrimSpace(ask); ask != "" {
		ask = capAsk(breakBacktickRuns(ask, wakeFenceMax-1))
		fence := wakeFence(ask)
		text = wakeAskLabel + "\n" + fence + "\n" + ask + "\n" + fence + "\n" +
			fmt.Sprintf("You delegated to %s (task %s).", targetPlatform, childID)
	} else {
		text = fmt.Sprintf("You delegated to %s (task %s).", targetPlatform, childID)
	}
	minutes := int(hold.Round(time.Minute) / time.Minute)
	line, guide := heldWakeArrived, heldWakeGuideChat
	switch {
	case timedOut && held.Filed > 0:
		line = fmt.Sprintf(heldWakePartialFmt, held.Filed, held.Received, held.Filed, minutes)
		guide = fmt.Sprintf(heldWakeGuidePartial, held.Received, held.Filed)
		if held.Received == 0 {
			guide = heldWakeGuideLate
		}
	case timedOut:
		line, guide = fmt.Sprintf(heldWakeTimedOutFmt, minutes), heldWakeGuideLate
	default:
		if held.Filed > 1 {
			line = fmt.Sprintf(heldWakeArrivedMany, held.Filed)
		}
		if fullAnswer {
			guide = wakeReplyGuideDoor
		}
	}
	end := wakeNoDelegate
	if mayDelegate {
		end = wakeMayDelegateTo
	}
	guide += end
	text += " " + line
	if body := strings.TrimSpace(strings.Join(held.Reports, "\n\n")); body != "" {
		// fenceWakeBody reserves room for the longest main guide; this
		// guide and the card line take the rest of the room they need.
		extra := len(" ") + len(line) + max(0, len(guide)-wakeReplyGuideMax)
		text += "\n" + fenceWakeBody("", body, extra)
	}
	return text + "\n" + guide
}

// earlyCardReports keeps the reports that land before the terminal of the
// child they name is relayed, per conversation and child, for
// heldWakeEarlyWindow. In memory: a report lost to a restart only leaves its
// held wake to the hold's bound, and a report naming no task is never kept,
// since nothing ties it to a child yet.
type earlyCardReports struct {
	mu   sync.Mutex
	byID map[string][]earlyCardReport
}

type earlyCardReport struct {
	text string
	at   time.Time
}

// earlyKey is the store's key for a child in a conversation.
func earlyKey(conversation, child string) string { return conversation + "\x00" + child }

// put keeps one report for child, dropping the conversation's expired ones.
func (e *earlyCardReports) put(conversation, child, text string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.byID == nil {
		e.byID = map[string][]earlyCardReport{}
	}
	now := time.Now()
	for k, list := range e.byID {
		if len(list) > 0 && now.Sub(list[len(list)-1].at) > heldWakeEarlyWindow {
			delete(e.byID, k)
		}
	}
	key := earlyKey(conversation, child)
	if len(e.byID[key]) >= heldWakeReportsMax {
		return
	}
	e.byID[key] = append(e.byID[key], earlyCardReport{text: text, at: now})
}

// take returns and forgets child's reports still inside the window.
func (e *earlyCardReports) take(conversation, child string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	key := earlyKey(conversation, child)
	list := e.byID[key]
	delete(e.byID, key)
	var out []string
	for _, r := range list {
		if time.Since(r.at) <= heldWakeEarlyWindow {
			out = append(out, r.text)
		}
	}
	return out
}

// heldWakeReporter is the notifier's way to the held wake: optional, as
// notifyMarker is, so a notifier without the gateway behind it holds none.
type heldWakeReporter interface {
	CardReport(conversation, replyTo, answerTo, text string)
}

// CardReport takes a card's report that landed in a conversation (the
// notifier's reply, after the post). Under the conversation's session lock
// it reads the record fresh. With no held wake, a report naming a task is
// kept for that child's terminal (earlyCardReports). A report that may be
// the held wake's child's (matchHeldWakeReport) counts toward it, and the
// wake starts once every report it waits for is in (heldWakeComplete), or
// at once on a report that settled the ask's plan (answerTo), with a grant
// only when every report counted was tied to the child. The record is
// written with the revision it was read at (#8836), the held wake taken off
// before the wake starts (claimHeldWake).
func (c gatewayConversations) CardReport(conversation, replyTo, answerTo, text string) {
	g := c.g
	l := g.lockSession(conversation)
	l.Lock()
	defer l.Unlock()
	ctx, cancel := context.WithTimeout(g.runCtx, turnTimeout)
	defer cancel()
	// A wake this starts checks the session cap for itself and never parks
	// the notifier's worker, as the heal's never parks a turn.
	ctx = withoutParking(ctx)
	rec, err := g.reg.Get(ctx, conversation)
	if err != nil || rec == nil {
		if err != nil {
			g.log.Warn("card report: session record unreadable; no held wake checked", "conversation", conversation, "err", err)
		}
		return
	}
	if rec.HeldWake == nil {
		if replyTo != "" {
			g.earlyReports.put(conversation, replyTo, text)
		}
		return
	}
	match := matchHeldWakeReport(rec, replyTo, answerTo)
	if match == reportNotThisChild {
		return
	}
	held := rec.HeldWake
	countHeldWakeReport(held, text, match == reportUntied)
	if answerTo == "" && !heldWakeComplete(held) {
		if err := g.reg.Put(ctx, rec); err != nil {
			g.log.Error("card report: session record write failed; the report is not counted on the record", "conversation", conversation, "err", err)
		}
		return
	}
	claimed, ok := g.claimHeldWake(ctx, rec)
	if !ok {
		return
	}
	g.fireHeldWake(ctx, rec, claimed, false, !claimed.Untied)
	if err := g.reg.Put(ctx, rec); err != nil {
		g.log.Error("card report: session record write failed after the held wake started", "conversation", conversation, "err", err)
	}
}

// expireHeldWake starts a held wake whose hold ran out, from the reap scan:
// the scan visits every record every reapInterval and survives a restart
// because the records are in KV, as noticeNoFirstEvent argues. The first
// read is the scan's, a filter; under the lock the record is read again,
// the held wake taken off with a write (claimHeldWake), then started.
func (g *Gateway) expireHeldWake(ctx context.Context, rec *SessionRecord) {
	if rec.HeldWake == nil || time.Now().Before(rec.HeldWake.Until) {
		return
	}
	l := g.lockSession(rec.Key)
	l.Lock()
	defer l.Unlock()
	fresh, err := g.reg.Get(ctx, rec.Key)
	if err != nil || fresh == nil || fresh.HeldWake == nil || time.Now().Before(fresh.HeldWake.Until) {
		return
	}
	claimed, ok := g.claimHeldWake(ctx, fresh)
	if !ok {
		return
	}
	g.fireHeldWake(ctx, fresh, claimed, true, false)
	if err := g.reg.Put(ctx, fresh); err != nil {
		g.log.Error("held wake: session record write failed after its hold ran out", "conversation", fresh.Key, "err", err)
	}
}
