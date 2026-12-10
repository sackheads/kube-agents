package gateway

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gke-labs/kube-agents/a2a/lib"
)

// The held wake (#8909). A session turn that delegated to platform, where
// platform handed the work to a Cluster Agent card, gets platform's
// terminal at once: on a chat route the hermes-bridge ends the task at its
// acknowledgement and the card reports into the conversation later, through
// chat.notify (hermes-bridge waitsForCardsInTurn). Waking the session on
// that terminal hands it the acknowledgement as the result, and it answers
// without the report. So the gateway holds the wake on the session record
// and starts it when the card's report arrives: a conversation notify
// marked as a card's report, naming the child as the task it reports on,
// whose AnswerTo says the card settled the ask's whole plan. A report
// without AnswerTo (one card of several) is kept for the wake and starts
// nothing. Past heldWakeHold the wake starts anyway, saying no report came.
//
// A human turn, or a stop, drops the held wake: the person has moved on and
// the card's report still posts on its own. So does an older gateway after
// a rollback, whose next write of the record leaves the field out.
//
// Redaction is upstream of this path: the card's report reaches the gateway
// already posted into the conversation, as the platform's and the worker's
// own scrubs left it. The wake fences and caps it as it does a child's
// result (fenceWakeBody) and redacts nothing further.

// HeldWake is what a held wake needs to start later: the child whose
// terminal it follows, that terminal's outcome as the wake would have read
// it, when it was held and until when, and any card reports that arrived
// before the one that settles the plan.
type HeldWake struct {
	Child        string        `json:"child"`
	State        lib.TaskState `json:"state"`
	Turns        []string      `json:"turns,omitempty"`
	Result       string        `json:"result,omitempty"`
	Reason       string        `json:"reason,omitempty"`
	ResultPosted bool          `json:"resultPosted,omitempty"`
	Since        time.Time     `json:"since"`
	Until        time.Time     `json:"until"`
	Reports      []string      `json:"reports,omitempty"`
}

// heldWakeCap bounds how long a wake is held for a card's report. The card's
// own deadline is not the gateway's to read (the bridge gives a platform
// task up to two hours), and a conversation held that long answers nobody:
// thirty minutes is also the gateway's default task deadline, the longest it
// otherwise waits on a task, and past it the report posts on its own.
const heldWakeCap = 30 * time.Minute

// heldWakeReportsMax bounds the partial reports a held wake keeps on the
// record. The wake's text is capped anyway (fenceWakeBody); this keeps a
// card plan with many cards from growing the record without bound.
const heldWakeReportsMax = 8

// heldWakeHold is how long a wake is held: the gateway's task deadline,
// capped at heldWakeCap.
func (g *Gateway) heldWakeHold() time.Duration {
	if d := g.cfg.TaskDeadline; d > 0 && d < heldWakeCap {
		return d
	}
	return heldWakeCap
}

// holdsWake reports whether the wake that follows a child's terminal is held
// for its card report rather than started: a completed child whose work went
// to cards (cardsPending or handedOff), on a conversation where the child
// ended at its acknowledgement (cardsReportInTurn says where it did not).
func holdsWake(conversation string, state lib.TaskState, toCards bool) bool {
	return state == lib.StateCompleted && toCards && !cardsReportInTurn(conversation)
}

// cardsReportInTurn mirrors the hermes-bridge's waitsForCardsInTurn: on a
// console (or MCP) conversation, or the A2A door's, the bridge holds the
// task open while its cards run and ends it with their answer, so the
// child's result is already the report and its wake starts at once. Every
// other route ends the task at the acknowledgement and the card reports
// later, through chat.notify.
func cardsReportInTurn(conversation string) bool {
	return isConsoleConversation(conversation) || strings.HasPrefix(conversation, a2aKeyPrefix)
}

// holdWake records the wake on rec instead of starting it. Called under the
// session lock, where wakeSession would have been; the caller writes the
// record back. A wake already held is replaced: one wake follows one child,
// and a newer child's end is the one the session now owes an answer for.
func (g *Gateway) holdWake(rec *SessionRecord, child TaskRef, state lib.TaskState, turns []string, result, reason string, resultPosted bool) {
	now := time.Now().UTC()
	if prev := rec.HeldWake; prev != nil && prev.Child != child.ID {
		g.log.Info("held wake replaced by a newer child's", "conversation", rec.Key, "previous", prev.Child, "child", child.ID)
	}
	rec.HeldWake = &HeldWake{
		Child: child.ID, State: state, Turns: turns, Result: result, Reason: reason,
		ResultPosted: resultPosted, Since: now, Until: now.Add(g.heldWakeHold()),
	}
	g.log.Info("wake held for the card's report", "conversation", rec.Key, "child", child.ID, "until", rec.HeldWake.Until)
}

// dropHeldWake clears a held wake, logging why, and announces the chain's
// end as a child with no wake does (observeChildEnd), so a client behind a
// door that waits on the root hears it ended. It reports whether there was
// one; the caller writes the record.
func (g *Gateway) dropHeldWake(rec *SessionRecord, why string) bool {
	held := rec.HeldWake
	if held == nil {
		return false
	}
	g.log.Info("held wake dropped", "conversation", rec.Key, "child", held.Child, "why", why)
	rec.HeldWake = nil
	if child, ok := rec.TaskRefFor(held.Child); ok {
		g.observeChildEnd(rec, child, held.State, TerminalFromExecutor, held.Reason, why)
	}
	return true
}

// reportMatch is how surely a conversation notify reports on a held wake's
// child. A report's text is untrusted, and a notify into a conversation is
// not only the card's: so only a report tied to the child may start a wake
// that can delegate.
type reportMatch int

const (
	// reportNotThisChild: it names another task, or a plan bound to another
	// chain. It changes nothing.
	reportNotThisChild reportMatch = iota
	// reportUntied names no task and a plan bound to no chain: a chat
	// thread's card report (the bridge records a task id on a console or
	// inject route only, hermes-bridge routeForWith) on a route that bound
	// no plan key. It may start the wake, which then may not delegate.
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

// fireHeldWake starts rec's held wake, with the report that settled the plan
// (report, empty when the hold ran out). Called under the session lock with
// rec read fresh; the caller writes the record back. It clears the held wake
// whatever the outcome, and when no wake starts it announces the chain's end
// as wakeSession's callers do.
func (g *Gateway) fireHeldWake(ctx context.Context, rec *SessionRecord, report string, timedOut, tied bool) {
	held := rec.HeldWake
	rec.HeldWake = nil
	if held == nil {
		return
	}
	child, ok := rec.TaskRefFor(held.Child)
	if !ok {
		g.log.Warn("held wake dropped: its child is no longer on the record", "conversation", rec.Key, "child", held.Child)
		return
	}
	reports := held.Reports
	if report = strings.TrimSpace(report); report != "" {
		reports = append(reports, report)
	}
	if woken, why := g.startHeldWake(ctx, rec, child, held, reports, timedOut, tied); !woken {
		g.observeChildEnd(rec, child, held.State, TerminalFromExecutor, held.Reason, why)
	}
}

// startHeldWake is wakeSession for a held wake: the same refusals, then the
// held wake's text in place of wakeText's.
func (g *Gateway) startHeldWake(ctx context.Context, rec *SessionRecord, child TaskRef, held *HeldWake, reports []string, timedOut, tied bool) (bool, string) {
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
	// With the report in, no card report is still to come, so the wake may
	// delegate as any wake may (#6861), when the report is tied to the
	// child: an untied one may be another notify's, so its wake may not. A
	// wake whose hold ran out is still owed a report, so it may not either
	// (#2819).
	mayDelegate := tied && g.wakeMayDelegate(parent, child, timedOut)
	full := wakeNeedsFullAnswer(&parent, held.ResultPosted)
	text := heldWakeText(child.ID, parent.Request, reports, timedOut, g.heldWakeHold(), full, mayDelegate)
	var steered TaskRef
	steered.carrySteerAuthors(parent)
	steered.carrySteerAuthors(child)
	log.Info("held wake starting", "reports", len(reports))
	return g.startWake(ctx, rec, child, parent, authority, steered, text, mayDelegate, log)
}

// The held wake's guides. In a chat the card's report is posted above, so
// the wake answers from it without pasting it again, except where the
// format the person asked for quotes it (#8908: a format whose lines copy
// the report's cells loses them to a plain "don't repeat"). Behind a door
// the person sees only the reply, so the wake gives the whole answer, as
// wakeReplyGuideDoor says.
const (
	heldWakeArrived     = "It handed the work to a Cluster Agent card, and the card's report is posted in this conversation."
	heldWakeGuideChat   = "Answer the person's question from the report, in the format they asked for; where that format quotes the report, quote it. Otherwise don't repeat the report: refer to it (\"the report above\"). If the report doesn't answer the question, say what is missing."
	heldWakeTimedOutFmt = "It handed the work to a Cluster Agent card, and no report from that card arrived within %d minutes. It may still post in this conversation on its own."
	heldWakeGuideLate   = "Tell the person in one plain line that the card's report hasn't arrived yet and will post here when it does. Answer only what you can from what is above; don't guess the rest."
)

// heldWakeText is a held wake's text: the person's ask fenced as wakeText
// fences it, the line saying what became of the card, the reports fenced as
// delegated data (the platform's acknowledgement is not among them: it is
// not the result), and the guide.
func heldWakeText(childID, ask string, reports []string, timedOut bool, hold time.Duration, fullAnswer, mayDelegate bool) string {
	var text string
	if ask = strings.TrimSpace(ask); ask != "" {
		ask = capAsk(breakBacktickRuns(ask, wakeFenceMax-1))
		fence := wakeFence(ask)
		text = wakeAskLabel + "\n" + fence + "\n" + ask + "\n" + fence + "\n" +
			fmt.Sprintf("You delegated to %s (task %s).", targetPlatform, childID)
	} else {
		text = fmt.Sprintf("You delegated to %s (task %s).", targetPlatform, childID)
	}
	line := heldWakeArrived
	guide := heldWakeGuideChat
	if timedOut {
		line = fmt.Sprintf(heldWakeTimedOutFmt, int(hold.Round(time.Minute)/time.Minute))
		guide = heldWakeGuideLate
	} else if fullAnswer {
		guide = wakeReplyGuideDoor
	}
	end := wakeNoDelegate
	if mayDelegate {
		end = wakeMayDelegateTo
	}
	guide += end
	text += " " + line
	if body := strings.TrimSpace(strings.Join(reports, "\n\n")); body != "" {
		// fenceWakeBody reserves room for the longest main guide; this
		// guide and the card line take the rest of the room they need.
		extra := len(" ") + len(line) + max(0, len(guide)-wakeReplyGuideMax)
		text += "\n" + fenceWakeBody("", body, extra)
	}
	return text + "\n" + guide
}

// keepHeldWakeReport adds one card's report to rec's held wake, as the wake
// will quote it when the plan settles. It reports whether the record
// changed.
func keepHeldWakeReport(rec *SessionRecord, report string) bool {
	held := rec.HeldWake
	report = strings.TrimSpace(report)
	if held == nil || report == "" || len(held.Reports) >= heldWakeReportsMax {
		return false
	}
	if len(report) > lib.DelegateTextCap {
		report = truncateRunes(report, lib.DelegateTextCap-len("…"))
	}
	held.Reports = append(held.Reports, report)
	return true
}

// heldWakeReporter is the notifier's way to the held wake: optional, as
// notifyMarker is, so a notifier without the gateway behind it holds none.
type heldWakeReporter interface {
	CardReport(conversation, replyTo, answerTo, text string)
}

// CardReport takes a card's report that landed in a conversation (the
// notifier's reply, after the post). Under the conversation's session lock
// it reads the record fresh: a report that may be the held wake's child's
// (matchHeldWakeReport) either starts the wake (answerTo set: the card
// settled the plan), with a grant only when the report is tied to the
// child, or is kept for it. The record is written with the revision it was read at
// (#8836), so a human turn that dropped the held wake meanwhile wins and
// this changes nothing.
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
	match := matchHeldWakeReport(rec, replyTo, answerTo)
	if match == reportNotThisChild {
		return
	}
	if answerTo == "" {
		if !keepHeldWakeReport(rec, text) {
			return
		}
	} else {
		g.fireHeldWake(ctx, rec, text, false, match == reportTied)
	}
	if err := g.reg.Put(ctx, rec); err != nil {
		g.log.Error("card report: session record write failed; the held wake is unchanged on the record", "conversation", conversation, "err", err)
	}
}

// expireHeldWake starts a held wake whose hold ran out, from the reap scan:
// the scan visits every record every reapInterval and survives a restart
// because the records are in KV, as noticeNoFirstEvent argues. The first
// read is the scan's, a filter; under the lock the record is read again and
// written with the revision it was read at.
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
	g.fireHeldWake(ctx, fresh, "", true, false)
	if err := g.reg.Put(ctx, fresh); err != nil {
		g.log.Error("held wake: session record write failed after its hold ran out", "conversation", fresh.Key, "err", err)
	}
}
