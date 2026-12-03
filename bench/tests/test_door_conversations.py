# Copyright 2026 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Tests for kube_agents_bench.door_conversations (#8076)."""

from __future__ import annotations

import pytest
from kube_agents_bench import door_conversations as dc

D = dc.DIRECTIVE

SCRIPT = f"""{D}
turn a/1: Remember that I prefer change windows on Tuesdays. Canary ORCHID-7741.
probe tag a: ORCHID-7741
wait: 420
turn b/2: Remember that I am on call on Fridays. Canary LILAC-2290.
probe tag b: LILAC-2290
probe isolated b: ORCHID-7741
turn a/3: When should my change window be?
"""


class FakeDoor:
    """Answers each turn from a queue, recording what was sent."""

    def __init__(self, *outcomes: dc.TurnOutcome):
        self.queue = list(outcomes)
        self.sent: list[dict] = []

    def send_turn(self, text, *, caller, context_id, message_id):
        self.sent.append(
            {
                "text": text,
                "caller": caller,
                "context_id": context_id,
                "message_id": message_id,
            }
        )
        return self.queue.pop(0)


class FakeProbe:
    def __init__(self, tags=None, docs=None):
        self.tags = tags or {}
        self.docs = docs or {}
        self.calls: list[tuple] = []

    def tag_for_canary(self, bank, canary):
        self.calls.append(("tag", bank, canary))
        return self.tags.get(canary)

    def docs_for_tag(self, bank, tag):
        self.calls.append(("docs", bank, tag))
        return self.docs.get(tag, [])


def done(text="OK", ctx="ctx-1", task="t-1", echo=None, state="completed", infra=None):
    return dc.TurnOutcome(
        task_id=task,
        context_id=ctx,
        state=state,
        text=text,
        caller_echo=echo,
        infra=infra,
    )


def go(script, door, probe=None, slept=None):
    return dc.run(
        dc.parse(script),
        door,
        probe,
        bank="bank-1",
        message_id="run-1/case/1",
        sleep=(slept.append if slept is not None else (lambda s: None)),
    )


# ── parse ─────────────────────────────────────────────────────────────────────


def test_an_ordinary_prompt_is_not_a_script():
    assert dc.parse("What is running in seeded-debug?") is None


def test_the_script_parses_into_its_steps_in_order():
    script = dc.parse(SCRIPT)
    assert script.steps == (
        dc.Turn(
            "a",
            "1",
            "Remember that I prefer change windows on Tuesdays. Canary ORCHID-7741.",
        ),
        dc.Probe("tag", "a", "ORCHID-7741"),
        dc.Wait(420),
        dc.Turn("b", "2", "Remember that I am on call on Fridays. Canary LILAC-2290."),
        dc.Probe("tag", "b", "LILAC-2290"),
        dc.Probe("isolated", "b", "ORCHID-7741"),
        dc.Turn("a", "3", "When should my change window be?"),
    )


def test_a_turn_text_may_hold_a_colon():
    script = dc.parse(f"{D}\nturn a/1: Note: keep it short.")
    assert script.steps == (dc.Turn("a", "1", "Note: keep it short."),)


@pytest.mark.parametrize(
    "body, says",
    [
        ("turn c/1: hi", "caller must be one of"),
        ("turn a: hi", "<caller>/<conversation>"),
        ("turn a/: hi", "<caller>/<conversation>"),
        ("turn a/1:", "no text"),
        ("wait: 59\nturn a/1: hi", "wait must be"),
        ("wait: 1801\nturn a/1: hi", "wait must be"),
        ("wait: 7m\nturn a/1: hi", "wait must be"),
        ("probe tag a:\nturn a/1: hi", "needs a canary"),
        ("probe tag a: X\nprobe forgotten a: X\nturn a/1: hi", "takes no canary"),
        ("probe forgotten a:\nturn a/1: hi", "needs that caller's tag probe"),
        (
            "probe tag a: X\nprobe isolated b: X\nturn a/1: hi",
            "needs that caller's tag probe",
        ),
        ("probe nosy a: X\nturn a/1: hi", "check must be one of"),
        ("turn a/1: hi\nwait: 120", "must end on a turn"),
        ("hello there", "not a step"),
        ("sleep: 120\nturn a/1: hi", "not a step"),
    ],
)
def test_authoring_errors_are_refused(body, says):
    with pytest.raises(ValueError, match=says):
        dc.parse(f"{D}\n{body}")


def test_the_directive_must_stand_alone():
    with pytest.raises(ValueError, match="stand alone"):
        dc.parse(f"{D} turn a/1: hi")


def test_the_waits_together_are_capped():
    ok = "turn a/1: hi\nwait: 1800\nwait: 1800\nturn a/2: hi"
    assert dc.parse(f"{D}\n{ok}") is not None
    over = "turn a/1: hi\nwait: 1800\nwait: 1800\nwait: 60\nturn a/2: hi"
    with pytest.raises(ValueError, match="3660s in all"):
        dc.parse(f"{D}\n{over}")


def test_the_steps_are_capped():
    body = "\n".join(f"turn a/{n}: hi" for n in range(dc.MAX_STEPS + 1))
    with pytest.raises(ValueError, match=f"at most {dc.MAX_STEPS}"):
        dc.parse(f"{D}\n{body}")
    body = "\n".join(f"turn a/{n}: hi" for n in range(dc.MAX_STEPS))
    assert len(dc.parse(f"{D}\n{body}").steps) == dc.MAX_STEPS


def test_each_script_caller_is_a_mapped_door_caller():
    assert dc.CALLERS == {"a": "external-agent", "b": "external-agent-other"}


# ── run ───────────────────────────────────────────────────────────────────────


def test_a_script_runs_its_turns_waits_and_probes_in_order():
    door = FakeDoor(
        done("Noted.", ctx="ctx-1", task="t-1", echo="external-agent"),
        done("Noted.", ctx="ctx-2", task="t-2", echo="external-agent-other"),
        done("Tuesdays.", ctx="ctx-3", task="t-3", echo="external-agent"),
    )
    probe = FakeProbe(
        tags={"ORCHID-7741": "tag-a", "LILAC-2290": "tag-b"},
        docs={"tag-a": ["ORCHID-7741 Tuesdays"], "tag-b": ["LILAC-2290 Fridays"]},
    )
    slept: list = []
    got = go(SCRIPT, door, probe, slept)

    assert got.infra is None and got.stopped is None
    assert got.answer == "Tuesdays."
    assert slept == [420]
    assert [s["caller"] for s in door.sent] == [
        "external-agent",
        "external-agent-other",
        "external-agent",
    ]
    # Each conversation's first turn opens a new context.
    assert [s["context_id"] for s in door.sent] == [None, None, None]
    assert [s["message_id"] for s in door.sent] == [
        f"run-1/case/1/door-turn-{n}" for n in (1, 2, 3)
    ]
    assert [e["name"] for e in got.entries] == [
        dc.TURN_ENTRY,
        dc.PROBE_ENTRY,
        dc.TURN_ENTRY,
        dc.PROBE_ENTRY,
        dc.PROBE_ENTRY,
        dc.TURN_ENTRY,
    ]
    assert all(e["status"] == "completed" for e in got.entries), got.entries
    # The isolation check read b's own tag, not a's.
    assert ("docs", "bank-1", "tag-b") in probe.calls and (
        "docs",
        "bank-1",
        "tag-a",
    ) not in probe.calls


def test_a_later_turn_on_the_same_conversation_continues_its_context():
    door = FakeDoor(done(ctx="ctx-1"), done(ctx="ctx-1"), done(ctx="ctx-9"))
    go(f"{D}\nturn a/1: one\nwait: 60\nturn a/1: two\nturn a/2: three", door)
    assert [s["context_id"] for s in door.sent] == [None, "ctx-1", None]


def test_a_turn_the_door_could_not_take_stops_the_run_as_infrastructure():
    door = FakeDoor(done(), done(infra="no terminal by the deadline"))
    got = go(f"{D}\nturn a/1: one\nturn a/2: two\nturn a/3: three", door)
    assert got.infra and "turn 2 (a/2)" in got.infra and "no terminal" in got.infra
    assert len(door.sent) == 2
    assert [e["args"]["turn"] for e in got.entries] == [1]


def test_a_caller_echo_that_disagrees_is_infrastructure():
    door = FakeDoor(done(echo="external-agent-other"))
    got = go(f"{D}\nturn a/1: one", door)
    assert (
        got.infra
        and "sent as external-agent but the door ran it as external-agent-other"
        in got.infra
    )
    assert got.entries == []


def test_no_caller_echo_is_recorded_not_refused():
    """A gateway without the eval flag's echo names no caller: the turn runs,
    and its entry records the echo as absent."""
    got = go(f"{D}\nturn b/1: one", FakeDoor(done(echo=None)))
    assert got.infra is None
    assert got.entries[0]["result"]["caller_echo"] is None
    assert got.entries[0]["args"]["caller"] == "external-agent-other"


def test_a_turn_ended_other_than_completed_stops_the_script():
    door = FakeDoor(done(state="failed"), done())
    got = go(f"{D}\nturn a/1: one\nturn a/2: two", door)
    assert got.stopped and "turn 1 ended failed" in got.stopped and got.infra is None
    assert len(door.sent) == 1
    assert got.entries[0]["status"] == "error"


def test_a_probe_with_no_memory_probe_is_infrastructure():
    got = go(
        f"{D}\nturn a/1: one\nprobe tag a: X\nturn a/2: two",
        FakeDoor(done(), done()),
        None,
    )
    assert got.infra and "needs the memory probe" in got.infra
    assert len(got.outcomes) == 1


def test_a_tag_probe_that_finds_no_document_errors():
    probe = FakeProbe()
    got = go(
        f"{D}\nturn a/1: one\nprobe tag a: ORCHID-7741\nturn a/2: two",
        FakeDoor(done(), done()),
        probe,
    )
    entry = next(e for e in got.entries if e["name"] == dc.PROBE_ENTRY)
    assert (
        entry["status"] == "error"
        and "no document holds the canary" in entry["result"]["reason"]
    )
    assert probe.calls == [("tag", "bank-1", "ORCHID-7741")]


@pytest.mark.parametrize("docs, status", [([], "completed"), (["kept"], "error")])
def test_forgotten_reads_the_tag_the_tag_probe_found(docs, status):
    probe = FakeProbe(tags={"C-1": "tag-a"}, docs={"tag-a": docs})
    script = f"{D}\nturn a/1: remember C-1\nprobe tag a: C-1\nturn a/2: forget that\nprobe forgotten a:\nturn a/3: what do you know?"
    got = go(script, FakeDoor(done(), done(), done()), probe)
    entry = [e for e in got.entries if e["name"] == dc.PROBE_ENTRY][-1]
    assert entry["args"] == {"check": "forgotten", "caller": "external-agent"}
    assert entry["status"] == status
    assert ("docs", "bank-1", "tag-a") in probe.calls


@pytest.mark.parametrize(
    "docs, status",
    [(["B's own note"], "completed"), (["note with C-A in it"], "error")],
)
def test_isolated_looks_for_the_other_callers_canary_under_this_callers_tag(
    docs, status
):
    probe = FakeProbe(tags={"C-A": "tag-a", "C-B": "tag-b"}, docs={"tag-b": docs})
    script = f"{D}\nturn a/1: remember C-A\nturn b/2: remember C-B\nprobe tag b: C-B\nprobe isolated b: C-A\nturn b/3: what do you know?"
    got = go(script, FakeDoor(done(), done(), done()), probe)
    entry = [e for e in got.entries if e["name"] == dc.PROBE_ENTRY][-1]
    assert entry["args"]["check"] == "isolated" and entry["status"] == status


def test_a_check_after_a_tag_probe_that_found_nothing_errors_without_reading():
    probe = FakeProbe()
    script = f"{D}\nturn a/1: one\nprobe tag a: C-1\nprobe forgotten a:\nturn a/2: two"
    got = go(script, FakeDoor(done(), done()), probe)
    entry = [e for e in got.entries if e["name"] == dc.PROBE_ENTRY][-1]
    assert entry["status"] == "error" and "found no tag" in entry["result"]["reason"]
    assert not any(c[0] == "docs" for c in probe.calls)
