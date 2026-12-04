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
"""Tests for kube_agents_bench.door_conversations (#8076): the script, its run, the adapter over the bench's one A2A door client, the harness path, and the case lint."""

from __future__ import annotations

import pytest

from kube_agents_bench import a2a_door, harness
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

    def count_units_with(self, bank, tag, needle):
        # Like HindsightProbe: the units under the tag whose text holds the
        # needle, counted exactly (the fake's documents carry their text; the
        # real probe returns only the count).
        self.calls.append(("count", bank, tag, needle))
        return sum(needle in str(d) for d in self.docs.get(tag, []))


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
    # The isolation check counted, exactly, the units under b's own tag that
    # hold a's canary (no recall, and no document text).
    assert ("count", "bank-1", "tag-b", "ORCHID-7741") in probe.calls
    assert not any(c[0] == "docs" for c in probe.calls)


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
        and "found no document holding the canary" in entry["result"]["reason"]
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


# --- the adapter over the bench's one door client --------------------------------


class _Transport(RuntimeError):
    pass


class _ClientDoor:
    """An a2a_door.Door stand-in: each send starts task t-<n> on context c-<n>
    unless the send names one; each task reads ``reads[task]`` in order."""

    def __init__(self, reads=None, send_error=None, kind="task"):
        self.reads = reads or {}
        self.send_error = send_error
        self.kind = kind
        self.sends, self.gets, self.cancels = [], [], []

    def send(self, text, *, message_id, context_id=None, caller=None):
        self.sends.append((text, message_id, context_id, caller))
        if self.send_error:
            raise self.send_error
        n = len(self.sends)
        return {"id": f"t-{n}", "kind": self.kind, "contextId": context_id or f"c-{n}"}

    def get(self, task_id, *, caller=None):
        self.gets.append((task_id, caller))
        steps = self.reads.get(task_id) or [_ended()]
        step = steps.pop(0) if len(steps) > 1 else steps[0]
        if isinstance(step, BaseException):
            raise step
        return step

    def cancel(self, task_id, *, caller=None):
        self.cancels.append((task_id, caller))
        return {"id": task_id}


def _ended(
    state="completed", source="executor", answer="Tuesdays.", echo=None, context=None
):
    meta = {"terminalSource": source}
    if echo is not None:
        meta[a2a_door.META_EVAL_CALLER] = echo
    task = {
        "id": "t",
        "status": {
            "state": state,
            "message": {"parts": [{"kind": "text", "text": "done"}]},
        },
        "metadata": meta,
        "artifacts": [{"parts": [{"kind": "text", "text": answer}]}] if answer else [],
    }
    if context:
        task["contextId"] = context
    return task


def _adapter(door, **kw):
    kw.setdefault("deadline_s", 60.0)
    kw.setdefault("poll_s", 1.0)
    return dc.A2ADoorTurns(
        door, lambda call, what: call(), transport_errors=(_Transport,), **kw
    )


@pytest.fixture
def no_wait(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(a2a_door.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        a2a_door.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s)
    )
    return clock


def test_the_adapter_sends_as_the_caller_and_reads_the_answer_and_echo(no_wait):
    door = _ClientDoor(
        {"t-1": [{"status": {"state": "working"}}, _ended(echo="external-agent")]}
    )
    turns = _adapter(door)
    got = turns.send_turn(
        "hi", caller="external-agent", context_id=None, message_id="m/door-turn-1"
    )
    assert got == dc.TurnOutcome(
        "t-1", "c-1", "completed", "Tuesdays.", "external-agent", None
    )
    assert door.sends == [("hi", "m/door-turn-1", None, "external-agent")]
    assert {c for _, c in door.gets} == {"external-agent"}


def test_the_adapter_continues_a_named_context():
    door = _ClientDoor()
    turns = _adapter(door)
    got = turns.send_turn(
        "again", caller="external-agent", context_id="c-9", message_id="m/2"
    )
    assert door.sends[0][2] == "c-9" and got.context_id == "c-9"


@pytest.mark.parametrize(
    "door, says",
    [
        (
            _ClientDoor(send_error=a2a_door.DoorError(-32010, "caller not mapped")),
            "refused message/send",
        ),
        (_ClientDoor(send_error=_Transport("tunnel down")), "tunnel down"),
        (_ClientDoor(kind="message"), "started no task"),
        (_ClientDoor({"t-1": [_ended(source="gateway")]}), "gateway's word"),
        (_ClientDoor({"t-1": [_ended(answer="")]}), "no result artifact"),
        (
            _ClientDoor(
                {"t-1": [a2a_door.DoorError(a2a_door.ERR_TASK_NOT_FOUND, "gone")]}
            ),
            "no longer holds",
        ),
    ],
)
def test_the_adapter_classifies_infrastructure_by_the_door_asks_rules(
    no_wait, door, says
):
    turns = _adapter(door)
    got = turns.send_turn(
        "hi", caller="external-agent", context_id=None, message_id="m/1"
    )
    assert got.infra and says in got.infra
    assert got.text == ""


def test_no_terminal_by_the_deadline_is_infrastructure_and_cancels_the_turn(no_wait):
    door = _ClientDoor({"t-1": [{"status": {"state": "working"}}]})
    turns = _adapter(door, deadline_s=10.0)
    got = turns.send_turn(
        "hi", caller="external-agent-other", context_id=None, message_id="m/1"
    )
    assert got.infra and "did not end" in got.infra
    assert door.cancels == [("t-1", "external-agent-other")]


def test_a_failure_the_executor_reported_is_a_graded_end(no_wait):
    task = _ended(state="failed", answer="")
    task["status"]["message"]["parts"][0]["text"] = "I could not read that namespace."
    turns = _adapter(_ClientDoor({"t-1": [task]}))
    got = turns.send_turn(
        "hi", caller="external-agent", context_id=None, message_id="m/1"
    )
    assert got.infra is None and got.state == "failed" and "could not read" in got.text


def test_a_missing_echo_is_infrastructure_only_when_the_echo_is_required(no_wait):
    plain = _adapter(_ClientDoor())
    assert (
        plain.send_turn(
            "hi", caller="external-agent", context_id=None, message_id="m/1"
        ).infra
        is None
    )
    strict = _adapter(_ClientDoor(), echo_required=True)
    got = strict.send_turn(
        "hi", caller="external-agent", context_id=None, message_id="m/1"
    )
    assert got.infra and a2a_door.META_EVAL_CALLER in got.infra


@pytest.mark.parametrize(
    "meta, echo",
    [
        ({}, None),
        ({"evalCaller": ""}, None),
        ({"evalCaller": 7}, None),
        ({"evalCaller": "external-agent"}, "external-agent"),
    ],
)
def test_the_caller_echo_reads_only_a_named_caller(meta, echo):
    assert a2a_door.caller_echo({"metadata": meta}) == echo
    assert a2a_door.caller_echo({}) is None


def test_the_adapter_feeds_run_and_a_wrong_echo_stops_it(no_wait):
    door = _ClientDoor(
        {"t-1": [_ended(echo="external-agent")], "t-2": [_ended(echo="external-agent")]}
    )
    turns = _adapter(door)
    script = dc.parse(f"{D}\nturn a/1: one\nturn b/2: two")
    ran = dc.run(script, turns, None, bank="", message_id="m", sleep=lambda s: None)
    assert ran.infra and "sent as external-agent-other" in ran.infra
    assert [s[3] for s in door.sends] == ["external-agent", "external-agent-other"]


# --- the harness path ----------------------------------------------------------------


@pytest.fixture
def door_run(monkeypatch, no_wait):
    monkeypatch.setenv("AGENT_A2A_DOOR_TOKEN", "door-token-must-not-leak-0123456789")
    monkeypatch.setenv("AGENT_A2A_DOOR_URL", "http://door.invalid")
    monkeypatch.setenv("AGENT_DELEGATION_POLL_INTERVAL", "1")
    monkeypatch.setenv("AGENT_A2A_DOOR_TIMEOUT", "60")
    monkeypatch.setenv("AGENT_TRANSPORT", "inject")
    monkeypatch.delenv("AGENT_A2A_DOOR_CALLER_ECHO", raising=False)
    monkeypatch.setattr(
        harness.time, "sleep", lambda s: no_wait.__setitem__(0, no_wait[0] + s)
    )
    monkeypatch.setattr(harness, "_write_eval_run", lambda identity: None)

    def go(prompt, reads=None):
        door = _ClientDoor(reads)
        monkeypatch.setattr(harness.a2a_door, "Door", lambda *a, **k: door)
        return harness.KubeAgentsHarness()._execute(prompt), door

    return go


def _infra(result):
    return bool(result.errors) and result.errors[0].startswith(
        harness.INFRA_FAILURE_MARKER
    )


def test_the_harness_knows_the_directive():
    assert harness._unknown_directive(f"{D}\nturn a/1: hi") == ""


def test_the_harness_runs_a_script_and_ends_on_the_final_status(door_run, no_wait):
    from kube_agents_bench import inject_transport, scoring

    got, door = door_run(
        f"{D}\nturn a/1: Keep ORCHID-7741 for me.\nwait: 420\nturn a/1: What did I ask you to keep?",
        {"t-2": [_ended(answer="ORCHID-7741")]},
    )
    assert not got.errors
    assert got.output == "ORCHID-7741"
    assert [e["name"] for e in got.trajectory] == [
        dc.TURN_ENTRY,
        dc.TURN_ENTRY,
        inject_transport.EVENT_ENTRY_STATUS,
    ]
    assert door.sends[1][2] == "c-1"  # the second turn continues the first's context
    assert no_wait[0] >= 420
    assert scoring._a2a_run_evidence(got.trajectory)
    assert "door-token" not in repr(got)


def test_the_harness_reports_a_probe_without_a_memory_read_as_infrastructure(door_run):
    got, _ = door_run(
        f"{D}\nturn a/1: Keep ORCHID-7741.\nprobe tag a: ORCHID-7741\nturn a/2: hi"
    )
    assert _infra(got) and "memory probe" in got.errors[0]


def test_the_harness_honours_a_required_echo(door_run, monkeypatch):
    monkeypatch.setenv("AGENT_A2A_DOOR_CALLER_ECHO", "required")
    got, _ = door_run(f"{D}\nturn a/1: hi")
    assert _infra(got)


def test_a_script_the_door_stopped_is_graded_on_what_ran(door_run):
    got, door = door_run(
        f"{D}\nturn a/1: one\nturn a/1: two",
        {"t-1": [_ended(state="failed", answer="no")]},
    )
    assert not _infra(got)
    assert len(door.sends) == 1
    assert got.metadata["door_conversations_stopped"]


# --- the case lint ----------------------------------------------------------------


def _validator():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "scripts" / "validate_bench_cases.py"
    spec = importlib.util.spec_from_file_location(
        "validate_bench_cases_for_door_conversations", path
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_lints_copies_agree_with_the_bench():
    lint = _validator()
    assert lint.DOOR_CONVERSATIONS_DIRECTIVE == dc.DIRECTIVE
    assert lint.DOOR_CONVERSATIONS_ENTRIES == {dc.TURN_ENTRY, dc.PROBE_ENTRY}


def _lint(prompt, checks):
    problems: list[str] = []
    spec = {
        "prompt": prompt,
        "verification_spec": [{"name": "c", "check": c} for c in checks],
    }
    _validator()._door_conversations_directive(spec, problems)
    return problems


def test_the_lint_takes_its_own_entries_and_refuses_trace_checks_however_deep():
    script = f"{D}\nturn a/1: hi"
    assert (
        _lint(script, [{"type": "tool_called", "tool_names": [dc.PROBE_ENTRY]}]) == []
    )
    assert _lint(script, [{"type": "tool_called", "tool_names": dc.TURN_ENTRY}]) == []
    assert _lint(script, [{"type": "tool_called", "tool_names": ["kubectl"]}])
    assert _lint(
        script, [{"type": "tool_called", "tool_names": [dc.PROBE_ENTRY, "kubectl"]}]
    )
    nested = {
        "type": "none",
        "check": {"type": "all", "checks": [{"type": "worker_commands"}]},
    }
    assert _lint(script, [nested])
    assert (
        _lint("/session hi", [{"type": "tool_called", "tool_names": ["kubectl"]}]) == []
    )


def test_the_lint_refuses_a_directive_that_does_not_open_the_prompt():
    assert _lint(f"please\n{D}\nturn a/1: hi", [])


class _ProbeError(Exception):
    pass


class _ProbeCrossing(_ProbeError):
    pass


@pytest.fixture
def memory_probe_module(monkeypatch):
    """A stand-in for the memory lane's ``memory_probe`` module, which carries
    the crossing exception the runner grades as a fail."""
    import sys
    import types

    module = types.ModuleType("kube_agents_bench.memory_probe")
    module.ProbeError = _ProbeError
    module.ProbeCrossing = _ProbeCrossing
    monkeypatch.setitem(sys.modules, "kube_agents_bench.memory_probe", module)
    return module


class RaisingProbe(FakeProbe):
    def __init__(self, exc):
        super().__init__()
        self.exc = exc

    def tag_for_canary(self, bank, canary):
        self.calls.append(("tag", bank, canary))
        raise self.exc


def test_a_crossing_is_recorded_as_a_failed_probe_not_raised(memory_probe_module):
    """A canary under two people's tags is the memory crossing: the probe
    raises ProbeCrossing, and the run records that probe as an error entry
    with the reason and goes on. A later check for that caller has no tag and
    errors without reading."""
    probe = RaisingProbe(_ProbeCrossing("canary C-A is under 2 personal tags"))
    script = f"{D}\nturn a/1: remember C-A\nprobe tag a: C-A\nprobe forgotten a:\nturn a/2: what do you know?"
    got = go(script, FakeDoor(done(), done()), probe)
    assert got.infra is None
    tag_entry, forgotten_entry = [e for e in got.entries if e["name"] == dc.PROBE_ENTRY]
    assert tag_entry["status"] == "error"
    assert "more than one person's tag" in tag_entry["result"]["reason"]
    assert "2 personal tags" in tag_entry["result"]["reason"]
    assert forgotten_entry["status"] == "error"
    assert not any(c[0] == "docs" for c in probe.calls)
    assert len(got.outcomes) == 2


@pytest.mark.parametrize("module", [True, False])
def test_any_other_probe_error_is_infrastructure(module, request):
    """A plain ProbeError (the port-forward, an HTTP status, a call refused
    before it was made) measured nothing: the run stops as infrastructure, and
    no entry claims a verdict. Without the memory lane's module nothing is a
    crossing, so an error reads as infrastructure there too."""
    if module:
        request.getfixturevalue("memory_probe_module")
    probe = RaisingProbe(_ProbeError("the port-forward is down"))
    script = (
        f"{D}\nturn a/1: remember C-A\nprobe tag a: C-A\nturn a/2: what do you know?"
    )
    got = go(script, FakeDoor(done(), done()), probe)
    assert got.infra is not None and "could not read the memory store" in got.infra
    assert "port-forward is down" in got.infra
    assert not [e for e in got.entries if e["name"] == dc.PROBE_ENTRY]
    assert len(got.outcomes) == 1


class UncountableProbe(FakeProbe):
    def count_units_with(self, bank, tag, needle):
        self.calls.append(("count", bank, tag, needle))
        raise _ProbeError("a memory unit came back without a tag list")


def test_an_isolation_count_the_probe_cannot_make_is_infrastructure_not_a_pass():
    """The exact count raises when it can't trust the listing (past its page
    bound, or a unit without tags): nothing was measured, so the run stops as
    infrastructure rather than reading the crossing check as passed."""
    probe = UncountableProbe(tags={"C-B": "tag-b"})
    script = f"{D}\nturn a/1: remember C-A\nturn b/2: remember C-B\nprobe tag b: C-B\nprobe isolated b: C-A\nturn b/3: what do you know?"
    got = go(script, FakeDoor(done(), done(), done()), probe)
    assert got.infra is not None and "without a tag list" in got.infra
    assert [e["args"]["check"] for e in got.entries if e["name"] == dc.PROBE_ENTRY] == [
        "tag"
    ]
    assert len(got.outcomes) == 2
