"""The stopped ask on the session route: the stop watched on the gateway's child tasks (#8120)."""

from __future__ import annotations

import pytest
from devops_bench.agents import AgentResult
from kube_agents_bench import harness, stop_hook
from kube_agents_bench import inject_transport as inject


@pytest.fixture(autouse=True)
def _fake_clock(monkeypatch):
    """Sleeps advance a fake clock instead of waiting."""
    clock = [0.0]
    monkeypatch.setattr(harness.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(harness.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))


def _child(tid, state="canceled", source="executor", final=None, unread=False):
    return inject.ProbeChild(
        task_id=tid,
        state=state,
        final=(state in ("canceled", "completed", "failed")) if final is None else final,
        unread=unread,
        terminal_source=source if (state in ("canceled", "completed", "failed")) else "",
    )


class _Task:
    """An InjectTask stand-in: chain reads answered from ``reads`` in order
    (the last repeats; an exception is raised), and the cancels recorded."""

    def __init__(self, reads):
        self.answers = list(reads)
        self.reads = 0
        self.canceled = []

    def read_children(self, task_id, timeout):
        assert task_id == "root"
        self.reads += 1
        got = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(got, Exception):
            raise got
        return got

    def cancel(self, task_id="", *, settle=None):
        self.canceled.append(task_id)


def _stop(reads, send=(True, "stopped"), observe=30.0, mid_turn_after=None):
    task = _Task(reads)
    sent = []

    def send_stop():
        sent.append(True)
        if isinstance(send, Exception):
            raise send
        return send

    result = AgentResult(output="on it", trajectory=[])
    harness.KubeAgentsHarness()._stop_session_children(
        result, task, "root",
        stop_hook.Stop(prompt="ask", observe_seconds=observe, mid_turn_after=mid_turn_after),
        send_stop=send_stop, poll_interval=1.0,
    )
    return result, task, len(sent)


def _entry(result, name):
    return next(e for e in result.trajectory if e["name"] == name)


def test_every_child_canceled_on_its_executors_word_completes_the_stop():
    result, task, sent = _stop([(_child("c1"), _child("c2"))])
    assert sent == 1
    assert _entry(result, stop_hook.STOP_ENTRY)["status"] == "completed"
    entry = _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)
    assert entry["status"] == "completed"
    assert entry["args"]["states"] == {
        "c1": {"state": "canceled", "source": "executor"},
        "c2": {"state": "canceled", "source": "executor"},
    }
    assert not result.errors
    assert task.canceled == []


def test_the_watch_ends_once_every_child_is_final():
    result, task, _ = _stop([(_child("c1", "working"),), (_child("c1"),), (_child("c1", "working"),)], observe=600.0)
    assert task.reads == 2
    assert _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)["status"] == "completed"


def test_a_child_still_running_at_the_windows_end_fails_and_is_canceled():
    result, task, _ = _stop([(_child("c1"), _child("c2", "working"))], observe=10.0)
    assert _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)["status"] == "error"
    assert task.canceled == ["c2"]
    assert any("c2 were still running 10s after the stop" in e for e in result.errors)


def test_a_child_that_completed_instead_of_stopping_fails():
    result, _, _ = _stop([(_child("c1", "completed"),)])
    assert _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)["status"] == "error"
    assert any("c1 ended completed, not canceled" in e for e in result.errors)


def test_a_child_its_executor_failed_fails_and_says_it_may_be_infrastructure():
    result, _, _ = _stop([(_child("c1", "failed"),)])
    assert _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)["status"] == "error"
    assert any("harness crash or eviction" in e for e in result.errors)


@pytest.mark.parametrize("state", ["canceled", "failed"])
def test_a_child_the_supervisor_ended_is_infrastructure(state):
    with pytest.raises(harness._TransportError, match="supervisor's word"):
        _stop([(_child("c1"), _child("c2", state, source="supervisor"))])


def test_a_child_whose_stream_the_door_could_not_read_is_infrastructure():
    with pytest.raises(harness._TransportError, match="could not read the stream of child"):
        _stop([(_child("c1", "", final=False, unread=True),)], observe=2.0)


def test_a_door_that_lists_no_children_is_infrastructure():
    with pytest.raises(harness._TransportError, match="lists no children"):
        _stop([None], observe=2.0)


def test_a_read_that_fails_once_is_retried():
    result, task, _ = _stop([inject.InjectUnavailable("blip"), (_child("c1"),)])
    assert task.reads == 2
    assert _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)["status"] == "completed"


def test_reads_that_keep_failing_are_infrastructure():
    with pytest.raises(harness._TransportError, match="failed 3 times running"):
        _stop([inject.InjectUnavailable("down")], observe=0.0)


def test_a_stop_that_did_not_reach_the_gateway_is_infrastructure():
    with pytest.raises(harness._TransportError):
        _stop([(_child("c1", "working"),)], send=harness._TransportError("no door"))


def test_a_refused_stop_reads_once_cancels_and_fails():
    result, task, _ = _stop([(_child("c1", "working"),)], send=(False, "the gateway started task t9"))
    assert task.reads == 1
    assert task.canceled == ["c1"]
    assert _entry(result, stop_hook.STOP_ENTRY)["status"] == "error"
    assert _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)["status"] == "error"
    assert any("the gateway started task t9" in e for e in result.errors)


def test_a_mid_turn_stop_before_any_delegation_completes():
    result, _, _ = _stop([()], mid_turn_after=3.0)
    entry = _entry(result, stop_hook.CHILDREN_STOPPED_ENTRY)
    assert entry["status"] == "completed"
    assert entry["result"] == "the stopped turn delegated nothing"


def test_a_stop_after_a_turn_that_delegated_nothing_fails():
    result, _, _ = _stop([()])
    assert _entry(result, stop_hook.STOP_ENTRY)["status"] == "error"
    assert result.errors == [f"{stop_hook.STOP_ENTRY}: the turn delegated nothing"]


def test_a_door_older_than_the_terminal_source_is_infrastructure_not_a_supervisor_end():
    with pytest.raises(harness._TransportError, match="older than terminalSource"):
        _stop([(_child("c1", source=""),)])
