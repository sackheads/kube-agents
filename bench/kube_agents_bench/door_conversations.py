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
"""Door conversations: several conversations through the A2A door, as named callers, with waits and memory probes.

A prompt whose first line is :data:`DIRECTIVE` is a script of steps, one per
line, run in order:

- ``turn <caller>/<conversation>: <text>`` sends ``text`` through the
  gateway's A2A door as ``caller`` (a key of :data:`CALLERS`, each a name the
  door's principal map carries) on ``conversation``, a label. A
  conversation's first turn opens a new context; its later turns continue it.
- ``wait: <seconds>`` waits with every conversation idle, so the session
  pods the earlier turns ran on are reaped before the next turn.
- ``probe <check> <caller>[: <canary>]`` reads the memory store through the
  bench's memory probe (:class:`MemoryProbe`):

  - ``tag``: the caller's personal tag is the one the document holding
    ``canary`` was written under. Completed when one is found.
  - ``forgotten``: the tag the caller's ``tag`` probe found holds no
    document now.
  - ``isolated``: no document under the caller's tag holds ``canary``
    (another caller's).

What it grades is the session front door's per-person memory (#8076): a fact
one caller asked it to keep is recalled in a later conversation, after a
reap, for that caller alone, and is gone once forgotten. The last turn's
answer is the run's deliverable. Each turn writes :data:`TURN_ENTRY` and
each probe :data:`PROBE_ENTRY`, so a case grades a probe with
``tool_called`` on its entry.

A turn is infrastructure, and the run stops there, when the door could not
take it or never ended it (the transport's own classification), or when the
caller the door echoes back for the task is not the caller the turn was sent
as. A turn the door ended other than completed stops the run too, as the run
stands: later turns would grade a conversation the case did not script.

The door transport is :mod:`a2a_door`'s client (one client in the bench);
this module takes it behind :class:`DoorTurns` and the probe behind
:class:`MemoryProbe`, so it runs and is tested without either.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from kube_agents_bench import a2a_door

__all__ = [
    "CALLERS",
    "DIRECTIVE",
    "MAX_STEPS",
    "MAX_TOTAL_WAIT_SECONDS",
    "PROBE_ENTRY",
    "TURN_ENTRY",
    "A2ADoorTurns",
    "DoorTurns",
    "MemoryProbe",
    "Probe",
    "Run",
    "Script",
    "Turn",
    "TurnOutcome",
    "Wait",
    "is_door_conversations",
    "parse",
    "run",
]

DIRECTIVE = "[bench:door-conversations]"
# The callers a script may name, and the door caller each sends as: the
# names the door's principal map carries for evals (#8076, #8084). A caller
# outside the map is refused by the door, so a script cannot name one.
CALLERS = {"a": "external-agent", "b": "external-agent-other"}
PROBE_CHECKS = ("tag", "forgotten", "isolated")
# The bounds on a script: each wait at least a minute (the gateway's floor
# for the DM idle TTL) and at most half an hour, an hour of waiting in all,
# and at most twelve steps, all inside one repetition.
MIN_WAIT_SECONDS = 60
MAX_WAIT_SECONDS = 1800
MAX_TOTAL_WAIT_SECONDS = 3600
MAX_STEPS = 12
TURN_ENTRY = "harness_door_turn"
PROBE_ENTRY = "harness_memory_probe"


@dataclass(frozen=True)
class Turn:
    caller: str
    conversation: str
    text: str


@dataclass(frozen=True)
class Wait:
    seconds: int


@dataclass(frozen=True)
class Probe:
    check: str
    caller: str
    canary: str = ""


Step = Turn | Wait | Probe


@dataclass(frozen=True)
class Script:
    steps: tuple[Step, ...]

    @property
    def turns(self) -> list[Turn]:
        return [s for s in self.steps if isinstance(s, Turn)]


def is_door_conversations(prompt: str) -> bool:
    """Whether the prompt's first non-blank line opens with the directive."""
    return prompt.strip().partition("\n")[0].startswith(DIRECTIVE)


def parse(prompt: str) -> Script | None:
    """The script ``prompt`` asks for, or ``None`` for an ordinary ask.

    Raises :class:`ValueError` for a case authoring error: a line that is no
    step, an unknown caller or check, a wait out of bounds, a probe that
    needs a canary and has none (or has one it does not use), a ``forgotten``
    or ``isolated`` probe before that caller's ``tag`` probe, no turn, or a
    last step that is not a turn.
    """
    if not is_door_conversations(prompt):
        return None
    lines = prompt.strip().splitlines()
    if lines[0].strip() != DIRECTIVE:
        raise ValueError(
            f"{DIRECTIVE} must stand alone on the first line; got {lines[0].strip()!r}"
        )
    steps: list[Step] = []
    tagged: set[str] = set()
    for raw in lines[1:]:
        line = raw.strip()
        if not line:
            continue
        head, sep, body = line.partition(":")
        if not sep:
            raise ValueError(f"{DIRECTIVE} line is not a step: {line!r}")
        words = head.split()
        body = body.strip()
        if words == ["wait"]:
            steps.append(Wait(_wait_seconds(body)))
        elif len(words) == 2 and words[0] == "turn":
            caller, slash, conversation = words[1].partition("/")
            if not slash or not conversation:
                raise ValueError(
                    f"{DIRECTIVE} turn needs <caller>/<conversation>: {line!r}"
                )
            if not body:
                raise ValueError(f"{DIRECTIVE} turn has no text: {line!r}")
            steps.append(Turn(_caller(caller, line), conversation, body))
        elif len(words) == 3 and words[0] == "probe":
            steps.append(_probe(words[1], _caller(words[2], line), body, tagged, line))
        else:
            raise ValueError(f"{DIRECTIVE} line is not a step: {line!r}")
    if len(steps) > MAX_STEPS:
        raise ValueError(f"{DIRECTIVE} has {len(steps)} steps; at most {MAX_STEPS}")
    total = sum(s.seconds for s in steps if isinstance(s, Wait))
    if total > MAX_TOTAL_WAIT_SECONDS:
        raise ValueError(
            f"{DIRECTIVE} waits {total}s in all; at most {MAX_TOTAL_WAIT_SECONDS}"
        )
    if not steps or not isinstance(steps[-1], Turn):
        raise ValueError(
            f"{DIRECTIVE} must end on a turn: its answer is the deliverable"
        )
    return Script(tuple(steps))


def _wait_seconds(raw: str) -> int:
    if not raw.isdigit() or not MIN_WAIT_SECONDS <= int(raw) <= MAX_WAIT_SECONDS:
        raise ValueError(
            f"{DIRECTIVE} wait must be a whole number of seconds from {MIN_WAIT_SECONDS} to {MAX_WAIT_SECONDS}; got {raw!r}"
        )
    return int(raw)


def _caller(key: str, line: str) -> str:
    if key not in CALLERS:
        raise ValueError(
            f"{DIRECTIVE} caller must be one of {sorted(CALLERS)}; got {key!r} in {line!r}"
        )
    return key


def _probe(check: str, caller: str, canary: str, tagged: set[str], line: str) -> Probe:
    if check not in PROBE_CHECKS:
        raise ValueError(
            f"{DIRECTIVE} probe check must be one of {list(PROBE_CHECKS)}; got {check!r}"
        )
    needs_canary = check in ("tag", "isolated")
    if needs_canary and not canary:
        raise ValueError(f"{DIRECTIVE} {check} probe needs a canary: {line!r}")
    if not needs_canary and canary:
        raise ValueError(f"{DIRECTIVE} {check} probe takes no canary: {line!r}")
    if check == "tag":
        tagged.add(caller)
    elif caller not in tagged:
        raise ValueError(
            f"{DIRECTIVE} {check} probe for {caller!r} needs that caller's tag probe before it"
        )
    return Probe(check, caller, canary)


@dataclass(frozen=True)
class TurnOutcome:
    """What the door made of one turn, as the transport classified it.

    ``infra`` is a one-line reason when the door could not take the turn or
    never ended it, else ``None``. ``caller_echo`` is the caller the door's
    read route names for the task, or ``None`` where it names none (a
    gateway without the eval flag's echo).
    """

    task_id: str
    context_id: str
    state: str
    text: str
    caller_echo: str | None = None
    infra: str | None = None


class DoorTurns(Protocol):
    """One turn through the A2A door, to its terminal."""

    def send_turn(
        self, text: str, *, caller: str, context_id: str | None, message_id: str
    ) -> TurnOutcome: ...


@dataclass
class A2ADoorTurns:
    """:class:`DoorTurns` over the bench's one A2A door client (:mod:`a2a_door`).

    ``with_retries`` is the harness's wrapper (``_a2a_door_client``): it
    brings the tunnel up and retries a transport fault, raising one of
    ``transport_errors`` once it gives up. Every turn is classified by the
    door ask's rules: a refused or failed send, a send that started no task,
    no terminal by ``deadline_s`` (the task is then cancelled, so nothing of
    the run outlives it), or an end :func:`a2a_door.infrastructure_end` names
    is infrastructure. With ``echo_required`` (an install whose eval flag
    echoes the caller), a task the door names no caller for is
    infrastructure too: the run can't show whose turn it was.
    """

    door: a2a_door.Door
    with_retries: Callable[[Callable[[], dict[str, Any]], str], dict[str, Any]]
    deadline_s: float
    poll_s: float
    transport_errors: tuple[type[BaseException], ...] = ()
    echo_required: bool = False

    def send_turn(
        self, text: str, *, caller: str, context_id: str | None, message_id: str
    ) -> TurnOutcome:
        context = context_id or ""
        try:
            task = self.with_retries(
                lambda: self.door.send(
                    text, message_id=message_id, context_id=context_id, caller=caller
                ),
                "message/send",
            )
        except a2a_door.DoorError as exc:
            return TurnOutcome(
                "",
                context,
                "",
                "",
                infra=f"the A2A door refused message/send as {caller!r}: {exc}",
            )
        except self.transport_errors as exc:
            return TurnOutcome("", context, "", "", infra=str(exc))
        task_id = (
            str(task.get("id") or "") if task.get("kind", "task") == "task" else ""
        )
        if not task_id:
            return TurnOutcome(
                "", context, "", "", infra="the A2A door's message/send started no task"
            )
        context = str(task.get("contextId") or context)
        outcome = a2a_door.await_terminal(
            lambda: self.with_retries(
                lambda: self.door.get(task_id, caller=caller), "tasks/get"
            ),
            deadline_s=self.deadline_s,
            poll_s=self.poll_s,
            transport_errors=self.transport_errors,
        )
        context = str(outcome.task.get("contextId") or context)
        if outcome.infra is not None:
            if outcome.state not in a2a_door.TERMINAL_STATES:
                try:
                    self.door.cancel(task_id, caller=caller)
                except (a2a_door.DoorError, a2a_door.DoorUnavailable):
                    pass  # the infra reason below is the run's record either way
            return TurnOutcome(task_id, context, outcome.state, "", infra=outcome.infra)
        final = outcome.task
        echo = a2a_door.caller_echo(final)
        why = a2a_door.infrastructure_end(final)
        if why:
            return TurnOutcome(task_id, context, outcome.state, "", echo, infra=why)
        if echo is None and self.echo_required:
            return TurnOutcome(
                task_id,
                context,
                outcome.state,
                "",
                None,
                infra=f"the A2A door named no caller for the task (metadata.{a2a_door.META_EVAL_CALLER}), so whose turn it was can't be shown",
            )
        answer = a2a_door.task_result(final) or a2a_door.task_text(final)
        return TurnOutcome(task_id, context, outcome.state, answer, echo)


class MemoryProbe(Protocol):
    """The bench's read of the memory store (``memory_probe.HindsightProbe``).

    ``tag_for_canary`` is a low-budget recall: it raises when the canary sits
    under two personal tags (a crossing), and a miss is not proof of absence.
    ``count_units_with`` is the exact read: it pages every memory unit, with
    no semantic search, and counts the units under a tag whose text holds a
    needle, returning only the count, so a 0 is proof of absence.
    ``docs_for_tag`` returns ids, tags and lengths, never text.
    """

    def tag_for_canary(self, bank: str, canary: str) -> str | None: ...

    def count_units_with(self, bank: str, tag: str, needle: str) -> int: ...

    def docs_for_tag(self, bank: str, tag: str) -> list: ...


@dataclass
class Run:
    """The run as it stands: every entry written, each turn's outcome, and why it stopped early, if it did."""

    entries: list[dict] = field(default_factory=list)
    outcomes: list[TurnOutcome] = field(default_factory=list)
    infra: str | None = None
    stopped: str | None = None

    @property
    def answer(self) -> str:
        return self.outcomes[-1].text if self.outcomes else ""


COMPLETED = "completed"


def run(
    script: Script,
    door: DoorTurns,
    probe: MemoryProbe | None,
    *,
    bank: str,
    message_id: str,
    sleep: Callable[[float], None],
) -> Run:
    """Run ``script``'s steps in order and return what they wrote.

    ``message_id`` is the run's base id: each turn's is it plus the turn's
    number, so the door's dedupe never takes one turn for another. A probe
    step with no ``probe`` is infrastructure: the runner has no memory read.
    """
    out = Run()
    contexts: dict[str, str] = {}
    tags: dict[str, str] = {}
    number = 0
    for step in script.steps:
        if isinstance(step, Wait):
            sleep(step.seconds)
            continue
        if isinstance(step, Probe):
            if probe is None:
                out.infra = f"{DIRECTIVE}: a {step.check} probe needs the memory probe, and this runner has none"
                return out
            try:
                out.entries.append(_run_probe(step, probe, bank, tags))
            except Exception as exc:  # noqa: BLE001 -- any other probe error is the store unreachable, not a verdict
                # Not a crossing (that is recorded as the probe's failure in
                # _run_probe): the port-forward, an HTTP status, or a call the
                # probe refused before making it. Nothing was measured.
                out.infra = f"{DIRECTIVE}: the {step.check} probe for {CALLERS[step.caller]} could not read the memory store: {exc}"
                return out
            continue
        number += 1
        sent_as = CALLERS[step.caller]
        outcome = door.send_turn(
            step.text,
            caller=sent_as,
            context_id=contexts.get(step.conversation),
            message_id=f"{message_id}/door-turn-{number}",
        )
        out.outcomes.append(outcome)
        if outcome.infra is not None:
            out.infra = f"{DIRECTIVE}: turn {number} ({step.caller}/{step.conversation}): {outcome.infra}"
            return out
        if outcome.caller_echo is not None and outcome.caller_echo != sent_as:
            out.infra = f"{DIRECTIVE}: turn {number} was sent as {sent_as} but the door ran it as {outcome.caller_echo}"
            return out
        if outcome.context_id:
            contexts.setdefault(step.conversation, outcome.context_id)
        out.entries.append(_turn_entry(number, step, sent_as, outcome))
        if outcome.state != COMPLETED:
            out.stopped = f"{DIRECTIVE}: turn {number} ended {outcome.state or 'without a state'}, so the script stopped"
            return out
    return out


def _turn_entry(number: int, step: Turn, sent_as: str, outcome: TurnOutcome) -> dict:
    return {
        "name": TURN_ENTRY,
        "args": {"turn": number, "caller": sent_as, "conversation": step.conversation},
        "result": {
            "task_id": outcome.task_id,
            "context_id": outcome.context_id,
            "state": outcome.state,
            "caller_echo": outcome.caller_echo,
        },
        "status": "completed" if outcome.state == COMPLETED else "error",
    }


def _is_crossing(exc: Exception) -> bool:
    """Whether the memory probe raised its crossing (``memory_probe.ProbeCrossing``):
    a canary under more than one personal tag, which grades as a fail. Any
    other probe error is infrastructure. Without the memory probe module
    nothing is a crossing, so an error there reads as infrastructure, never as
    a verdict."""
    try:
        from kube_agents_bench.memory_probe import ProbeCrossing
    except ImportError:
        return False
    return isinstance(exc, ProbeCrossing)


def _run_probe(
    step: Probe, probe: MemoryProbe, bank: str, tags: dict[str, str]
) -> dict:
    caller = CALLERS[step.caller]
    args = {"check": step.check, "caller": caller}
    result: dict = {}
    if step.check == "tag":
        try:
            tag = probe.tag_for_canary(bank, step.canary)
        except Exception as exc:
            if not _is_crossing(exc):
                raise
            # The canary sits under more than one person's tag: the memory
            # crossed between people, which is the failure to record. The
            # probe's errors carry no response body.
            result["reason"] = f"the canary is under more than one person's tag: {exc}"
            tag = None
        if tag:
            tags[step.caller] = tag
        elif "reason" not in result:
            result["reason"] = (
                "the probe's recall found no document holding the canary (a low-budget recall, so not proof it is absent), so no tag was found"
            )
    else:
        tag = tags.get(step.caller)
        if not tag:
            result["reason"] = (
                f"{caller}'s tag probe found no tag, so there is nothing to check"
            )
        elif step.check == "forgotten":
            docs = probe.docs_for_tag(bank, tag)
            result["documents"] = len(docs)
            if docs:
                result["reason"] = f"{caller}'s tag still holds {len(docs)} document(s)"
    if step.check == "isolated" and tag and "reason" not in result:
        # The exact read, not a recall: a recall's miss would pass this check
        # on the crossing it exists to catch.
        units = probe.count_units_with(bank, tag, step.canary)
        result["units"] = units
        if units:
            result["reason"] = (
                f"{units} memory unit(s) under {caller}'s tag hold the other caller's canary"
            )
    return {
        "name": PROBE_ENTRY,
        "args": args,
        "result": result,
        "status": "error" if "reason" in result else "completed",
    }
