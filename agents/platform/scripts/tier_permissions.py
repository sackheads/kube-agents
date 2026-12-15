"""The broker's side of a tier's permission set (#9367, phase one of #9329).

A Tier may carry read rules. The operator renders them into
``tier-permissions.json`` (the ``<agent>-a2a-tier-permissions`` ConfigMap), and
kube-proxy's task credential gate holds each of a profile worker's requests to
its tier's rules, request by request (kube-proxy/taskgate/tierrule.go).

The broker only sees a kubectl command line, not the API requests it makes, so
it can't apply those rules. It refuses a profile task's kubectl outright when
the task's tier is in the file instead: a narrowed tier's kubectl goes through
kube-proxy or doesn't run. A tier the file doesn't list is unchanged.

- A missing file narrows no tier: the operator renders it only while some tier
  sets permissions. A file that goes away after being there is logged once.
- A file that is there but can't be read or parsed refuses every profile
  task's kubectl, since the broker can't tell which tiers are narrowed. A good
  file read earlier stays in effect instead, as kube-proxy keeps its last good
  table.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from dataclasses import dataclass

LOGGER = logging.getLogger(__name__)

# The operator renders this on the broker (brokerTierPermissionsFileEnv).
# Unset or blank: no tier is narrowed.
TIER_PERMISSIONS_FILE_ENV = "CREDENTIAL_PROXY_TIER_PERMISSIONS_FILE"

# kube-proxy's ReasonTierPermissions: one rule id for the refusal on either path.
RULE_TIER_PERMISSIONS = "caller.tier-permissions"

REMOVED_MESSAGE = (
    "the tier permissions file is gone; tiers that had permissions are no longer refused kubectl through the broker"
)
FAILED_MESSAGE = "the tier permissions file couldn't be loaded; the last good one stays in effect"


@dataclass(frozen=True)
class Decision:
    """Whether a tier's kubectl may run through the broker, and why not."""

    refused: bool
    message: str = ""


ALLOWED = Decision(False)


# The keys each object of the file may hold, spelled exactly: kube-proxy's
# reader refuses any other key, a key in another case and a repeated key, and
# so does this one, so the two read one table.
FILE_KEYS = frozenset({"tiers"})
TIER_KEYS = frozenset({"name", "hash", "error", "kubernetes"})
KUBERNETES_KEYS = frozenset({"rules"})
RULE_KEYS = frozenset({"apiGroups", "resources", "resourceNames", "verbs"})


def _no_repeated_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    out: dict[str, object] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"key {key!r} is repeated")
        out[key] = value
    return out


def _object(value: object, keys: frozenset[str], what: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{what} isn't an object")
    unknown = sorted(set(value) - keys)
    if unknown:
        raise ValueError(f"{what} has keys the file doesn't: {unknown}")
    return value


@dataclass(frozen=True)
class TierEntry:
    """One tier as the file lists it.

    ``hash`` is the operator's hash of the tier's rules, compared as an opaque
    string with the rendered ClusterRole's annotation (tier_identity). ``error``
    is set on a tier the operator rendered deny-all. ``rules`` are the rule
    objects as the file holds them.
    """

    name: str
    hash: str
    error: str
    rules: tuple[dict, ...]


def parse_tiers(raw: bytes) -> dict[str, TierEntry]:
    """The tiers the file lists, by name, rules or deny-all alike.

    Raises ValueError for anything that isn't the operator's shape, read as
    strictly as kube-proxy reads it: only the file's own keys, spelled exactly
    and none repeated, a ``tiers`` list of objects each with a non-empty string
    name, and no tier listed twice. A ``hash`` or ``error`` that is present
    must be a string.
    """
    data = _object(json.loads(raw, object_pairs_hook=_no_repeated_keys), FILE_KEYS, "the file")
    if not isinstance(data.get("tiers"), list):
        raise ValueError('no "tiers" list')
    tiers: dict[str, TierEntry] = {}
    for entry in data["tiers"]:
        entry = _object(entry, TIER_KEYS, "a tier entry")
        name = entry.get("name")
        if not isinstance(name, str) or not name:
            raise ValueError("a tier entry with no name")
        if name in tiers:
            raise ValueError(f"tier {name!r} is listed twice")
        for key in ("hash", "error"):
            if not isinstance(entry.get(key, ""), str):
                raise ValueError(f"tier {name!r}'s {key} isn't a string")
        rules: list = []
        if "kubernetes" in entry:
            kubernetes = _object(entry["kubernetes"], KUBERNETES_KEYS, f"tier {name!r}'s kubernetes")
            rules = kubernetes.get("rules", [])
            if not isinstance(rules, list):
                raise ValueError(f"tier {name!r}'s rules aren't a list")
            for rule in rules:
                _object(rule, RULE_KEYS, f"a rule of tier {name!r}")
        tiers[name] = TierEntry(name, entry.get("hash", ""), entry.get("error", ""), tuple(rules))
    return tiers


def parse_tier_names(raw: bytes) -> frozenset[str]:
    """The names of the tiers the file lists, rules or deny-all alike (parse_tiers)."""
    return frozenset(parse_tiers(raw))


class TierPermissions:
    """The tier permissions file, re-read when it changes.

    ``decide`` is called once per profile kubectl command. It stats the file and
    re-reads it only when its size, modification time or inode changed, so an
    unchanged file costs one stat.
    """

    def __init__(self, path: str) -> None:
        self._path = path.strip()
        self._lock = threading.Lock()
        self._stat: tuple[int, int, int, int] | None = None
        self._tiers: dict[str, TierEntry] | None = None  # the last good file's tiers
        self._present = False
        self._unreadable = False
        self._last_failure = ""

    @property
    def configured(self) -> bool:
        """Whether the broker was given a tier permissions file path at all."""
        return bool(self._path)

    @classmethod
    def from_env(cls, environ: dict[str, str] | os._Environ[str] = os.environ) -> TierPermissions:
        return cls(environ.get(TIER_PERMISSIONS_FILE_ENV, ""))

    def _refresh(self) -> None:
        try:
            st = os.stat(self._path)
        except FileNotFoundError:
            if self._present:
                LOGGER.warning("%s path=%s", REMOVED_MESSAGE, self._path)
            self._stat, self._tiers, self._present, self._unreadable, self._last_failure = None, None, False, False, ""
            return
        except OSError as exc:
            self._fail(exc)
            return
        key = (st.st_size, st.st_mtime_ns, st.st_dev, st.st_ino)
        if self._present and key == self._stat:
            return
        try:
            with open(self._path, "rb") as fh:
                raw = fh.read()
        except FileNotFoundError:
            self._stat = None
            return
        except OSError as exc:
            self._fail(exc)
            return
        self._stat, self._present = key, True
        try:
            tiers = parse_tiers(raw)
        except Exception as exc:  # noqa: BLE001 -- any file that doesn't parse, a RecursionError included, fails closed
            self._fail(exc)
            return
        self._tiers, self._unreadable, self._last_failure = tiers, False, ""

    def _fail(self, exc: BaseException) -> None:
        self._present = True
        if self._tiers is None:
            self._unreadable = True
        failure = f"{type(exc).__name__}: {exc}"
        if failure != self._last_failure:
            self._last_failure = failure
            LOGGER.warning("%s path=%s error=%s", FAILED_MESSAGE, self._path, failure[:256])

    def decide(self, tier: str | None) -> Decision:
        """Whether a profile task at ``tier`` may run kubectl through the broker.

        ``tier`` None is a profile caller whose task credential named no tier:
        refused whenever any tier is narrowed, since the broker can't tell
        whether it is one of them.
        """
        if not self._path:
            return ALLOWED
        with self._lock:
            self._refresh()
            names, unreadable = frozenset(self._tiers or ()), self._unreadable
        if unreadable:
            return Decision(
                True,
                "The tier permissions file couldn't be read, so the broker can't tell whether this task's tier "
                "narrows what it may read; kubectl isn't run.",
            )
        if not names:
            return ALLOWED
        if tier is None or tier in names:
            return Decision(
                True,
                f"Tier {tier!r} has its own permissions, which only kube-proxy can check request by request; "
                "the broker doesn't run kubectl for it. Turn the profile kube-proxy route on "
                "(the operator's A2A_PROFILE_KUBE_PROXY) so the task's kubectl goes through kube-proxy.",
            )
        return ALLOWED

    def lookup(self, tier: str) -> Lookup:
        """The file's entry for ``tier``, for the tier-identity mint (tier_identity).

        Unlike ``decide``, nothing here is permissive: no path, no file, a file
        that has never loaded, and a tier the file doesn't list are each an
        answer with no entry, and the reason the mint refuses with.
        """
        if not self._path:
            return Lookup(None, "the broker has no tier permissions file (CREDENTIAL_PROXY_TIER_PERMISSIONS_FILE)")
        with self._lock:
            self._refresh()
            tiers, unreadable, present = self._tiers, self._unreadable, self._present
        if unreadable:
            return Lookup(None, "the tier permissions file couldn't be read")
        if not present or tiers is None:
            return Lookup(None, "no tier sets permissions, so the tier permissions file isn't rendered")
        entry = tiers.get(tier)
        if entry is None:
            return Lookup(None, f"tier {tier!r} sets no permissions")
        if entry.error:
            return Lookup(None, f"tier {tier!r} is rendered deny-all: {entry.error[:200]}")
        if not entry.hash:
            return Lookup(None, f"tier {tier!r} has no rules hash in the tier permissions file")
        return Lookup(entry, "")

    def snapshot(self) -> tuple[tuple[int, int, int, int] | None, tuple[str, ...]]:
        """The file's stat key and its tier names, refreshed: what the probe re-runs on."""
        if not self._path:
            return None, ()
        with self._lock:
            self._refresh()
            return self._stat, tuple(sorted(self._tiers or ()))


@dataclass(frozen=True)
class Lookup:
    """``lookup``'s answer: the entry, or None and why not."""

    entry: TierEntry | None
    reason: str
