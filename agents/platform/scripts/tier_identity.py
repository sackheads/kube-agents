"""Tier identity: the broker reaches a cluster as the caller's tier (#9520, #9489).

With the switch on (``A2A_TIER_IDENTITY=true``), a profile task's kubectl no
longer runs on the broker's own Google identity. For each command the broker:

1. takes the tier from the caller's verified task credential;
2. reads the tier's ClusterRole and ClusterRoleBinding on the target cluster
   and checks the role's rules hash against ``tier-permissions.json``, and the
   binding's role and subject against the names below;
3. calls TokenRequest for the tier's ServiceAccount on that cluster (600 s, the
   API's minimum), and writes the kubeconfig with that token.

The token is cached per (cluster, tier, rules hash) until two minutes before it
expires. Tasks at one tier share it; they have the same authority.

Every failure refuses the command, naming the cluster and the tier: a missing
object, a hash that doesn't match, a refused read or a refused mint. There is
no fallback to the broker's own identity, the same rule the scoped pool keeps.

The objects on each target cluster are the customer's to apply (the bundle,
#9518). The broker's Google service account holds two grants there, bound by
its numeric ID: ``create`` on ``serviceaccounts/token`` for the tier
ServiceAccounts by name, and ``get`` on the tier ClusterRoles and bindings by
name. Its reads and mints go to the cluster's own API server, so a token is
scoped to the cluster that issued it.

The readiness probe (``Prober``) runs on the broker's own schedule, never on a
request: per cluster and tier, a live mint, the hash check, and one access
review of a rule the tier grants, made as the minted token. Its results carry
no token and no API response body, only the reason.

Standard library only, with google.auth imported lazily for the broker's own
access token, as scoped_sa_pool does.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import os
import re
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Callable, Iterable, Protocol

import tier_permissions

LOGGER = logging.getLogger(__name__)

# The switch, read the same way by the gateway, the broker and kube-proxy:
# "true" is on; anything else, unset included, is off.
TIER_IDENTITY_ENV = "A2A_TIER_IDENTITY"

# The namespace every tier ServiceAccount lives in on a target cluster. Fixed,
# so the bundle is the same YAML on every cluster.
TIER_NAMESPACE = "kube-agents-system"
# The rendered ClusterRole's name is kubeagents-tier.<agent namespace>.<tier>
# (the operator's tierRBACClusterRolePrefix). The tier's ServiceAccount and its
# ClusterRoleBinding take the same name: neither a namespace nor a tier name
# holds a dot, so two installs sharing a cluster never collide.
TIER_OBJECT_PREFIX = "kubeagents-tier."
# On each rendered ClusterRole (the operator's tierPermissionsHashAnnotation).
HASH_ANNOTATION = "kubeagents.x-k8s.io/tier-permissions-hash"

# TokenRequest's minimum, and how long before expiry a cached token is replaced.
TOKEN_SECONDS = 600
REFRESH_MARGIN_SECONDS = 120
# A GKE DNS endpoint's host ends in this; gcloud writes no CA for one.
DNS_ENDPOINT_SUFFIX = ".gke.goog"
# One request to a target cluster's API server.
REQUEST_TIMEOUT_SECONDS = 10.0
# The most of a response body read; a TokenRequest or RBAC object is a few KB.
MAX_RESPONSE_BYTES = 256 * 1024

# The rule id a refusal is answered under.
RULE_TIER_IDENTITY = "caller.tier-identity"

CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"

# A Kubernetes namespace (and a tier name, which the CRD holds to the same
# shape): a DNS label.
_DNS_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")


def enabled(environ: dict[str, str] | os._Environ[str] = os.environ) -> bool:
    return environ.get(TIER_IDENTITY_ENV) == "true"


def object_name(agent_namespace: str, tier: str) -> str:
    """The tier's ClusterRole, ClusterRoleBinding and ServiceAccount name."""
    return f"{TIER_OBJECT_PREFIX}{agent_namespace}.{tier}"


class Refusal(Exception):
    """A command refused under tier identity. The message names the cluster and the tier."""


@dataclass(frozen=True)
class Endpoint:
    """A target cluster's API server, from the kubeconfig gcloud wrote for it.

    ``ca_pem`` is the cluster CA for an IP endpoint. It is "" for a DNS endpoint
    (``*.gke.goog``), which Google's frontend serves with a publicly signed
    certificate: that one is verified against the system trust store, and the
    cluster CA, which signs only the IP endpoints, would refuse it.
    """

    server: str
    ca_pem: str


def endpoint_from_kubeconfig(text: str) -> Endpoint:
    """The current context's cluster server and CA. Raises ValueError otherwise.

    The kubeconfig is the managed one the broker wrote with get-credentials,
    never one the agent authored.
    """
    import yaml

    document = yaml.safe_load(text)
    if not isinstance(document, dict):
        raise ValueError("the kubeconfig isn't a mapping")
    current = document.get("current-context")
    contexts = {c.get("name"): c.get("context") or {} for c in document.get("contexts") or [] if isinstance(c, dict)}
    clusters = {c.get("name"): c.get("cluster") or {} for c in document.get("clusters") or [] if isinstance(c, dict)}
    context = contexts.get(current)
    if not isinstance(context, dict):
        raise ValueError("the kubeconfig's current context isn't defined")
    cluster = clusters.get(context.get("cluster"))
    if not isinstance(cluster, dict):
        raise ValueError("the kubeconfig's current context names no cluster")
    server = cluster.get("server")
    ca_data = cluster.get("certificate-authority-data")
    if not isinstance(server, str) or not server.startswith("https://"):
        raise ValueError("the kubeconfig's cluster has no https server")
    if not ca_data:
        host = (urllib.parse.urlsplit(server).hostname or "").lower()
        if host.endswith(DNS_ENDPOINT_SUFFIX):
            return Endpoint(server.rstrip("/"), "")
        raise ValueError("the kubeconfig's cluster has no certificate-authority-data")
    if not isinstance(ca_data, str):
        raise ValueError("the kubeconfig's certificate-authority-data isn't a string")
    try:
        ca_pem = base64.b64decode(ca_data, validate=True).decode("ascii")
    except (binascii.Error, UnicodeDecodeError) as exc:
        raise ValueError("the kubeconfig's certificate-authority-data doesn't decode") from exc
    return Endpoint(server.rstrip("/"), ca_pem)


class Transport(Protocol):
    def __call__(
        self, method: str, url: str, ca_pem: str, bearer: str, body: dict | None, timeout: float
    ) -> tuple[int, bytes]: ...


def https_request(
    method: str, url: str, ca_pem: str, bearer: str, body: dict | None, timeout: float
) -> tuple[int, bytes]:
    """One HTTPS call to a target API server, verified against its own CA.

    An empty ``ca_pem`` is a DNS endpoint, verified against the system trust
    store (Endpoint). No proxy from the environment, no redirect followed.
    Returns the status and at most MAX_RESPONSE_BYTES of the body.
    """
    context = ssl.create_default_context(cadata=ca_pem) if ca_pem else ssl.create_default_context()
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = urllib.request.Request(url, data=data, method=method)
    request.add_header("Authorization", f"Bearer {bearer}")
    request.add_header("Accept", "application/json")
    if data is not None:
        request.add_header("Content-Type", "application/json")

    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):  # noqa: ANN002, ANN003
            return None

    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=context), _NoRedirect()
    )
    try:
        with opener.open(request, timeout=timeout) as response:
            return response.status, response.read(MAX_RESPONSE_BYTES)
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, exc.read(MAX_RESPONSE_BYTES)
        finally:
            exc.close()


class GoogleAccessToken:
    """The broker's own Google access token, for the mint and the reads.

    Refreshed by google.auth when near expiry. Only the bundle's two grants
    accept it on a target cluster once the broker's project roles are dropped.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._credentials = None

    def __call__(self) -> str:
        import google.auth
        from google.auth.transport.requests import Request

        with self._lock:
            if self._credentials is None:
                self._credentials, _ = google.auth.default(scopes=[CLOUD_PLATFORM_SCOPE])
            if not self._credentials.valid:
                self._credentials.refresh(Request())
            token = self._credentials.token
        if not token:
            raise RuntimeError("no Google access token")
        return token


def credential_id(token: str) -> str:
    """The token's audit credential ID (``JTI=<jti>``), or "" if it carries none.

    Read from the JWT's payload without verifying it: the API server issued it
    over TLS a moment ago, and the ID is for the log line only, never a check.
    """
    parts = token.split(".")
    if len(parts) != 3:
        return ""
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        claims = json.loads(base64.urlsafe_b64decode(payload))
    except (binascii.Error, ValueError):
        return ""
    jti = claims.get("jti") if isinstance(claims, dict) else None
    if not isinstance(jti, str) or not jti or len(jti) > 128 or not jti.isprintable():
        return ""
    return f"JTI={jti}"


def _reason(status: int, body: bytes) -> str:
    """A short reason from a refused call: the status and the API's ``reason`` word only."""
    word = ""
    try:
        parsed = json.loads(body)
        if isinstance(parsed, dict) and isinstance(parsed.get("reason"), str):
            word = parsed["reason"]
    except ValueError:
        pass
    word = word if re.fullmatch(r"[A-Za-z]{1,40}", word) else ""
    return f"HTTP {status}" + (f" {word}" if word else "")


@dataclass(frozen=True)
class _Cached:
    token: str
    expires_at: float


class TierMinter:
    """The check and the mint, and the per-(cluster, tier, hash) token cache.

    ``lookup`` is the broker's tier permissions file (tier_permissions); the
    Google token, transport and clock are injected so every path is tested
    without a cluster.
    """

    def __init__(
        self,
        agent_namespace: str,
        lookup: Callable[[str], tier_permissions.Lookup],
        google_token: Callable[[], str] | None = None,
        transport: Transport = https_request,
        clock: Callable[[], float] = time.time,
        timeout: float = REQUEST_TIMEOUT_SECONDS,
    ) -> None:
        if not _DNS_LABEL.match(agent_namespace or ""):
            raise ValueError(
                f"tier identity needs the agent's namespace to name the tier objects; got {agent_namespace!r}"
            )
        self.agent_namespace = agent_namespace
        self._lookup = lookup
        self._google_token = google_token or GoogleAccessToken()
        self._transport = transport
        self._clock = clock
        self._timeout = timeout
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, str, str], _Cached] = {}
        self._pair_locks: dict[tuple[str, str], threading.Lock] = {}

    def _refuse(self, cluster: str, tier: str, why: str) -> Refusal:
        return Refusal(
            f"tier identity refused cluster {cluster} tier {tier!r}: {why}; "
            "the broker doesn't fall back to its own identity"
        )

    def _expected_hash(self, cluster: str, tier: str) -> str:
        if not _DNS_LABEL.match(tier):
            raise self._refuse(cluster, tier, "the tier isn't a valid tier name")
        found = self._lookup(tier)
        if found.entry is None:
            raise self._refuse(cluster, tier, found.reason)
        return found.entry.hash

    def _get(self, cluster: str, tier: str, endpoint: Endpoint, path: str, what: str, bearer: str) -> dict:
        try:
            status, body = self._transport("GET", endpoint.server + path, endpoint.ca_pem, bearer, None, self._timeout)
        except (OSError, ssl.SSLError, ValueError) as exc:
            raise self._refuse(cluster, tier, f"couldn't reach the API server ({type(exc).__name__})") from None
        if status == 200:
            try:
                parsed = json.loads(body)
            except ValueError:
                parsed = None
            if isinstance(parsed, dict):
                return parsed
            raise self._refuse(cluster, tier, f"the API server's answer for {what} isn't an object")
        if status == 404:
            raise self._refuse(cluster, tier, f"{what} doesn't exist; apply the tier bundle")
        if status in (401, 403):
            raise self._refuse(
                cluster, tier,
                f"the broker may not read {what} ({_reason(status, body)}); "
                "the bundle's reader binding is missing or doesn't name this tier",
            )
        raise self._refuse(cluster, tier, f"reading {what} answered {_reason(status, body)}")

    def check(self, cluster: str, tier: str, endpoint: Endpoint, expected: str, bearer: str) -> None:
        """The tier's ClusterRole carries ``expected``, and its binding names the tier ServiceAccount."""
        name = object_name(self.agent_namespace, tier)
        quoted = urllib.parse.quote(name, safe="")
        role = self._get(
            cluster, tier, endpoint, f"/apis/rbac.authorization.k8s.io/v1/clusterroles/{quoted}",
            f"ClusterRole {name}", bearer,
        )
        annotations = (role.get("metadata") or {}).get("annotations") or {}
        found = annotations.get(HASH_ANNOTATION) if isinstance(annotations, dict) else None
        if found != expected:
            shown = found[:80] if isinstance(found, str) else "none"
            raise self._refuse(
                cluster, tier,
                f"ClusterRole {name}'s rules hash is {shown}, not {expected}; re-apply the tier bundle",
            )
        binding = self._get(
            cluster, tier, endpoint, f"/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/{quoted}",
            f"ClusterRoleBinding {name}", bearer,
        )
        role_ref = binding.get("roleRef") or {}
        subjects = binding.get("subjects") or []
        want_subject = {"kind": "ServiceAccount", "name": name, "namespace": TIER_NAMESPACE}
        if not (
            isinstance(role_ref, dict)
            and role_ref.get("kind") == "ClusterRole"
            and role_ref.get("name") == name
            and role_ref.get("apiGroup") == "rbac.authorization.k8s.io"
            and isinstance(subjects, list)
            and len(subjects) == 1
            and isinstance(subjects[0], dict)
            and {k: subjects[0].get(k) for k in want_subject} == want_subject
        ):
            raise self._refuse(
                cluster, tier,
                f"ClusterRoleBinding {name} doesn't bind ClusterRole {name} to exactly "
                f"{TIER_NAMESPACE}/{name}; re-apply the tier bundle",
            )

    def mint(self, cluster: str, tier: str, endpoint: Endpoint, bearer: str) -> _Cached:
        """A TokenRequest for the tier's ServiceAccount on this cluster."""
        name = object_name(self.agent_namespace, tier)
        path = (
            f"/api/v1/namespaces/{TIER_NAMESPACE}/serviceaccounts/"
            f"{urllib.parse.quote(name, safe='')}/token"
        )
        body = {
            "apiVersion": "authentication.k8s.io/v1",
            "kind": "TokenRequest",
            "spec": {"expirationSeconds": TOKEN_SECONDS},
        }
        now = self._clock()
        try:
            status, raw = self._transport("POST", endpoint.server + path, endpoint.ca_pem, bearer, body, self._timeout)
        except (OSError, ssl.SSLError, ValueError) as exc:
            raise self._refuse(cluster, tier, f"couldn't reach the API server ({type(exc).__name__})") from None
        if status == 404:
            raise self._refuse(
                cluster, tier, f"ServiceAccount {TIER_NAMESPACE}/{name} doesn't exist; apply the tier bundle"
            )
        if status in (401, 403):
            raise self._refuse(
                cluster, tier,
                f"the broker may not mint for {TIER_NAMESPACE}/{name} ({_reason(status, raw)}); "
                "the bundle's minter binding is missing or doesn't list this tier",
            )
        if status not in (200, 201):
            raise self._refuse(cluster, tier, f"TokenRequest answered {_reason(status, raw)}")
        try:
            parsed = json.loads(raw)
            token = parsed["status"]["token"]
        except (ValueError, KeyError, TypeError):
            token = None
        if not isinstance(token, str) or not token:
            raise self._refuse(cluster, tier, "TokenRequest answered with no token")
        # The cache trusts its own clock: TOKEN_SECONDS from before the call,
        # never longer than the API was asked for.
        return _Cached(token, now + TOKEN_SECONDS)

    def expected_hash(self, cluster: str, tier: str) -> str:
        """The tier's rules hash from the tier file, or a Refusal: asked before anything reaches GKE."""
        return self._expected_hash(cluster, tier)

    def _cached(self, key: tuple[str, str, str], min_remaining: float) -> str | None:
        with self._lock:
            cached = self._cache.get(key)
        if cached is not None and cached.expires_at - min_remaining > self._clock():
            return cached.token
        return None

    def token_for(
        self,
        cluster: str,
        tier: str,
        endpoint: Endpoint,
        task: str = "",
        min_remaining: float = REFRESH_MARGIN_SECONDS,
    ) -> str:
        """A token for ``tier`` on ``cluster``: cached, or checked and minted now.

        ``cluster`` is the broker's own GKE context name for the target, used as
        the cache key and in every message. A cached token is served only while
        it has ``min_remaining`` seconds left (at least REFRESH_MARGIN_SECONDS),
        so the caller can ask for one that outlives its command.

        The cache is read under one short lock that no network call holds. The
        check and the mint run under a lock for this cluster and tier alone, so
        concurrent commands at one tier mint once, and a cluster that doesn't
        answer holds up only its own tier's commands, never another cluster's
        or a cached token's.
        """
        expected = self._expected_hash(cluster, tier)
        key = (cluster, tier, expected)
        min_remaining = min(max(min_remaining, REFRESH_MARGIN_SECONDS), TOKEN_SECONDS - 1)
        token = self._cached(key, min_remaining)
        if token is not None:
            return token
        with self._lock:
            pair_lock = self._pair_locks.setdefault((cluster, tier), threading.Lock())
        with pair_lock:
            token = self._cached(key, min_remaining)
            if token is not None:
                return token
            bearer = self._bearer(cluster, tier)
            self.check(cluster, tier, endpoint, expected, bearer)
            minted = self.mint(cluster, tier, endpoint, bearer)
            with self._lock:
                # Drop every entry for this cluster and tier: a hash that
                # changed leaves the old one unreachable, and expired entries
                # go too.
                now = self._clock()
                self._cache = {
                    k: v for k, v in self._cache.items() if (k[0], k[1]) != (cluster, tier) and v.expires_at > now
                }
                self._cache[key] = minted
        log_mint("minted", cluster, tier, expected, minted.token, task)
        return minted.token

    def _bearer(self, cluster: str, tier: str) -> str:
        try:
            return self._google_token()
        except Exception as exc:  # noqa: BLE001 -- any failure to get the broker's token refuses the command
            raise self._refuse(cluster, tier, f"the broker has no Google access token ({type(exc).__name__})") from None


def log_mint(what: str, cluster: str, tier: str, expected: str, token: str, task: str) -> None:
    """The audit line for a mint: what the target cluster's audit log can be joined to."""
    LOGGER.info(
        "tier identity %s cluster=%s tier=%s hash=%s credential_id=%s task=%s expires_in=%d",
        what,
        cluster,
        tier,
        expected,
        credential_id(token) or "unknown",
        task or "-",
        TOKEN_SECONDS,
    )


def kubeconfig_with_tier_token(managed_text: str, token: str) -> str:
    """The managed kubeconfig with every user replaced by the tier token."""
    import scoped_sa_pool

    return scoped_sa_pool.kubeconfig_with_token(managed_text, token)


# ---------------------------------------------------------------------------
# The readiness probe.

PROBE_INTERVAL_SECONDS = 600
# How often the tier file and the cluster list are looked at for a change that
# re-runs the probe before its interval.
PROBE_WATCH_SECONDS = 30
# The most clusters one round probes; the next round carries on from there.
PROBE_CLUSTERS_PER_ROUND = 50
# One cluster's whole probe, every tier, after which the rest of its tiers
# report the timeout.
PROBE_CLUSTER_SECONDS = 60.0
# The resolved-scope document's path (the scope publisher's ConfigMap,
# resolved-scope.json). Unset: the probe covers the host cluster alone.
PROBE_SCOPE_FILE_ENV = "A2A_TIER_IDENTITY_SCOPE_FILE"
PROBE_PATH = "/tier-identity"

_GKE_NAME = re.compile(r"^[a-z][-a-z0-9]{0,61}[a-z0-9]?$")
_PROJECT = re.compile(r"^[a-z][-a-z0-9.:]{4,61}[a-z0-9]$")


def scope_clusters(raw: bytes) -> list[tuple[str, str, str]]:
    """(project, location, cluster) for every cluster the resolved scope lists.

    The document's ``clusters`` map, version 1 only; anything else is no
    clusters, and the probe says so rather than guessing.
    """
    document = json.loads(raw)
    if not isinstance(document, dict) or document.get("v") != 1:
        raise ValueError("the resolved scope isn't a version 1 document")
    clusters = document.get("clusters", {})
    if not isinstance(clusters, dict):
        raise ValueError("the resolved scope's clusters isn't a map")
    out = []
    for project, entry in sorted(clusters.items()):
        if not isinstance(project, str) or not _PROJECT.match(project) or not isinstance(entry, dict):
            continue
        for pair in entry.get("clusters") or []:
            if (
                isinstance(pair, list)
                and len(pair) == 2
                and all(isinstance(v, str) and _GKE_NAME.match(v) for v in pair)
            ):
                out.append((project, pair[0], pair[1]))
    return out


def review_for(rules: Iterable[dict]) -> dict | None:
    """A SelfSubjectAccessReview spec for one read the tier's rules grant, or None.

    The first rule with a get, list or watch verb and a resource that isn't a
    wildcard. Made as the minted token, an allowed answer shows the token
    authenticates as the tier and its binding is in force.
    """
    for rule in rules:
        verbs = [v for v in rule.get("verbs") or [] if v in ("get", "list", "watch")]
        resources = [r for r in rule.get("resources") or [] if isinstance(r, str) and r and r != "*"]
        groups = [g for g in rule.get("apiGroups") or [] if isinstance(g, str) and g != "*"]
        if not verbs or not resources or not groups:
            continue
        resource, _, subresource = resources[0].partition("/")
        attributes = {"verb": verbs[0], "group": groups[0], "resource": resource}
        if subresource:
            attributes["subresource"] = subresource
        names = [n for n in rule.get("resourceNames") or [] if isinstance(n, str) and n]
        if names:
            if verbs[0] != "get":
                if "get" not in (rule.get("verbs") or []):
                    continue
                attributes["verb"] = "get"
            attributes["name"] = names[0]
        return {
            "apiVersion": "authorization.k8s.io/v1",
            "kind": "SelfSubjectAccessReview",
            "spec": {"resourceAttributes": attributes},
        }
    return None


@dataclass(frozen=True)
class Step:
    """One step of a cluster and tier's probe: ok, or why not."""

    ok: bool
    reason: str = ""

    def as_dict(self) -> dict:
        return {"ok": self.ok, **({"reason": self.reason} if self.reason else {})}


NOT_RUN = Step(False, "not run: the mint failed")


@dataclass(frozen=True)
class ProbeResult:
    """A cluster and tier's probe: the mint (the tier file, the hash check and
    the TokenRequest) and the read (an access review as the minted token)."""

    triple: tuple[str, str, str]
    tier: str
    mint: Step
    read: Step

    @property
    def cluster(self) -> str:
        return "gke_{}_{}_{}".format(*self.triple)

    @property
    def ok(self) -> bool:
        return self.mint.ok and self.read.ok

    def as_dict(self) -> dict:
        project, location, name = self.triple
        return {
            "cluster": self.cluster,
            "project": project,
            "location": location,
            "name": name,
            "tier": self.tier,
            "ok": self.ok,
            "mint": self.mint.as_dict(),
            "read": self.read.as_dict(),
        }


class Prober:
    """Runs the probe on its own schedule and keeps the last results.

    ``endpoint_for`` resolves a cluster triple to its context name and API
    server (the broker's managed kubeconfig); ``clusters`` lists the triples to
    probe. Nothing a request sends reaches either. ``unique_id`` answers the
    broker's Google service account's numeric unique ID, for the report.

    The probe runs whether or not tier identity is on: the operator turns the
    switch on only once the probe passes.
    """

    def __init__(
        self,
        minter: TierMinter,
        tiers: tier_permissions.TierPermissions,
        clusters: Callable[[], tuple[list[tuple[str, str, str]], str]],
        endpoint_for: Callable[[tuple[str, str, str]], tuple[str, Endpoint]],
        transport: Transport = https_request,
        clock: Callable[[], float] = time.time,
        per_round: int = PROBE_CLUSTERS_PER_ROUND,
        cluster_seconds: float = PROBE_CLUSTER_SECONDS,
        unique_id: Callable[[], str] | None = None,
        switch_on: bool = False,
    ) -> None:
        self._minter = minter
        self._tiers = tiers
        self._clusters = clusters
        self._endpoint_for = endpoint_for
        self._transport = transport
        self._clock = clock
        self._per_round = per_round
        self._cluster_seconds = cluster_seconds
        self._unique_id = unique_id
        self._switch_on = switch_on
        self._lock = threading.Lock()
        self._results: dict[tuple[str, str], ProbeResult] = {}
        self._cursor = 0
        self._last_inputs: object = None
        self._last_round = 0.0
        self._ran_at = 0.0
        self._scope_note = ""
        self._id_answer: tuple[str, str] | None = None  # (unique ID, error), once one is read

    def _probe_one(self, triple: tuple[str, str, str], cluster: str, tier: str, endpoint: Endpoint, deadline: float) -> ProbeResult:
        def failed(reason: str) -> ProbeResult:
            return ProbeResult(triple, tier, Step(False, reason), NOT_RUN)

        if self._clock() > deadline:
            return failed("the cluster's probe ran out of time")
        found = self._tiers.lookup(tier)
        if found.entry is None:
            return failed(found.reason)
        try:
            bearer = self._minter._bearer(cluster, tier)
            self._minter.check(cluster, tier, endpoint, found.entry.hash, bearer)
            minted = self._minter.mint(cluster, tier, endpoint, bearer)
        except Refusal as exc:
            return failed(str(exc)[:400])
        log_mint("probe minted", cluster, tier, found.entry.hash, minted.token, "")
        return ProbeResult(triple, tier, Step(True), self._read(tier, found.entry, endpoint, minted.token))

    def _read(self, tier: str, entry: tier_permissions.TierEntry, endpoint: Endpoint, token: str) -> Step:
        review = review_for(entry.rules)
        if review is None:
            return Step(False, "the tier grants no read the probe can check")
        try:
            status, raw = self._transport(
                "POST",
                endpoint.server + "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
                endpoint.ca_pem,
                token,
                review,
                self._minter._timeout,
            )
        except (OSError, ssl.SSLError, ValueError) as exc:
            return Step(False, f"the access review couldn't reach the API server ({type(exc).__name__})")
        if status not in (200, 201):
            return Step(False, f"the access review as the tier answered {_reason(status, raw)}")
        try:
            allowed = json.loads(raw).get("status", {}).get("allowed") is True
        except (ValueError, AttributeError):
            allowed = False
        if not allowed:
            attrs = review["spec"]["resourceAttributes"]
            return Step(
                False,
                f"the minted token may not {attrs['verb']} {attrs['resource']}, which the tier grants; "
                "the tier's ClusterRoleBinding isn't in force",
            )
        return Step(True)

    def run_round(self) -> None:
        """Probe up to ``per_round`` clusters, carrying on from the last round."""
        _, tiers = self._tiers.snapshot()
        if not tiers:
            # The file is rendered only while some tier sets permissions: until
            # then there is nothing to probe, and no cluster is asked anything.
            with self._lock:
                self._results, self._scope_note, self._ran_at = {}, "no tier sets permissions", self._clock()
            return
        triples, note = self._clusters()
        if not triples:
            with self._lock:
                self._results, self._scope_note, self._ran_at = {}, note or "no clusters to probe", self._clock()
            return
        with self._lock:
            start = self._cursor % len(triples)
        chosen = (triples[start:] + triples[:start])[: self._per_round]
        fresh: dict[tuple[str, str], ProbeResult] = {}
        for triple in chosen:
            deadline = self._clock() + self._cluster_seconds
            try:
                cluster, endpoint = self._endpoint_for(triple)
            except Exception as exc:  # noqa: BLE001 -- a cluster that can't be resolved is a failed probe
                for tier in tiers:
                    result = ProbeResult(triple, tier, Step(False, f"no endpoint ({type(exc).__name__})"), NOT_RUN)
                    fresh[(result.cluster, tier)] = result
                continue
            for tier in tiers:
                fresh[(cluster, tier)] = self._probe_one(triple, cluster, tier, endpoint, deadline)
        names = {"gke_{}_{}_{}".format(*t) for t in triples}
        with self._lock:
            kept = {k: v for k, v in self._results.items() if k[0] in names and k[1] in tiers}
            kept.update(fresh)
            self._results = kept
            self._cursor = start + len(chosen)
            self._scope_note = note
            self._ran_at = self._clock()
        self._read_unique_id()

    def _read_unique_id(self) -> None:
        """Read the broker's unique ID until one read succeeds; it changes only if the account is recreated."""
        if self._unique_id is None or (self._id_answer is not None and self._id_answer[0]):
            return
        try:
            answer = (self._unique_id(), "")
        except Exception as exc:  # noqa: BLE001 -- the report says why, the probe goes on
            answer = ("", f"couldn't read it ({type(exc).__name__})")
        with self._lock:
            self._id_answer = answer

    def due(self) -> bool:
        """Whether a round is due: the interval passed, or the tiers or clusters changed."""
        inputs = (self._tiers.snapshot(), tuple(self._clusters()[0]))
        now = self._clock()
        changed = inputs != self._last_inputs
        if changed or now - self._last_round >= PROBE_INTERVAL_SECONDS:
            self._last_inputs, self._last_round = inputs, now
            return True
        return False

    def report(self) -> dict:
        """The last results, per cluster and tier. No token, no API body.

        ``ready`` is true only when the last round listed clusters, every
        result passed both steps, and the cluster list read cleanly.
        ``brokerServiceAccountUniqueId`` is the numeric ID the bundle's minter
        and reader bindings name, or "" with ``brokerServiceAccountUniqueIdError``.
        """
        with self._lock:
            rows = [r.as_dict() for _, r in sorted(self._results.items())]
            unique_id, id_error = self._id_answer or ("", "not read yet")
            return {
                "ranAt": int(self._ran_at),
                "tierIdentity": self._switch_on,
                "ready": bool(rows) and all(r["ok"] for r in rows) and not self._scope_note,
                **({"note": self._scope_note} if self._scope_note else {}),
                "brokerServiceAccountUniqueId": unique_id,
                **({"brokerServiceAccountUniqueIdError": id_error} if not unique_id else {}),
                "results": rows,
            }

    def start(self) -> threading.Thread:
        def loop() -> None:
            while True:
                try:
                    if self.due():
                        self.run_round()
                except Exception:  # noqa: BLE001 -- the probe never takes the broker down
                    LOGGER.exception("tier identity probe round failed")
                time.sleep(PROBE_WATCH_SECONDS)

        thread = threading.Thread(target=loop, name="tier-identity-probe", daemon=True)
        thread.start()
        return thread


_UNIQUE_ID = re.compile(r"^[0-9]{10,30}$")


def google_unique_id(audience: str = "kube-agents-tier-identity") -> str:
    """The broker's Google service account's numeric unique ID.

    Read from the ``sub`` claim of an ID token the metadata server issues for
    the broker's own identity (Workload Identity): no IAM call and no IAM
    grant. The token is read for that one claim and dropped.
    """
    from google.auth.transport.requests import Request
    from google.oauth2 import id_token

    token = id_token.fetch_id_token(Request(), audience)
    parts = token.split(".")
    if len(parts) != 3:
        raise ValueError("the ID token isn't a JWT")
    claims = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
    sub = claims.get("sub") if isinstance(claims, dict) else None
    if not isinstance(sub, str) or not _UNIQUE_ID.match(sub):
        raise ValueError("the ID token's sub isn't a numeric unique ID")
    return sub


def clusters_from_env(
    host: tuple[str, str, str] | None, environ: dict[str, str] | os._Environ[str] = os.environ
) -> Callable[[], tuple[list[tuple[str, str, str]], str]]:
    """The probe's cluster list: the host cluster, and the resolved scope's clusters if named."""
    path = environ.get(PROBE_SCOPE_FILE_ENV, "").strip()

    def clusters() -> tuple[list[tuple[str, str, str]], str]:
        out = [host] if host is not None else []
        note = ""
        if path:
            try:
                with open(path, "rb") as fh:
                    listed = scope_clusters(fh.read(4 * 1024 * 1024))
            except FileNotFoundError:
                listed, note = [], "the resolved scope file isn't there yet"
            except (OSError, ValueError) as exc:
                listed, note = [], f"the resolved scope couldn't be read ({type(exc).__name__})"
            for triple in listed:
                if triple not in out:
                    out.append(triple)
        return out, note

    return clusters


__all__ = [
    "Endpoint",
    "Prober",
    "ProbeResult",
    "Refusal",
    "TierMinter",
    "enabled",
    "endpoint_from_kubeconfig",
    "object_name",
    "review_for",
    "scope_clusters",
]
