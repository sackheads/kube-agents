"""tier_identity: the check, the mint, the cache, the refusals and the probe (#9520)."""

from __future__ import annotations

import base64
import json
import logging
import os
import shutil
import tempfile
import unittest

import tier_identity
import tier_permissions

NS = "kubeagents-system"
CLUSTER = "gke_proj-a_us-east4_c1"
NAME = "kubeagents-tier.kubeagents-system.read"
HASH = "sha256:aa11"
RULES = [{"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list"]}]
ENDPOINT = tier_identity.Endpoint("https://10.0.0.1", "-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n")
ROLE_PATH = f"/apis/rbac.authorization.k8s.io/v1/clusterroles/{NAME}"
BINDING_PATH = f"/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/{NAME}"
MINT_PATH = f"/api/v1/namespaces/kube-agents-system/serviceaccounts/{NAME}/token"
REVIEW_PATH = "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"


def jwt(claims: dict) -> str:
    def part(obj: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")

    return f"{part({'alg': 'RS256'})}.{part(claims)}.sig"


TOKEN = jwt({"jti": "abc-123", "sub": f"system:serviceaccount:kube-agents-system:{NAME}"})


def role(hash_value: str | None = HASH) -> dict:
    annotations = {tier_identity.HASH_ANNOTATION: hash_value} if hash_value is not None else {}
    return {"metadata": {"name": NAME, "annotations": annotations}, "rules": RULES}


def binding(**overrides) -> dict:
    out = {
        "roleRef": {"kind": "ClusterRole", "name": NAME, "apiGroup": "rbac.authorization.k8s.io"},
        "subjects": [{"kind": "ServiceAccount", "name": NAME, "namespace": "kube-agents-system"}],
    }
    out.update(overrides)
    return out


class FakeCluster:
    """A target API server: answers by (method, path), records each call."""

    def __init__(self):
        self.answers: dict[tuple[str, str], tuple[int, bytes]] = {
            ("GET", ROLE_PATH): (200, json.dumps(role()).encode()),
            ("GET", BINDING_PATH): (200, json.dumps(binding()).encode()),
            ("POST", MINT_PATH): (201, json.dumps({"status": {"token": TOKEN}}).encode()),
            ("POST", REVIEW_PATH): (201, json.dumps({"status": {"allowed": True}}).encode()),
        }
        self.calls: list[tuple[str, str, str, dict | None]] = []
        self.raise_on: set[tuple[str, str]] = set()

    def __call__(self, method, url, ca_pem, bearer, body, timeout):
        assert url.startswith(ENDPOINT.server), url
        assert ca_pem == ENDPOINT.ca_pem
        assert timeout > 0
        path = url[len(ENDPOINT.server):]
        self.calls.append((method, path, bearer, body))
        if (method, path) in self.raise_on:
            raise OSError("connection refused")
        return self.answers[(method, path)]

    def set(self, method, path, status, payload):
        self.answers[(method, path)] = (status, json.dumps(payload).encode() if not isinstance(payload, bytes) else payload)


class Clock:
    def __init__(self, now=1_000_000.0):
        self.now = now

    def __call__(self):
        return self.now


def lookup_with(entries: dict[str, tier_permissions.TierEntry] | None, reason: str = "no file"):
    def lookup(tier: str) -> tier_permissions.Lookup:
        if entries is None:
            return tier_permissions.Lookup(None, reason)
        entry = entries.get(tier)
        return tier_permissions.Lookup(entry, "" if entry else f"tier {tier!r} sets no permissions")

    return lookup


READ = tier_permissions.TierEntry("read", HASH, "", tuple(RULES))


class TierMinterTest(unittest.TestCase):
    def setUp(self):
        self.cluster = FakeCluster()
        self.clock = Clock()
        self.entries = {"read": READ}
        self.minter = tier_identity.TierMinter(
            NS, lookup_with(self.entries), google_token=lambda: "gsa-token", transport=self.cluster, clock=self.clock
        )

    def refused(self, tier="read") -> str:
        with self.assertRaises(tier_identity.Refusal) as raised:
            self.minter.token_for(CLUSTER, tier, ENDPOINT, task="task-1")
        message = str(raised.exception)
        self.assertIn(CLUSTER, message)
        self.assertIn(repr(tier), message)
        self.assertIn("doesn't fall back to its own identity", message)
        self.assertNotIn(TOKEN, message)
        self.assertNotIn("gsa-token", message)
        return message

    def test_checks_then_mints_as_the_broker_and_logs_the_credential_id(self):
        with self.assertLogs(tier_identity.LOGGER, logging.INFO) as logs:
            token = self.minter.token_for(CLUSTER, "read", ENDPOINT, task="task-1")
        self.assertEqual(TOKEN, token)
        self.assertEqual(
            [("GET", ROLE_PATH), ("GET", BINDING_PATH), ("POST", MINT_PATH)],
            [(m, p) for m, p, _, _ in self.cluster.calls],
        )
        # Every call is made as the broker's own Google token, never the minted one.
        self.assertEqual({"gsa-token"}, {b for _, _, b, _ in self.cluster.calls})
        self.assertEqual(
            {"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {"expirationSeconds": 600}},
            self.cluster.calls[2][3],
        )
        line = logs.output[0]
        for part in (f"cluster={CLUSTER}", "tier=read", f"hash={HASH}", "credential_id=JTI=abc-123", "task=task-1"):
            self.assertIn(part, line)
        self.assertNotIn(TOKEN, line)

    def test_a_cached_token_is_served_without_a_call(self):
        self.minter.token_for(CLUSTER, "read", ENDPOINT)
        self.cluster.calls.clear()
        self.clock.now += 600 - 121
        self.assertEqual(TOKEN, self.minter.token_for(CLUSTER, "read", ENDPOINT))
        self.assertEqual([], self.cluster.calls)

    def test_a_token_is_replaced_two_minutes_before_it_expires(self):
        self.minter.token_for(CLUSTER, "read", ENDPOINT)
        self.cluster.calls.clear()
        self.clock.now += 600 - 120
        self.minter.token_for(CLUSTER, "read", ENDPOINT)
        self.assertEqual(3, len(self.cluster.calls), "the check and the mint run again")

    def test_a_changed_hash_is_a_new_cache_key_and_is_checked_again(self):
        self.minter.token_for(CLUSTER, "read", ENDPOINT)
        self.cluster.calls.clear()
        self.entries["read"] = tier_permissions.TierEntry("read", "sha256:bb22", "", tuple(RULES))
        message = self.refused()
        self.assertIn("sha256:bb22", message)
        self.assertIn(HASH, message, "the refusal names the hash the cluster has")
        self.assertEqual([("GET", ROLE_PATH)], [(m, p) for m, p, _, _ in self.cluster.calls])

    def test_the_cache_is_per_cluster_and_per_tier(self):
        self.minter.token_for(CLUSTER, "read", ENDPOINT)
        self.cluster.calls.clear()
        self.minter.token_for("gke_proj-a_us-east4_c2", "read", ENDPOINT)
        self.assertEqual(3, len(self.cluster.calls))
        self.entries["sre"] = tier_permissions.TierEntry("sre", HASH, "", tuple(RULES))
        sre = "kubeagents-tier.kubeagents-system.sre"
        self.cluster.set("GET", f"/apis/rbac.authorization.k8s.io/v1/clusterroles/{sre}", 200, role())
        b = binding(roleRef={"kind": "ClusterRole", "name": sre, "apiGroup": "rbac.authorization.k8s.io"},
                    subjects=[{"kind": "ServiceAccount", "name": sre, "namespace": "kube-agents-system"}])
        self.cluster.set("GET", f"/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/{sre}", 200, b)
        self.cluster.set("POST", f"/api/v1/namespaces/kube-agents-system/serviceaccounts/{sre}/token", 201,
                         {"status": {"token": "other"}})
        self.assertEqual("other", self.minter.token_for(CLUSTER, "sre", ENDPOINT))
        self.assertEqual(TOKEN, self.minter.token_for(CLUSTER, "read", ENDPOINT))

    def test_a_token_is_served_only_with_the_life_asked_for(self):
        self.minter.token_for(CLUSTER, "read", ENDPOINT)
        self.cluster.calls.clear()
        self.clock.now += 200
        self.minter.token_for(CLUSTER, "read", ENDPOINT, min_remaining=330)
        self.assertEqual([], self.cluster.calls, "400 s left covers 330")
        self.clock.now += 100
        self.minter.token_for(CLUSTER, "read", ENDPOINT, min_remaining=330)
        self.assertEqual(3, len(self.cluster.calls), "300 s left doesn't")
        self.cluster.calls.clear()
        # Never more than a fresh token has: a command longer than that gets a fresh one.
        self.minter.token_for(CLUSTER, "read", ENDPOINT, min_remaining=10_000)
        self.assertEqual([], self.cluster.calls)

    def test_a_cluster_that_hangs_holds_up_only_its_own_tier(self):
        import threading

        self.minter.token_for(CLUSTER, "read", ENDPOINT)
        entered, release = threading.Event(), threading.Event()
        original = self.cluster.__call__

        def transport(method, url, *args):
            if "c-dead" in url:
                entered.set()
                release.wait(5)
                raise OSError("timed out")
            return original(method, url, *args)

        self.minter._transport = transport
        dead = tier_identity.Endpoint("https://c-dead", ENDPOINT.ca_pem)
        worker = threading.Thread(
            target=lambda: self.assertRaises(tier_identity.Refusal, self.minter.token_for, "gke_p_l_dead", "read", dead)
        )
        worker.start()
        self.assertTrue(entered.wait(5))
        try:
            # A cached token for another cluster is served while the dead one holds its lock.
            served = []

            def others():
                served.append(self.minter.token_for(CLUSTER, "read", ENDPOINT))  # cached
                served.append(self.minter.token_for("gke_p_l_c2", "read", ENDPOINT))  # minted now

            other = threading.Thread(target=others)
            other.start()
            other.join(2)
            self.assertEqual([TOKEN, TOKEN], served, "another cluster waited on the dead cluster's network call")
        finally:
            release.set()
            worker.join(5)

    def test_expected_hash_refuses_without_a_call(self):
        self.assertEqual(HASH, self.minter.expected_hash(CLUSTER, "read"))
        with self.assertRaises(tier_identity.Refusal):
            self.minter.expected_hash(CLUSTER, "oncall")
        self.assertEqual([], self.cluster.calls)

    # -- fail closed ----------------------------------------------------------

    def test_a_tier_with_no_permissions_is_refused_before_any_call(self):
        self.assertIn("sets no permissions", self.refused("oncall"))
        self.assertEqual([], self.cluster.calls)

    def test_no_tier_file_is_refused(self):
        self.minter = tier_identity.TierMinter(NS, lookup_with(None, "no file"), google_token=lambda: "g",
                                               transport=self.cluster, clock=self.clock)
        self.assertIn("no file", self.refused())
        self.assertEqual([], self.cluster.calls)

    def test_a_tier_name_that_is_not_a_label_is_refused(self):
        self.refused("Read/../x")
        self.assertEqual([], self.cluster.calls)

    def test_a_missing_cluster_role_is_refused(self):
        self.cluster.set("GET", ROLE_PATH, 404, {"reason": "NotFound"})
        self.assertIn(f"ClusterRole {NAME} doesn't exist", self.refused())

    def test_a_refused_read_names_the_reader_binding(self):
        self.cluster.set("GET", ROLE_PATH, 403, {"reason": "Forbidden", "message": "secret detail"})
        message = self.refused()
        self.assertIn("reader binding", message)
        self.assertIn("HTTP 403 Forbidden", message)
        self.assertNotIn("secret detail", message, "only the status and the reason word")

    def test_a_role_with_no_hash_is_drift(self):
        self.cluster.set("GET", ROLE_PATH, 200, role(None))
        self.assertIn("rules hash is none", self.refused())

    def test_a_missing_binding_is_refused(self):
        self.cluster.set("GET", BINDING_PATH, 404, {"reason": "NotFound"})
        self.assertIn(f"ClusterRoleBinding {NAME} doesn't exist", self.refused())

    def test_a_binding_that_is_not_exactly_the_tier_is_refused(self):
        cases = {
            "another role": binding(roleRef={"kind": "ClusterRole", "name": "cluster-admin",
                                             "apiGroup": "rbac.authorization.k8s.io"}),
            "a Role ref": binding(roleRef={"kind": "Role", "name": NAME, "apiGroup": "rbac.authorization.k8s.io"}),
            "a second subject": binding(subjects=[
                {"kind": "ServiceAccount", "name": NAME, "namespace": "kube-agents-system"},
                {"kind": "Group", "name": "system:authenticated"},
            ]),
            "another namespace": binding(subjects=[{"kind": "ServiceAccount", "name": NAME, "namespace": "default"}]),
            "no subjects": binding(subjects=[]),
        }
        for label, value in cases.items():
            with self.subTest(label):
                self.cluster.set("GET", BINDING_PATH, 200, value)
                self.assertIn("doesn't bind", self.refused())
                self.assertNotIn(("POST", MINT_PATH), [(m, p) for m, p, _, _ in self.cluster.calls])

    def test_a_missing_service_account_is_refused(self):
        self.cluster.set("POST", MINT_PATH, 404, {"reason": "NotFound"})
        self.assertIn(f"ServiceAccount kube-agents-system/{NAME} doesn't exist", self.refused())

    def test_a_refused_mint_names_the_minter_binding(self):
        self.cluster.set("POST", MINT_PATH, 403, {"reason": "Forbidden"})
        self.assertIn("minter binding", self.refused())

    def test_any_other_mint_answer_is_refused(self):
        for status, payload in ((500, {"reason": "InternalError"}), (201, {"status": {}}), (201, b"not json")):
            with self.subTest(status=status, payload=payload):
                self.cluster.set("POST", MINT_PATH, status, payload)
                self.refused()

    def test_an_unreachable_server_is_refused(self):
        self.cluster.raise_on.add(("GET", ROLE_PATH))
        self.assertIn("couldn't reach the API server (OSError)", self.refused())

    def test_no_google_token_is_refused(self):
        def broken():
            raise RuntimeError("metadata server down")

        self.minter = tier_identity.TierMinter(NS, lookup_with(self.entries), google_token=broken,
                                               transport=self.cluster, clock=self.clock)
        self.assertIn("no Google access token", self.refused())
        self.assertEqual([], self.cluster.calls)

    def test_a_refusal_is_never_cached(self):
        self.cluster.set("POST", MINT_PATH, 403, {"reason": "Forbidden"})
        self.refused()
        self.cluster.set("POST", MINT_PATH, 201, {"status": {"token": TOKEN}})
        self.assertEqual(TOKEN, self.minter.token_for(CLUSTER, "read", ENDPOINT))

    def test_the_agent_namespace_must_be_a_label(self):
        for bad in ("", "Kube", "a.b", "x" * 64):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                tier_identity.TierMinter(bad, lookup_with({}), google_token=lambda: "g")


class HelpersTest(unittest.TestCase):
    def test_the_switch_is_true_only(self):
        self.assertTrue(tier_identity.enabled({"A2A_TIER_IDENTITY": "true"}))
        for value in ("", "1", "True", "yes", "on", " true"):
            with self.subTest(value=value):
                self.assertFalse(tier_identity.enabled({"A2A_TIER_IDENTITY": value}))
        self.assertFalse(tier_identity.enabled({}))

    def test_object_names_follow_the_rendered_cluster_role(self):
        self.assertEqual("kubeagents-tier.kubeagents-system.read", tier_identity.object_name(NS, "read"))

    def test_endpoint_from_the_managed_kubeconfig(self):
        ca = base64.b64encode(b"PEM").decode()
        text = (
            "apiVersion: v1\ncurrent-context: c\n"
            "contexts: [{name: c, context: {cluster: k, user: u}}]\n"
            f"clusters: [{{name: k, cluster: {{server: 'https://1.2.3.4/', certificate-authority-data: {ca}}}}}]\n"
            "users: [{name: u, user: {exec: {command: gke-gcloud-auth-plugin}}}]\n"
        )
        self.assertEqual(tier_identity.Endpoint("https://1.2.3.4", "PEM"), tier_identity.endpoint_from_kubeconfig(text))
        for broken in (
            text.replace("https://", "http://"),
            text.replace(f"certificate-authority-data: {ca}", "insecure-skip-tls-verify: true"),
            text.replace(f"certificate-authority-data: {ca}", "certificate-authority-data: 7"),
            text.replace("current-context: c", "current-context: other"),
            "[]",
        ):
            with self.subTest(broken=broken[:40]), self.assertRaises(ValueError):
                tier_identity.endpoint_from_kubeconfig(broken)

    def test_a_dns_endpoint_has_no_ca_and_uses_the_system_trust_store(self):
        text = (
            "apiVersion: v1\ncurrent-context: c\n"
            "contexts: [{name: c, context: {cluster: k, user: u}}]\n"
            "clusters: [{name: k, cluster: {server: 'https://gke-0123abcd.us-east4.gke.goog'}}]\n"
            "users: [{name: u, user: {exec: {command: gke-gcloud-auth-plugin}}}]\n"
        )
        self.assertEqual(
            tier_identity.Endpoint("https://gke-0123abcd.us-east4.gke.goog", ""),
            tier_identity.endpoint_from_kubeconfig(text),
        )
        # An IP endpoint with no CA is still refused: it has nothing to verify against.
        with self.assertRaises(ValueError):
            tier_identity.endpoint_from_kubeconfig(text.replace("gke-0123abcd.us-east4.gke.goog", "1.2.3.4"))
        with self.assertRaises(ValueError):
            tier_identity.endpoint_from_kubeconfig(text.replace(".gke.goog", ".gke.goog.evil.example"))

    def test_https_request_trusts_the_system_store_only_without_a_ca(self):
        from unittest import mock

        seen = []

        def context(**kwargs):
            seen.append(kwargs)
            raise OSError("stop before connecting")

        with mock.patch.object(tier_identity.ssl, "create_default_context", side_effect=context):
            for ca in ("", "PEM"):
                with self.assertRaises(OSError):
                    tier_identity.https_request("GET", "https://h/x", ca, "t", None, 1)
        self.assertEqual([{}, {"cadata": "PEM"}], seen)

    def test_the_tier_token_replaces_every_user(self):
        text = (
            "apiVersion: v1\ncurrent-context: c\ncontexts: [{name: c, context: {cluster: k, user: u}}]\n"
            "clusters: [{name: k, cluster: {server: 'https://h'}}]\n"
            "users: [{name: u, user: {exec: {command: gke-gcloud-auth-plugin}}}]\n"
        )
        out = tier_identity.kubeconfig_with_tier_token(text, "tok")
        self.assertIn("token: tok", out)
        self.assertNotIn("gke-gcloud-auth-plugin", out)

    def test_credential_id(self):
        self.assertEqual("JTI=abc-123", tier_identity.credential_id(TOKEN))
        for bad in ("opaque", "a.b.c", jwt({"sub": "x"}), jwt({"jti": "x\ny"}), jwt({"jti": 7})):
            with self.subTest(bad=bad):
                self.assertEqual("", tier_identity.credential_id(bad))

    def test_review_for_picks_a_granted_read(self):
        self.assertEqual(
            {"verb": "get", "group": "", "resource": "pods"},
            tier_identity.review_for(RULES)["spec"]["resourceAttributes"],
        )
        self.assertEqual(
            {"verb": "list", "group": "apps", "resource": "deployments"},
            tier_identity.review_for([
                {"apiGroups": ["*"], "resources": ["pods"], "verbs": ["get"]},
                {"apiGroups": ["apps"], "resources": ["*", "deployments"], "verbs": ["list"]},
            ])["spec"]["resourceAttributes"],
        )
        self.assertEqual(
            {"verb": "get", "group": "", "resource": "pods", "subresource": "log", "name": "p1"},
            tier_identity.review_for([
                {"apiGroups": [""], "resources": ["pods/log"], "resourceNames": ["p1"], "verbs": ["list", "get"]},
            ])["spec"]["resourceAttributes"],
        )
        # A named rule without get can't be reviewed by name; nothing else to pick.
        self.assertIsNone(tier_identity.review_for([
            {"apiGroups": [""], "resources": ["pods"], "resourceNames": ["p1"], "verbs": ["list"]},
        ]))
        self.assertIsNone(tier_identity.review_for([{"apiGroups": [""], "resources": ["pods"], "verbs": ["create"]}]))

    def test_scope_clusters_reads_the_clusters_map(self):
        doc = {
            "v": 1,
            "state": "ok",
            "projects": [],
            "clusters": {
                "proj-b": {"at": "t", "clusters": [["us-east4", "c2"], ["bad location!", "x"]]},
                "proj-a": {"at": "t", "clusters": [["us-east4", "c1"]]},
                "Bad_Project": {"clusters": [["us-east4", "c3"]]},
            },
        }
        self.assertEqual(
            [("proj-a", "us-east4", "c1"), ("proj-b", "us-east4", "c2")],
            tier_identity.scope_clusters(json.dumps(doc).encode()),
        )
        for bad in ({"v": 2}, [], {"v": 1, "clusters": []}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                tier_identity.scope_clusters(json.dumps(bad).encode())


class TierPermissionsLookupTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        self.path = os.path.join(directory, "tier-permissions.json")

    def write(self, text):
        with open(self.path, "w", encoding="utf-8") as fh:
            fh.write(text)

    def test_lookup_is_never_permissive(self):
        self.assertIn("no tier permissions file", tier_permissions.TierPermissions("").lookup("read").reason)
        tiers = tier_permissions.TierPermissions(self.path)
        self.assertIsNone(tiers.lookup("read").entry, "no file")
        self.write("not json")
        self.assertIn("couldn't be read", tiers.lookup("read").reason)
        self.write('{"tiers":[{"name":"read","hash":"sha256:1","kubernetes":{"rules":[]}},'
                   '{"name":"big","hash":"sha256:2","error":"over budget"},{"name":"nohash"}]}')
        os.utime(self.path, (1, 1))
        self.assertEqual("sha256:1", tiers.lookup("read").entry.hash)
        self.assertIn("deny-all", tiers.lookup("big").reason)
        self.assertIn("no rules hash", tiers.lookup("nohash").reason)
        self.assertIn("sets no permissions", tiers.lookup("oncall").reason)

    def test_a_hash_that_is_not_a_string_fails_the_file(self):
        with self.assertRaises(ValueError):
            tier_permissions.parse_tiers(b'{"tiers":[{"name":"read","hash":7}]}')


class ProberTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        path = os.path.join(directory, "tier-permissions.json")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"tiers": [{"name": "read", "hash": HASH, "kubernetes": {"rules": RULES}}]}, fh)
        self.tiers = tier_permissions.TierPermissions(path)
        self.cluster = FakeCluster()
        self.clock = Clock()
        self.minter = tier_identity.TierMinter(NS, self.tiers.lookup, google_token=lambda: "gsa-token",
                                               transport=self.cluster, clock=self.clock)
        self.triples = [("proj-a", "us-east4", f"c{i}") for i in range(5)]
        self.note = ""

    def prober(self, **kwargs):
        return tier_identity.Prober(
            self.minter, self.tiers, lambda: (list(self.triples), self.note),
            lambda t: ("gke_{}_{}_{}".format(*t), ENDPOINT), transport=self.cluster, clock=self.clock, **kwargs,
        )

    def test_a_passing_round_mints_checks_and_reviews_as_the_minted_token(self):
        prober = self.prober()
        prober.run_round()
        report = prober.report()
        self.assertTrue(report["ready"])
        self.assertEqual(5, len(report["results"]))
        reviews = [c for c in self.cluster.calls if c[1] == REVIEW_PATH]
        self.assertEqual({TOKEN}, {c[2] for c in reviews}, "the review is made as the tier")
        self.assertNotIn(TOKEN, json.dumps(report))
        self.assertNotIn("gsa-token", json.dumps(report))

    def test_the_report_names_each_cluster_and_the_brokers_unique_id(self):
        prober = self.prober(unique_id=lambda: "112233445566778899", switch_on=False)
        prober.run_round()
        report = prober.report()
        self.assertFalse(report["tierIdentity"])
        self.assertEqual("112233445566778899", report["brokerServiceAccountUniqueId"])
        self.assertNotIn("brokerServiceAccountUniqueIdError", report)
        row = report["results"][0]
        self.assertEqual(
            {"cluster": "gke_proj-a_us-east4_c0", "project": "proj-a", "location": "us-east4", "name": "c0",
             "tier": "read", "ok": True, "mint": {"ok": True}, "read": {"ok": True}},
            row,
        )

    def test_an_unreadable_unique_id_is_reported_and_read_again(self):
        answers = [RuntimeError("metadata"), "112233445566778899"]

        def unique_id():
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        prober = self.prober(unique_id=unique_id)
        prober.run_round()
        report = prober.report()
        self.assertEqual("", report["brokerServiceAccountUniqueId"])
        self.assertIn("RuntimeError", report["brokerServiceAccountUniqueIdError"])
        prober.run_round()
        self.assertEqual("112233445566778899", prober.report()["brokerServiceAccountUniqueId"])
        prober.run_round()  # read once, kept
        self.assertEqual([], answers)

    def test_the_probe_never_uses_or_fills_the_command_cache(self):
        self.prober().run_round()
        self.cluster.calls.clear()
        self.minter.token_for("gke_proj-a_us-east4_c0", "read", ENDPOINT)
        self.assertEqual(3, len(self.cluster.calls))

    def test_each_failure_is_named(self):
        cases = [
            (("POST", MINT_PATH), 404, {"reason": "NotFound"}, "doesn't exist"),
            (("POST", MINT_PATH), 403, {"reason": "Forbidden"}, "minter binding"),
            (("GET", ROLE_PATH), 200, role("sha256:old"), "rules hash is sha256:old"),
            (("POST", REVIEW_PATH), 201, {"status": {"allowed": False}}, "isn't in force"),
            (("POST", REVIEW_PATH), 403, {"reason": "Forbidden"}, "access review as the tier answered HTTP 403"),
        ]
        for (method, path), status, payload, expect in cases:
            with self.subTest(expect=expect):
                self.cluster = FakeCluster()
                self.cluster.set(method, path, status, payload)
                self.minter._transport = self.cluster
                prober = self.prober()
                prober.run_round()
                report = prober.report()
                self.assertFalse(report["ready"])
                row = report["results"][0]
                step = "read" if path == REVIEW_PATH else "mint"
                self.assertIn(expect, row[step]["reason"])
                self.assertFalse(row["ok"])
                if step == "mint":
                    self.assertFalse(row["read"]["ok"], "no read runs after a failed mint")
                else:
                    self.assertTrue(row["mint"]["ok"])
                self.assertEqual("read", report["results"][0]["tier"])

    def test_a_round_probes_at_most_per_round_clusters_and_the_next_carries_on(self):
        prober = self.prober(per_round=2)
        prober.run_round()
        self.assertEqual(["c0", "c1"], [r["cluster"][-2:] for r in prober.report()["results"]])
        prober.run_round()
        prober.run_round()
        self.assertEqual({f"c{i}" for i in range(5)}, {r["cluster"][-2:] for r in prober.report()["results"]})

    def test_a_slow_cluster_stops_at_its_deadline(self):
        prober = self.prober(cluster_seconds=5)
        original = self.cluster.__call__

        def slow(method, url, *args):
            self.clock.now += 10
            return original(method, url, *args)

        self.minter._transport = slow
        prober._transport = slow
        with open(self.tiers._path, "w", encoding="utf-8") as fh:
            json.dump({"tiers": [{"name": "read", "hash": HASH, "kubernetes": {"rules": RULES}},
                                 {"name": "sre", "hash": HASH, "kubernetes": {"rules": RULES}}]}, fh)
        os.utime(self.tiers._path, (2, 2))
        self.triples = self.triples[:1]
        prober.run_round()
        reasons = {r["tier"]: r["mint"].get("reason", "") for r in prober.report()["results"]}
        self.assertIn("ran out of time", reasons["sre"])

    def test_clusters_that_left_the_scope_leave_the_report(self):
        prober = self.prober()
        prober.run_round()
        self.triples = self.triples[:2]
        prober.run_round()
        self.assertEqual(2, len(prober.report()["results"]))

    def test_no_clusters_or_an_unread_scope_is_not_ready(self):
        self.triples = []
        prober = self.prober()
        prober.run_round()
        self.assertFalse(prober.report()["ready"])
        self.triples = [("proj-a", "us-east4", "c0")]
        self.note = "the resolved scope couldn't be read (ValueError)"
        prober.run_round()
        report = prober.report()
        self.assertFalse(report["ready"])
        self.assertEqual(self.note, report["note"])

    def test_no_tier_with_permissions_asks_no_cluster_anything(self):
        os.remove(self.tiers._path)
        resolved = []
        prober = tier_identity.Prober(
            self.minter, self.tiers, lambda: (list(self.triples), ""),
            lambda t: resolved.append(t) or ("gke_{}_{}_{}".format(*t), ENDPOINT), transport=self.cluster, clock=self.clock,
        )
        prober.run_round()
        report = prober.report()
        self.assertFalse(report["ready"])
        self.assertEqual("no tier sets permissions", report["note"])
        self.assertEqual([], resolved)
        self.assertEqual([], self.cluster.calls)

    def test_due_on_the_interval_or_a_change(self):
        prober = self.prober()
        self.assertTrue(prober.due())
        self.assertFalse(prober.due())
        self.clock.now += tier_identity.PROBE_INTERVAL_SECONDS
        self.assertTrue(prober.due())
        self.triples.append(("proj-a", "us-east4", "c9"))
        self.assertTrue(prober.due())

    def test_google_unique_id_reads_the_id_tokens_sub(self):
        import sys
        import types
        from unittest import mock

        def fetch(request, audience):
            return jwt({"sub": self.sub, "aud": audience})

        id_token = types.SimpleNamespace(fetch_id_token=fetch)
        requests = types.SimpleNamespace(Request=lambda: None)
        modules = {
            "google": types.ModuleType("google"),
            "google.oauth2": types.SimpleNamespace(id_token=id_token),
            "google.oauth2.id_token": id_token,
            "google.auth": types.SimpleNamespace(transport=types.SimpleNamespace(requests=requests)),
            "google.auth.transport": types.SimpleNamespace(requests=requests),
            "google.auth.transport.requests": requests,
        }
        with mock.patch.dict(sys.modules, modules):
            self.sub = "112233445566778899"
            self.assertEqual("112233445566778899", tier_identity.google_unique_id())
            for bad in ("svc@x.iam.gserviceaccount.com", "12", ""):
                self.sub = bad
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    tier_identity.google_unique_id()

    def test_clusters_from_env(self):
        host = ("proj-h", "us-east4", "host")
        self.assertEqual(([host], ""), tier_identity.clusters_from_env(host, {})())
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        path = os.path.join(directory, "resolved-scope.json")
        listing = tier_identity.clusters_from_env(host, {tier_identity.PROBE_SCOPE_FILE_ENV: path})
        self.assertEqual(([host], "the resolved scope file isn't there yet"), listing())
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"v": 1, "clusters": {"proj-h": {"clusters": [["us-east4", "host"], ["us-east4", "c1"]]}}}, fh)
        self.assertEqual(([host, ("proj-h", "us-east4", "c1")], ""), listing())


if __name__ == "__main__":
    unittest.main()
