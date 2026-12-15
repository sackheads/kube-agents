"""Tier identity through the broker (#9520): the executor's join and the /v1/exec route.

tier_identity's own tests cover the check, the mint and the cache. These cover
what they can't: that a profile caller's kubectl is really handed its tier's
token, that every kubectl path goes past the mint with the switch on, that a
caller with no tier is refused before GKE is asked anything, and that the
switch off leaves every path as it was.
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import stat
import tempfile
import textwrap
import unittest
from pathlib import Path

import credential_proxy
import test_credential_proxy as base
import test_credential_proxy_profile as profile
import tier_identity
import tier_permissions
from credential_proxy import CommandExecutor, CredentialProxyHandler

CA_PEM = "-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n"


class RecordingMinter:
    """A TierMinter stand-in: records each mint, or raises what it's told to."""

    def __init__(self):
        self.calls: list[tuple[str, str, tier_identity.Endpoint, str]] = []
        self.min_remaining: list[float] = []
        self.refusal: tier_identity.Refusal | None = None
        self.preflight_refusal: tier_identity.Refusal | None = None

    def expected_hash(self, cluster, tier):
        if self.preflight_refusal is not None:
            raise self.preflight_refusal
        return "sha256:11"

    def token_for(self, cluster, tier, endpoint, task="", min_remaining=tier_identity.REFRESH_MARGIN_SECONDS):
        self.calls.append((cluster, tier, endpoint, task))
        self.min_remaining.append(min_remaining)
        if self.refusal is not None:
            raise self.refusal
        return f"TIER-{tier}-{len(self.calls)}"


class TierIdentityPathTest(unittest.TestCase):
    """The executor with tier identity on, against a real subprocess reading a real file."""

    PROJECT = "kagents-dev"
    LOCATION = "us-east4"
    CLUSTER = "target-cluster"
    HOST = "host-cluster"

    setUp = base.ScopedServiceAccountPathTest.setUp
    gke_calls = base.ScopedServiceAccountPathTest.gke_calls
    fake_kubectl = base.ScopedServiceAccountPathTest.fake_kubectl

    def context(self, cluster=None):
        return f"gke_{self.PROJECT}_{self.LOCATION}_{cluster or self.CLUSTER}"

    def executor(self, minter=None, *, scoped_pool=None):
        executor = CommandExecutor(
            timeout_seconds=30,
            max_output_bytes=1 << 16,
            state_dir=str(Path(self.temp_dir.name) / "state"),
            scoped_pool=scoped_pool,
        )
        executor.environment["GET_CREDENTIALS_LOG"] = str(self.get_credentials_log)
        self.fake_gcloud(executor)
        self.fake_kubectl(executor)
        if minter is not None:
            executor.tier_minter = minter
        managed = Path(executor.environment["KUBECONFIG"])
        managed.parent.mkdir(parents=True, exist_ok=True)
        managed.write_text(f"apiVersion: v1\nkind: Config\ncurrent-context: {self.context(self.HOST)}\n", encoding="utf-8")
        return executor

    def fake_gcloud(self, executor):
        """get-credentials as the real one writes it, CA included, which the mint reads the endpoint from."""
        stub_dir = Path(self.temp_dir.name) / "fake-bin"
        stub_dir.mkdir(parents=True, exist_ok=True)
        stub = stub_dir / "gcloud"
        ca = base64.b64encode(CA_PEM.encode()).decode()
        stub.write_text(
            textwrap.dedent(
                f"""\
                #!/bin/bash
                set -u
                project=""; location=""; cluster=""
                for arg in "$@"; do
                    case "$arg" in
                        --project=*) project="${{arg#--project=}}" ;;
                        --location=*) location="${{arg#--location=}}" ;;
                        container|clusters|get-credentials|--*) ;;
                        *) [ -n "$cluster" ] || cluster="$arg" ;;
                    esac
                done
                ctx="gke_${{project}}_${{location}}_${{cluster}}"
                echo "$ctx" >> "$GET_CREDENTIALS_LOG"
                cat > "$KUBECONFIG" <<YAML
                apiVersion: v1
                kind: Config
                current-context: ${{ctx}}
                clusters:
                - name: ${{ctx}}
                  cluster:
                    server: https://198.51.100.1
                    certificate-authority-data: {ca}
                contexts:
                - name: ${{ctx}}
                  context:
                    cluster: ${{ctx}}
                    user: ${{ctx}}
                users:
                - name: ${{ctx}}
                  user:
                    exec:
                      apiVersion: client.authentication.k8s.io/v1beta1
                      command: gke-gcloud-auth-plugin
                YAML
                """
            ),
            encoding="utf-8",
        )
        stub.chmod(0o755)
        executor.executables["gcloud"] = str(stub)

    def run_kubectl(self, executor, **kwargs):
        return executor.execute(["kubectl", "get", "pods"], **kwargs)

    def test_a_callers_kubectl_runs_on_its_tiers_token(self):
        minter = RecordingMinter()
        executor = self.executor(minter)
        result = self.run_kubectl(executor, kubeconfig_context=self.context(), tier=("read", "task-1"))
        self.assertEqual(0, result.exit_code, result.stderr)
        self.assertIn("token: TIER-read-1", result.stdout)
        self.assertNotIn("gke-gcloud-auth-plugin", result.stdout)
        self.assertEqual(
            [(self.context(), "read", tier_identity.Endpoint("https://198.51.100.1", CA_PEM), "task-1")], minter.calls
        )
        written = executor.kubeconfig_dir / f"{self.context()}.tier-read.yaml"
        self.assertIn(f"KUBECONFIG={written}", result.stdout)
        self.assertEqual(0o600, stat.S_IMODE(written.stat().st_mode))

    def test_two_tiers_on_one_cluster_get_two_files(self):
        executor = self.executor(RecordingMinter())
        read = self.run_kubectl(executor, kubeconfig_context=self.context(), tier=("read", "t1"))
        sre = self.run_kubectl(executor, kubeconfig_context=self.context(), tier=("sre", "t2"))
        self.assertIn(".tier-read.yaml", read.stdout)
        self.assertIn(".tier-sre.yaml", sre.stdout)
        self.assertIn("token: TIER-sre-2", sre.stdout)

    def test_every_kubectl_path_is_minted(self):
        """The named context, a --kubeconfig flag, and no cluster named at all (the host)."""
        cases = {
            "context": ({"kubeconfig_context": self.context()}, ["kubectl", "get", "pods"], self.context()),
            "flag": ({}, ["kubectl", f"--kubeconfig={self.context()}", "get", "pods"], self.context()),
            "ambient": ({}, ["kubectl", "get", "pods"], self.context(self.HOST)),
        }
        for label, (kwargs, argv, expected) in cases.items():
            with self.subTest(label):
                minter = RecordingMinter()
                executor = self.executor(minter)
                result = executor.execute(argv, tier=("read", "t"), **kwargs)
                self.assertEqual(0, result.exit_code, result.stderr)
                self.assertIn("token: TIER-read-1", result.stdout)
                self.assertEqual([expected], [c[0] for c in minter.calls])

    def test_a_caller_with_no_tier_is_refused_before_gke_is_asked(self):
        for label, kwargs in (("None", {"tier": None}), ("unset", {}), ("empty", {"tier": ("", "t")})):
            with self.subTest(label):
                minter = RecordingMinter()
                executor = self.executor(minter)
                with self.assertRaises(tier_identity.Refusal) as raised:
                    self.run_kubectl(executor, kubeconfig_context=self.context(), **kwargs)
                self.assertIn(self.context(), str(raised.exception))
                self.assertIn("names no tier", str(raised.exception))
                self.assertEqual([], minter.calls)
                self.assertEqual([], self.gke_calls(), "get-credentials ran for a command no tier vouches for")

    def test_a_refused_mint_refuses_the_command(self):
        minter = RecordingMinter()
        minter.refusal = tier_identity.Refusal("tier identity refused cluster x tier 'read': no")
        executor = self.executor(minter)
        with self.assertRaises(tier_identity.Refusal):
            self.run_kubectl(executor, kubeconfig_context=self.context(), tier=("read", "t"))
        self.assertEqual([], list(executor.kubeconfig_dir.glob("*.tier-*.yaml")))

    def test_a_tier_the_broker_refuses_never_reaches_gke(self):
        minter = RecordingMinter()
        minter.preflight_refusal = tier_identity.Refusal("tier identity refused cluster x tier 'oncall': no permissions")
        executor = self.executor(minter)
        with self.assertRaises(tier_identity.Refusal):
            self.run_kubectl(executor, kubeconfig_context=self.context(), tier=("oncall", "t"))
        self.assertEqual([], self.gke_calls(), "get-credentials ran for a tier the broker refuses")
        self.assertEqual([], minter.calls)

    def test_the_token_asked_for_outlives_the_longest_command(self):
        minter = RecordingMinter()
        executor = self.executor(minter)
        self.run_kubectl(executor, kubeconfig_context=self.context(), tier=("read", "t"))
        self.assertEqual([executor.timeout_seconds + 30], minter.min_remaining)

    def test_the_brokers_own_read_stays_on_its_own_identity(self):
        minter = RecordingMinter()
        executor = self.executor(minter)
        result = self.run_kubectl(executor, kubeconfig_context=self.context(), tier=credential_proxy.TIER_BROKER_OWN)
        self.assertEqual(0, result.exit_code, result.stderr)
        self.assertIn("gke-gcloud-auth-plugin", result.stdout)
        self.assertEqual([], minter.calls)

    def test_cluster_read_passes_broker_own_only_with_the_switch_on(self):
        seen = []

        class Stub:
            exclusions = None
            tier_minter = None

            def execute(self, argv, **kwargs):
                seen.append(kwargs)
                return credential_proxy.ExecutionResult(
                    exit_code=0, stdout="", stderr="", duration_ms=0, truncated=False, timed_out=False
                )

        stub = Stub()
        credential_proxy._cluster_read(stub, ["kubectl", "get", "ns"], "ctx")
        stub.tier_minter = RecordingMinter()
        credential_proxy._cluster_read(stub, ["kubectl", "get", "ns"], "ctx")
        self.assertNotIn("tier", seen[0])
        self.assertIs(credential_proxy.TIER_BROKER_OWN, seen[1]["tier"])

    def test_gcloud_is_not_minted(self):
        minter = RecordingMinter()
        executor = self.executor(minter)
        stub = Path(self.temp_dir.name) / "fake-bin" / "gcloud-list"
        stub.write_text("#!/bin/bash\necho listed\n", encoding="utf-8")
        stub.chmod(0o755)
        executor.executables["gcloud"] = str(stub)
        result = executor.execute(["gcloud", "container", "clusters", "list"], tier=("read", "t"))
        self.assertEqual(0, result.exit_code, result.stderr)
        self.assertEqual([], minter.calls)

    def test_the_switch_off_leaves_kubeconfigs_as_they_were(self):
        executor = self.executor(None)
        self.assertIsNone(executor.tier_minter)
        result = self.run_kubectl(executor, kubeconfig_context=self.context(), tier=("read", "t"))
        self.assertEqual(0, result.exit_code, result.stderr)
        self.assertIn("gke-gcloud-auth-plugin", result.stdout)
        self.assertEqual([], list(executor.kubeconfig_dir.glob("*.tier-*.yaml")))


class ProfileTierIdentityRouteTest(profile.ProfileRouteHarness):
    """The /v1/exec route with tier identity on: the caller's tier reaches the executor,
    a refusal is answered under its own rule, and #9440's broker refusal is lifted."""

    def setUp(self):
        self.addCleanup(
            self._restore, "tier_permissions", "tier_permissions" in CredentialProxyHandler.__dict__,
            CredentialProxyHandler.__dict__.get("tier_permissions"),
        )
        super().setUp()
        self.executor.tier_minter = RecordingMinter()
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        self.path = os.path.join(directory, "tier-permissions.json")
        with open(self.path, "w", encoding="utf-8") as fh:
            fh.write('{"tiers":[{"name":"read","hash":"sha256:11","kubernetes":{"rules":[]}}]}')
        CredentialProxyHandler.tier_permissions = tier_permissions.TierPermissions(self.path)

    def test_the_callers_tier_and_task_reach_the_executor(self):
        status, body = self.post({"argv": ["kubectl", "get", "pods"]})
        self.assertEqual(200, status, body)
        (_, kwargs), = self.executor.calls
        tier, task = kwargs["tier"]
        self.assertEqual("read", tier)
        self.assertTrue(task)

    def test_a_narrowed_tier_is_not_refused_by_the_broker_with_the_switch_on(self):
        # The same file refuses this kubectl under RULE_TIER_PERMISSIONS with the switch off
        # (test_credential_proxy_profile.ProfileTierPermissionsRouteTest).
        status, body = self.post({"argv": ["kubectl", "get", "pods"]})
        self.assertEqual(200, status, body)

    def test_a_refusal_is_answered_under_its_rule(self):
        def refuse(argv, **kwargs):
            raise tier_identity.Refusal("tier identity refused cluster gke_p_l_c tier 'read': no ServiceAccount")

        self.executor.execute = refuse
        status, body = self.post({"argv": ["kubectl", "get", "pods"]})
        self.assertEqual(403, status, body)
        self.assertEqual(tier_identity.RULE_TIER_IDENTITY, body["rule"])
        self.assertIn("gke_p_l_c", body["message"])

    def test_gcloud_carries_the_tier_too_and_the_executor_ignores_it(self):
        status, body = self.post({"argv": ["gcloud", "container", "clusters", "list"]})
        self.assertEqual(200, status, body)

    def test_the_switch_off_passes_no_tier(self):
        self.executor.tier_minter = None
        os.remove(self.path)
        status, body = self.post({"argv": ["kubectl", "get", "pods"]})
        self.assertEqual(200, status, body)
        (_, kwargs), = self.executor.calls
        self.assertNotIn("tier", kwargs)


class ProbeListenerTest(unittest.TestCase):
    """GET tier_identity.PROBE_PATH: the last results, read-only; 404 with the switch off.

    The full report names the clusters in scope, so the metrics listener serves
    it only to the control credential; the health listener says only whether
    the probe is ready.
    """

    REPORT = {
        "ranAt": 7,
        "ready": False,
        "results": [{"cluster": "gke_p_l_c", "tier": "read", "ok": False, "reason": "r"}],
    }

    def setUp(self):
        self.addCleanup(setattr, CredentialProxyHandler, "tier_probe", CredentialProxyHandler.tier_probe)
        self.addCleanup(setattr, CredentialProxyHandler, "lifecycle", CredentialProxyHandler.lifecycle)
        temp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, temp, True)
        control = Path(temp) / "control"
        control.write_text("control-secret", encoding="utf-8")
        CredentialProxyHandler.lifecycle = credential_proxy.BrokerLifecycle(control_file=control)

    def get(self, listener, token=None):
        import urllib.error
        import urllib.request

        start = credential_proxy.start_metrics_listener if listener == "metrics" else credential_proxy.start_health_listener
        server = start("127.0.0.1", 0)
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        request = urllib.request.Request(f"http://127.0.0.1:{server.server_address[1]}{tier_identity.PROBE_PATH}")
        if token is not None:
            request.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as exc:
            return exc.code, None

    def probe(self):
        report = self.REPORT

        class Probe:
            rounds = 0

            def report(self):
                return report

            def run_round(self):
                Probe.rounds += 1

        CredentialProxyHandler.tier_probe = Probe()
        return Probe

    def test_off_is_not_found(self):
        CredentialProxyHandler.tier_probe = None
        for listener in ("metrics", "health"):
            with self.subTest(listener):
                self.assertEqual(404, self.get(listener, "control-secret")[0])

    def test_the_full_report_needs_the_control_credential(self):
        probe = self.probe()
        self.assertEqual((200, self.REPORT), self.get("metrics", "control-secret"))
        self.assertEqual(401, self.get("metrics", "wrong")[0])
        self.assertEqual(401, self.get("metrics")[0])
        self.assertEqual(0, probe.rounds, "serving the report starts no round")

    def test_no_control_file_serves_no_report(self):
        self.probe()
        CredentialProxyHandler.lifecycle = None
        self.assertEqual(404, self.get("metrics", "control-secret")[0])

    def test_the_health_listener_says_only_whether_it_is_ready(self):
        probe = self.probe()
        self.assertEqual((200, {"ready": False, "ranAt": 7}), self.get("health"))
        self.assertEqual(0, probe.rounds)


class StartTierIdentityTest(unittest.TestCase):
    """main()'s wiring: the minter on the executor, the probe on the handler, and no start without a namespace."""

    def setUp(self):
        self.addCleanup(setattr, CredentialProxyHandler, "tier_probe", CredentialProxyHandler.tier_probe)
        temp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, temp, True)
        self.executor = CommandExecutor(timeout_seconds=5, max_output_bytes=1024, state_dir=temp, scoped_pool=None)
        self.tiers = tier_permissions.TierPermissions("")

    def test_no_namespace_refuses_to_start(self):
        from unittest import mock

        with mock.patch.dict(os.environ, {credential_proxy.PLATFORM_NAMESPACE_ENV: ""}), self.assertRaises(ValueError):
            credential_proxy.start_tier_identity(self.executor, self.tiers, switch_on=True)
        self.assertIsNone(self.executor.tier_minter)

    def test_a_namespace_arms_the_minter_and_starts_the_probe(self):
        from unittest import mock

        with mock.patch.dict(os.environ, {credential_proxy.PLATFORM_NAMESPACE_ENV: "kubeagents-system"}), \
                mock.patch.object(tier_identity.Prober, "start") as start:
            credential_proxy.start_tier_identity(self.executor, self.tiers, switch_on=True)
        self.assertEqual("kubeagents-system", self.executor.tier_minter.agent_namespace)
        self.assertIsInstance(CredentialProxyHandler.tier_probe, tier_identity.Prober)
        start.assert_called_once()


class ProbeWithTheSwitchOffTest(StartTierIdentityTest):
    """The probe runs with the switch off whenever there's a tier file, so the operator can
    wait for it to pass before turning the switch on; commands stay on the broker's identity."""

    def test_a_tier_file_starts_the_probe_and_arms_no_minter(self):
        from unittest import mock

        tiers = tier_permissions.TierPermissions("/nonexistent/tier-permissions.json")
        with mock.patch.dict(os.environ, {credential_proxy.PLATFORM_NAMESPACE_ENV: "kubeagents-system"}), \
                mock.patch.object(tier_identity.Prober, "start") as start:
            credential_proxy.start_tier_identity(self.executor, tiers, switch_on=False)
        self.assertIsNone(self.executor.tier_minter)
        self.assertIsInstance(CredentialProxyHandler.tier_probe, tier_identity.Prober)
        self.assertFalse(CredentialProxyHandler.tier_probe.report()["tierIdentity"])
        start.assert_called_once()

    def test_no_tier_file_starts_nothing(self):
        from unittest import mock

        CredentialProxyHandler.tier_probe = None
        with mock.patch.object(tier_identity.Prober, "start") as start:
            credential_proxy.start_tier_identity(self.executor, self.tiers, switch_on=False)
        self.assertIsNone(self.executor.tier_minter)
        self.assertIsNone(CredentialProxyHandler.tier_probe)
        start.assert_not_called()

    def test_no_namespace_with_the_switch_off_starts_as_before(self):
        from unittest import mock

        CredentialProxyHandler.tier_probe = None
        tiers = tier_permissions.TierPermissions("/nonexistent/tier-permissions.json")
        with mock.patch.dict(os.environ, {credential_proxy.PLATFORM_NAMESPACE_ENV: ""}), \
                mock.patch.object(tier_identity.Prober, "start") as start:
            credential_proxy.start_tier_identity(self.executor, tiers, switch_on=False)
        self.assertIsNone(CredentialProxyHandler.tier_probe)
        start.assert_not_called()


class ProbeSkipsExcludedClustersTest(StartTierIdentityTest):
    """An excluded cluster, the host included, is never probed, so it can't hold the probe not ready."""

    def test_an_excluded_cluster_is_left_out(self):
        from unittest import mock

        import scope_exclude

        excluded = {"host"}

        def refuse(target):
            if target.cluster in excluded:
                raise scope_exclude.ExcludedCluster("cluster", "excluded")

        self.executor._refuse_excluded = refuse
        self.executor._ambient_target = lambda: credential_proxy.ClusterTarget("proj-h", "us-east4", "host")
        with mock.patch.dict(os.environ, {credential_proxy.PLATFORM_NAMESPACE_ENV: "kubeagents-system"}), \
                mock.patch.object(tier_identity.Prober, "start"):
            credential_proxy.start_tier_identity(self.executor, self.tiers, switch_on=True)
        self.assertEqual(([], ""), CredentialProxyHandler.tier_probe._clusters())
        excluded.clear()
        self.assertEqual(([("proj-h", "us-east4", "host")], ""), CredentialProxyHandler.tier_probe._clusters())


class ControlRoutesWithoutStandbyTest(ProbeListenerTest):
    """A control file mounted for the probe's report opens no handoff route on a broker
    that isn't in standby mode: /control/* stays 404 with or without the bearer."""

    def control_status(self, token=None):
        import urllib.error
        import urllib.request

        server = credential_proxy.start_metrics_listener("127.0.0.1", 0)
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        request = urllib.request.Request(f"http://127.0.0.1:{server.server_address[1]}{credential_proxy.CONTROL_STATUS_PATH}")
        if token is not None:
            request.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status
        except urllib.error.HTTPError as exc:
            return exc.code

    def test_without_standby_the_control_credential_opens_no_handoff_route(self):
        self.probe()
        self.assertFalse(CredentialProxyHandler.lifecycle.enabled)
        self.assertEqual(404, self.control_status("control-secret"))
        self.assertEqual(404, self.control_status())
        # The probe's report still answers the bearer.
        self.assertEqual(200, self.get("metrics", "control-secret")[0])
