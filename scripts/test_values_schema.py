#!/usr/bin/env python3
"""Check which values the chart's values.schema.json lets through to the templates."""

import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parent.parent
CHART = ROOT / "charts/sozu-gateway"
# Helm's own words, whichever JSON Schema library the release embeds.
REFUSED = "values don't meet the specifications of the schema"


def nested(path, value):
    """`nested("sozu.drain", 1)` is `{"sozu": {"drain": 1}}`."""
    for key in reversed(path.split(".")):
        value = {key: value}
    return value


def entry(**changes):
    return {"name": "pg", "port": 5432, "bind": 5432, "protocol": "TCP", "transport": "TCP", **changes}


def exposure(extra):
    return {"exposure": [
        {"name": "http", "port": 80, "bind": 8080, "protocol": "HTTP", "transport": "TCP"},
        {"name": "https", "port": 443, "bind": 8443, "protocol": "HTTPS", "transport": "TCP"},
        extra,
    ]}


class ValuesSchema(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)

    def render(self, values, chart=CHART):
        path = self.directory / "values.json"
        path.write_text(json.dumps(values))
        return subprocess.run(["helm", "template", "sozu", str(chart), "--values", str(path)],
                              text=True, capture_output=True)

    def assert_refused(self, values, key):
        result = self.render(values)
        self.assertNotEqual(result.returncode, 0, "the render succeeded")
        self.assertIn(REFUSED, result.stderr)
        self.assertIn(key, result.stderr)

    def assert_renders(self, values, chart=CHART):
        result = self.render(values, chart)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def test_unknown_keys_are_refused_in_every_section(self):
        for path in ["replicas", "pdb.minAvailable", "image.tag", "image.controller.pullpolicy",
                     "image.sozu.digest", "ingressClass.isDefault", "controller.resyncSeconds",
                     "metrics.path", "metrics.serviceMonitor.labels", "rbac.create", "sozu.workers",
                     "sozu.drain.delay", "sozu.hardening.hsts.max_age", "sozu.hardening.sniBinding",
                     "sozu.timeouts.conect", "sozu.healthCheck.interval", "resources.limits",
                     "service.loadBalancerSourceRanges", "service.loadBalancerClass",
                     "service.ipFamilyPolicy", "podAnnotations", "priorityClassName",
                     "gatewayProvisioning.replicas", "gatewayProvisioning.service.loadBalancerSourceRanges"]:
            with self.subTest(path=path):
                self.assert_refused(nested(path, ["x"]), path.rsplit(".", 1)[-1])
        self.assert_refused(exposure(entry(nodePort=30432)), "nodePort")

    def test_mistyped_and_out_of_range_values_are_refused(self):
        for path, value in [
                ("replicaCount", "two"), ("replicaCount", -1), ("replicaCount", 1.5),
                ("pdb.maxUnavailable", "half"), ("image.sozu.tag", ""), ("image.controller.digest", "sha256:12"),
                ("image.sozu.pullPolicy", "always"), ("imagePullSecrets", ["registry"]),
                ("ingressClass.name", ""), ("ingressClass.default", "false"),
                ("controller.resyncSecs", ""), ("controller.resyncSecs", "60s"), ("controller.debounceMs", -1),
                ("controller.sozuProbeSecs", True), ("controller.healthPort", 65536),
                ("controller.healthPort", "65536"), ("controller.healthPort", "0"),
                ("controller.watchTimeoutSecs", 295), ("controller.watchTimeoutSecs", "295"), ("controller.kubeReadTimeoutSecs", "30s"),
                ("controller.logLevel", {"root": "info"}), ("metrics.enabled", "false"), ("metrics.port", 0),
                ("metrics.port", "0"), ("metrics.port", "65536"), ("metrics.port", ""),
                ("metrics.serviceMonitor.interval", 30), ("metrics.serviceMonitor.interval", "30"),
                ("rbac.allowStatusWrites", "false"), ("sozu.workerCount", "two"), ("sozu.workerCount", 0),
                ("sozu.workerCount", 65536), ("sozu.workerCount", "65536"), ("sozu.drain.enabled", "yes"), ("sozu.drain.delaySeconds", "5s"),
                ("sozu.maxBuffers", 1), ("sozu.maxBuffers", "20k"), ("sozu.maxConnectionsPerIp", -1),
                ("sozu.hardening.sendXRealIp", "false"), ("sozu.hardening.strictSniBinding", ""),
                ("sozu.hardening.hsts.enabled", "false"), ("sozu.hardening.hsts.maxAge", "1y"),
                ("sozu.h2cPriorKnowledge", "true"), ("sozu.timeouts", 5), ("sozu.timeouts.front", 0),
                ("sozu.healthCheck.mode", "http"), ("sozu.healthCheck.timeoutSeconds", "2s"),
                ("service.type", "Loadbalancer"), ("service.externalTrafficPolicy", "local"),
                ("runAsUser", 0), ("tolerations", {"key": "edge"}), ("exposure", {"http": 80}),
                ("gatewayProvisioning.enabled", "true"), ("gatewayProvisioning.replicaCount", 0),
                ("gatewayProvisioning.service.type", "Loadbalancer")]:
            with self.subTest(path=path, value=value):
                self.assert_refused(nested(path, value), path.rsplit(".", 1)[-1])
        for changes in [{"port": "5432"}, {"bind": 65536}, {"protocol": "tcp"}, {"transport": "SCTP"},
                        {"name": "Postgres"}, {"name": "postgres-primary"}]:
            with self.subTest(exposure=changes):
                self.assert_refused(exposure(entry(**changes)), next(iter(changes)))

    def test_a_removed_key_the_templates_cannot_do_without_is_refused(self):
        # A null takes the chart's default away, so the key is missing by the
        # time the schema sees it.
        for path in ["controller.resyncSecs", "controller.debounceMs", "sozu.workerCount", "metrics.port",
                     "ingressClass.name", "ingressClass.controllerValue", "image.sozu.tag"]:
            with self.subTest(path=path):
                self.assert_refused(nested(path, None), path.rsplit(".", 1)[-1])

    def test_maps_kubernetes_defines_stay_free_form(self):
        rendered = self.assert_renders({
            "service": {"annotations": {"example.com/size": "small"}},
            "gatewayProvisioning": {"enabled": True, "service": {"annotations": {"example.com/size": "large"}}},
            "metrics": {"serviceMonitor": {"enabled": True, "additionalLabels": {"release": "prometheus"}}},
            "resources": {"sozu": {"limits": {"memory": "1Gi"}, "claims": [{"name": "nic"}]}},
            "nodeSelector": {"example.com/pool": "edge"},
            "tolerations": [{"key": "edge", "operator": "Exists"}],
            "affinity": {"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": []}},
            "topologySpreadConstraints": [{"maxSkew": 1, "topologyKey": "example.com/rack",
                                           "whenUnsatisfiable": "ScheduleAnyway", "nodeTaintsPolicy": "Honor"}],
            "imagePullSecrets": [{"name": "registry"}],
        })
        for text in ["example.com/size: small", "release: prometheus", "memory: 1Gi", "example.com/pool: edge",
                     "key: edge", "nodeAffinity:", "nodeTaintsPolicy: Honor", "name: registry"]:
            self.assertIn(text, rendered)

    def test_spellings_that_render_correctly_keep_rendering(self):
        for path, value, text in [
                ("replicaCount", None, "replicas: \n"), ("replicaCount", "3", "replicas: 3\n"),
                ("replicaCount", 0, "replicas: 0\n"), ("pdb.maxUnavailable", "50%", "maxUnavailable: 50%\n"),
                ("image.controller.tag", 1.2, "sozu-gateway-controller:1.2"),
                ("image.sozu.pullPolicy", None, "imagePullPolicy: \n"), ("runAsUser", None, "runAsUser: \n"),
                ("controller.resyncSecs", "30", 'value: "30"'), ("controller.watchTimeoutSecs", 0, 'value: "0"'),
                ("sozu.workerCount", "4", "worker_count = 4\n"), ("sozu.drain.delaySeconds", "7", '- "7"'),
                ("sozu.healthCheck.mode", False, 'value: "off"'), ("service.type", None, "  type: \n"),
                ("sozu.hardening.hsts", {"enabled": True, "maxAge": "300"}, "max_age = 300\n")]:
            with self.subTest(path=path, value=value):
                self.assertIn(text, self.assert_renders(nested(path, value)))
        for port in ["1", "9999", "59999", "65535"]:
            with self.subTest(port=port):
                self.assertIn(f"0.0.0.0:{port}", self.assert_renders({"metrics": {"port": port}}))
        for seconds in ["0", "9", "60", "199", "289", "294"]:
            with self.subTest(seconds=seconds):
                self.assert_renders({"controller": {"watchTimeoutSecs": seconds}})
        self.assert_renders(exposure({"name": "pg", "port": 5432, "bind": 5432, "protocol": "TCP", "owner": "demo"}))

    def test_a_quoted_boolean_renders_only_where_it_reads_like_the_bare_one(self):
        hsts = {"sozu": {"hardening": {"hsts": {"enabled": True}}}}
        for path in ["ingressClass.default", "metrics.perCluster", "metrics.serviceMonitor.enabled",
                     "rbac.allowStatusWrites", "sozu.hardening.sendXRealIp", "sozu.hardening.elideXRealIp"]:
            with self.subTest(path=path):
                bare, quoted = nested(path, True), nested(path, "true")
                self.assertEqual(self.assert_renders(quoted), self.assert_renders(bare))
                self.assertEqual(self.assert_renders(nested(path, "")), self.assert_renders(nested(path, False)))
        for path in ["metrics.enabled", "rbac.allowGatewayStatusWrites"]:
            with self.subTest(path=path):
                self.assertEqual(self.assert_renders(nested(path, "true")), self.assert_renders({}))
                self.assertEqual(self.assert_renders(nested(path, "")), self.assert_renders(nested(path, False)))
        for path in ["sozu.drain.enabled", "sozu.hardening.strictSniBinding"]:
            for value in [True, False]:
                with self.subTest(path=path, value=value):
                    self.assertEqual(self.assert_renders(nested(path, str(value).lower())),
                                     self.assert_renders(nested(path, value)))
        for key in ["includeSubdomains", "preload"]:
            for value in ["true", "false"]:
                with self.subTest(key=key, value=value):
                    hsts["sozu"]["hardening"]["hsts"] = {"enabled": "true", key: value}
                    self.assertIn(f" = {value}\n", self.assert_renders(hsts).split("[listeners.hsts]")[1])

    def test_the_metrics_port_is_free_while_metrics_are_off(self):
        for enabled in [False, None, ""]:
            for port in [None, 0, "", "0"]:
                with self.subTest(enabled=enabled, port=port):
                    self.assertNotIn("SOZU_GW_METRICS_LISTEN",
                                     self.assert_renders({"metrics": {"enabled": enabled, "port": port}}))
        self.assert_refused({"metrics": {"enabled": "true", "port": 0}}, "port")

    def test_removed_keys_still_get_their_migration_message(self):
        # `helm upgrade --reuse-values` replays the empty maps an older chart
        # shipped, which configure nothing.
        self.assert_renders({"l4": {"tcpServices": {}, "udpServices": {}}, "gatewayInstances": []})
        for values, message in [
                ({"l4": {"tcpServices": {"5432": "demo/postgres:5432"}}}, "layer-4 routing is a TCPRoute or a UDPRoute"),
                ({"gatewayInstances": [{"name": "legacy"}]}, "gatewayInstances has been replaced")]:
            with self.subTest(values=values):
                result = self.render(values)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn(REFUSED, result.stderr)
                self.assertIn(message, result.stderr)

    def test_the_chart_renders_as_a_dependency(self):
        # Helm hands a subchart `global` and the key its `condition` names.
        parent = self.directory / "parent"
        shutil.copytree(CHART, parent / "charts/sozu-gateway")
        (parent / "Chart.yaml").write_text(
            "apiVersion: v2\nname: parent\nversion: 0.1.0\ndependencies:\n"
            "  - {name: sozu-gateway, version: '*', condition: sozu-gateway.enabled}\n")
        rendered = self.assert_renders(
            {"global": {"region": "eu"}, "sozu-gateway": {"enabled": True, "replicaCount": 4}}, parent)
        self.assertIn("replicas: 4\n", rendered)


if __name__ == "__main__":
    unittest.main()
