#!/usr/bin/env python3
"""Check automatic Gateway infrastructure and status publication with Helm's own YAML parser."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import unittest

CHART = Path(__file__).resolve().parents[1] / "charts/sozu-gateway"
TEMPLATE = r"""
{{- $objects := list -}}
{{- range $name := list "service" "deployment" "configmap" "metrics-service" "pdb" "servicemonitor" "rbac" "gateway-provisioner" "gateway-provisioner-rbac" -}}
  {{- $rendered := include (printf "sozu-gateway.%s" $name) $ -}}
  {{- range $document := splitList "\n---\n" $rendered -}}
    {{- if trim $document -}}
      {{- $object := fromYaml $document -}}
      {{- if hasKey $object "Error" -}}{{- fail (get $object "Error") -}}{{- end -}}
      {{- $objects = append $objects $object -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{ toJson (dict "apiVersion" "v1" "kind" "List" "items" $objects) }}
"""


def matches(selector, labels):
    return all(labels.get(key) == value for key, value in selector.items())


def env(deployment, container="controller"):
    containers = deployment["spec"]["template"]["spec"]["containers"]
    selected = next(c for c in containers if c["name"] == container)
    return {e["name"]: e.get("value") for e in selected["env"]}


def select(resources, kind, name):
    return next(r for r in resources if r["kind"] == kind and r["metadata"]["name"] == name)


def config(resources, name="sozu-gateway-template"):
    return json.loads(select(resources, "ConfigMap", name)["data"]["template.json"])


class ScaledDeployment(BaseHTTPRequestHandler):
    """The little of an apiserver Helm's `lookup` needs to find one Deployment."""
    ANSWERS = {
        "/version": {"major": "1", "minor": "36", "gitVersion": "v1.36.0"},
        "/api": {"kind": "APIVersions", "versions": []},
        "/apis": {"kind": "APIGroupList", "apiVersion": "v1", "groups": [
            {"name": "apps", "versions": [{"groupVersion": "apps/v1", "version": "v1"}],
             "preferredVersion": {"groupVersion": "apps/v1", "version": "v1"}}]},
        "/apis/apps/v1": {"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "apps/v1", "resources": [
            {"name": "deployments", "singularName": "deployment", "namespaced": True,
             "kind": "Deployment", "verbs": ["get"]}]},
        "/apis/apps/v1/namespaces/test/deployments/sozu": {
            "kind": "Deployment", "apiVersion": "apps/v1",
            "metadata": {"name": "sozu", "namespace": "test"}, "spec": {"replicas": 5}},
    }

    def do_GET(self):
        answer = self.ANSWERS.get(self.path.split("?")[0])
        body = json.dumps(answer or {"kind": "Status", "apiVersion": "v1", "status": "Failure",
                                     "reason": "NotFound", "code": 404}).encode()
        self.send_response(200 if answer else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


class RenderedChart(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory()
        cls.chart = Path(cls.temporary.name) / "chart"
        shutil.copytree(CHART, cls.chart)
        (cls.chart / "templates/assertions.yaml").write_text(TEMPLATE)

    @classmethod
    def tearDownClass(cls):
        cls.temporary.cleanup()

    def render(self, release="sozu", values_files=(), helm_args=(), **values):
        values.setdefault("fullnameOverride", release)
        values.setdefault("metrics", {"enabled": True, "serviceMonitor": {"enabled": True}})
        path = self.chart / "test-values.json"
        path.write_text(json.dumps(values))
        output = subprocess.run([
            "helm", "template", release, str(self.chart), "--namespace", "test",
            *[arg for path in values_files for arg in ("--values", str(path))],
            "--values", str(path), "--show-only", "templates/assertions.yaml", *helm_args,
        ], text=True, capture_output=True, check=True).stdout
        return json.loads(next(line for line in output.splitlines() if line.startswith("{")))["items"]


class GatewayProvisioning(RenderedChart):
    def test_disabled_preserves_default_routing_and_service_selectors(self):
        implicit = self.render()
        explicit = self.render(gatewayProvisioning={"enabled": False})
        self.assertEqual(implicit, explicit)
        default = select(explicit, "Deployment", "sozu")
        self.assertEqual(default["spec"]["selector"]["matchLabels"],
            {"app.kubernetes.io/name": "sozu-gateway", "app.kubernetes.io/instance": "sozu"})
        self.assertNotIn("SOZU_GW_GATEWAY_SCOPE", env(default))
        self.assertNotIn("SOZU_GW_INGRESS_ONLY", env(default))
        self.assertEqual(len([r for r in explicit if r["kind"] == "Deployment"]), 1)
        self.assertFalse(any(r["kind"] in ("Role", "RoleBinding") for r in explicit))

    def test_automatic_mode_needs_no_gateway_names_or_rendered_gateway_deployments(self):
        resources = self.render(gatewayProvisioning={"enabled": True})
        self.assertEqual({r["metadata"]["name"] for r in resources if r["kind"] == "Deployment"},
                         {"sozu", "sozu-provisioner"})
        self.assertEqual(env(select(resources, "Deployment", "sozu"))["SOZU_GW_INGRESS_ONLY"], "true")
        template = config(resources)
        self.assertEqual(template["namespace"], "test")
        self.assertEqual(template["template_config_map"], "sozu-gateway-template")
        self.assertEqual(set(template), {"namespace", "template_config_map", "deployment", "service", "config_map",
                                        "pod_disruption_budget", "metrics_service", "service_monitor"})
        self.assertNotIn("SOZU_GW_PROVISION_TEMPLATE", env(template["deployment"]))
        # Instance identity is the provisioner's to write. The chart must not
        # compute a second copy of it; INGRESS_ONLY rides along in the template
        # and is stripped per instance (pinned in provision.rs's tests).
        self.assertEqual(env(template["deployment"])["SOZU_GW_INGRESS_ONLY"], "true")
        for key in ("SOZU_GW_GATEWAY_SCOPE", "SOZU_GW_GATEWAY_UID", "SOZU_GW_PUBLISH_SERVICE"):
            self.assertNotIn(key, env(template["deployment"]))

    def test_default_gateway_and_provisioner_selectors_do_not_overlap(self):
        resources = self.render(gatewayProvisioning={"enabled": True})
        template = config(resources)
        default = select(resources, "Deployment", "sozu")
        manager = select(resources, "Deployment", "sozu-provisioner")
        labels = {"default": default["spec"]["template"]["metadata"]["labels"],
                  "gateway": template["deployment"]["spec"]["template"]["metadata"]["labels"],
                  "provisioner": manager["spec"]["template"]["metadata"]["labels"]}
        for key in ("service", "metrics_service"):
            self.assertEqual([n for n, value in labels.items() if matches(template[key]["spec"]["selector"], value)], ["gateway"])
        for key in ("deployment", "pod_disruption_budget"):
            self.assertEqual([n for n, value in labels.items() if matches(template[key]["spec"]["selector"]["matchLabels"], value)], ["gateway"])
        self.assertEqual([n for n, value in labels.items() if matches(select(resources, "Service", "sozu")["spec"]["selector"], value)], ["default"])
        monitor = template["service_monitor"]
        self.assertTrue(matches(monitor["spec"]["selector"]["matchLabels"], template["metrics_service"]["metadata"]["labels"]))
        self.assertFalse(matches(monitor["spec"]["selector"]["matchLabels"], select(resources, "Service", "sozu-metrics")["metadata"]["labels"]))

    def test_gateway_service_overrides_preserve_default_and_clear_annotations(self):
        resources = self.render(service={"annotations": {"provider.example/key": "release"}},
            gatewayProvisioning={"enabled": True, "service": {"type": "ClusterIP", "annotations": {}}})
        self.assertEqual(select(resources, "Service", "sozu")["metadata"]["annotations"], {"provider.example/key": "release"})
        self.assertEqual(select(resources, "Service", "sozu")["spec"]["type"], "LoadBalancer")
        child = config(resources)["service"]
        self.assertNotIn("annotations", child["metadata"])
        self.assertEqual(child["spec"]["type"], "ClusterIP")
        self.assertNotIn("externalTrafficPolicy", child["spec"])

    def test_gateway_annotation_map_replaces_parent_map(self):
        resources = self.render(service={"annotations": {"parent": "release"}},
            gatewayProvisioning={"enabled": True, "service": {"annotations": {"child": "gateway"}}})
        self.assertEqual(config(resources)["service"]["metadata"]["annotations"], {"child": "gateway"})

    def test_generated_resources_inherit_release_configuration(self):
        resources = self.render(gatewayProvisioning={"enabled": True}, replicaCount=3,
            image={"controller": {"repository": "registry.example/controller", "digest": "sha256:" + "a" * 64}},
            resources={"sozu": {"requests": {"cpu": "350m"}}, "controller": {"limits": {"memory": "256Mi"}}},
            sozu={"workerCount": 4, "timeouts": {"connect": 8}, "drain": {"delaySeconds": 8, "gracePeriodSeconds": 45},
                  "maxBuffers": 50000, "maxConnectionsPerIp": 64, "h2cPriorKnowledge": True},
            nodeSelector={"pool": "gateways"}, tolerations=[{"key": "gateway", "operator": "Exists"}])
        template = config(resources)
        parent = select(resources, "Deployment", "sozu")
        worker = template["deployment"]
        self.assertEqual(worker["spec"]["replicas"], 3)
        self.assertEqual(template["config_map"]["data"], select(resources, "ConfigMap", "sozu-sozu")["data"])
        # A provisioned instance gets the release's connection ceiling, not Sōzu's own.
        lines = template["config_map"]["data"]["config.toml"].splitlines()
        self.assertIn("max_buffers = 50000", lines)
        self.assertIn("max_connections_per_ip = 64", lines)
        # And the release's listener options: cleartext HTTP/2 on its HTTP listener.
        self.assertEqual(lines.count("h2c_prior_knowledge = true"), 1)
        parent_spec = parent["spec"]["template"]["spec"]
        worker_spec = worker["spec"]["template"]["spec"]
        for field in ["securityContext", "nodeSelector", "tolerations", "terminationGracePeriodSeconds", "serviceAccountName"]:
            self.assertEqual(worker_spec[field], parent_spec[field], field)
        self.assertEqual(worker_spec["containers"][0], parent_spec["containers"][0])
        self.assertEqual(worker_spec["containers"][1]["image"], "registry.example/controller@sha256:" + "a" * 64)
        self.assertEqual(template["service"]["spec"]["ports"], select(resources, "Service", "sozu")["spec"]["ports"])
        for constraint in worker_spec["topologySpreadConstraints"]:
            self.assertEqual(constraint["labelSelector"]["matchLabels"], worker["spec"]["selector"]["matchLabels"])

    def test_provisioned_workers_inherit_multiple_listeners(self):
        resources = self.render(gatewayProvisioning={"enabled": True},
            values_files=[CHART / "ci/multiple-listeners.yaml"])
        template = config(resources)
        expected = [("web", 80, 8080, "http"), ("tls", 443, 8443, "https"),
                    ("web-extra", 5300, 5300, "http"), ("tls-extra", 9443, 9443, "https")]
        for deployment, service in [
            (select(resources, "Deployment", "sozu"), select(resources, "Service", "sozu")),
            (template["deployment"], template["service"]),
        ]:
            with self.subTest(deployment=deployment["metadata"]["name"]):
                exposure = json.loads(env(deployment)["SOZU_GW_EXPOSURE"])
                self.assertEqual([(e["name"], e["port"], e["bind"], e["protocol"].lower())
                                  for e in exposure], expected)
                self.assertEqual([(p["name"], p["port"], p["targetPort"]) for p in service["spec"]["ports"]],
                                 [(name, port, bind) for name, port, bind, _ in expected])
                sozu = next(c for c in deployment["spec"]["template"]["spec"]["containers"]
                            if c["name"] == "sozu")
                self.assertEqual([(p["name"], p["containerPort"]) for p in sozu["ports"]],
                                 [(name, bind) for name, _, bind, _ in expected])
                for probe in ["readinessProbe", "livenessProbe"]:
                    self.assertEqual(sozu[probe]["tcpSocket"]["port"], "web")
        # Listener semantics belong to check-listener-config.py, which asserts
        # them on this same fixture. What matters here is that the generated
        # worker inherits that ConfigMap verbatim rather than rebuilding it.
        self.assertEqual(template["config_map"]["data"],
                         select(resources, "ConfigMap", "sozu-sozu")["data"])

    def test_single_replica_gateway_omits_only_its_own_budget(self):
        resources = self.render(replicaCount=2, gatewayProvisioning={"enabled": True, "replicaCount": 1})
        self.assertNotIn("pod_disruption_budget", config(resources))
        self.assertEqual(config(resources)["deployment"]["spec"]["replicas"], 1)
        self.assertIsNotNone(select(resources, "PodDisruptionBudget", "sozu"))

    def test_null_replica_count_leaves_both_deployments_to_an_autoscaler(self):
        resources = self.render(replicaCount=None, gatewayProvisioning={"enabled": True})
        self.assertNotIn("replicas", select(resources, "Deployment", "sozu")["spec"])
        self.assertNotIn("replicas", config(resources)["deployment"]["spec"])
        # The count is unknown, not one: drains stay budgeted.
        self.assertIsNotNone(select(resources, "PodDisruptionBudget", "sozu"))
        self.assertIn("pod_disruption_budget", config(resources))
        # The generated Gateways can still be given a count of their own.
        pinned = self.render(replicaCount=None, gatewayProvisioning={"enabled": True, "replicaCount": 3})
        self.assertNotIn("replicas", select(pinned, "Deployment", "sozu")["spec"])
        self.assertEqual(config(pinned)["deployment"]["spec"]["replicas"], 3)

    def test_null_replica_count_without_a_bound_renders_no_budget(self):
        # Rendered before a null count got a budget, so it must not fail now.
        for pdb in [{"maxUnavailable": None}, None]:
            with self.subTest(pdb=pdb):
                resources = self.render(replicaCount=None, pdb=pdb, gatewayProvisioning={"enabled": True})
                self.assertNotIn("PodDisruptionBudget", {item["kind"] for item in resources})
                self.assertNotIn("pod_disruption_budget", config(resources))
        # Zero is a bound, not a missing one.
        resources = self.render(replicaCount=None, pdb={"maxUnavailable": 0})
        self.assertEqual(select(resources, "PodDisruptionBudget", "sozu")["spec"]["maxUnavailable"], 0)

    def test_null_replica_count_renders_the_live_one_on_upgrade(self):
        # Helm would null the count of the previous manifest, which the
        # apiserver defaults to 1.
        server = ThreadingHTTPServer(("127.0.0.1", 0), ScaledDeployment)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        live = ("--dry-run=server", "--kubeconfig", "/dev/null",
                "--kube-apiserver", f"http://127.0.0.1:{server.server_port}")
        provisioning = {"enabled": True}
        resources = self.render(helm_args=live, replicaCount=None, gatewayProvisioning=provisioning)
        self.assertEqual(select(resources, "Deployment", "sozu")["spec"]["replicas"], 5)
        # Never in the template: the provisioner would hold every Gateway to it.
        self.assertNotIn("replicas", config(resources)["deployment"]["spec"])
        # A count in the values still wins over the live one.
        resources = self.render(helm_args=live, replicaCount=3, gatewayProvisioning=provisioning)
        self.assertEqual(select(resources, "Deployment", "sozu")["spec"]["replicas"], 3)

    def test_metrics_switches_control_generated_scrape_resources(self):
        for metrics, expected in [({"enabled": False}, set()),
                                  ({"enabled": True, "serviceMonitor": {"enabled": False}}, {"metrics_service"}),
                                  ({"enabled": True, "serviceMonitor": {"enabled": True}}, {"metrics_service", "service_monitor"})]:
            resources = self.render(gatewayProvisioning={"enabled": True}, metrics=metrics)
            self.assertEqual(set(config(resources)) & {"metrics_service", "service_monitor"}, expected)

    def test_generated_gateways_inherit_the_per_cluster_metrics_switch(self):
        for per_cluster in (False, True):
            resources = self.render(gatewayProvisioning={"enabled": True},
                                    metrics={"enabled": True, "perCluster": per_cluster})
            for deployment in (select(resources, "Deployment", "sozu"), config(resources)["deployment"]):
                self.assertEqual(env(deployment).get("SOZU_GW_METRICS_PER_CLUSTER"),
                                 "true" if per_cluster else None)

    def test_only_provisioner_has_namespaced_workload_permissions(self):
        resources = self.render(gatewayProvisioning={"enabled": True})
        roles = [r for r in resources if r["kind"] == "Role"]
        self.assertEqual(len(roles), 1)
        self.assertEqual(roles[0]["metadata"]["namespace"], "test")
        binding = select(resources, "RoleBinding", "sozu-provisioner")
        self.assertEqual(binding["subjects"], [{"kind": "ServiceAccount", "name": "sozu-provisioner", "namespace": "test"}])
        manager_role = select(resources, "ClusterRole", "sozu-provisioner")
        self.assertEqual(manager_role["rules"], [{"apiGroups": ["gateway.networking.k8s.io"],
            "resources": ["gatewayclasses", "gateways"], "verbs": ["get", "list", "watch"]}])
        for role in [r for r in resources if r["kind"] == "ClusterRole"]:
            for rule in role["rules"]:
                workload = set(rule["resources"]) & {"deployments", "configmaps", "poddisruptionbudgets", "servicemonitors"}
                if workload == {"configmaps"} and role["metadata"]["name"] == "sozu":
                    # A BackendTLSPolicy may name a CA ConfigMap in any
                    # namespace: the route controller reads them, writes none.
                    self.assertEqual(rule["verbs"], ["get", "list", "watch"])
                else:
                    self.assertFalse(workload)
        manager = select(resources, "Deployment", "sozu-provisioner")
        self.assertEqual(manager["spec"]["strategy"]["type"], "Recreate")
        self.assertEqual(manager["spec"]["replicas"], 1)
        manager_spec = manager["spec"]["template"]["spec"]
        self.assertEqual(manager_spec["serviceAccountName"], "sozu-provisioner")
        self.assertEqual([c["name"] for c in manager_spec["containers"]], ["provisioner"])
        self.assertEqual(config(resources)["deployment"]["spec"]["template"]["spec"]["serviceAccountName"], "sozu")
        self.assertFalse(manager_spec["automountServiceAccountToken"])
        self.assertNotIn("SOZU_GW_SOCKET", env(manager, "provisioner"))
        self.assertEqual(env(manager, "provisioner")["SOZU_GW_RESYNC_SECS"], "60")
        self.assertEqual(env(manager, "provisioner")["SOZU_GW_HEALTH_LISTEN"], "0.0.0.0:8081")
        self.assertEqual(manager_spec["containers"][0]["readinessProbe"]["httpGet"], {"path": "/readyz", "port": "health"})
        self.assertEqual(manager_spec["containers"][0]["livenessProbe"]["httpGet"], {"path": "/healthz", "port": "health"})

    def test_disabled_monitors_keep_cleanup_but_not_creation_permissions(self):
        resources = self.render(gatewayProvisioning={"enabled": True}, metrics={"enabled": False})
        rules = select(resources, "Role", "sozu-provisioner")["rules"]
        self.assertEqual([r for r in rules if "servicemonitors" in r["resources"]],
            [{"apiGroups": ["monitoring.coreos.com"], "resources": ["servicemonitors"], "verbs": ["get", "list", "delete"]}])

    def test_template_changes_restart_the_provisioner(self):
        first = self.render(gatewayProvisioning={"enabled": True})
        changed = self.render(gatewayProvisioning={"enabled": True, "service": {"type": "ClusterIP"}})
        def checksum(resources):
            return select(resources, "Deployment", "sozu-provisioner")["spec"]["template"]["metadata"]["annotations"]["checksum/template"]
        self.assertNotEqual(checksum(first), checksum(changed))

    def test_old_static_entries_and_invalid_options_fail_clearly(self):
        cases = [({"gatewayInstances": [{"name": "legacy"}]}, "gatewayInstances has been replaced"),
                 ({"gatewayProvisioning": {"enabled": "true"}}, "must be a boolean"),
                 ({"gatewayProvisioning": {"enabled": True, "replicaCount": 0}}, "positive integer"),
                 ({"gatewayProvisioning": {"enabled": True, "service": []}}, "must be a mapping"),
                 ({"gatewayProvisioning": {"enabled": True}, "fullnameOverride": "a" * 47}, "shorter than 47")]
        for values, message in cases:
            with self.subTest(values=values):
                with self.assertRaises(subprocess.CalledProcessError) as error:
                    self.render(**values)
                self.assertIn(message, error.exception.stderr)

    def test_long_release_names_keep_selectors_and_labels_valid(self):
        resources = self.render("a" * 53, fullnameOverride="short", gatewayProvisioning={"enabled": True})
        template = config(resources, "short-gateway-template")
        for resource in resources + [v for v in template.values() if isinstance(v, dict)]:
            self.assertTrue(all(len(value) <= 63 for value in resource["metadata"].get("labels", {}).values()))
            if resource["kind"] == "Deployment":
                self.assertTrue(all(len(value) <= 63 for value in resource["spec"]["selector"]["matchLabels"].values()))


class StatusPublication(RenderedChart):
    """Gateway addresses follow the Gateway status switch; Ingress status keeps its own."""

    @staticmethod
    def granted(resources, resource):
        role = select(resources, "ClusterRole", "sozu")
        return any(resource in rule["resources"] and "patch" in rule["verbs"] for rule in role["rules"])

    def test_each_status_switch_writes_only_what_its_grant_covers(self):
        # (rbac values, PUBLISH_SERVICE, INGRESS_STATUS_WRITES, GATEWAY_STATUS_WRITES);
        # no rbac values = the chart's own defaults.
        cases = [(None, "test/sozu", "false", None),
                 ({"allowStatusWrites": True}, "test/sozu", None, None),
                 ({"allowGatewayStatusWrites": False}, None, None, "false"),
                 ({"allowStatusWrites": True, "allowGatewayStatusWrites": False}, "test/sozu", None, "false")]
        for rbac, publish, ingress, gateway in cases:
            with self.subTest(rbac=rbac):
                resources = self.render(**({"rbac": rbac} if rbac else {}))
                variables = env(select(resources, "Deployment", "sozu"))
                self.assertEqual(variables.get("SOZU_GW_PUBLISH_SERVICE"), publish)
                self.assertEqual(variables.get("SOZU_GW_INGRESS_STATUS_WRITES"), ingress)
                self.assertEqual(variables.get("SOZU_GW_GATEWAY_STATUS_WRITES"), gateway)
                # The binary writes each status by default once it has a Service
                # to publish: a write the role does not grant would 403 on every pass.
                writes_ingress = publish is not None and ingress != "false"
                writes_gateways = gateway != "false"
                self.assertEqual(self.granted(resources, "ingresses/status"), writes_ingress)
                self.assertEqual(self.granted(resources, "gateways/status"), writes_gateways)
                # Whoever writes Gateway status has the address to put in it.
                if writes_gateways:
                    self.assertIsNotNone(publish)

    def test_ingress_only_instance_publishes_no_gateway_address(self):
        # With provisioning, each Gateway gets its own instance and Service from
        # the provisioner; the release's instance programs Ingress only.
        for rbac, publish in [(None, None), ({"allowStatusWrites": True}, "test/sozu")]:
            with self.subTest(rbac=rbac):
                resources = self.render(gatewayProvisioning={"enabled": True}, **({"rbac": rbac} if rbac else {}))
                variables = env(select(resources, "Deployment", "sozu"))
                self.assertEqual(variables.get("SOZU_GW_PUBLISH_SERVICE"), publish)
                self.assertNotIn("SOZU_GW_INGRESS_STATUS_WRITES", variables)


if __name__ == "__main__":
    unittest.main()
