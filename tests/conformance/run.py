#!/usr/bin/env python3
"""Run the unmodified Gateway API suite from a Pod on an explicit cluster."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[2]
UPSTREAM = "e26d183dbbc1bb782b78addbd26faba03955c152"
SUITE_VERSION = "v1.7.0"
RUN_NAMESPACE = "sozu-gateway-conformance"
OWNER = "conformance.sozu.io/run-id"
# The suite deletes whole fixture namespaces: the base ones and those of the
# ListenerSet tests. The runner's catalog lists every one the pinned manifests
# declare, and a run stops before the suite if any escapes these prefixes.
FIXTURE_NAMESPACE_PREFIXES = ("gateway-conformance-", "gateway-api-")
# The only other cluster-scoped object the pinned manifests declare. Namespace
# annotations do not establish ownership of it, so outer cleanup must never
# delete it, and a run stops before the suite if the catalog lists any other.
FIXTURE_GATEWAY_CLASSES = {"gatewayclass-observed-generation-bump"}
PROFILES = "GATEWAY-HTTP,GATEWAY-TCP,GATEWAY-UDP"
# Claimed features: every test each one selects passed against 7edc47b on the
# v1.7.0 suite (2026-12-01: a full run with h2c off, plus a focused run with
# h2c on for the h2c test).
EXTENDED = ["HTTPRouteResponseHeaderModification", "HTTPRouteSchemeRedirect", "HTTPRouteHostRewrite",
            "HTTPRouteNamedRouteRule", "HTTPRouteParentRefPort", "HTTPRouteBackendProtocolWebSocket",
            "HTTPRouteBackendProtocolH2C"]
# The core features of PROFILES, which the suite enables on its own; checked
# against the runner's catalog before every run.
CORE = {"Gateway", "HTTPRoute", "ReferenceGrant", "TCPRoute", "UDPRoute"}
# Since v1.7.0 the suite waits for every fixture it deletes, namespaces
# included, for at most DeleteTimeout (30 s), and a namespace holding several
# Deployments outlasts that, failing the whole run in cleanup. It bounds no
# wait on the controller, which sets no finalizers.
TIMEOUT_OVERRIDES = "DeleteTimeout:120"
# The PreserveForeign tests write status as another controller would, and a
# grant on a resource never extends to its subresources. v1.7.0 writes that of
# Gateways, HTTPRoutes and BackendTLSPolicies; the other route kinds and
# ListenerSets, whose objects the runner already creates and deletes, are
# granted ahead on purpose, so a later suite seeding theirs does not read as a
# controller failure. GatewayClass status is not: it belongs to the class under
# test, which every run records as evidence, and no test writes it.
STATUS_RESOURCES = ["gateways/status", "httproutes/status", "grpcroutes/status", "tlsroutes/status",
                    "tcproutes/status", "udproutes/status", "backendtlspolicies/status", "listenersets/status"]
SEMVER = re.compile(r"v?(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
                    r"(-(0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(\.(0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*)?"
                    r"(\+[0-9a-zA-Z-]+(\.[0-9a-zA-Z-]+)*)?", re.ASCII)
VERDICT = re.compile(r"^\s*--- (PASS|FAIL|SKIP): TestGatewayConformance/([^/\s]+) \(")


def now():
    return datetime.now(timezone.utc).isoformat()


def command(args, **kwargs):
    return subprocess.run(args, text=True, check=True, capture_output=True, **kwargs).stdout


def requested_names(raw, catalog):
    names = raw.split(",") if raw else []
    known = {entry["name"] for entry in catalog["tests"]}
    if len(names) != len(set(names)):
        raise ValueError("duplicate ShortName in --tests")
    unknown = set(names) - known
    if unknown:
        raise ValueError("unknown upstream ShortName(s): " + ", ".join(sorted(unknown)))
    return names


def expected_names(names, catalog):
    if names:
        return set(names)
    supported = CORE | set(EXTENDED)
    return {e["name"] for e in catalog["tests"] if set(e["features"]) <= supported}


def verdicts(log):
    return {m[2]: m[1] for line in log.splitlines() if (m := VERDICT.match(line))}


def check_results(exit_code, log, expected, report_exists):
    actual = verdicts(log)
    missing = sorted(expected - actual.keys())
    skipped = sorted(name for name in expected if actual.get(name) == "SKIP")
    failed = sorted(name for name in expected if actual.get(name) == "FAIL")
    wrapper_pass = bool(re.search(r"^--- PASS: TestGatewayConformance \(", log, re.MULTILINE))
    complete = not missing and report_exists
    # A zero exit without the selected assertions/report is never a green run.
    code = 1 if failed else 2 if exit_code or missing or skipped or not report_exists or not wrapper_pass else 0
    return code, {"complete": complete, "verdicts": actual, "missing": missing,
                  "selected_skipped": skipped, "failed": failed, "wrapper_pass": wrapper_pass}


def image_tag(image):
    name = image.split("@", 1)[0]
    _, colon, tag = name.rpartition(":")
    return tag if colon and "/" not in tag else ""


def implementation_identity(controller_revision, pods, version=""):
    images = []
    for pod in pods:
        statuses = {c["name"]: c for c in pod.get("status", {}).get("containerStatuses", [])}
        images.append({"pod": pod["metadata"]["name"], "containers": [
            {"name": c["name"], "image": c["image"], "imageID": statuses.get(c["name"], {}).get("imageID")}
            for c in pod["spec"]["containers"]]})
    sozu_images = {c["image"] for pod in images for c in pod["containers"] if c["name"] == "sozu"}
    if len(sozu_images) != 1:
        raise RuntimeError("the publish Service must select Pods with exactly one Sōzu image version")
    sozu_image = sozu_images.pop()
    # A release reports its semver, which the deployed controller image must
    # carry as its tag; the revision and images stay in metadata.
    if version:
        controllers = sorted({c["image"] for pod in images for c in pod["containers"] if c["name"] == "controller"})
        if not controllers or any(image_tag(i).removeprefix("v") != version.removeprefix("v") for i in controllers):
            raise RuntimeError(f"--implementation-version {version} is not the tag of the deployed controller "
                               "image (" + (", ".join(controllers) or "none found") + "); deploy the release by its tag")
    return {"controller_revision": controller_revision, "sozu_image": sozu_image,
            "implementation_version": version or f"{controller_revision} ({sozu_image})", "gateway_images": images}


def fixture_namespaces(namespaces):
    return [obj["metadata"]["name"] for obj in namespaces
            if obj["metadata"]["name"].startswith(FIXTURE_NAMESPACE_PREFIXES)]


def fixture_gateway_classes(classes):
    return [obj for obj in classes if obj["metadata"]["name"] in FIXTURE_GATEWAY_CLASSES]


def unguarded_fixtures(catalog):
    fixtures = catalog.get("fixtures")
    if not fixtures or "clusterScoped" not in fixtures:
        raise RuntimeError("runner catalog does not list the suite's cluster-scoped fixtures")
    def guarded(obj):
        return (obj["kind"] == "GatewayClass" and obj["apiVersion"].startswith("gateway.networking.k8s.io/")
                and obj["name"] in FIXTURE_GATEWAY_CLASSES)
    return sorted(["Namespace/" + name for name in fixtures["namespaces"]
                   if not name.startswith(FIXTURE_NAMESPACE_PREFIXES)]
                  + [obj["kind"] + "/" + obj["name"] for obj in fixtures["clusterScoped"] if not guarded(obj)])


def profile_drift(catalog):
    profiles = catalog.get("profiles", {})
    selected = PROFILES.split(",")
    if any(name not in profiles for name in selected):
        raise RuntimeError("runner catalog does not list the features of " + PROFILES)
    core = set().union(*(profiles[name]["core"] for name in selected))
    extended = set().union(*(profiles[name]["extended"] for name in selected))
    drift = []
    if core != CORE:
        drift.append("core features are " + ", ".join(sorted(core)))
    if set(EXTENDED) - extended:
        drift.append("no selected profile extends " + ", ".join(sorted(set(EXTENDED) - extended)))
    return drift


def report_name(selected):
    return "focused-report.yaml" if selected else "report.yaml"


def owned(obj, run_id):
    return obj.get("metadata", {}).get("annotations", {}).get(OWNER) == run_id


def resources(run_id, image):
    annotations = {OWNER: run_id}
    name = "sozu-conformance-" + run_id[:12]
    def obj(api, kind, resource_name, **extra):
        return {"apiVersion": api, "kind": kind,
                "metadata": {"name": resource_name, "annotations": annotations}, **extra}
    ns = obj("v1", "Namespace", RUN_NAMESPACE)
    sa = obj("v1", "ServiceAccount", "runner")
    sa["metadata"]["namespace"] = RUN_NAMESPACE
    rw = ["get", "list", "watch", "create", "update", "patch", "delete"]
    role = obj("rbac.authorization.k8s.io/v1", "ClusterRole", name, rules=[
        {"apiGroups": [""], "resources": ["namespaces", "services", "secrets", "configmaps", "pods"], "verbs": rw},
        {"apiGroups": [""], "resources": ["serviceaccounts"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": [""], "resources": ["pods/log"], "verbs": ["get"]},
        {"apiGroups": [""], "resources": ["pods/exec"], "verbs": ["get", "create"]},
        {"apiGroups": ["apps"], "resources": ["deployments"], "verbs": rw},
        {"apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"], "verbs": rw},
        {"apiGroups": ["gateway.networking.k8s.io"], "resources": ["gatewayclasses", "gateways", "httproutes", "tcproutes", "udproutes", "grpcroutes", "tlsroutes", "referencegrants", "backendtlspolicies", "listenersets"], "verbs": rw},
        {"apiGroups": ["gateway.networking.k8s.io"], "resources": STATUS_RESOURCES, "verbs": ["get", "update", "patch"]},
        {"apiGroups": ["apiextensions.k8s.io"], "resources": ["customresourcedefinitions"], "verbs": ["get", "list", "watch"]},
    ])
    binding = obj("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", name,
                  roleRef={"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": name},
                  subjects=[{"kind": "ServiceAccount", "name": "runner", "namespace": RUN_NAMESPACE}])
    pod = obj("v1", "Pod", "runner", spec={
        "serviceAccountName": "runner", "restartPolicy": "Never", "terminationGracePeriodSeconds": 5,
        "securityContext": {"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000, "runAsNonRoot": True},
        "containers": [{"name": "runner", "image": image, "imagePullPolicy": "IfNotPresent",
                        "command": ["/bin/sh", "-c", "sleep 604800"],
                        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                            "capabilities": {"drop": ["ALL"]}},
                        "resources": {"requests": {"cpu": "500m", "memory": "512Mi"},
                                      "limits": {"cpu": "2", "memory": "2Gi"}},
                        "volumeMounts": [{"name": "results", "mountPath": "/results"},
                                         {"name": "tmp", "mountPath": "/tmp"}]}],
        "volumes": [{"name": "results", "emptyDir": {}}, {"name": "tmp", "emptyDir": {}}],
    })
    pod["metadata"]["namespace"] = RUN_NAMESPACE
    return [ns, sa, role, binding, pod]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="explicit kubectl context")
    parser.add_argument("--gateway-class", required=True)
    parser.add_argument("--gateway-service", required=True, help="namespace/name of the published LoadBalancer Service")
    parser.add_argument("--tests", default="", help="comma-separated exact upstream ShortNames; omit for the full HTTP/TCP/UDP campaign")
    parser.add_argument("--runner-image", required=True, help="image tag to build, or an existing digest with --skip-build")
    parser.add_argument("--skip-build", action="store_true", help="use an image built from tests/conformance/Dockerfile")
    parser.add_argument("--kind-name", help="load the built image into this Kind cluster instead of pushing it")
    parser.add_argument("--output", required=True, type=Path, help="new directory for immutable run artifacts")
    parser.add_argument("--controller-revision", required=True, help="Git SHA of the checkout used to build the deployed controller")
    parser.add_argument("--pr-head-revision", default="", help="PR head SHA for traceability; does not replace the built checkout SHA")
    parser.add_argument("--implementation-version", default="",
                        help="semver of the release under test, which the deployed controller image must carry "
                             "as its tag, reported as the implementation version; "
                             "defaults to the controller revision and the observed Sōzu image")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]*/[a-z0-9][a-z0-9.-]*", args.gateway_service):
        parser.error("--gateway-service must be namespace/name")
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", args.controller_revision):
        parser.error("--controller-revision must be the full Git SHA of the built checkout")
    if args.pr_head_revision and not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", args.pr_head_revision):
        parser.error("--pr-head-revision must be a full Git SHA")
    if args.implementation_version and not SEMVER.fullmatch(args.implementation_version):
        parser.error("--implementation-version must be a semantic version such as v0.6.0")
    args.output.mkdir(parents=True, exist_ok=False)
    run_id = uuid.uuid4().hex
    kube = ["kubectl", "--context", args.context]
    metadata = {"started_at": now(), "run_id": run_id, "upstream_revision": UPSTREAM,
                "suite_version": SUITE_VERSION, "context": args.context, "gateway_class": args.gateway_class,
                "gateway_service": args.gateway_service, "controller_revision": args.controller_revision,
                "pr_head_revision": args.pr_head_revision or None,
                "report_scope": "focused" if args.tests else "full", "report_file": report_name(args.tests),
                "runner_image": args.runner_image, "tests": args.tests, "qps": 100, "burst": 200,
                "timeout_overrides": TIMEOUT_OVERRIDES,
                "profiles": PROFILES.split(","), "extended_features": EXTENDED, "exit_code": 2}
    created = []
    code = 2
    process = None
    def save():
        (args.output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    def get(*parts):
        return json.loads(command(kube + list(parts) + ["-o", "json"]))
    def raw_delete(obj):
        kind = obj["kind"]
        name = obj["metadata"]["name"]
        uid = obj["metadata"]["uid"]
        if kind == "Namespace":
            path = "/api/v1/namespaces/" + name
        else:
            resource = {"ClusterRole": "clusterroles", "ClusterRoleBinding": "clusterrolebindings"}[kind]
            path = "/apis/rbac.authorization.k8s.io/v1/" + resource + "/" + name
        body = json.dumps({"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": uid}})
        command(kube + ["delete", "--raw", path, "-f", "-"], input=body)
    def check_fixture_classes():
        existing = fixture_gateway_classes(get("get", "gatewayclasses")["items"])
        if existing:
            raise RuntimeError("suite cleanup deletes its GatewayClass fixture; refusing existing GatewayClasses: "
                               + ", ".join(obj["metadata"]["name"] for obj in existing))
    save()
    try:
        existing = get("get", "namespaces")["items"]
        conflicts = fixture_namespaces(existing) + [n["metadata"]["name"] for n in existing
                                                    if n["metadata"]["name"] == RUN_NAMESPACE]
        if conflicts:
            raise RuntimeError("suite cleanup deletes whole namespaces; refusing existing namespaces: " + ", ".join(conflicts))
        check_fixture_classes()
        metadata["gateway_class_status"] = get("get", "gatewayclass", args.gateway_class).get("status", {})
        ns, name = args.gateway_service.split("/")
        svc = get("get", "service", name, "-n", ns)
        addresses = [p.get("ip") or p.get("hostname") for p in svc.get("status", {}).get("loadBalancer", {}).get("ingress", [])]
        if not addresses or any(not a for a in addresses):
            raise RuntimeError("the publish Service has no actual LoadBalancer addresses")
        if not any(p["port"] == 80 and p.get("protocol", "TCP") == "TCP" for p in svc["spec"]["ports"]):
            raise RuntimeError("the publish Service must expose the standard HTTP port 80")
        metadata["published_service_addresses"] = addresses
        metadata["service_ports"] = svc["spec"]["ports"]
        metadata["kubernetes"] = json.loads(command(kube + ["version", "-o", "json"]))
        metadata["repository_revision"] = command(["git", "-C", str(ROOT), "rev-parse", "HEAD"]).strip()
        selector = ",".join(f"{k}={v}" for k, v in sorted(svc["spec"].get("selector", {}).items()))
        if not selector:
            raise RuntimeError("the publish Service must have a Pod selector to identify the Sōzu image")
        pods = get("get", "pods", "-n", ns, "-l", selector)["items"]
        metadata.update(implementation_identity(args.controller_revision, pods, args.implementation_version))
        if not args.skip_build:
            subprocess.run(["docker", "build", "--tag", args.runner_image, str(ROOT / "tests/conformance")], check=True)
            if args.kind_name:
                subprocess.run(["kind", "load", "docker-image", "--name", args.kind_name, args.runner_image], check=True)
            else:
                subprocess.run(["docker", "push", args.runner_image], check=True)
        manifest = resources(run_id, args.runner_image)
        (args.output / "runner-resources.json").write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": manifest}, indent=2) + "\n")
        for resource in manifest:
            result = json.loads(command(kube + ["create", "-f", "-", "-o", "json"], input=json.dumps(resource)))
            if resource["kind"] in {"Namespace", "ClusterRole", "ClusterRoleBinding"}:
                created.append(result)
        command(kube + ["wait", "-n", RUN_NAMESPACE, "--for=condition=Ready", "pod/runner", "--timeout=300s"])
        pod = get("get", "pod", "runner", "-n", RUN_NAMESPACE)
        metadata["runner_image_id"] = pod["status"]["containerStatuses"][0]["imageID"]
        remote = kube + ["exec", "-n", RUN_NAMESPACE, "runner", "--"]
        catalog = json.loads(command(remote + ["/usr/local/bin/gateway-api.test", "--catalog"]))
        if catalog["revision"] != UPSTREAM:
            raise RuntimeError("runner catalog does not match the pinned upstream revision")
        unguarded = unguarded_fixtures(catalog)
        if unguarded:
            raise RuntimeError("the pinned suite deletes cluster-scoped fixtures this script does not guard: "
                               + ", ".join(unguarded))
        drift = profile_drift(catalog)
        if drift:
            raise RuntimeError("the pinned suite's profiles no longer match this script: " + "; ".join(drift))
        names = requested_names(args.tests, catalog)
        # Image builds can take minutes. Recheck after acquiring the runner
        # namespace, immediately before the suite can create/delete fixtures.
        conflicts = fixture_namespaces(get("get", "namespaces")["items"])
        if conflicts:
            raise RuntimeError("fixture namespaces appeared before execution: " + ", ".join(conflicts))
        check_fixture_classes()
        expected = expected_names(names, catalog)
        metadata["selected_tests"] = sorted(expected)
        (args.output / "catalog.json").write_text(json.dumps(catalog, indent=2) + "\n")
        invocation = remote + ["/usr/local/bin/gateway-api.test", "-test.v", "-test.run=^TestGatewayConformance$",
            "-test.timeout=150m", "--gateway-class=" + args.gateway_class,
            "--conformance-profiles=" + PROFILES, "--supported-features=" + ",".join(EXTENDED),
            "--disable-parallel-tests=true", "--cleanup-base-resources=true", "--cleanup-test-resources=true",
            "--timeout-config-overrides=" + TIMEOUT_OVERRIDES,
            "--namespace-annotations=" + OWNER + "=" + run_id, "--selected-tests=" + args.tests,
            "--probe-addresses=" + ",".join(addresses), "--organization=clevercloud", "--project=sozu-gateway",
            "--url=https://github.com/CleverCloud/sozu-gateway", "--contact=https://github.com/CleverCloud/sozu-gateway/issues",
            "--version=" + metadata["implementation_version"], "--report-output=/results/report.yaml"]
        metadata["command"] = invocation
        save()
        with (args.output / "suite.log").open("w") as log:
            process = subprocess.Popen(invocation, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            for line in process.stdout:
                log.write(line)
                log.flush()
                if line.strip().startswith(("=== RUN", "--- PASS", "--- FAIL", "--- SKIP", "PASS", "FAIL", "panic:")):
                    print(line.rstrip(), flush=True)
            code = process.wait()
        metadata["suite_exit_code"] = code
        try:
            report = command(remote + ["cat", "/results/report.yaml"])
            (args.output / metadata["report_file"]).write_text(report)
        except subprocess.CalledProcessError:
            pass
        code, metadata["results"] = check_results(code, (args.output / "suite.log").read_text(), expected,
                                                  (args.output / metadata["report_file"]).exists())
    except (ValueError, RuntimeError, OSError, subprocess.CalledProcessError) as error:
        code = 2
        metadata["error"] = str(error)
        print(str(error), file=sys.stderr)
    except KeyboardInterrupt:
        code = 130
        metadata["error"] = "interrupted"
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        cleanup_errors = []
        # Stop the runner before removing fixture namespaces after an interrupted
        # exec. UID preconditions prevent deleting a replacement resource.
        runner_stopped = True
        for resource in created:
            if resource["kind"] != "Namespace":
                continue
            try:
                raw_delete(resource)
                command(kube + ["wait", "--for=delete", "namespace/" + RUN_NAMESPACE, "--timeout=120s"])
            except subprocess.CalledProcessError as error:
                runner_stopped = False
                cleanup_errors.append(str(error))
        try:
            namespaces = get("get", "namespaces")["items"] if runner_stopped else []
            for namespace in namespaces:
                if owned(namespace, run_id) and namespace["metadata"]["name"].startswith(FIXTURE_NAMESPACE_PREFIXES):
                    raw_delete(namespace)
                    command(kube + ["wait", "--for=delete", "namespace/" + namespace["metadata"]["name"], "--timeout=120s"])
        except subprocess.CalledProcessError as error:
            cleanup_errors.append(str(error))
        if created and runner_stopped:
            try:
                remaining = fixture_gateway_classes(get("get", "gatewayclasses")["items"])
                metadata["retained_fixture_gateway_classes"] = [
                    {"name": obj["metadata"]["name"], "uid": obj["metadata"]["uid"]} for obj in remaining]
                if remaining:
                    cleanup_errors.append("GatewayClass fixtures remain; inspect their recorded UIDs before manual cleanup")
            except subprocess.CalledProcessError as error:
                cleanup_errors.append(str(error))
        for resource in reversed(created):
            if resource["kind"] == "Namespace":
                continue
            try:
                raw_delete(resource)
            except subprocess.CalledProcessError as error:
                cleanup_errors.append(str(error))
        metadata["cleanup_errors"] = cleanup_errors
        if cleanup_errors and code == 0:
            code = 2
        metadata.update(finished_at=now(), exit_code=code)
        (args.output / "exit-code").write_text(str(code) + "\n")
        save()
    return code


if __name__ == "__main__":
    sys.exit(main())
