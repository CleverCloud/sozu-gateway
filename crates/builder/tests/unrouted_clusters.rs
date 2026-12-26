//! A cluster is created as soon as a route resolves its Service, before the
//! route is arbitrated: whatever then loses, is refused or is skipped must
//! leave neither its cluster nor its backends in the IR, and whatever a
//! programmed frontend names must stay.

use std::collections::BTreeSet;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use serde_json::{json, Value};
use sozu_command_lib::proto::command::request::RequestType;

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol, Inputs, Problem,
};
use sozu_gw_ir as ir;

const OLD: &str = "2026-01-01T00:00:00Z";
const NEW: &str = "2026-02-01T00:00:00Z";
const UNAVAILABLE: &str = "sozu-gateway.unavailable";

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

/// `web`, `api` and `side` in `demo` (80 → 8080), one ready pod each, behind
/// a Gateway with an HTTP listener and a TCP one on 5353.
fn world() -> Inputs {
    let names = [
        ("web", "10.244.0.1"),
        ("api", "10.244.0.2"),
        ("side", "10.244.0.3"),
    ];
    let services = names.map(|(name, _)| -> Service {
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo" },
            "spec": { "ports": [{ "name": "main", "port": 80, "targetPort": 8080 }] }
        }))
    });
    let slices = names.map(|(name, ip)| -> EndpointSlice {
        from_json(json!({
            "metadata": { "name": format!("{name}-1"), "namespace": "demo",
                "labels": { "kubernetes.io/service-name": name } },
            "addressType": "IPv4",
            "ports": [{ "name": "main", "port": 8080 }],
            "endpoints": [{ "addresses": [ip], "conditions": { "ready": true } }]
        }))
    });
    Inputs {
        gateway_classes: arcs(vec![from_json(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))]),
        gateways: arcs(vec![from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "protocol": "HTTP", "port": 80 },
                { "name": "tcp", "protocol": "TCP", "port": 5353 }
            ]}
        }))]),
        services: arcs(services.to_vec()),
        endpointslices: arcs(slices.to_vec()),
        ..Default::default()
    }
}

fn config() -> BuildConfig {
    let mut cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..Default::default()
    };
    cfg.exposure.push(ExposedPort {
        name: "tcp".to_string(),
        port: 5353,
        bind: 5353,
        protocol: ExposedProtocol::Tcp,
        transport: Some("TCP".to_string()),
        owner: None,
    });
    cfg
}

/// Ingress `name` sending `paths` of `app.example.com` to a Service each.
fn ingress(name: &str, created: &str, paths: &[(&str, &str)]) -> Ingress {
    let paths: Vec<Value> = paths
        .iter()
        .map(|(path, service)| {
            json!({ "path": path, "pathType": "Prefix",
                "backend": { "service": { "name": service, "port": { "number": 80 } } } })
        })
        .collect();
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{ "host": "app.example.com", "http": { "paths": paths } }]
        }
    }))
}

/// A Gateway API route of any kind on listener `section`; `hostnames` is left
/// out at layer 4.
fn route<T: serde::de::DeserializeOwned>(
    name: &str,
    created: &str,
    section: &str,
    rules: Value,
) -> T {
    let mut spec = json!({
        "parentRefs": [{ "name": "gw", "sectionName": section }],
        "rules": rules
    });
    if section == "http" {
        spec["hostnames"] = json!(["app.example.com"]);
    }
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
        "spec": spec
    }))
}

fn to(service: &str) -> Value {
    json!([{ "name": service, "port": 80 }])
}

/// The IR holds exactly `clusters`, and the backends of the clusters in
/// `served` alone.
fn assert_programmed(out: &BuildOutput, clusters: &[&str], served: &[&str]) {
    let ids: Vec<&str> = out.ir.clusters.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, clusters);
    let backed: BTreeSet<&str> = out
        .ir
        .backends
        .iter()
        .map(|b| b.cluster_id.as_str())
        .collect();
    assert_eq!(backed, served.iter().copied().collect());
}

/// `newer` loses `/` to `older` and keeps `/side`.
fn contested() -> Inputs {
    let mut inputs = world();
    inputs.ingresses = arcs(vec![
        ingress("older", OLD, &[("/", "web")]),
        ingress("newer", NEW, &[("/", "api"), ("/side", "side")]),
    ]);
    inputs
}

#[test]
fn a_route_key_loser_leaves_neither_its_cluster_nor_its_backends() {
    let out = build(&config(), &contested());
    assert_programmed(
        &out,
        &["demo.side.80", "demo.web.80"],
        &["demo.side.80", "demo.web.80"],
    );
    // Its Service is still one a route asks for: what its owner is told about
    // it follows its endpoints.
    assert!(out.referenced_services.contains("demo/api"));
}

#[test]
fn a_loser_s_cluster_stays_while_another_route_is_served_through_it() {
    let mut inputs = contested();
    inputs
        .ingresses
        .push(Arc::new(ingress("third", NEW, &[("/api", "api")])));
    let out = build(&config(), &inputs);
    let all = ["demo.api.80", "demo.side.80", "demo.web.80"];
    assert_programmed(&out, &all, &all);
}

#[test]
fn an_http_route_rule_without_a_programmed_match_leaves_nothing() {
    let mut inputs = world();
    inputs.http_routes = arcs(vec![route(
        "canary",
        OLD,
        "http",
        json!([
            { "matches": [{ "queryParams": [{ "name": "canary", "value": "1" }] }],
              "backendRefs": to("api") },
            { "backendRefs": to("web") }
        ]),
    )]);
    let out = build(&config(), &inputs);
    assert_programmed(&out, &["demo.web.80"], &["demo.web.80"]);
}

#[test]
fn a_redirect_keeps_the_cluster_its_frontend_names() {
    // Sōzu never reaches it, but the frontend carries its id, and a frontend
    // naming an undeclared cluster fails the whole translation. A health
    // check is not left on it: no request goes there.
    let mut inputs = world();
    inputs.http_routes = arcs(vec![route(
        "moved",
        OLD,
        "http",
        json!([{ "backendRefs": [{ "name": "web", "port": 80, "filters": [
            { "type": "RequestRedirect", "requestRedirect": { "hostname": "new.example.com" } }
        ]}]}]),
    )]);
    let mut cfg = config();
    cfg.health_check.enabled = true;
    let out = build(&cfg, &inputs);
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.web.80")
    );
    assert_programmed(&out, &["demo.web.80"], &["demo.web.80"]);
    assert!(out.ir.clusters[0].health_check.is_none());
    sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("translates");
}

#[test]
fn a_refused_grpc_route_leaves_neither_its_clusters_nor_the_unavailable_one() {
    // The rule without a servable backend is answered `UNAVAILABLE`, but a
    // header match on a method alone cannot be programmed: the route is
    // refused whole, its valid rule included.
    let missing_with = |matches: Value| {
        let mut inputs = world();
        inputs.grpc_routes = arcs(vec![route(
            "echo",
            OLD,
            "http",
            json!([
                { "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                  "backendRefs": to("api") },
                { "matches": matches, "backendRefs": to("missing") }
            ]),
        )]);
        build(&config(), &inputs)
    };
    let out = missing_with(json!([{ "method": { "method": "Say" },
        "headers": [{ "name": "version", "value": "two" }] }]));
    assert!(!out.routes[0].parents[0].accepted);
    assert!(out.ir.frontends.is_empty());
    assert_programmed(&out, &[], &[]);

    // Programmed, the same rule keeps the cluster without backends that
    // answers for it.
    let out = missing_with(json!([{ "method": { "service": "pkg.Other", "method": "Say" } }]));
    assert_programmed(
        &out,
        &["demo.api.80.h2c", UNAVAILABLE],
        &["demo.api.80.h2c"],
    );
}

#[test]
fn a_skipped_grpc_match_leaves_its_cluster_out() {
    // A method alone below a service alone, to another backend: Sōzu would
    // not keep that order, so the lower match is skipped.
    let mut inputs = world();
    inputs.grpc_routes = arcs(vec![route(
        "echo",
        OLD,
        "http",
        json!([
            { "matches": [{ "method": { "service": "pkg.Echo" } }], "backendRefs": to("web") },
            { "matches": [{ "method": { "method": "Say" } }], "backendRefs": to("api") }
        ]),
    )]);
    let out = build(&config(), &inputs);
    assert!(out.routes[0].parents[0]
        .problems
        .iter()
        .any(|p| matches!(p, Problem::GrpcMatchUnordered { .. })));
    assert_programmed(&out, &["demo.web.80.h2c"], &["demo.web.80.h2c"]);
}

#[test]
fn a_layer_4_route_that_loses_its_socket_leaves_nothing() {
    let mut inputs = world();
    let split = json!([{ "backendRefs": [
        { "name": "web", "port": 80, "weight": 1 },
        { "name": "side", "port": 80, "weight": 1 }
    ]}]);
    inputs.tcp_routes = arcs(vec![
        route("older", OLD, "tcp", split),
        route("newer", NEW, "tcp", json!([{ "backendRefs": to("api") }])),
    ]);
    let out = build(&config(), &inputs);
    // The winner is a weighted rule, served through a cluster of its own.
    assert_programmed(&out, &["tcproute/demo/older"], &["tcproute/demo/older"]);
}

#[test]
fn clusters_already_held_for_unserved_routes_are_only_torn_down() {
    // What the shadow of a controller that still declared them holds: moving
    // to the new IR removes exactly those objects and touches no route.
    let inputs = contested();
    let desired = build(&config(), &inputs).ir;
    let mut held = desired.clone();
    let mut alone = inputs;
    alone.ingresses.remove(0);
    let newer = build(&config(), &alone).ir;
    let of_api = |id: &str| id == "demo.api.80";
    held.clusters
        .extend(newer.clusters.into_iter().filter(|c| of_api(&c.id)));
    held.backends
        .extend(newer.backends.into_iter().filter(|b| of_api(&b.cluster_id)));

    let requests = sozu_gw_translator::reconcile(&held, &desired).expect("translates");
    let kinds: Vec<_> = requests
        .iter()
        .map(|r| match &r.request_type {
            Some(RequestType::RemoveBackend(b)) => ("backend", b.cluster_id.as_str()),
            Some(RequestType::RemoveCluster(id)) => ("cluster", id.as_str()),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        kinds,
        [("backend", "demo.api.80"), ("cluster", "demo.api.80")]
    );
}
