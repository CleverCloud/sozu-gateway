//! GRPCRoute → IR: the same listeners, frontends and arbitration as an
//! HTTPRoute, a method match compiled to a path rule, and HTTP/2 to the
//! backend.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::ByteString;
use serde_json::json;

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, DroppedRule, Inputs, Problem, RouteKind, RouteParentResult,
    RouteResult, MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME,
};
use sozu_gw_gateway_api::{
    BackendTlsPolicy, Gateway, GatewayClass, GrpcRoute, HttpRoute, ReferenceGrant,
};
use sozu_gw_ir as ir;

const CERT_A: &str = include_str!("fixtures/cert_a.pem");
const KEY_A: &str = include_str!("fixtures/key_a.pem");

fn from_json<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

/// A Service with one port 8080 → 3000, `appProtocol` as given.
fn service(namespace: &str, name: &str, app_protocol: Option<&str>) -> Service {
    let mut port = json!({ "name": "grpc", "port": 8080, "targetPort": 3000 });
    if let Some(app_protocol) = app_protocol {
        port["appProtocol"] = json!(app_protocol);
    }
    from_json(json!({
        "metadata": { "name": name, "namespace": namespace, "uid": format!("uid-{name}") },
        "spec": { "ports": [port] }
    }))
}

fn slice(namespace: &str, service: &str, ip: &str) -> EndpointSlice {
    from_json(json!({
        "metadata": { "name": format!("{service}-1"), "namespace": namespace,
            "labels": { "kubernetes.io/service-name": service } },
        "addressType": "IPv4",
        "ports": [{ "name": "grpc", "port": 3000 }],
        "endpoints": [{ "addresses": [ip], "conditions": { "ready": true } }]
    }))
}

fn tls_secret() -> Secret {
    let mut data = BTreeMap::new();
    data.insert(
        "tls.crt".to_string(),
        ByteString(CERT_A.as_bytes().to_vec()),
    );
    data.insert("tls.key".to_string(), ByteString(KEY_A.as_bytes().to_vec()));
    Secret {
        metadata: ObjectMeta {
            name: Some("app-tls".to_string()),
            namespace: Some("demo".to_string()),
            ..Default::default()
        },
        data: Some(data),
        type_: Some("kubernetes.io/tls".to_string()),
        ..Default::default()
    }
}

fn gateway_class() -> GatewayClass {
    from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }))
}

/// `gw` with an HTTP listener `http` (80) and an HTTPS one `https` (443,
/// `app.example.com`, terminating with `app-tls`).
fn gateway() -> Gateway {
    from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 },
            { "name": "https", "protocol": "HTTPS", "port": 443, "hostname": "app.example.com",
              "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
        ]}
    }))
}

/// A GRPCRoute `name` on `gw` (`section` when given) for `app.example.com`.
fn grpc_route(name: &str, section: Option<&str>, rules: serde_json::Value) -> GrpcRoute {
    let mut parent = json!({ "name": "gw" });
    if let Some(section) = section {
        parent["sectionName"] = json!(section);
    }
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo",
            "uid": format!("uid-{name}"),
            "creationTimestamp": "2026-01-01T00:00:00Z" },
        "spec": {
            "parentRefs": [parent],
            "hostnames": ["app.example.com"],
            "rules": rules
        }
    }))
}

/// One rule to `service:8080` matching `pkg.Echo/Say`.
fn echo_rule(service: &str) -> serde_json::Value {
    json!([{
        "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
        "backendRefs": [{ "name": service, "port": 8080 }]
    }])
}

fn inputs(routes: Vec<GrpcRoute>) -> Inputs {
    Inputs {
        gateway_classes: arcs(vec![gateway_class()]),
        gateways: arcs(vec![gateway()]),
        grpc_routes: arcs(routes),
        services: arcs(vec![
            service("demo", "grpc", Some("kubernetes.io/h2c")),
            service("demo", "api", None),
            service("demo", "secure", Some("kubernetes.io/wss")),
        ]),
        endpointslices: arcs(vec![
            slice("demo", "grpc", "10.0.0.1"),
            slice("demo", "api", "10.0.0.2"),
            slice("demo", "secure", "10.0.0.3"),
        ]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    }
}

fn h2c() -> BuildConfig {
    BuildConfig {
        h2c_prior_knowledge: true,
        ..Default::default()
    }
}

fn route<'a>(out: &'a BuildOutput, kind: RouteKind, name: &str) -> &'a RouteResult {
    out.routes
        .iter()
        .find(|r| r.kind == kind && r.name == name)
        .unwrap_or_else(|| panic!("a {} {name}", kind.as_str()))
}

fn listener<'a>(out: &'a BuildOutput, name: &str) -> &'a sozu_gw_builder::ListenerStatus {
    out.gateways[0]
        .listeners
        .iter()
        .find(|l| l.name == name)
        .expect("a listener")
}

/// An HTTPRoute `name` on `gw` (`section` when given) routing every request
/// to `api:8080`, for `hostnames` (none when `None`).
fn http_route(
    name: &str,
    created: &str,
    section: Option<&str>,
    hostnames: Option<&[&str]>,
) -> HttpRoute {
    let mut parent = json!({ "name": "gw" });
    if let Some(section) = section {
        parent["sectionName"] = json!(section);
    }
    let mut spec = json!({
        "parentRefs": [parent],
        "rules": [{ "backendRefs": [{ "name": "api", "port": 8080 }] }]
    });
    if let Some(hostnames) = hostnames {
        spec["hostnames"] = json!(hostnames);
    }
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
        "spec": spec
    }))
}

/// [`grpc_route`], created at `created`, for `hostnames` (none when `None`).
fn grpc_route_at(
    name: &str,
    created: &str,
    section: Option<&str>,
    hostnames: Option<&[&str]>,
    rules: serde_json::Value,
) -> GrpcRoute {
    let mut route = grpc_route(name, section, rules);
    route.metadata.creation_timestamp = Some(from_json(json!(created)));
    route.spec.hostnames = hostnames.map(|h| h.iter().map(|h| h.to_string()).collect());
    route
}

/// Pods that are terminating but still serve are used when no pod is ready,
/// by an HTTPRoute through the port's cluster and by a GRPCRoute through its
/// own HTTP/2 one alike.
#[test]
fn http_and_grpc_routes_keep_the_last_draining_pods() {
    let mut inputs = inputs(vec![grpc_route("calls", Some("https"), echo_rule("api"))]);
    inputs.http_routes = arcs(vec![http_route(
        "web",
        "2026-01-01T00:00:00Z",
        Some("http"),
        None,
    )]);
    inputs.endpointslices = arcs(vec![from_json(json!({
        "metadata": { "name": "api-1", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "api" } },
        "addressType": "IPv4",
        "ports": [{ "name": "grpc", "port": 3000 }],
        "endpoints": [{ "addresses": ["10.0.0.2"],
            "conditions": { "ready": false, "serving": true, "terminating": true } }]
    }))]);
    let out = build(&BuildConfig::default(), &inputs);

    let backends: BTreeMap<&str, String> = out
        .ir
        .backends
        .iter()
        .map(|b| (b.cluster_id.as_str(), b.address.to_string()))
        .collect();
    assert_eq!(
        backends,
        BTreeMap::from([
            ("demo.api.8080", "10.0.0.2:3000".to_string()),
            ("demo.api.8080.h2c", "10.0.0.2:3000".to_string()),
        ])
    );
    for (kind, name) in [
        (RouteKind::HttpRoute, "web"),
        (RouteKind::GrpcRoute, "calls"),
    ] {
        assert_eq!(route(&out, kind, name).parents[0].problems, []);
    }
}

const UNAVAILABLE: &str = "sozu-gateway.unavailable";

#[test]
fn grpc_route_maps_to_ir() {
    let echo = grpc_route(
        "echo",
        None,
        json!([
            {
                "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                "filters": [{ "type": "RequestHeaderModifier",
                    "requestHeaderModifier": { "set": [{ "name": "X-Tenant", "value": "a" }] } }],
                "backendRefs": [{ "name": "grpc", "port": 8080 }]
            },
            {
                "matches": [{
                    "method": { "service": "pkg.Other" },
                    "headers": [{ "name": "version", "value": "two" }]
                }],
                "backendRefs": [{ "name": "api", "port": 8080 }]
            }
        ]),
    );
    let out = build(&h2c(), &inputs(vec![echo]));

    let result = route(&out, RouteKind::GrpcRoute, "echo");
    assert_eq!(result.uid.as_deref(), Some("uid-echo"));
    assert_eq!(result.parents.len(), 1);
    let parent = &result.parents[0];
    assert!(parent.accepted, "{parent:?}");
    assert!(parent.resolved_refs, "{parent:?}");
    assert!(parent.problems.is_empty(), "{:?}", parent.problems);
    for name in ["http", "https"] {
        let l = listener(&out, name);
        assert_eq!(l.supported_kinds, ["HTTPRoute", "GRPCRoute"], "{name}");
        assert_eq!(l.attached_routes, 1, "{name}");
    }
    // A port declaring h2c keeps its own cluster, HTTP/2 on; one that does
    // not gets a second cluster that only GRPCRoutes reach.
    assert!(out
        .ir
        .clusters
        .iter()
        .any(|c| c.id == "demo.grpc.8080" && c.http2));
    assert!(out
        .ir
        .clusters
        .iter()
        .any(|c| c.id == "demo.api.8080.h2c" && c.http2));
    assert!(!out.ir.clusters.iter().any(|c| c.id == "demo.api.8080"));
    // Two rules on two listeners (HTTP, and HTTPS for its one hostname).
    assert_eq!(out.ir.frontends.len(), 4);
    assert!(out.ir.frontends.iter().all(|f| f.path_only));
    insta::assert_json_snapshot!(out.ir);
}

#[test]
fn an_http_listener_admits_grpc_routes_only_with_cleartext_http2() {
    let echo = grpc_route("echo", Some("http"), echo_rule("grpc"));

    let off = build(&BuildConfig::default(), &inputs(vec![echo.clone()]));
    assert_eq!(listener(&off, "http").supported_kinds, ["HTTPRoute"]);
    assert_eq!(
        listener(&off, "https").supported_kinds,
        ["HTTPRoute", "GRPCRoute"],
        "TLS clients negotiate HTTP/2 with ALPN"
    );
    assert!(
        off.gateways[0].problems.is_empty(),
        "a listener left to its defaults says nothing: {:?}",
        off.gateways[0].problems
    );
    let parent = &route(&off, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "NotAllowedByListeners");
    assert_eq!(
        parent.problems,
        [Problem::GrpcNeedsCleartextHttp2 {
            listener: "http".into()
        }]
    );
    assert!(off.ir.frontends.is_empty());
    assert_eq!(listener(&off, "http").attached_routes, 0);

    let on = build(&h2c(), &inputs(vec![echo]));
    let parent = &route(&on, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted && parent.problems.is_empty(), "{parent:?}");
    assert_eq!(on.ir.frontends.len(), 1);
    assert!(!on.ir.frontends[0].tls);
    assert_eq!(listener(&on, "http").attached_routes, 1);
}

#[test]
fn a_grpc_route_on_the_whole_gateway_is_served_over_tls_without_a_warning() {
    let echo = grpc_route("echo", None, echo_rule("grpc"));
    let out = build(&BuildConfig::default(), &inputs(vec![echo]));
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted, "the HTTPS listener carries it");
    assert!(
        parent.problems.is_empty(),
        "served, so nothing to fix: {:?}",
        parent.problems
    );
    assert_eq!(out.ir.frontends.len(), 1);
    assert!(out.ir.frontends[0].tls);
    assert_eq!(listener(&out, "http").attached_routes, 0);
    assert_eq!(listener(&out, "https").attached_routes, 1);
}

#[test]
fn a_grpc_route_carried_nowhere_is_told_about_the_http_listener_it_shares_a_hostname_with() {
    // The HTTPS listener is for app.example.com only: a route for another
    // hostname would be carried by the HTTP listener alone, but for
    // cleartext HTTP/2.
    let mut other = grpc_route("other", None, echo_rule("grpc"));
    other.spec.hostnames = Some(vec!["other.example.com".into()]);
    let out = build(&BuildConfig::default(), &inputs(vec![other.clone()]));
    let parent = &route(&out, RouteKind::GrpcRoute, "other").parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "NoMatchingListenerHostname");
    assert_eq!(
        parent.problems,
        [Problem::GrpcNeedsCleartextHttp2 {
            listener: "http".into()
        }]
    );

    // An HTTP listener for yet another hostname would not carry it either:
    // nothing to say about cleartext HTTP/2.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80, "hostname": "third.example.com" },
            { "name": "https", "protocol": "HTTPS", "port": 443, "hostname": "app.example.com",
              "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
        ]}
    }));
    let mut inputs = inputs(vec![other]);
    inputs.gateways = arcs(vec![gw]);
    let out = build(&BuildConfig::default(), &inputs);
    let parent = &route(&out, RouteKind::GrpcRoute, "other").parents[0];
    assert_eq!(parent.accepted_reason, "NoMatchingListenerHostname");
    assert!(parent.problems.is_empty(), "{:?}", parent.problems);
}

#[test]
fn an_empty_grpc_hostname_list_attaches_like_an_absent_one() {
    // The apiserver keeps an explicit `hostnames: []`, and the Gateway API
    // reads it as a route that specifies no hostname: it inherits the
    // listener's, or is the catch-all without one. It used to read
    // `NoMatchingListenerHostname` with nothing programmed.
    for (section, served) in [
        (Some("http"), &["*"][..]),
        (Some("https"), &["app.example.com"][..]),
        (None, &["*", "app.example.com"][..]),
    ] {
        let mut omitted = grpc_route("echo", section, echo_rule("grpc"));
        omitted.spec.hostnames = None;
        let mut empty = omitted.clone();
        empty.spec.hostnames = Some(vec![]);
        let absent = build(&h2c(), &inputs(vec![omitted]));
        let explicit = build(&h2c(), &inputs(vec![empty]));

        assert_eq!(explicit, absent, "section {section:?}");
        let parent = &route(&explicit, RouteKind::GrpcRoute, "echo").parents[0];
        assert!(parent.accepted, "section {section:?}: {parent:?}");
        assert_eq!(parent.accepted_reason, "Accepted");
        let hostnames: BTreeSet<&str> = explicit
            .ir
            .frontends
            .iter()
            .map(|f| f.hostname.as_str())
            .collect();
        assert_eq!(
            hostnames,
            served.iter().copied().collect(),
            "section {section:?}"
        );
    }

    // An HTTPRoute reads the empty list the same way.
    let http_build = |hostnames: Option<&[&str]>| {
        let mut inputs = inputs(vec![]);
        inputs.http_routes = arcs(vec![http_route(
            "web",
            "2026-01-01T00:00:00Z",
            Some("http"),
            hostnames,
        )]);
        build(&h2c(), &inputs)
    };
    let (absent, explicit) = (http_build(None), http_build(Some(&[])));
    assert_eq!(explicit, absent);
    assert!(route(&explicit, RouteKind::HttpRoute, "web").parents[0].accepted);
    assert_eq!(explicit.ir.frontends.len(), 1);
    assert_eq!(explicit.ir.frontends[0].hostname, "*");
}

#[test]
fn a_listener_asking_for_grpc_routes_without_cleartext_http2() {
    let gateway_with = |kinds: serde_json::Value| -> Gateway {
        from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "protocol": "HTTP", "port": 80,
                  "allowedRoutes": { "kinds": kinds } }
            ]}
        }))
    };
    let build_with = |cfg: &BuildConfig, kinds| {
        let mut inputs = inputs(vec![grpc_route("echo", Some("http"), echo_rule("grpc"))]);
        inputs.gateways = arcs(vec![gateway_with(kinds)]);
        build(cfg, &inputs)
    };
    let refused = Problem::GrpcNeedsCleartextHttp2 {
        listener: "http".into(),
    };

    // Nothing else asked for: the listener cannot carry what it is for.
    let only = build_with(&BuildConfig::default(), json!([{ "kind": "GRPCRoute" }]));
    let l = listener(&only, "http");
    assert!(!l.accepted);
    assert_eq!(l.accepted_reason, "UnsupportedProtocol");
    assert!(!l.programmed);
    assert!(l.supported_kinds.is_empty());
    assert_eq!(l.resolved_refs_reason, "InvalidRouteKinds");
    assert_eq!(only.gateways[0].problems, std::slice::from_ref(&refused));
    assert!(!only.gateways[0].accepted);
    // A GRPCRoute addressing it is told why, as on a listener left to its
    // defaults.
    let parent = &route(&only, RouteKind::GrpcRoute, "echo").parents[0];
    assert_eq!(parent.accepted_reason, "NotAllowedByListeners");
    assert_eq!(parent.problems, std::slice::from_ref(&refused));
    assert!(only.ir.frontends.is_empty());

    // HTTPRoute asked for too: the listener is refused all the same, as the
    // GRPCRoute API asks of an HTTP listener that cannot take HTTP/2 by prior
    // knowledge, and carries neither kind.
    let both = {
        let mut inputs = inputs(vec![grpc_route("echo", Some("http"), echo_rule("grpc"))]);
        inputs.gateways = arcs(vec![gateway_with(
            json!([{ "kind": "HTTPRoute" }, { "kind": "GRPCRoute" }]),
        )]);
        inputs.http_routes = arcs(vec![http_route(
            "web",
            "2025-01-01T00:00:00Z",
            Some("http"),
            Some(&["rest.example.com"]),
        )]);
        build(&BuildConfig::default(), &inputs)
    };
    let l = listener(&both, "http");
    assert!(!l.accepted);
    assert_eq!(l.accepted_reason, "UnsupportedProtocol");
    assert!(!l.programmed);
    assert_eq!(l.supported_kinds, ["HTTPRoute"]);
    assert!(!l.resolved_refs);
    assert_eq!(l.resolved_refs_reason, "InvalidRouteKinds");
    assert_eq!(both.gateways[0].problems, std::slice::from_ref(&refused));
    let web = &route(&both, RouteKind::HttpRoute, "web").parents[0];
    assert_eq!(web.accepted_reason, "NotAllowedByListeners");
    assert!(both.ir.frontends.is_empty());

    // HTTPRoute alone asked for: nothing to refuse.
    let http_only = build_with(&BuildConfig::default(), json!([{ "kind": "HTTPRoute" }]));
    let l = listener(&http_only, "http");
    assert!(l.accepted && l.programmed && l.resolved_refs);
    assert!(http_only.gateways[0].problems.is_empty());

    // With it, the kind is served like any other.
    let on = build_with(&h2c(), json!([{ "kind": "GRPCRoute" }]));
    let l = listener(&on, "http");
    assert!(l.accepted && l.programmed && l.resolved_refs);
    assert_eq!(l.supported_kinds, ["GRPCRoute"]);
    assert!(on.gateways[0].problems.is_empty());
}

#[test]
fn a_listener_kept_to_http_routes_does_not_take_grpc_routes() {
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "https", "protocol": "HTTPS", "port": 443, "hostname": "app.example.com",
              "allowedRoutes": { "kinds": [{ "kind": "HTTPRoute" }] },
              "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
        ]}
    }));
    let mut inputs = inputs(vec![grpc_route("echo", None, echo_rule("grpc"))]);
    inputs.gateways = arcs(vec![gw]);
    let out = build(&h2c(), &inputs);
    assert_eq!(listener(&out, "https").supported_kinds, ["HTTPRoute"]);
    assert!(listener(&out, "https").resolved_refs);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert_eq!(parent.accepted_reason, "NotAllowedByListeners");
    assert!(parent.problems.is_empty(), "not a cleartext matter");
    assert!(out.ir.frontends.is_empty());
}

#[test]
fn http2_to_a_grpc_backend_never_flips_an_http_route_sharing_its_port() {
    // `api` declares no appProtocol: an HTTPRoute reaches it in HTTP/1.1, as
    // it always has, and the GRPCRoute in HTTP/2 over a cluster of its own.
    let http: HttpRoute = from_json(json!({
        "metadata": { "name": "rest", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw", "sectionName": "http" }],
            "hostnames": ["rest.example.com"],
            "rules": [{ "backendRefs": [{ "name": "api", "port": 8080 }] }]
        }
    }));
    let mut inputs = inputs(vec![grpc_route("echo", Some("http"), echo_rule("api"))]);
    inputs.http_routes = arcs(vec![http]);
    let out = build(&h2c(), &inputs);

    let cluster = |id: &str| {
        out.ir
            .clusters
            .iter()
            .find(|c| c.id == id)
            .unwrap_or_else(|| panic!("cluster {id}"))
    };
    assert!(!cluster("demo.api.8080").http2);
    assert!(cluster("demo.api.8080.h2c").http2);
    let backends: Vec<_> = out
        .ir
        .backends
        .iter()
        .map(|b| b.backend_id.as_str())
        .collect();
    assert_eq!(
        backends,
        [
            "demo.api.8080#10.0.0.2:3000",
            "demo.api.8080.h2c#10.0.0.2:3000"
        ]
    );
    let target = |host: &str| {
        out.ir
            .frontends
            .iter()
            .find(|f| f.hostname == host)
            .and_then(|f| f.cluster_id.clone())
    };
    assert_eq!(target("rest.example.com").as_deref(), Some("demo.api.8080"));
    assert_eq!(
        target("app.example.com").as_deref(),
        Some("demo.api.8080.h2c")
    );
    assert!(out.referenced_services.contains("demo/api"));
}

#[test]
fn a_tls_backend_port_is_reported_and_still_served() {
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route("echo", Some("http"), echo_rule("secure"))]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted);
    assert!(!parent.resolved_refs);
    assert_eq!(parent.resolved_refs_reason, "UnsupportedProtocol");
    assert_eq!(
        parent.problems,
        [Problem::UnsupportedGrpcAppProtocol {
            service: "secure".into(),
            port: 8080,
            app_protocol: "kubernetes.io/wss".into(),
        }]
    );
    assert_eq!(parent.problems[0].reason(), "UnsupportedAppProtocol");
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.secure.8080.h2c"),
        "dropping the match would let another rule answer it"
    );
}

/// A rule whose backend cannot be served keeps its match, answered by Sōzu
/// with `503` (`UNAVAILABLE` to a gRPC client), as the GRPCRoute API asks:
/// alone, and beside a catch-all that would otherwise take its calls.
#[test]
fn a_rule_whose_backend_cannot_be_served_is_answered_unavailable() {
    let say = json!([{ "method": { "service": "pkg.Echo", "method": "Say" } }]);
    let cases = [
        (
            "missing",
            json!([{ "name": "nope", "port": 8080 }]),
            Problem::ServiceNotFound {
                service: "nope".into(),
            },
            "BackendNotFound",
        ),
        (
            "kind",
            json!([{ "group": "storage.example.com", "kind": "Bucket", "name": "b" }]),
            Problem::NonServiceBackend,
            "InvalidKind",
        ),
        (
            "foreign",
            json!([{ "name": "grpc", "namespace": "other", "port": 8080 }]),
            Problem::BackendRefNotPermitted {
                reference: "Service other/grpc".into(),
            },
            "RefNotPermitted",
        ),
        (
            "split",
            json!([
                { "name": "grpc", "port": 8080, "weight": 1 },
                { "name": "api", "port": 8080, "weight": 1 }
            ]),
            Problem::WeightedBackendsUnsupported,
            "BackendNotFound",
        ),
        (
            "drained",
            json!([{ "name": "grpc", "port": 8080, "weight": 0 }]),
            Problem::ZeroWeightBackendUnsupported {
                service: "grpc".into(),
            },
            "BackendNotFound",
        ),
        (
            "none",
            json!([]),
            Problem::NoReadyEndpoints {
                service: "<none>".into(),
            },
            "BackendNotFound",
        ),
    ];
    for (name, backend_refs, cause, reason) in cases {
        for with_fallback in [false, true] {
            let mut routes = vec![grpc_route(
                name,
                Some("http"),
                json!([{ "matches": say.clone(), "backendRefs": backend_refs.clone() }]),
            )];
            if with_fallback {
                routes.push(grpc_route_at(
                    "fallback",
                    "2025-01-01T00:00:00Z",
                    Some("http"),
                    Some(&["app.example.com"]),
                    json!([{ "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                ));
            }
            let out = build(&h2c(), &inputs(routes));
            let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
            assert!(parent.accepted, "{name}: {parent:?}");
            assert!(!parent.resolved_refs, "{name}");
            assert_eq!(parent.resolved_refs_reason, reason, "{name}");
            assert_eq!(
                parent.problems,
                [
                    cause.clone(),
                    Problem::AnsweredUnavailable {
                        cause: "none of its backendRefs can be served"
                    }
                ],
                "{name}"
            );
            let unavailable = out
                .ir
                .clusters
                .iter()
                .find(|c| c.id == UNAVAILABLE)
                .expect("the unavailable cluster is declared");
            assert!(!out.ir.backends.iter().any(|b| b.cluster_id == UNAVAILABLE));
            assert!(unavailable.health_check.is_none());
            let call = Call::post("/pkg.Echo/Say");
            assert_eq!(served(&out, &call), only(UNAVAILABLE), "{name}");
            if with_fallback {
                assert_eq!(
                    served(&out, &Call::post("/pkg.Echo/Other")),
                    only("demo.api.8080.h2c"),
                    "{name}"
                );
            }
            assert_translates(&out);
        }
    }
}

/// An `ExtensionRef` filter, on the rule or on its backendRef, is never
/// skipped: the calls it would have processed are answered `UNAVAILABLE`,
/// even beside a catch-all that would otherwise serve them.
#[test]
fn an_extension_ref_is_answered_unavailable_never_skipped() {
    let extension = json!({ "type": "ExtensionRef",
        "extensionRef": { "group": "auth.example.com", "kind": "Policy", "name": "jwt" } });
    let say = json!([{ "method": { "service": "pkg.Echo", "method": "Say" } }]);
    for (name, rule) in [
        (
            "on-rule",
            json!({ "matches": say.clone(), "filters": [extension.clone()],
                    "backendRefs": [{ "name": "grpc", "port": 8080 }] }),
        ),
        (
            "on-backend",
            json!({ "matches": say.clone(),
                    "backendRefs": [{ "name": "grpc", "port": 8080, "filters": [extension.clone()] }] }),
        ),
        (
            "with-a-refused-filter",
            json!({ "matches": say.clone(),
                    "filters": [extension.clone(), { "type": "AFilterFromAFutureRelease" }],
                    "backendRefs": [{ "name": "grpc", "port": 8080 }] }),
        ),
    ] {
        let fallback = grpc_route_at(
            "fallback",
            "2025-01-01T00:00:00Z",
            Some("http"),
            Some(&["app.example.com"]),
            json!([{ "backendRefs": [{ "name": "api", "port": 8080 }] }]),
        );
        let out = build(
            &h2c(),
            &inputs(vec![
                grpc_route(name, Some("http"), json!([rule])),
                fallback,
            ]),
        );
        let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
        assert!(!parent.resolved_refs, "{name}");
        assert_eq!(parent.resolved_refs_reason, "InvalidKind", "{name}");
        assert!(
            parent.problems.contains(&Problem::AnsweredUnavailable {
                cause: "it carries an ExtensionRef filter, which this controller does not \
                        resolve and the Gateway API forbids skipping"
            }),
            "{name}: {:?}",
            parent.problems
        );
        if name == "with-a-refused-filter" {
            assert_eq!(parent.accepted_reason, "UnsupportedValue");
        } else {
            assert!(parent.accepted, "{name}");
        }
        assert_eq!(
            served(&out, &Call::post("/pkg.Echo/Say")),
            only(UNAVAILABLE),
            "{name}"
        );
        assert_eq!(
            served(&out, &Call::post("/pkg.Echo/Other")),
            only("demo.api.8080.h2c"),
            "{name}"
        );
        assert_translates(&out);
    }
}

/// A filter this controller cannot honour takes its rule out, as on an
/// HTTPRoute, and nothing of its backendRefs is declared — unless none of
/// them can be served either: the rule is then answered `UNAVAILABLE`, as it
/// would be without the filter, never left to a broader match. Served means
/// what resolving the backend would give a rule without the filter: a
/// Service port, with or without a ready pod behind it.
#[test]
fn a_refused_filter_beside_a_backend_nothing_can_serve_is_answered_unavailable() {
    let say = json!([{ "method": { "service": "pkg.Echo", "method": "Say" } }]);
    for filter in [
        json!({ "type": "AFilterFromAFutureRelease" }),
        json!({ "type": "RequestHeaderModifier",
                "requestHeaderModifier": { "set": [{ "name": "X-A", "value": "" }] } }),
    ] {
        for (backend_refs, answer) in [
            (json!([{ "name": "nope", "port": 8080 }]), UNAVAILABLE),
            (json!([]), UNAVAILABLE),
            (
                json!([{ "name": "grpc", "port": 8080, "weight": 0 }]),
                UNAVAILABLE,
            ),
            (json!([{ "name": "grpc", "port": 9999 }]), UNAVAILABLE),
            (json!([{ "name": "grpc" }]), UNAVAILABLE),
            (
                json!([{ "name": "grpc", "namespace": "other", "port": 8080 }]),
                UNAVAILABLE,
            ),
            (
                json!([{ "name": "grpc", "port": 8080 }, { "name": "api", "port": 8080 }]),
                UNAVAILABLE,
            ),
            (
                json!([{ "group": "example.com", "kind": "Thing", "name": "grpc" }]),
                UNAVAILABLE,
            ),
            // Servable: the rule is dropped, the fallback serves its calls.
            (
                json!([{ "name": "grpc", "port": 8080 }]),
                "demo.api.8080.h2c",
            ),
            // A Service port no pod is ready behind serves too.
            (
                json!([{ "name": "idle", "port": 8080 }]),
                "demo.api.8080.h2c",
            ),
        ] {
            let case = format!("{filter} {backend_refs}");
            let mut inputs = inputs(vec![
                grpc_route(
                    "filtered",
                    Some("http"),
                    json!([{ "matches": say.clone(), "filters": [filter.clone()],
                                 "backendRefs": backend_refs.clone() }]),
                ),
                grpc_route_at(
                    "fallback",
                    "2025-01-01T00:00:00Z",
                    Some("http"),
                    Some(&["app.example.com"]),
                    json!([{ "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                ),
            ]);
            let mut services = inputs.services.clone();
            services.push(Arc::new(service("demo", "idle", Some("kubernetes.io/h2c"))));
            services.push(Arc::new(service(
                "other",
                "grpc",
                Some("kubernetes.io/h2c"),
            )));
            inputs.services = services;
            let out = build(&h2c(), &inputs);
            let parent = &route(&out, RouteKind::GrpcRoute, "filtered").parents[0];
            assert!(!parent.accepted, "{case}: {parent:?}");
            assert_eq!(parent.accepted_reason, "UnsupportedValue", "{case}");
            // A dropped rule either way, its only one: answered UNAVAILABLE
            // or not, it is not served as asked.
            assert!(
                matches!(parent.dropped_rules.as_slice(),
                    [d] if d.index == 0 && d.matches.is_none()
                        && matches!(d.problems.as_slice(), [Problem::FilterUnsupported { .. }])),
                "{case}: {:?}",
                parent.dropped_rules
            );
            assert_eq!(
                served(&out, &Call::post("/pkg.Echo/Say")),
                only(answer),
                "{case}"
            );
            let answered = parent
                .problems
                .iter()
                .any(|p| matches!(p, Problem::AnsweredUnavailable { .. }));
            if answer == UNAVAILABLE {
                assert!(answered && !parent.resolved_refs, "{case}: {parent:?}");
            } else {
                // Dropped as before: its backend is neither declared nor
                // reported on.
                assert!(!answered && parent.resolved_refs, "{case}: {parent:?}");
                assert_eq!(parent.problems.len(), 1, "{case}: {:?}", parent.problems);
                assert!(
                    out.ir
                        .clusters
                        .iter()
                        .all(|c| c.id != "demo.grpc.8080" && !c.id.starts_with("demo.idle.")),
                    "{case}: {:?}",
                    out.ir.clusters
                );
            }
            assert_translates(&out);
        }
    }
}

/// `f`'s result, and how long it kept this thread on a CPU: the tests the
/// harness runs beside this one inflate the wall clock. As in the
/// bounded-work tests of `header_matches.rs`, from
/// `/proc/thread-self/schedstat`, or the wall clock where Linux does not
/// report it.
fn on_cpu<T>(f: impl FnOnce() -> T) -> (T, std::time::Duration) {
    fn ns() -> Option<u64> {
        std::fs::read_to_string("/proc/thread-self/schedstat")
            .ok()?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    }
    let (before, started) = (ns(), std::time::Instant::now());
    let out = f();
    let spent = match (before, ns()) {
        (Some(before), Some(after)) => std::time::Duration::from_nanos(after - before),
        _ => started.elapsed(),
    };
    (out, spent)
}

/// A rule its filter takes out tells whether its backend could be served
/// from the backendRef and the Service port alone, as resolving it would
/// (a port without a ready pod counts as served), and never resolves the
/// pods behind it: such a rule programs nothing, so it costs no more than
/// its reference, in a build that runs inline in the global reconcile. Many
/// of them to one Service cost the same whether it has one pod or
/// thousands. (A served rule still reads its Service's pods, once per rule,
/// as an HTTPRoute rule does.)
#[test]
fn rules_a_filter_takes_out_never_resolve_the_pods_of_their_backend() {
    const ROUTES: usize = 100;
    // The most rules a GRPCRoute holds.
    const RULES: usize = 16;
    const PODS: usize = 4_000;
    let empty_set = json!([{ "type": "RequestHeaderModifier",
                             "requestHeaderModifier": { "set": [{ "name": "X-A", "value": "" }] } }]);
    let mut routes: Vec<GrpcRoute> = (0..ROUTES)
        .map(|i| {
            let rules: Vec<serde_json::Value> = (0..RULES)
                .map(|j| {
                    json!({ "matches": [{ "method": { "service": format!("pkg.S{i}"),
                                                      "method": format!("M{j}") } }],
                            "filters": empty_set.clone(),
                            "backendRefs": [{ "name": "big", "port": 8080 }] })
                })
                .collect();
            grpc_route(&format!("refused-{i}"), Some("http"), json!(rules))
        })
        .collect();
    routes.push(grpc_route("served", Some("http"), echo_rule("big")));
    let with_pods = |pods: usize| {
        let mut inputs = inputs(routes.clone());
        let mut services = inputs.services.clone();
        services.push(Arc::new(service("demo", "big", Some("kubernetes.io/h2c"))));
        inputs.services = services;
        let endpoints: Vec<serde_json::Value> = (0..pods)
            .map(|i| {
                json!({ "addresses": [format!("10.1.{}.{}", i / 250, i % 250 + 1)],
                        "conditions": { "ready": true } })
            })
            .collect();
        let mut slices = inputs.endpointslices.clone();
        slices.push(Arc::new(from_json(json!({
            "metadata": { "name": "big-1", "namespace": "demo",
                "labels": { "kubernetes.io/service-name": "big" } },
            "addressType": "IPv4",
            "ports": [{ "name": "grpc", "port": 3000 }],
            "endpoints": endpoints
        }))));
        inputs.endpointslices = slices;
        inputs
    };
    let (many, one) = (with_pods(PODS), with_pods(1));
    let (out, with_many) = on_cpu(|| build(&h2c(), &many));
    let (_, with_one) = on_cpu(|| build(&h2c(), &one));
    eprintln!(
        "{} refused rules: {with_many:?} with {PODS} pods, {with_one:?} with one",
        ROUTES * RULES
    );
    // In a debug build, 7 ms against 4 ms. Resolving the pods of every
    // refused rule, as a first version did, took 4.8 s against 7 ms.
    assert!(
        with_many <= with_one * 3 + std::time::Duration::from_millis(500),
        "{with_many:?} with {PODS} pods, {with_one:?} with one"
    );

    // The decision is what resolving the backend gave: servable, so each
    // rule is dropped, never answered UNAVAILABLE, and nothing of its
    // backend is reported, only its filter.
    for i in 0..ROUTES {
        let parent = &route(&out, RouteKind::GrpcRoute, &format!("refused-{i}")).parents[0];
        assert!(!parent.accepted, "{parent:?}");
        assert_eq!(parent.accepted_reason, "UnsupportedValue");
        assert!(parent.resolved_refs, "{parent:?}");
        assert_eq!(parent.problems.len(), RULES, "{:?}", parent.problems);
        assert!(
            parent
                .problems
                .iter()
                .all(|p| matches!(p, Problem::FilterUnsupported { .. })),
            "{:?}",
            parent.problems
        );
    }
    assert!(route(&out, RouteKind::GrpcRoute, "served").parents[0].accepted);
    assert_eq!(
        out.ir
            .backends
            .iter()
            .filter(|b| b.cluster_id == "demo.big.8080")
            .count(),
        PODS
    );
    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
}

#[test]
fn a_cross_namespace_backend_needs_a_grant_naming_grpc_route() {
    let echo = grpc_route(
        "echo",
        Some("http"),
        json!([{ "backendRefs": [{ "name": "grpc", "namespace": "other", "port": 8080 }] }]),
    );
    let grant = |from_kind: &str| -> ReferenceGrant {
        from_json(json!({
            "metadata": { "name": "g", "namespace": "other" },
            "spec": {
                "from": [{ "group": "gateway.networking.k8s.io", "kind": from_kind,
                           "namespace": "demo" }],
                "to": [{ "group": "", "kind": "Service" }]
            }
        }))
    };
    let mut base = inputs(vec![echo]);
    base.services = arcs(vec![service("other", "grpc", Some("kubernetes.io/h2c"))]);
    base.endpointslices = arcs(vec![slice("other", "grpc", "10.0.1.1")]);

    base.reference_grants = arcs(vec![grant("HTTPRoute")]);
    let out = build(&h2c(), &base);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert_eq!(parent.resolved_refs_reason, "RefNotPermitted");
    assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some(UNAVAILABLE));

    base.reference_grants = arcs(vec![grant("GRPCRoute")]);
    let out = build(&h2c(), &base);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.resolved_refs, "{parent:?}");
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("other.grpc.8080")
    );
}

/// An HTTPRoute and a GRPCRoute are never merged on one Gateway listener:
/// when their hostnames intersect there, the older route is attached and the
/// newer one is not, whatever their kinds or names.
#[test]
fn an_http_route_and_a_grpc_route_sharing_a_listener_and_a_hostname_are_never_merged() {
    let grpc = |created: &str, section: Option<&str>, hostnames: Option<&[&str]>| {
        grpc_route_at("web", created, section, hostnames, echo_rule("grpc"))
    };
    let app: Option<&[&str]> = Some(&["app.example.com"]);
    for (http_created, grpc_created, winner) in [
        (
            "2025-01-01T00:00:00Z",
            "2026-01-01T00:00:00Z",
            RouteKind::HttpRoute,
        ),
        (
            "2026-01-01T00:00:00Z",
            "2025-01-01T00:00:00Z",
            RouteKind::GrpcRoute,
        ),
    ] {
        let mut inputs = inputs(vec![grpc(grpc_created, Some("http"), app)]);
        inputs.http_routes = arcs(vec![http_route("web", http_created, Some("http"), app)]);
        let out = build(&h2c(), &inputs);
        let loser = match winner {
            RouteKind::HttpRoute => RouteKind::GrpcRoute,
            _ => RouteKind::HttpRoute,
        };
        let won = &route(&out, winner, "web").parents[0];
        assert!(won.accepted && won.problems.is_empty(), "{won:?}");
        let lost = &route(&out, loser, "web").parents[0];
        assert!(!lost.accepted);
        assert_eq!(lost.accepted_reason, "RouteKindConflict");
        assert_eq!(
            lost.problems,
            [Problem::RouteKindConflict {
                listener: "http".into(),
                hostname: "app.example.com".into(),
                winner: format!("{} demo/web", winner.as_str()),
            }]
        );
        assert_eq!(lost.problems[0].reason(), "RouteKindConflict");
        assert_eq!(listener(&out, "http").attached_routes, 1);
        // Only the winner's rules are programmed.
        let cluster = match winner {
            RouteKind::HttpRoute => "demo.api.8080",
            _ => "demo.grpc.8080",
        };
        assert!(out
            .ir
            .frontends
            .iter()
            .all(|f| f.cluster_id.as_deref() == Some(cluster)));
    }

    // Intersections: a wildcard and a name under it, a route without
    // hostnames (or with `hostnames: []`) on a listener without one; never
    // two other names, nor two listeners.
    let wildcard: Option<&[&str]> = Some(&["*.example.com"]);
    let other: Option<&[&str]> = Some(&["other.example.com"]);
    let empty: Option<&[&str]> = Some(&[]);
    for (http_hosts, http_section, grpc_hosts, grpc_section, conflict) in [
        (
            wildcard,
            Some("http"),
            app,
            Some("http"),
            Some("app.example.com"),
        ),
        (
            app,
            Some("http"),
            wildcard,
            Some("http"),
            Some("app.example.com"),
        ),
        (None, Some("http"), None, Some("http"), Some("*")),
        (
            None,
            Some("http"),
            app,
            Some("http"),
            Some("app.example.com"),
        ),
        (
            empty,
            Some("http"),
            app,
            Some("http"),
            Some("app.example.com"),
        ),
        (other, Some("http"), app, Some("http"), None),
        (app, Some("http"), app, Some("https"), None),
    ] {
        let mut inputs = inputs(vec![grpc("2026-01-01T00:00:00Z", grpc_section, grpc_hosts)]);
        inputs.http_routes = arcs(vec![http_route(
            "web",
            "2025-01-01T00:00:00Z",
            http_section,
            http_hosts,
        )]);
        let out = build(&h2c(), &inputs);
        let case = format!("{http_hosts:?} {grpc_hosts:?} {grpc_section:?}");
        assert!(
            route(&out, RouteKind::HttpRoute, "web").parents[0].accepted,
            "{case}"
        );
        let grpc = &route(&out, RouteKind::GrpcRoute, "web").parents[0];
        match conflict {
            Some(hostname) => {
                assert_eq!(grpc.accepted_reason, "RouteKindConflict", "{case}");
                assert!(
                    matches!(&grpc.problems[..],
                        [Problem::RouteKindConflict { hostname: h, .. }] if h == hostname),
                    "{case}: {:?}",
                    grpc.problems
                );
            }
            None => assert!(
                grpc.accepted && grpc.problems.is_empty(),
                "{case}: {grpc:?}"
            ),
        }
    }

    // Exactly one of each pair is accepted: an HTTPRoute, a newer GRPCRoute,
    // and a newer HTTPRoute again. The GRPCRoute loses to the first; the
    // second meets no attached GRPCRoute.
    let mut inputs = inputs(vec![grpc("2025-06-01T00:00:00Z", Some("http"), app)]);
    inputs.http_routes = arcs(vec![
        http_route("old", "2025-01-01T00:00:00Z", Some("http"), app),
        http_route("new", "2026-01-01T00:00:00Z", Some("http"), app),
    ]);
    let out = build(&h2c(), &inputs);
    assert!(route(&out, RouteKind::HttpRoute, "old").parents[0].accepted);
    assert_eq!(
        route(&out, RouteKind::GrpcRoute, "web").parents[0].accepted_reason,
        "RouteKindConflict"
    );
    let new = &route(&out, RouteKind::HttpRoute, "new").parents[0];
    assert!(new.accepted && new.problems.is_empty(), "{new:?}");
}

/// A kind conflict is a listener's: a route without a `sectionName` loses the
/// listeners an older route of the other kind holds its hostname on, and
/// those only. It is served, counted and holds its hostnames on the others,
/// and still tells which listener it lost.
#[test]
fn a_kind_conflict_on_one_listener_leaves_the_route_on_the_others() {
    let app: Option<&[&str]> = Some(&["app.example.com"]);
    let older = "2025-01-01T00:00:00Z";
    let newer = "2026-01-01T00:00:00Z";
    let clusters_on = |out: &BuildOutput, https: bool| -> BTreeSet<String> {
        out.ir
            .frontends
            .iter()
            .filter(|f| f.tls == https)
            .filter_map(|f| f.cluster_id.clone())
            .collect()
    };
    let only = |cluster: &str| BTreeSet::from([cluster.to_string()]);
    let conflict = |listener: &str, winner: &str| Problem::RouteKindConflict {
        listener: listener.into(),
        hostname: "app.example.com".into(),
        winner: winner.into(),
    };

    for (cfg, case) in [(BuildConfig::default(), "h2c off"), (h2c(), "h2c on")] {
        // The GRPCRoute holds `https`: the HTTPRoute keeps `http`.
        let mut objects = inputs(vec![grpc_route_at(
            "echo",
            older,
            Some("https"),
            app,
            echo_rule("grpc"),
        )]);
        objects.http_routes = arcs(vec![http_route("web", newer, None, app)]);
        let out = build(&cfg, &objects);
        let web = &route(&out, RouteKind::HttpRoute, "web").parents[0];
        assert!(web.accepted, "{case}: {web:?}");
        assert_eq!(web.accepted_reason, "Accepted", "{case}");
        assert_eq!(
            web.problems,
            [conflict("https", "GRPCRoute demo/echo")],
            "{case}"
        );
        assert_eq!(clusters_on(&out, false), only("demo.api.8080"), "{case}");
        assert_eq!(clusters_on(&out, true), only("demo.grpc.8080"), "{case}");
        for name in ["http", "https"] {
            assert_eq!(listener(&out, name).attached_routes, 1, "{case} {name}");
        }

        // The HTTPRoute holds `http`: the GRPCRoute keeps `https`, and is
        // told of `http` only where that listener admits a GRPCRoute.
        let mut objects = inputs(vec![grpc_route_at(
            "echo",
            newer,
            None,
            app,
            echo_rule("grpc"),
        )]);
        objects.http_routes = arcs(vec![http_route("web", older, Some("http"), app)]);
        let out = build(&cfg, &objects);
        let echo = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
        assert!(echo.accepted, "{case}: {echo:?}");
        let told: &[Problem] = if cfg.h2c_prior_knowledge {
            &[conflict("http", "HTTPRoute demo/web")]
        } else {
            &[]
        };
        assert_eq!(echo.problems, told, "{case}");
        assert_eq!(clusters_on(&out, false), only("demo.api.8080"), "{case}");
        assert_eq!(clusters_on(&out, true), only("demo.grpc.8080"), "{case}");
        for name in ["http", "https"] {
            assert_eq!(listener(&out, name).attached_routes, 1, "{case} {name}");
        }
    }

    // A route holds only the listeners it is attached to: the GRPCRoute lost
    // `http` to an older HTTPRoute, so a newer one attaches there, and loses
    // `https`, which the GRPCRoute does hold.
    let mut objects = inputs(vec![grpc_route_at(
        "echo",
        "2025-06-01T00:00:00Z",
        None,
        app,
        echo_rule("grpc"),
    )]);
    objects.http_routes = arcs(vec![
        http_route("old", older, Some("http"), app),
        http_route("new", newer, None, app),
    ]);
    let out = build(&h2c(), &objects);
    let new = &route(&out, RouteKind::HttpRoute, "new").parents[0];
    assert_eq!(new.problems, [conflict("https", "GRPCRoute demo/echo")]);
    assert_eq!(clusters_on(&out, true), only("demo.grpc.8080"));
    assert_eq!(listener(&out, "https").attached_routes, 1);

    // Another listener on the same address is no listener lost: the route
    // stays attached to it, and the two kinds meet on one Sōzu hostname, as
    // they do when the parentRef names that listener alone.
    let mut objects = inputs(vec![grpc_route_at(
        "echo",
        older,
        Some("app"),
        app,
        echo_rule("grpc"),
    )]);
    objects.gateways = arcs(vec![from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "app", "protocol": "HTTP", "port": 80, "hostname": "app.example.com" },
            { "name": "any", "protocol": "HTTP", "port": 80 }
        ]}
    }))]);
    for section in [None, Some("any")] {
        objects.http_routes = arcs(vec![http_route("web", newer, section, app)]);
        let out = build(&h2c(), &objects);
        let web = &route(&out, RouteKind::HttpRoute, "web").parents[0];
        assert!(web.accepted, "{section:?}: {web:?}");
        let told: &[Problem] = match section {
            None => &[conflict("app", "GRPCRoute demo/echo")],
            Some(_) => &[],
        };
        assert_eq!(web.problems, told, "{section:?}");
        assert_eq!(
            clusters_on(&out, false),
            BTreeSet::from(["demo.api.8080".into(), "demo.grpc.8080".into()]),
            "{section:?}"
        );
        for name in ["app", "any"] {
            assert_eq!(listener(&out, name).attached_routes, 1, "{section:?}");
        }
    }

    // Every listener lost: not accepted, each conflict told.
    let mut objects = inputs(vec![grpc_route_at(
        "echo",
        older,
        None,
        app,
        echo_rule("grpc"),
    )]);
    objects.http_routes = arcs(vec![http_route("web", newer, None, app)]);
    let out = build(&h2c(), &objects);
    let web = &route(&out, RouteKind::HttpRoute, "web").parents[0];
    assert!(!web.accepted, "{web:?}");
    assert_eq!(web.accepted_reason, "RouteKindConflict");
    assert_eq!(
        web.problems,
        [
            conflict("http", "GRPCRoute demo/echo"),
            conflict("https", "GRPCRoute demo/echo"),
        ]
    );
    for https in [false, true] {
        assert_eq!(clusters_on(&out, https), only("demo.grpc.8080"));
    }
    for name in ["http", "https"] {
        assert_eq!(listener(&out, name).attached_routes, 1, "{name}");
    }
}

/// A route one rule of which is refused yet serves its other rules: it
/// still holds the listener's hostnames against a newer route of the other
/// kind, whichever kind it is, whether the refusal leaves it `Accepted` with
/// that rule dropped (`PartiallyInvalid`) or rejects it (a value this build
/// does not know, `Accepted: False`). One that serves no rule at all holds
/// nothing.
#[test]
fn a_partially_refused_route_still_holds_its_hostnames_against_the_other_kind() {
    let app: Option<&[&str]> = Some(&["app.example.com"]);
    let http = |created: &str, rules: serde_json::Value| -> HttpRoute {
        from_json(json!({
            "metadata": { "name": "web", "namespace": "demo", "creationTimestamp": created },
            "spec": {
                "parentRefs": [{ "name": "gw", "sectionName": "http" }],
                "hostnames": ["app.example.com"],
                "rules": rules
            }
        }))
    };
    // An empty `set` value would delete the header: refused, the rule with
    // it, a dropped rule. A filter type this build does not know rejects the
    // whole route besides.
    let dropped_filter = json!({ "type": "RequestHeaderModifier",
        "requestHeaderModifier": { "set": [{ "name": "x-tenant", "value": "" }] } });
    let unknown_filter = json!({ "type": "AFilterFromAFutureRelease" });
    let served_http = json!({
        "matches": [{ "path": { "type": "Exact", "value": "/pkg.Echo/Say" } }],
        "backendRefs": [{ "name": "api", "port": 8080 }]
    });
    let served_grpc = json!({
        "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
        "backendRefs": [{ "name": "grpc", "port": 8080 }]
    });
    let catch_all_grpc = json!([{ "backendRefs": [{ "name": "grpc", "port": 8080 }] }]);
    let older = "2025-01-01T00:00:00Z";
    let newer = "2026-01-01T00:00:00Z";

    for (filter, rejects) in [(dropped_filter, false), (unknown_filter, true)] {
        let refused_http = json!({
            "filters": [filter.clone()],
            "backendRefs": [{ "name": "api", "port": 8080 }]
        });
        let refused_grpc = json!({
            "filters": [filter.clone()],
            "backendRefs": [{ "name": "grpc", "port": 8080 }]
        });
        for (http_route_, grpc_route_, holder, cluster, refused_index) in [
            // An older HTTPRoute, one rule refused, against a newer
            // catch-all GRPCRoute: the GRPCRoute would take
            // `/pkg.Echo/Say`'s neighbours.
            (
                http(older, json!([served_http.clone(), refused_http.clone()])),
                grpc_route_at("echo", newer, Some("http"), app, catch_all_grpc.clone()),
                RouteKind::HttpRoute,
                "demo.api.8080",
                1,
            ),
            (
                http(older, json!([refused_http.clone(), served_http.clone()])),
                grpc_route_at("echo", newer, Some("http"), app, catch_all_grpc.clone()),
                RouteKind::HttpRoute,
                "demo.api.8080",
                0,
            ),
            // An older GRPCRoute, one rule refused, against a newer
            // HTTPRoute.
            (
                http(
                    newer,
                    json!([{ "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                ),
                grpc_route_at(
                    "echo",
                    older,
                    Some("http"),
                    app,
                    json!([served_grpc.clone(), refused_grpc.clone()]),
                ),
                RouteKind::GrpcRoute,
                "demo.grpc.8080",
                1,
            ),
            (
                http(
                    newer,
                    json!([{ "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                ),
                grpc_route_at(
                    "echo",
                    older,
                    Some("http"),
                    app,
                    json!([refused_grpc.clone(), served_grpc.clone()]),
                ),
                RouteKind::GrpcRoute,
                "demo.grpc.8080",
                0,
            ),
        ] {
            let case = format!("{filter} {holder:?} {refused_index}");
            let mut inputs = inputs(vec![grpc_route_]);
            inputs.http_routes = arcs(vec![http_route_]);
            let out = build(&h2c(), &inputs);
            let (loser, loser_name, holder_name) = match holder {
                RouteKind::HttpRoute => (RouteKind::GrpcRoute, "echo", "demo/web"),
                _ => (RouteKind::HttpRoute, "web", "demo/echo"),
            };
            let held = &route(&out, holder, holder_name.trim_start_matches("demo/")).parents[0];
            assert_eq!(held.accepted, !rejects, "{case}: {held:?}");
            if rejects {
                assert_eq!(held.accepted_reason, "UnsupportedValue", "{case}");
            }
            assert!(
                matches!(held.dropped_rules.as_slice(),
                    [d] if d.index == refused_index && d.matches.is_none()
                        && d.rejects_route() == rejects),
                "{case}: {:?}",
                held.dropped_rules
            );
            let lost = &route(&out, loser, loser_name).parents[0];
            assert_eq!(
                lost.accepted_reason, "RouteKindConflict",
                "{case}: {lost:?}"
            );
            assert_eq!(
                lost.problems,
                [Problem::RouteKindConflict {
                    listener: "http".into(),
                    hostname: "app.example.com".into(),
                    winner: format!("{} {holder_name}", holder.as_str()),
                }],
                "{case}"
            );
            assert!(!out.ir.frontends.is_empty(), "{case}");
            assert!(
                out.ir
                    .frontends
                    .iter()
                    .all(|f| f.cluster_id.as_deref() == Some(cluster)),
                "{case}: only the older route's rules are programmed: {:?}",
                out.ir.frontends
            );
        }

        // Nothing served, nothing held.
        for (http_route_, grpc_route_, attached) in [
            (
                http(older, json!([refused_http.clone()])),
                grpc_route_at("echo", newer, Some("http"), app, catch_all_grpc.clone()),
                RouteKind::GrpcRoute,
            ),
            (
                http(
                    newer,
                    json!([{ "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                ),
                grpc_route_at(
                    "echo",
                    older,
                    Some("http"),
                    app,
                    json!([refused_grpc.clone()]),
                ),
                RouteKind::HttpRoute,
            ),
            // Refused whole: a match answered UNAVAILABLE it cannot program,
            // beside a rule it would otherwise serve.
            (
                http(
                    newer,
                    json!([{ "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                ),
                grpc_route_at(
                    "echo",
                    older,
                    Some("http"),
                    app,
                    json!([
                        served_grpc.clone(),
                        { "matches": [{ "method": { "method": "Say" },
                                        "headers": [{ "name": "version", "value": "two" }] }],
                          "backendRefs": [{ "name": "nope", "port": 8080 }] }
                    ]),
                ),
                RouteKind::HttpRoute,
            ),
        ] {
            let mut inputs = inputs(vec![grpc_route_]);
            inputs.http_routes = arcs(vec![http_route_]);
            let out = build(&h2c(), &inputs);
            let name = match attached {
                RouteKind::HttpRoute => "web",
                _ => "echo",
            };
            let parent = &route(&out, attached, name).parents[0];
            assert!(
                parent.accepted && parent.problems.is_empty(),
                "{filter}: {parent:?}"
            );
        }
    }
}

#[test]
fn method_matches_sozu_cannot_hold_are_skipped_and_reported() {
    let echo = grpc_route(
        "echo",
        Some("http"),
        json!([{
            "matches": [
                { "method": { "type": "RegularExpression", "service": "(", "method": "Say" } },
                { "method": { "service": "pkg/Echo", "method": "Say" } },
                { "method": { "service": "pkg.Echo", "method": "Say" } }
            ],
            "backendRefs": [{ "name": "grpc", "port": 8080 }]
        }]),
    );
    let out = build(&h2c(), &inputs(vec![echo]));
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted, "the other match still programs");
    assert_eq!(parent.problems.len(), 2, "{:?}", parent.problems);
    assert!(parent
        .problems
        .iter()
        .all(|p| matches!(p, Problem::GrpcMethodMatchRefused { .. })));
    // The two matches are dropped, listed in `PartiallyInvalid`, the rule
    // kept for its third.
    assert_eq!(
        parent.dropped_rules,
        [DroppedRule {
            index: 0,
            name: None,
            matches: Some(vec![0, 1]),
            problems: parent.problems.clone(),
            unknown_value: false,
        }]
    );
    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(
        out.ir.frontends[0].path,
        ir::PathMatch::Exact("/pkg.Echo/Say".into())
    );

    let newer = grpc_route(
        "newer",
        Some("http"),
        json!([{
            "matches": [{ "method": { "type": "AFutureMatchType", "service": "a" } }],
            "backendRefs": [{ "name": "grpc", "port": 8080 }]
        }]),
    );
    let out = build(&h2c(), &inputs(vec![newer]));
    let parent = &route(&out, RouteKind::GrpcRoute, "newer").parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "UnsupportedValue");

    // A match type this build does not know rejects the route, even beside
    // a match and a rule it serves.
    let mixed = grpc_route(
        "mixed",
        Some("http"),
        json!([
            { "matches": [
                { "method": { "type": "AFutureMatchType", "service": "a" } },
                { "method": { "service": "pkg.Echo", "method": "Say" } }
              ],
              "backendRefs": [{ "name": "grpc", "port": 8080 }] },
            { "matches": [{ "method": { "service": "pkg.Echo", "method": "Ok" } }],
              "backendRefs": [{ "name": "grpc", "port": 8080 }] }
        ]),
    );
    let out = build(&h2c(), &inputs(vec![mixed]));
    let parent = &route(&out, RouteKind::GrpcRoute, "mixed").parents[0];
    assert!(!parent.accepted, "{parent:?}");
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert!(
        matches!(parent.dropped_rules.as_slice(),
            [d] if d.index == 0 && d.matches == Some(vec![0]) && d.unknown_value
                && d.rejects_route()),
        "{:?}",
        parent.dropped_rules
    );
    // Its other matches stay programmed, as on an HTTPRoute.
    assert_eq!(out.ir.frontends.len(), 2, "{:?}", out.ir.frontends);
}

#[test]
fn header_matches_go_through_the_http_route_refusals() {
    let echo = grpc_route(
        "echo",
        Some("http"),
        json!([{
            "matches": [
                { "headers": [{ "name": "X-Forwarded-For", "value": "10.0.0.1" }] },
                { "headers": [{ "name": "tenant", "type": "RegularExpression", "value": "a|b" }] }
            ],
            "backendRefs": [{ "name": "grpc", "port": 8080 }]
        }]),
    );
    let out = build(&h2c(), &inputs(vec![echo]));
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(matches!(
        parent.problems.as_slice(),
        [Problem::HeaderMatchRefused { header, .. }] if header == "X-Forwarded-For"
    ));
    assert!(parent.accepted, "{parent:?}");
    assert_eq!(
        parent.dropped_rules,
        [DroppedRule {
            index: 0,
            name: None,
            matches: Some(vec![0]),
            problems: parent.problems.clone(),
            unknown_value: false,
        }]
    );
    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(
        out.ir.frontends[0].header_matches,
        [ir::HeaderMatch {
            name: "tenant".into(),
            kind: ir::HeaderMatchKind::Regex("a|b".into()),
        }]
    );
}

#[test]
fn filters_follow_the_http_route_policy() {
    let mirrored = grpc_route(
        "mirrored",
        Some("http"),
        json!([{
            "filters": [
                { "type": "RequestMirror",
                  "requestMirror": { "backendRef": { "name": "api", "port": 8080 } } },
                { "type": "ResponseHeaderModifier",
                  "responseHeaderModifier": { "add": [{ "name": "X-Served-By", "value": "sozu" }],
                                              "remove": ["Server"] } }
            ],
            "backendRefs": [{ "name": "grpc", "port": 8080 }]
        }]),
    );
    let out = build(&h2c(), &inputs(vec![mirrored]));
    let parent = &route(&out, RouteKind::GrpcRoute, "mirrored").parents[0];
    assert!(parent.accepted, "a mirror is reported, the rule served");
    assert_eq!(
        parent.problems,
        [Problem::FilterUnsupported {
            kind: "RequestMirror".into()
        }]
    );
    assert_eq!(
        out.ir.frontends[0].filters.header_mods,
        [
            ir::HeaderMod {
                on: ir::HeaderTarget::Response,
                key: "X-Served-By".into(),
                value: Some("sozu".into()),
            },
            ir::HeaderMod {
                on: ir::HeaderTarget::Response,
                key: "Server".into(),
                value: None,
            },
        ]
    );

    for (name, filter, unknown_value) in [
        (
            "future",
            json!({ "type": "AFilterFromAFutureRelease" }),
            true,
        ),
        (
            "empty",
            json!({ "type": "RequestHeaderModifier",
                    "requestHeaderModifier": { "set": [{ "name": "X-A", "value": "" }] } }),
            false,
        ),
    ] {
        let route_ = grpc_route(
            name,
            Some("http"),
            json!([{ "filters": [filter.clone()],
                     "backendRefs": [{ "name": "grpc", "port": 8080 }] }]),
        );
        let out = build(&h2c(), &inputs(vec![route_]));
        let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
        assert!(!parent.accepted, "{name}");
        assert_eq!(parent.accepted_reason, "UnsupportedValue", "{name}");
        assert!(out.ir.frontends.is_empty(), "{name}");
        assert!(
            matches!(parent.dropped_rules.as_slice(),
                [d] if d.index == 0 && d.matches.is_none() && d.unknown_value == unknown_value),
            "{name}: {:?}",
            parent.dropped_rules
        );

        // Beside a rule it serves, the rule is dropped and the route stays
        // accepted (`PartiallyInvalid`), as on an HTTPRoute; a filter type
        // this build does not know rejects the route all the same, the
        // Gateway API's answer to one.
        let route_ = grpc_route(
            name,
            Some("http"),
            json!([
                { "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                  "filters": [filter],
                  "backendRefs": [{ "name": "grpc", "port": 8080 }] },
                { "matches": [{ "method": { "service": "pkg.Echo", "method": "Ok" } }],
                  "backendRefs": [{ "name": "grpc", "port": 8080 }] }
            ]),
        );
        let out = build(&h2c(), &inputs(vec![route_]));
        let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
        assert_eq!(parent.accepted, !unknown_value, "{name}: {parent:?}");
        if unknown_value {
            assert_eq!(parent.accepted_reason, "UnsupportedValue", "{name}");
        }
        assert!(
            matches!(parent.dropped_rules.as_slice(),
                [d] if d.index == 0 && d.matches.is_none()
                    && d.rejects_route() == unknown_value
                    && d.problems.iter().all(|p| parent.problems.contains(p))),
            "{name}: {:?}",
            parent.dropped_rules
        );
        assert_eq!(
            out.ir.frontends.iter().map(|f| &f.path).collect::<Vec<_>>(),
            [&ir::PathMatch::Exact("/pkg.Echo/Ok".into())],
            "{name}"
        );
        assert_eq!(
            listener(&out, "http").attached_routes,
            i32::from(!unknown_value)
        );
    }
}

/// Of several entries of one list naming one header in different cases, the
/// first alone is programmed, as on an HTTPRoute, on the rule and on its only
/// backendRef.
#[test]
fn only_the_first_header_edit_naming_a_header_is_programmed() {
    let filters = json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
        "set": [{ "name": "X-User", "value": "a" }, { "name": "x-user", "value": "b" }],
        "add": [{ "name": "X-Tag", "value": "1" }, { "name": "x-tag", "value": "2" }],
        "remove": ["X-Gone", "x-gone"] } }]);
    let edit = |key: &str, value: Option<&str>| ir::HeaderMod {
        on: ir::HeaderTarget::Request,
        key: key.into(),
        value: value.map(str::to_string),
    };
    for rule in [
        json!({ "filters": filters.clone(),
                "backendRefs": [{ "name": "grpc", "port": 8080 }] }),
        json!({ "backendRefs": [{ "name": "grpc", "port": 8080, "filters": filters.clone() }] }),
    ] {
        let out = build(
            &h2c(),
            &inputs(vec![grpc_route("edits", Some("http"), json!([rule]))]),
        );
        let parent = &route(&out, RouteKind::GrpcRoute, "edits").parents[0];
        assert!(
            parent.accepted && parent.problems.is_empty(),
            "{rule}: {parent:?}"
        );
        assert_eq!(
            out.ir.frontends[0].filters.header_mods,
            [
                edit("X-User", None),
                edit("X-User", Some("a")),
                edit("X-Tag", Some("1")),
                edit("X-Gone", None),
            ],
            "{rule}"
        );
    }
}

/// A header that frames the message or governs the connection is Sōzu's to
/// write: a GRPCRoute `set`, `add` or `remove` of one is refused and takes
/// its rule out, as on an HTTPRoute, on the rule or on its only backendRef,
/// and no edit of the rule reaches a frontend.
#[test]
fn a_grpc_route_edit_of_a_framing_header_drops_the_rule() {
    let ok = json!({ "matches": [{ "method": { "service": "pkg.Echo", "method": "Ok" } }],
                     "backendRefs": [{ "name": "grpc", "port": 8080 }] });
    let say = json!([{ "method": { "service": "pkg.Echo", "method": "Say" } }]);
    for (filter, kind) in [
        (
            json!({ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "Content-Length", "value": "0" }] } }),
            "RequestHeaderModifier.set Content-Length",
        ),
        (
            json!({ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "add": [{ "name": "Transfer-Encoding", "value": "chunked" }] } }),
            "ResponseHeaderModifier.add Transfer-Encoding",
        ),
        (
            json!({ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "remove": ["Content-Length"] } }),
            "RequestHeaderModifier.remove Content-Length",
        ),
        (
            json!({ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "remove": ["TE"] } }),
            "ResponseHeaderModifier.remove TE",
        ),
    ] {
        for on_backend_ref in [false, true] {
            let case = format!("{kind} on the backendRef: {on_backend_ref}");
            let refused = if on_backend_ref {
                json!({ "matches": say.clone(),
                        "filters": [{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                            "set": [{ "name": "X-Rule", "value": "1" }] } }],
                        "backendRefs": [{ "name": "grpc", "port": 8080,
                                          "filters": [filter.clone()] }] })
            } else {
                json!({ "matches": say.clone(),
                        "filters": [{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                            "set": [{ "name": "X-Rule", "value": "1" }] } }, filter.clone()],
                        "backendRefs": [{ "name": "grpc", "port": 8080 }] })
            };
            let out = build(
                &h2c(),
                &inputs(vec![grpc_route(
                    "edits",
                    Some("http"),
                    json!([refused, ok.clone()]),
                )]),
            );
            let parent = &route(&out, RouteKind::GrpcRoute, "edits").parents[0];
            assert!(parent.accepted, "{case}: {parent:?}");
            let expected = format!(
                "{}{kind}: a header that frames the message or governs the connection, \
                 which only Sōzu may write (an edit would desynchronise the connection from \
                 the body it carries)",
                if on_backend_ref {
                    "on backendRef grpc, "
                } else {
                    ""
                }
            );
            assert_eq!(
                parent.problems,
                [Problem::FilterUnsupported {
                    kind: expected.clone()
                }],
                "{case}"
            );
            assert_eq!(
                parent.dropped_rules,
                [DroppedRule {
                    index: 0,
                    name: None,
                    matches: None,
                    problems: vec![Problem::FilterUnsupported { kind: expected }],
                    unknown_value: false,
                }],
                "{case}"
            );
            assert_eq!(out.ir.frontends.len(), 1, "{case}");
            assert!(
                out.ir
                    .frontends
                    .iter()
                    .all(|f| f.filters.header_mods.is_empty()),
                "{case}: {:?}",
                out.ir.frontends
            );
            assert_translates(&out);
        }
    }
}

/// The filters of a rule's only backendRef run on every call the rule sends
/// it, after the rule's own, and are read and checked as on an HTTPRoute:
/// programmed on the rule's frontends, a header the backendRef `set`s losing
/// what the rule appended to it, a refusal naming the backendRef and taking
/// the rule out, a type this build does not know rejecting the route, and a
/// `RequestMirror` reported and served without. Never served without what it
/// asks, which would half-apply the rule's filters.
#[test]
fn the_filters_of_a_rules_only_backend_ref_follow_the_rules() {
    let say = json!([{ "method": { "service": "pkg.Echo", "method": "Say" } }]);
    let ok = json!({ "matches": [{ "method": { "service": "pkg.Echo", "method": "Ok" } }],
                     "backendRefs": [{ "name": "grpc", "port": 8080 }] });
    let rule = |backend_filters: serde_json::Value| {
        json!([{
            "matches": say.clone(),
            "filters": [{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "add": [{ "name": "X-Tenant", "value": "rule" }] } }],
            "backendRefs": [{ "name": "grpc", "port": 8080, "filters": backend_filters }]
        }, ok.clone()])
    };
    let request = |key: &str, value: Option<&str>| ir::HeaderMod {
        on: ir::HeaderTarget::Request,
        key: key.into(),
        value: value.map(str::to_string),
    };

    // Applied after the rule's: a `set` drops the value the rule appended.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "edits",
            Some("http"),
            rule(json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "X-Tenant", "value": "backend" }],
                    "add": [{ "name": "X-Backend", "value": "grpc" }] } },
                { "type": "RequestMirror",
                  "requestMirror": { "backendRef": { "name": "api", "port": 8080 } } }
            ])),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "edits").parents[0];
    assert!(
        parent.accepted && parent.dropped_rules.is_empty(),
        "{parent:?}"
    );
    assert_eq!(
        parent.problems,
        [Problem::FilterUnsupported {
            kind: "on backendRef grpc, RequestMirror".into()
        }]
    );
    let say_frontend = out
        .ir
        .frontends
        .iter()
        .find(|f| f.path == ir::PathMatch::Exact("/pkg.Echo/Say".into()))
        .expect("the rule is served");
    assert_eq!(
        say_frontend.filters.header_mods,
        [
            request("X-Tenant", None),
            request("X-Tenant", Some("backend")),
            request("X-Backend", Some("grpc")),
        ]
    );

    // Refused on the backendRef: the rule is dropped, its report naming it.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "empty",
            Some("http"),
            rule(
                json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "X-A", "value": "" }] } }]),
            ),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "empty").parents[0];
    assert!(parent.accepted, "{parent:?}");
    assert_eq!(
        parent.problems,
        [Problem::FilterUnsupported {
            kind: "on backendRef grpc, RequestHeaderModifier.set X-A with an empty value".into()
        }]
    );
    assert!(
        matches!(parent.dropped_rules.as_slice(),
            [d] if d.index == 0 && d.matches.is_none() && !d.rejects_route()),
        "{:?}",
        parent.dropped_rules
    );
    assert_eq!(out.ir.frontends.len(), 1);

    // A type this build does not know, on the backendRef: the route is
    // rejected, its other rule still programmed.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "future",
            Some("http"),
            rule(json!([{ "type": "AFilterFromAFutureRelease" }])),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "future").parents[0];
    assert!(!parent.accepted, "{parent:?}");
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert!(
        matches!(parent.dropped_rules.as_slice(),
            [d] if d.index == 0 && d.unknown_value && d.rejects_route()),
        "{:?}",
        parent.dropped_rules
    );
    assert_eq!(out.ir.frontends.len(), 1);
}

#[test]
fn a_header_match_under_an_exact_method_is_served_below_it() {
    // The Gateway API ranks `pkg.Echo/Say` above `pkg.Echo` with a header
    // (more method characters). Sōzu ranks the header match above every plain
    // route, so a copy of the exact match goes above it; the copy names
    // `POST`, as the exact match does, which Sōzu serves ahead of the
    // method-less service prefix in every order.
    let echo = grpc_route(
        "echo",
        Some("http"),
        json!([
            { "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
              "backendRefs": [{ "name": "grpc", "port": 8080 }] },
            { "matches": [{ "method": { "service": "pkg.Echo" },
                            "headers": [{ "name": "version", "value": "two" }] }],
              "backendRefs": [{ "name": "api", "port": 8080 }] }
        ]),
    );
    let out = build(&h2c(), &inputs(vec![echo]));
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted && parent.problems.is_empty(), "{parent:?}");
    assert_eq!(out.ir.frontends.len(), 3, "the two matches and one copy");
    let two = [("version", "two")];
    for (call, backend) in [
        (Call::post("/pkg.Echo/Say").with(&two), "demo.grpc.8080"),
        (Call::post("/pkg.Echo/Say"), "demo.grpc.8080"),
        (
            Call::post("/pkg.Echo/Other").with(&two),
            "demo.api.8080.h2c",
        ),
        (Call::post("/pkg.Echo/Other"), "404"),
    ] {
        assert_eq!(served(&out, &call), only(backend), "{}", call.target);
    }
    assert_translates(&out);
}

/// The match a frontend carries, as `(path, header names, cluster)`.
fn programmed(out: &BuildOutput) -> Vec<(ir::PathMatch, Vec<String>, Option<String>)> {
    out.ir
        .frontends
        .iter()
        .map(|f| {
            (
                f.path.clone(),
                f.header_matches.iter().map(|h| h.name.clone()).collect(),
                f.cluster_id.clone(),
            )
        })
        .collect()
}

#[test]
fn a_header_match_on_a_method_alone_or_a_regular_expression_is_refused() {
    // The GRPCRoute order puts `pkg.Echo` (eight service characters) above
    // `Say` with a header (none), and Sōzu would serve the header match above
    // every plain route: `/pkg.Echo/Say` with `version: two` would reach
    // `api` instead of `grpc`.
    let echo = grpc_route(
        "echo",
        Some("http"),
        json!([
            { "matches": [{ "method": { "service": "pkg.Echo" } }],
              "backendRefs": [{ "name": "grpc", "port": 8080 }] },
            { "matches": [
                { "method": { "method": "Say" },
                  "headers": [{ "name": "version", "value": "two" }] },
                { "method": { "type": "RegularExpression", "service": "pkg\\..*" },
                  "headers": [{ "name": "version", "value": "two" }] }
              ],
              "backendRefs": [{ "name": "api", "port": 8080 }] }
        ]),
    );
    let out = build(&h2c(), &inputs(vec![echo]));
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted, "{parent:?}");
    let refused: Vec<&str> = parent
        .problems
        .iter()
        .map(|p| match p {
            Problem::GrpcMethodMatchRefused { method, reason } => {
                assert!(reason.contains("header matches"), "{reason}");
                method.as_str()
            }
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(refused, ["/Say", "pkg\\..*/"]);
    assert_eq!(
        programmed(&out),
        [(
            ir::PathMatch::Prefix("/pkg.Echo".into()),
            vec![],
            Some("demo.grpc.8080".into())
        )]
    );
}

#[test]
fn a_header_match_a_plain_method_match_outranks_is_skipped() {
    let header_root = |backend: &str| {
        json!({ "matches": [{ "headers": [{ "name": "version", "value": "two" }] }],
                "backendRefs": [{ "name": backend, "port": 8080 }] })
    };
    let say = json!({ "matches": [{ "method": { "method": "Say" } }],
                      "backendRefs": [{ "name": "grpc", "port": 8080 }] });

    // `Say` names a method, the header match none: the GRPCRoute order
    // serves `/x/Say` with `version: two` from `grpc`, Sōzu would not.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([say.clone(), header_root("api")]),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted);
    assert!(
        matches!(
            parent.problems.as_slice(),
            [Problem::HeaderMatchOutranksRoute { route, copy_of: None, .. }]
                if route.starts_with("regex ")
        ),
        "{:?}",
        parent.problems
    );
    assert!(out.ir.frontends.iter().all(|f| f.header_matches.is_empty()));

    // To the same backend, with the same filters, either serves alike.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([say.clone(), header_root("grpc")]),
        )]),
    );
    assert!(route(&out, RouteKind::GrpcRoute, "echo").parents[0]
        .problems
        .is_empty());
    assert_eq!(out.ir.frontends.len(), 2);

    // A header match naming a service outranks a method named alone.
    let other = json!({ "matches": [{ "method": { "service": "pkg.Other" },
                                      "headers": [{ "name": "version", "value": "two" }] }],
                        "backendRefs": [{ "name": "api", "port": 8080 }] });
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([say, other.clone()]),
        )]),
    );
    assert!(route(&out, RouteKind::GrpcRoute, "echo").parents[0]
        .problems
        .is_empty());
    assert_eq!(out.ir.frontends.len(), 2);

    // ... and a RegularExpression, which ranks below every Exact match: Sōzu
    // serves the header match above it, as the GRPCRoute order does.
    let regex = json!({ "matches": [{ "method": { "type": "RegularExpression",
                                                  "service": "pkg\\..*" } }],
                        "backendRefs": [{ "name": "grpc", "port": 8080 }] });
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([regex.clone(), other]),
        )]),
    );
    assert!(route(&out, RouteKind::GrpcRoute, "echo").parents[0]
        .problems
        .is_empty());
    assert_eq!(out.ir.frontends.len(), 2);
    let two = [("version", "two")];
    assert_eq!(
        served(&out, &Call::post("/pkg.Other/Say").with(&two)),
        only("demo.api.8080.h2c")
    );
    assert_eq!(
        served(&out, &Call::post("/pkg.Other/Say")),
        only("demo.grpc.8080")
    );

    // A header match naming no method ranks below the RegularExpression.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([regex, header_root("api")]),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(
        matches!(
            parent.problems.as_slice(),
            [Problem::HeaderMatchOutranksRoute { reason, .. }] if reason.contains("RegularExpression")
        ),
        "{:?}",
        parent.problems
    );
    assert!(out.ir.frontends.iter().all(|f| f.header_matches.is_empty()));
}

/// Each frontend as `hostname path method [header=value,…] -> cluster`, sorted.
fn header_matched(out: &BuildOutput) -> Vec<String> {
    let mut lines: Vec<String> = out
        .ir
        .frontends
        .iter()
        .map(|f| {
            let headers: Vec<String> = f
                .header_matches
                .iter()
                .map(|m| match &m.kind {
                    ir::HeaderMatchKind::Exact(v) => format!("{}={v}", m.name),
                    ir::HeaderMatchKind::Regex(v) => format!("{}~{v}", m.name),
                })
                .collect();
            format!(
                "{} {:?} {} [{}] -> {}",
                f.hostname,
                f.path,
                f.method.as_deref().unwrap_or("*"),
                headers.join(","),
                f.cluster_id.as_deref().unwrap_or("<none>")
            )
        })
        .collect();
    lines.sort();
    lines
}

/// The skipped header matches a parent reports, as `(header match, route the
/// higher match belongs to)`.
fn overlaps(parent: &RouteParentResult) -> Vec<(&str, &str)> {
    parent
        .problems
        .iter()
        .map(|p| match p {
            Problem::HeaderMatchOverlap {
                header_match,
                route,
                ..
            } => (header_match.as_str(), route.as_str()),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// GRPCRouteHeaderMatching, Gateway API v1.7.0
/// (`conformance/tests/grpcroute-header-matching.yaml`, on the base
/// `same-namespace` Gateway), with cleartext HTTP/2 on: the HTTPRoute twin's
/// manifest with the kind and backends renamed, and its outcome
/// (`header_matches.rs`, `the_header_matching_conformance_shape_keeps_what_sozu_orders`).
/// The route has no hostnames, where Sōzu serves the first header match it
/// holds that matches, in an order this controller does not set (#80): of
/// each pair one call can meet, to different backends, the lower is skipped —
/// `version: two` under `version: two` + `color: orange` (more header
/// matches), `color: red` and `color: yellow` under `version: one` (an
/// earlier rule). Four of the suite's eleven calls then fail, as they did on a
/// cluster on 2026-12-03.
#[test]
fn the_grpc_header_matching_conformance_shape_keeps_what_sozu_orders() {
    let ns = "gateway-conformance-infra";
    let header = |name: &str, value: &str| json!({ "name": name, "value": value });
    let rule = |backend: &str, matches: serde_json::Value| {
        let backend_refs = json!([{ "name": backend, "port": 8080 }]);
        json!({ "matches": matches, "backendRefs": backend_refs })
    };
    let (v1, v2) = ("grpc-infra-backend-v1", "grpc-infra-backend-v2");
    let manifest: GrpcRoute = from_json(json!({
        "metadata": { "name": "grpc-header-matching", "namespace": ns,
                      "creationTimestamp": "2026-12-03T22:01:37Z" },
        "spec": {
            "parentRefs": [{ "name": "same-namespace" }],
            "rules": [
                rule(v1, json!([{ "headers": [header("version", "one")] }])),
                rule(v2, json!([{ "headers": [header("version", "two")] }])),
                rule(v1, json!([
                    { "headers": [header("version", "two"), header("color", "orange")] }
                ])),
                rule(v1, json!([
                    { "headers": [header("color", "blue")] },
                    { "headers": [header("color", "green")] }
                ])),
                rule(v2, json!([
                    { "headers": [header("color", "red")] },
                    { "headers": [header("color", "yellow")] }
                ]))
            ]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class()]),
        gateways: arcs(vec![from_json(json!({
            "metadata": { "name": "same-namespace", "namespace": ns },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "port": 80, "protocol": "HTTP",
                  "allowedRoutes": { "namespaces": { "from": "Same" } } }
            ]}
        }))]),
        grpc_routes: arcs(vec![manifest]),
        services: arcs(vec![
            service(ns, v1, Some("kubernetes.io/h2c")),
            service(ns, v2, Some("kubernetes.io/h2c")),
        ]),
        endpointslices: arcs(vec![slice(ns, v1, "10.0.1.1"), slice(ns, v2, "10.0.1.2")]),
        ..Default::default()
    };
    let out = build(&h2c(), &inputs);

    let parent = &route(&out, RouteKind::GrpcRoute, "grpc-header-matching").parents[0];
    assert!(parent.accepted, "{parent:?}");
    let to_v1 = "gateway-conformance-infra.grpc-infra-backend-v1.8080";
    assert_eq!(
        header_matched(&out),
        [
            format!("* Prefix(\"/\") * [color=blue] -> {to_v1}"),
            format!("* Prefix(\"/\") * [color=green] -> {to_v1}"),
            format!("* Prefix(\"/\") * [color=orange,version=two] -> {to_v1}"),
            format!("* Prefix(\"/\") * [version=one] -> {to_v1}"),
        ]
    );
    let route_of = |m: &str| format!("GRPCRoute {ns}/grpc-header-matching (prefix / with {m})");
    assert_eq!(
        overlaps(parent),
        [
            (
                "prefix / with version=\"two\"",
                route_of("color=\"orange\", version=\"two\"").as_str()
            ),
            (
                "prefix / with color=\"red\"",
                route_of("version=\"one\"").as_str()
            ),
            (
                "prefix / with color=\"yellow\"",
                route_of("version=\"one\"").as_str()
            ),
        ]
    );
    assert!(parent.problems.iter().all(|p| matches!(
        p,
        Problem::HeaderMatchOverlap { hostname, .. } if hostname == "*"
    )));

    // The suite's calls, in its order; the comments say what the Gateway API
    // wants where Sōzu cannot give it.
    let echo = "/gateway_api_conformance.echo_basic.grpcecho.GrpcEcho/Echo";
    for (headers, want) in [
        (&[("Version", "one")][..], to_v1),
        // v2: `version: two` was skipped.
        (&[("Version", "two")][..], "404"),
        (&[("Version", "two"), ("Color", "orange")][..], to_v1),
        // v2: `version: two`, an earlier rule than `color: blue`.
        (&[("Version", "two"), ("Color", "blue")][..], to_v1),
        (&[("Color", "orange")][..], "404"),
        (&[("Some-Other-Header", "one")][..], "404"),
        (&[("Color", "blue")][..], to_v1),
        (&[("Color", "green")][..], to_v1),
        // v2: `color: red` and `color: yellow` were skipped.
        (&[("Color", "red")][..], "404"),
        (&[("Color", "yellow")][..], "404"),
        (&[("Color", "purple")][..], "404"),
    ] {
        assert_eq!(
            served(&out, &Call::post(echo).with(headers)),
            only(want),
            "{headers:?}"
        );
    }
    assert_translates(&out);
}

/// On a named hostname too, the GRPCRoute tier "more header matches wins" is
/// one Sōzu leaves to the order it holds frontends in: two header matches on
/// the root, or two naming one exact service and method (both `POST`), rank
/// in one class there, the one held last or first winning. So `version: two`
/// under `version: two` + `color: orange`, to another backend, is skipped,
/// even from an earlier rule; to the same backend both are kept.
#[test]
fn a_header_match_with_fewer_headers_is_skipped_on_a_named_hostname() {
    let one = json!([{ "name": "version", "value": "two" }]);
    let two = json!([{ "name": "version", "value": "two" },
                     { "name": "color", "value": "orange" }]);
    let say = json!({ "service": "pkg.Echo", "method": "Say" });
    for (shape, method, target, why) in [
        (
            "root",
            None,
            "/pkg.Echo/Say",
            "Sōzu ranks the root prefix by its length alone",
        ),
        ("exact", Some(&say), "/pkg.Echo/Say", "both name the method"),
    ] {
        let rule = |headers: &serde_json::Value, backend: &str| {
            let mut m = json!({ "headers": headers });
            if let Some(method) = method {
                m["method"] = method.clone();
            }
            json!({ "matches": [m], "backendRefs": [{ "name": backend, "port": 8080 }] })
        };
        let out = build(
            &h2c(),
            &inputs(vec![grpc_route(
                "echo",
                Some("http"),
                json!([rule(&one, "grpc"), rule(&two, "api")]),
            )]),
        );
        let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
        assert!(parent.accepted, "{shape}: {parent:?}");
        let skipped = overlaps(parent);
        assert_eq!(skipped.len(), 1, "{shape}: {skipped:?}");
        assert!(skipped[0].0.ends_with("with version=\"two\""), "{shape}");
        assert!(
            skipped[0]
                .1
                .ends_with("with color=\"orange\", version=\"two\")"),
            "{shape}: {skipped:?}"
        );
        assert!(
            matches!(
                &parent.problems[0],
                Problem::HeaderMatchOverlap { hostname, reason, .. }
                    if hostname == "app.example.com" && reason.contains(why)
            ),
            "{shape}: {:?}",
            parent.problems
        );
        assert_eq!(out.ir.frontends.len(), 1, "{shape}");
        let both = [("version", "two"), ("color", "orange")];
        for (call, backend) in [
            // `grpc` under the Gateway API: its only match was skipped.
            (Call::post(target).with(&both[..1]), "404"),
            (Call::post(target).with(&both), "demo.api.8080.h2c"),
            (Call::post(target), "404"),
        ] {
            assert_eq!(
                served(&out, &call),
                only(backend),
                "{shape}: {:?}",
                call.headers
            );
        }
        assert_translates(&out);

        // To the same backend either serves alike: both kept.
        let out = build(
            &h2c(),
            &inputs(vec![grpc_route(
                "echo",
                Some("http"),
                json!([rule(&one, "grpc"), rule(&two, "grpc")]),
            )]),
        );
        let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
        assert!(parent.problems.is_empty(), "{shape}: {:?}", parent.problems);
        assert_eq!(out.ir.frontends.len(), 2, "{shape}");
        for headers in [&both[..1], &both[..]] {
            assert_eq!(
                served(&out, &Call::post(target).with(headers)),
                only("demo.grpc.8080"),
                "{shape}: {headers:?}"
            );
        }
    }
}

/// The ways a rule ends up answered `UNAVAILABLE`, as `(label, rule fields)`:
/// an `ExtensionRef` filter, and a backendRef that cannot be served.
fn unavailable_rules() -> [(&'static str, serde_json::Value); 2] {
    [
        (
            "extension",
            json!({ "filters": [{ "type": "ExtensionRef",
                        "extensionRef": { "group": "auth.example.com", "kind": "Policy",
                                          "name": "jwt" } }],
                    "backendRefs": [{ "name": "grpc", "port": 8080 }] }),
        ),
        (
            "missing",
            json!({ "backendRefs": [{ "name": "nope", "port": 8080 }] }),
        ),
    ]
}

/// `fields` (filters, backendRefs) with `matches` added.
fn with_matches(fields: &serde_json::Value, matches: serde_json::Value) -> serde_json::Value {
    let mut rule = fields.clone();
    rule["matches"] = matches;
    rule
}

/// A header match naming an `Exact` service, alone or with its method,
/// outranks every method named alone and every `RegularExpression` in the
/// GRPCRoute order, and Sōzu serves a header match above every route without
/// one: it is kept, answered `UNAVAILABLE`, above a regex fallback of either
/// age — never dropped, which would hand its calls to the fallback.
#[test]
fn a_header_match_answered_unavailable_is_kept_above_a_regex_fallback() {
    let two = [("version", "two")];
    let header = json!([{ "name": "version", "value": "two" }]);
    let fallbacks = [
        json!({ "type": "RegularExpression", "service": "pkg\\..*" }),
        json!({ "method": "Say" }),
    ];
    let error_matches = [
        json!({ "service": "pkg.Echo", "method": "Say" }),
        json!({ "service": "pkg.Echo" }),
    ];
    for (label, fields) in unavailable_rules() {
        for error_method in &error_matches {
            for fallback in &fallbacks {
                for (error_created, fallback_created) in [
                    ("2025-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
                    ("2026-01-01T00:00:00Z", "2025-01-01T00:00:00Z"),
                ] {
                    let case = format!("{label} {error_method} {fallback} {error_created}");
                    let routes = vec![
                        grpc_route_at(
                            "error",
                            error_created,
                            Some("http"),
                            Some(&["app.example.com"]),
                            json!([with_matches(
                                &fields,
                                json!([{ "method": error_method, "headers": header }])
                            )]),
                        ),
                        grpc_route_at(
                            "fallback",
                            fallback_created,
                            Some("http"),
                            Some(&["app.example.com"]),
                            json!([{ "matches": [{ "method": fallback }],
                                     "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                        ),
                    ];
                    let out = build(&h2c(), &inputs(routes));
                    let error = &route(&out, RouteKind::GrpcRoute, "error").parents[0];
                    assert!(error.accepted, "{case}: {error:?}");
                    assert!(
                        error
                            .problems
                            .iter()
                            .all(|p| !matches!(p, Problem::HeaderMatchOutranksRoute { .. })),
                        "{case}: {:?}",
                        error.problems
                    );
                    let fallback_ = &route(&out, RouteKind::GrpcRoute, "fallback").parents[0];
                    assert!(
                        fallback_.accepted && fallback_.problems.is_empty(),
                        "{case}: {fallback_:?}"
                    );
                    assert_eq!(
                        served(&out, &Call::post("/pkg.Echo/Say").with(&two)),
                        only(UNAVAILABLE),
                        "{case}"
                    );
                    assert_eq!(
                        served(&out, &Call::post("/pkg.Echo/Say")),
                        only("demo.api.8080.h2c"),
                        "{case}"
                    );
                    assert_translates(&out);
                }
            }
        }
    }
}

/// Where Sōzu cannot keep a match answered `UNAVAILABLE` in the GRPCRoute
/// order, skipping it, as a match to a backend would be, would hand the
/// calls it answers to a broader match. Its route is refused on that
/// hostname instead (`Accepted: False`, `UnsupportedValue`), its other rules
/// there with it, whatever the routes' ages: a header match naming no method
/// below a plain regex, a method named alone below a service, any two matches
/// on a route without hostnames. Refused wherever it answered one, it no
/// longer says it answers anything `UNAVAILABLE`, and a listener counts it
/// attached no more.
#[test]
fn a_match_answered_unavailable_sozu_cannot_order_refuses_its_route_on_the_hostname() {
    let two = [("version", "two")];
    let header = json!([{ "name": "version", "value": "two" }]);
    let app: Option<&[&str]> = Some(&["app.example.com"]);
    // (error route's matches, its sibling rule, the higher route's matches,
    // hostnames, a call the error rule would have answered)
    let shapes: Vec<(serde_json::Value, serde_json::Value, Option<&[&str]>, Call)> = vec![
        // A header match naming no method, below a RegularExpression.
        (
            json!([{ "headers": header.clone() }]),
            json!([{ "method": { "type": "RegularExpression", "service": "pkg\\..*" } }]),
            app,
            Call::post("/other.Svc/Say").with(&two),
        ),
        // ... below a method named alone.
        (
            json!([{ "headers": header.clone() }]),
            json!([{ "method": { "method": "Say" } }]),
            app,
            Call::post("/other.Svc/Other").with(&two),
        ),
        // A method named alone, below a service alone.
        (
            json!([{ "method": { "method": "Say" } }]),
            json!([{ "method": { "service": "pkg.Echo" } }]),
            app,
            Call::post("/other.Svc/Say"),
        ),
        // A RegularExpression below a method named alone.
        (
            json!([{ "method": { "type": "RegularExpression", "method": "S.*" } }]),
            json!([{ "method": { "method": "Say" } }]),
            app,
            Call::post("/other.Svc/Shout"),
        ),
        // No method match, below an exact method, without hostnames.
        (
            json!([]),
            json!([{ "method": { "service": "pkg.Echo", "method": "Say" } }]),
            None,
            Call::post("/other.Svc/Other"),
        ),
        // Two header matches without hostnames, which Sōzu serves first-held
        // first.
        (
            json!([{ "headers": header.clone() }]),
            json!([{ "method": { "service": "pkg.Echo", "method": "Say" },
                     "headers": header.clone() }]),
            None,
            Call::post("/other.Svc/Other").with(&two),
        ),
    ];
    for (label, fields) in unavailable_rules() {
        for (error_matches, higher, hostnames, call) in &shapes {
            for (error_created, higher_created) in [
                ("2025-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
                ("2026-01-01T00:00:00Z", "2025-01-01T00:00:00Z"),
            ] {
                let case = format!("{label} {error_matches} {higher} {error_created}");
                let routes = vec![
                    grpc_route_at(
                        "error",
                        error_created,
                        Some("http"),
                        *hostnames,
                        json!([
                            with_matches(&fields, error_matches.clone()),
                            // A sibling rule, refused with the route there.
                            { "matches": [{ "method": { "service": "pkg.Sibling", "method": "M" } }],
                              "backendRefs": [{ "name": "grpc", "port": 8080 }] }
                        ]),
                    ),
                    grpc_route_at(
                        "higher",
                        higher_created,
                        Some("http"),
                        *hostnames,
                        json!([{ "matches": higher,
                                 "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                    ),
                ];
                let out = build(&h2c(), &inputs(routes));
                let error = &route(&out, RouteKind::GrpcRoute, "error").parents[0];
                assert!(!error.accepted, "{case}: {error:?}");
                assert_eq!(error.accepted_reason, "UnsupportedValue", "{case}");
                let hostname = hostnames.map_or("*", |h| h[0]);
                assert!(
                    error.problems.iter().any(|p| matches!(p,
                        Problem::UnavailableMatchUnordered { hostname: h, .. } if h == hostname)),
                    "{case}: {:?}",
                    error.problems
                );
                assert!(
                    !error
                        .problems
                        .iter()
                        .any(|p| matches!(p, Problem::AnsweredUnavailable { .. })),
                    "{case}: {:?}",
                    error.problems
                );
                let higher_ = &route(&out, RouteKind::GrpcRoute, "higher").parents[0];
                assert!(
                    higher_.accepted && higher_.problems.is_empty(),
                    "{case}: {higher_:?}"
                );
                assert_eq!(listener(&out, "http").attached_routes, 1, "{case}");
                // Nothing of the error route is left on the hostname.
                assert!(
                    out.ir
                        .frontends
                        .iter()
                        .all(|f| f.cluster_id.as_deref() == Some("demo.api.8080.h2c")),
                    "{case}: {:?}",
                    out.ir.frontends
                );
                assert!(
                    !served(&out, call).contains(UNAVAILABLE),
                    "{case}: {}",
                    call.target
                );
                assert_translates(&out);
            }
        }
    }

    // Refused on one hostname, the route still answers `UNAVAILABLE` on
    // another, and says so; it reads `Accepted: False` all the same, and is
    // counted attached nowhere.
    for (label, fields) in unavailable_rules() {
        let case = label;
        let out = build(
            &h2c(),
            &inputs(vec![
                grpc_route_at(
                    "error",
                    "2026-01-01T00:00:00Z",
                    Some("http"),
                    Some(&["app.example.com", "other.example.com"]),
                    json!([with_matches(
                        &fields,
                        json!([{ "method": { "method": "Say" } }])
                    )]),
                ),
                grpc_route_at(
                    "higher",
                    "2025-01-01T00:00:00Z",
                    Some("http"),
                    Some(&["app.example.com"]),
                    json!([{ "matches": [{ "method": { "service": "pkg.Echo" } }],
                             "backendRefs": [{ "name": "api", "port": 8080 }] }]),
                ),
            ]),
        );
        let error = &route(&out, RouteKind::GrpcRoute, "error").parents[0];
        assert!(!error.accepted, "{case}: {error:?}");
        assert!(
            error.problems.iter().any(|p| matches!(p,
                Problem::UnavailableMatchUnordered { hostname, .. } if hostname == "app.example.com")),
            "{case}: {:?}",
            error.problems
        );
        assert!(
            error
                .problems
                .iter()
                .any(|p| matches!(p, Problem::AnsweredUnavailable { .. })),
            "{case}: {:?}",
            error.problems
        );
        let answering: Vec<&str> = out
            .ir
            .frontends
            .iter()
            .filter(|f| f.cluster_id.as_deref() == Some(UNAVAILABLE))
            .map(|f| f.hostname.as_str())
            .collect();
        assert_eq!(answering, ["other.example.com"], "{case}");
        assert_eq!(listener(&out, "http").attached_routes, 1, "{case}");
        assert_translates(&out);
    }
}

/// A match answered `UNAVAILABLE` and another route's identical match to a
/// backend contest one Sōzu route key, and the older route keeps it, as
/// between any two routes (`RouteCollision`): its calls reach the winner.
/// Beaten to every key, the newer route no longer says it answers anything
/// `UNAVAILABLE`, reads `Accepted: False`, and is counted attached by
/// neither listener its parentRef without a `sectionName` binds. The same
/// match to a backend nothing can serve either has the same effect: it is
/// folded into the older one, both answer `UNAVAILABLE` and say so, and both
/// stay counted. The claim is settled per cause: a rule beaten to its key
/// takes back its own, not that of another rule still answered so.
#[test]
fn a_match_answered_unavailable_beaten_to_its_key_no_longer_claims_it() {
    let say = Call::post("/pkg.Echo/Say");
    let missing = Problem::AnsweredUnavailable {
        cause: "none of its backendRefs can be served",
    };
    let extension = Problem::AnsweredUnavailable {
        cause: "it carries an ExtensionRef filter, which this controller does not resolve \
                and the Gateway API forbids skipping",
    };
    let reasons = |parent: &RouteParentResult| -> Vec<&str> {
        parent.problems.iter().map(Problem::reason).collect()
    };
    let ages = [
        ("2025-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
        ("2026-01-01T00:00:00Z", "2025-01-01T00:00:00Z"),
    ];
    for (error_created, other_created) in ages {
        let error_older = error_created < other_created;
        let case = format!("error older: {error_older}");
        let out = build(
            &h2c(),
            &inputs(vec![
                grpc_route_at(
                    "error",
                    error_created,
                    None,
                    Some(&["app.example.com"]),
                    echo_rule("nope"),
                ),
                grpc_route_at(
                    "served",
                    other_created,
                    None,
                    Some(&["app.example.com"]),
                    echo_rule("api"),
                ),
            ]),
        );
        let error = &route(&out, RouteKind::GrpcRoute, "error").parents[0];
        let served_ = &route(&out, RouteKind::GrpcRoute, "served").parents[0];
        assert!(!error.resolved_refs, "{case}: {error:?}");
        if error_older {
            assert!(error.accepted, "{case}: {error:?}");
            assert_eq!(
                reasons(error),
                ["ServiceNotFound", "AnsweredUnavailable"],
                "{case}"
            );
            assert!(error.problems.contains(&missing), "{case}");
            assert!(!served_.accepted, "{case}: {served_:?}");
            assert_eq!(served_.accepted_reason, "RouteCollision", "{case}");
            assert_eq!(reasons(served_), ["RouteCollision"], "{case}");
            assert_eq!(served(&out, &say), only(UNAVAILABLE), "{case}");
        } else {
            assert!(!error.accepted, "{case}: {error:?}");
            assert_eq!(error.accepted_reason, "RouteCollision", "{case}");
            assert_eq!(
                reasons(error),
                ["ServiceNotFound", "RouteCollision"],
                "{case}"
            );
            assert!(served_.accepted && served_.problems.is_empty(), "{case}");
            assert_eq!(served(&out, &say), only("demo.api.8080.h2c"), "{case}");
        }
        // The loser, attached to both listeners, is counted on neither.
        assert_eq!(listener(&out, "http").attached_routes, 1, "{case}");
        assert_eq!(listener(&out, "https").attached_routes, 1, "{case}");
        assert_translates(&out);

        // Both answered `UNAVAILABLE`: one effect, folded, never contested.
        let out = build(
            &h2c(),
            &inputs(vec![
                grpc_route_at(
                    "error",
                    error_created,
                    None,
                    Some(&["app.example.com"]),
                    echo_rule("nope"),
                ),
                grpc_route_at(
                    "also",
                    other_created,
                    None,
                    Some(&["app.example.com"]),
                    echo_rule("nope"),
                ),
            ]),
        );
        for name in ["error", "also"] {
            let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
            assert!(parent.accepted, "{case} {name}: {parent:?}");
            assert_eq!(
                reasons(parent),
                ["ServiceNotFound", "AnsweredUnavailable"],
                "{case} {name}"
            );
            assert!(parent.problems.contains(&missing), "{case} {name}");
        }
        assert_eq!(listener(&out, "http").attached_routes, 2, "{case}");
        assert_eq!(listener(&out, "https").attached_routes, 2, "{case}");
        assert_eq!(served(&out, &say), only(UNAVAILABLE), "{case}");
        assert_translates(&out);
    }

    // Per cause: the newer route's `ExtensionRef` rule loses `pkg.Echo/Say`
    // to the older route, whose backend then serves those calls, while its
    // rule to a missing Service is still answered `UNAVAILABLE` on another
    // method, and still says so.
    let out = build(
        &h2c(),
        &inputs(vec![
            grpc_route_at(
                "error",
                "2026-01-01T00:00:00Z",
                None,
                Some(&["app.example.com"]),
                json!([
                    { "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                      "filters": [{ "type": "ExtensionRef",
                                    "extensionRef": { "group": "auth.example.com",
                                                      "kind": "Policy", "name": "jwt" } }],
                      "backendRefs": [{ "name": "grpc", "port": 8080 }] },
                    { "matches": [{ "method": { "service": "pkg.Echo", "method": "Other" } }],
                      "backendRefs": [{ "name": "nope", "port": 8080 }] }
                ]),
            ),
            grpc_route_at(
                "served",
                "2025-01-01T00:00:00Z",
                None,
                Some(&["app.example.com"]),
                echo_rule("api"),
            ),
        ]),
    );
    let error = &route(&out, RouteKind::GrpcRoute, "error").parents[0];
    assert!(!error.accepted, "{error:?}");
    assert_eq!(error.accepted_reason, "RouteCollision");
    assert!(!error.problems.contains(&extension), "{:?}", error.problems);
    assert!(error.problems.contains(&missing), "{:?}", error.problems);
    assert_eq!(served(&out, &say), only("demo.api.8080.h2c"));
    assert_eq!(
        served(&out, &Call::post("/pkg.Echo/Other")),
        only(UNAVAILABLE)
    );
    assert_eq!(listener(&out, "http").attached_routes, 1);
    assert_eq!(listener(&out, "https").attached_routes, 1);
    assert_translates(&out);
}

/// A match of a rule answered `UNAVAILABLE` that cannot be programmed at all
/// — a header match on a method named alone or a `RegularExpression`, which
/// Sōzu would serve above the higher matches of its hostname, a header Sōzu
/// sets before it routes, an anchor inside a `RegularExpression` — would
/// leave the calls it answers to a broader match, of its own route or of
/// another, whatever their ages. Its route is refused instead
/// (`Accepted: False`, `UnsupportedValue`), and nothing of it is programmed.
#[test]
fn a_match_answered_unavailable_that_cannot_be_programmed_refuses_its_route() {
    let two = [("version", "two")];
    let forwarded = [("x-forwarded-for", "10.0.0.1")];
    let header = json!([{ "name": "version", "value": "two" }]);
    // (the refused match, a call it would have answered, what its report
    // names)
    let refused: Vec<(serde_json::Value, Call, &str)> = vec![
        (
            json!({ "method": { "method": "Say" }, "headers": header.clone() }),
            Call::post("/x.Y/Say").with(&two),
            "/Say",
        ),
        (
            json!({ "method": { "type": "RegularExpression", "service": "x\\..*" },
                    "headers": header.clone() }),
            Call::post("/x.Y/Say").with(&two),
            "x\\\\..*/",
        ),
        (
            json!({ "method": { "service": "x.Y", "method": "Say" },
                    "headers": [{ "name": "X-Forwarded-For", "value": "10.0.0.1" }] }),
            Call::post("/x.Y/Say").with(&forwarded),
            "X-Forwarded-For",
        ),
        (
            json!({ "method": { "type": "RegularExpression", "method": "Shout$|Say" } }),
            Call::post("/x.Y/Say"),
            "Shout$|Say",
        ),
    ];
    let catch_all = json!({ "backendRefs": [{ "name": "api", "port": 8080 }] });
    let regex_fallback = json!({
        "matches": [{ "method": { "type": "RegularExpression", "service": "x\\..*" } }],
        "backendRefs": [{ "name": "api", "port": 8080 }] });
    let app: Option<&[&str]> = Some(&["app.example.com"]);
    for (label, fields) in unavailable_rules() {
        for (refused_match, call, named) in &refused {
            // The rule's other match, refused with it.
            let error_rule = with_matches(
                &fields,
                json!([refused_match, { "method": { "service": "pkg.Echo", "method": "Ok" } }]),
            );
            // The broader match in the same route: nothing of it is served.
            let case = format!("{label} {refused_match} beside its own catch-all");
            let out = build(
                &h2c(),
                &inputs(vec![grpc_route(
                    "error",
                    Some("http"),
                    json!([error_rule.clone(), catch_all.clone()]),
                )]),
            );
            let error = &route(&out, RouteKind::GrpcRoute, "error").parents[0];
            assert_refused(error, named, &case);
            assert_eq!(error.dropped_rules.len(), 2, "{case}: both rules");
            assert_eq!(listener(&out, "http").attached_routes, 0, "{case}");
            assert!(
                out.ir.frontends.is_empty(),
                "{case}: {:?}",
                out.ir.frontends
            );
            assert_eq!(served(&out, call), only("404"), "{case}");
            assert_translates(&out);

            // The broader match in another route, a catch-all or a regex
            // fallback, of either age: the refused route leaves it the calls,
            // as any route not accepted does.
            for broader in [catch_all.clone(), regex_fallback.clone()] {
                for (error_created, other_created) in [
                    ("2025-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
                    ("2026-01-01T00:00:00Z", "2025-01-01T00:00:00Z"),
                ] {
                    let case = format!("{label} {refused_match} {broader} {error_created}");
                    let out = build(
                        &h2c(),
                        &inputs(vec![
                            grpc_route_at(
                                "error",
                                error_created,
                                Some("http"),
                                app,
                                json!([error_rule.clone()]),
                            ),
                            grpc_route_at(
                                "other",
                                other_created,
                                Some("http"),
                                app,
                                json!([broader.clone()]),
                            ),
                        ]),
                    );
                    let error = &route(&out, RouteKind::GrpcRoute, "error").parents[0];
                    assert_refused(error, named, &case);
                    let other = &route(&out, RouteKind::GrpcRoute, "other").parents[0];
                    assert!(
                        other.accepted && other.problems.is_empty(),
                        "{case}: {other:?}"
                    );
                    assert_eq!(listener(&out, "http").attached_routes, 1, "{case}");
                    assert!(
                        out.ir
                            .frontends
                            .iter()
                            .all(|f| f.cluster_id.as_deref() == Some("demo.api.8080.h2c")),
                        "{case}: {:?}",
                        out.ir.frontends
                    );
                    assert_eq!(served(&out, call), only("demo.api.8080.h2c"), "{case}");
                    assert!(
                        !served(&out, &Call::post("/pkg.Echo/Ok")).contains(UNAVAILABLE),
                        "{case}"
                    );
                    assert_translates(&out);
                }
            }
        }
    }

    // The same matches on a rule to a backend are skipped, as on an
    // HTTPRoute, and the route's other matches are served.
    for (refused_match, _, _) in &refused {
        let out = build(
            &h2c(),
            &inputs(vec![grpc_route(
                "plain",
                Some("http"),
                json!([{ "matches": [refused_match,
                                     { "method": { "service": "pkg.Echo", "method": "Ok" } }],
                         "backendRefs": [{ "name": "grpc", "port": 8080 }] }]),
            )]),
        );
        let plain = &route(&out, RouteKind::GrpcRoute, "plain").parents[0];
        assert!(plain.accepted, "{refused_match}: {plain:?}");
        assert_eq!(out.ir.frontends.len(), 1, "{refused_match}");
    }
}

/// The parent of a route refused for a match answered `UNAVAILABLE` that
/// cannot be programmed, whose report names `named`: every rule of it is
/// dropped whole, for that refusal, so it never reads `Accepted` beside
/// `PartiallyInvalid` while it serves nothing.
fn assert_refused(parent: &RouteParentResult, named: &str, case: &str) {
    assert!(!parent.accepted, "{case}: {parent:?}");
    assert_eq!(parent.accepted_reason, "UnsupportedValue", "{case}");
    assert!(!parent.dropped_rules.is_empty(), "{case}");
    assert!(
        parent
            .dropped_rules
            .iter()
            .enumerate()
            .all(|(i, d)| d.index == i
                && d.matches.is_none()
                && d.problems.iter().any(|p| matches!(p,
                Problem::UnavailableMatchRefused { refusal, .. } if refusal.contains(named)))),
        "{case}: {:?}",
        parent.dropped_rules
    );
    assert!(
        parent.problems.iter().any(|p| matches!(p,
            Problem::UnavailableMatchRefused { refusal, .. } if refusal.contains(named))),
        "{case}: {:?}",
        parent.problems
    );
    // Reported once, as the reason the route is refused, never as a match
    // skipped beside a route still served.
    assert!(
        !parent.problems.iter().any(|p| matches!(
            p,
            Problem::GrpcMethodMatchRefused { .. } | Problem::HeaderMatchRefused { .. }
        )),
        "{case}: {:?}",
        parent.problems
    );
    assert!(
        parent
            .problems
            .iter()
            .all(|p| !p.to_string().is_empty() && p.to_string().len() <= 900),
        "{case}"
    );
}

/// A route refused on a hostname reads why its match would be skipped only in
/// that refusal: however long the header values, it names the match, the route
/// it lost to and the reason.
#[test]
fn a_refused_route_reads_the_reason_whatever_the_length_of_the_header_values() {
    let rule = |header: &str, value: &str, service: &str| {
        json!([{ "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" },
                               "headers": [{ "name": header, "value": value }] }],
                 "backendRefs": [{ "name": service, "port": 8080 }] }])
    };
    for length in [20, 120, 300, 1000, 4096] {
        let value = "v".repeat(length);
        let at = |name, created, rules| {
            grpc_route_at(
                name,
                created,
                Some("http"),
                Some(&["app.example.com"]),
                rules,
            )
        };
        let out = build(
            &h2c(),
            &inputs(vec![
                at("winner", "2025-01-01T00:00:00Z", rule("a", &value, "api")),
                at("error", "2026-01-01T00:00:00Z", rule("b", &value, "nope")),
            ]),
        );
        let problems = &route(&out, RouteKind::GrpcRoute, "error").parents[0].problems;
        let message = problems
            .iter()
            .find(|p| matches!(p, Problem::UnavailableMatchUnordered { .. }))
            .unwrap_or_else(|| panic!("{length}: {problems:?}"))
            .to_string();
        assert!(message.len() <= 900, "{length}: {message}");
        for expected in [
            "this route is not served on app.example.com",
            "the header match POST exact /pkg.Echo/Say",
            "GRPCRoute demo/winner",
            "Sōzu serves the first matching path regex that names it, in the order it holds them",
            "the match was skipped on that hostname)",
        ] {
            assert!(
                message.contains(expected),
                "{length}: {expected:?} in {message}"
            );
        }
    }
}

/// A route refused on a hostname takes its other matches with it, so the
/// matches they had skipped come back, and can in turn skip a match answered
/// `UNAVAILABLE` there: each refusal settles the hostname again. On a route
/// without hostnames, where any two matches one call can meet are settled by
/// Sōzu's order, a chain of such routes refuses one more route each round;
/// past three rounds, every route answering `UNAVAILABLE` on that hostname is
/// refused, even one no match skips.
#[test]
fn refusals_that_bring_about_others_settle_in_bounded_rounds() {
    let exact = |service: &str, method: &str| {
        json!({ "matches": [{ "method": { "service": service, "method": method } }],
                "backendRefs": [{ "name": "api", "port": 8080 }] })
    };
    let service = |service: &str| {
        json!({ "matches": [{ "method": { "service": service } }],
                "backendRefs": [{ "name": "grpc", "port": 8080 }] })
    };
    let missing = |matches: serde_json::Value| json!({ "matches": matches, "backendRefs": [{ "name": "nope", "port": 8080 }] });
    let regex = |service: &str, method: &str| {
        json!([{ "method": { "type": "RegularExpression", "service": service,
                             "method": method } }])
    };
    // `r1`'s catch-all is skipped below its exact `a/m1`, which skips `s1`'s
    // service `a`; refused, `r1` gives `s1` back, which skips `r2`'s regex
    // under `a`; and so on down to `r4`. `r5` meets nothing.
    let chain = [
        ("r1", json!([exact("a", "m1"), missing(json!([]))])),
        ("s1", json!([service("a")])),
        ("r2", json!([missing(regex("a", "m2")), exact("b", "n1")])),
        ("s2", json!([service("b")])),
        ("r3", json!([missing(regex("b", "n2")), exact("c", "o1")])),
        ("s3", json!([service("c")])),
        ("r4", json!([missing(regex("c", "o2"))])),
        ("r5", json!([missing(regex("zz", "q"))])),
    ];
    let routes = chain
        .iter()
        .enumerate()
        .map(|(i, (name, rules))| {
            grpc_route_at(
                name,
                &format!("2025-01-0{}T00:00:00Z", i + 1),
                Some("http"),
                None,
                rules.clone(),
            )
        })
        .collect();
    let out = build(&h2c(), &inputs(routes));
    // Refused where it had every match it answered UNAVAILABLE, a route
    // answers nothing UNAVAILABLE any more, and says only why it serves
    // nothing (and what its backend lacks).
    let cause = |name: &str| -> String {
        let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
        assert!(!parent.accepted, "{name}: {parent:?}");
        assert_eq!(parent.accepted_reason, "UnsupportedValue", "{name}");
        match &parent.problems[..] {
            [Problem::ServiceNotFound { service }, Problem::UnavailableMatchUnordered { hostname, cause }]
                if service == "nope" && hostname == "*" =>
            {
                cause.clone()
            }
            other => panic!("{name}: {other:?}"),
        }
    };
    // The first three are refused for the skip each round finds.
    for name in ["r1", "r2", "r3"] {
        assert!(cause(name).contains("was skipped"), "{name}");
    }
    // The third round still finds one: every route answering UNAVAILABLE
    // there is refused, `r5` included.
    for name in ["r4", "r5"] {
        assert!(cause(name).contains("3 rounds over"), "{name}");
    }
    for name in ["s1", "s2", "s3"] {
        let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
        assert!(
            parent.accepted && parent.problems.is_empty(),
            "{name}: {parent:?}"
        );
    }
    // Only the routes still Accepted count as attached.
    assert_eq!(listener(&out, "http").attached_routes, 3);
    assert_eq!(listener(&out, "https").attached_routes, 0);
    let mut paths: Vec<&ir::PathMatch> = out.ir.frontends.iter().map(|f| &f.path).collect();
    paths.sort();
    paths.dedup();
    assert_eq!(
        paths,
        [
            &ir::PathMatch::Prefix("/a".into()),
            &ir::PathMatch::Prefix("/b".into()),
            &ir::PathMatch::Prefix("/c".into())
        ]
    );
    assert_translates(&out);
}

#[test]
fn across_gateways_sharing_an_address_the_http_route_order_ranks_a_grpc_regex() {
    // Two Gateways on port 80 share Sōzu's HTTP listener, so an HTTPRoute of
    // one and a GRPCRoute of the other meet on one Sōzu hostname: no listener
    // of either is shared, so neither is refused, and between them the
    // HTTPRoute order stays, in which a regex ranks below every header match.
    let other_gw: Gateway = from_json(json!({
        "metadata": { "name": "other", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 }
        ]}
    }));
    let http: HttpRoute = from_json(json!({
        "metadata": { "name": "web", "namespace": "demo",
                      "creationTimestamp": "2025-01-01T00:00:00Z" },
        "spec": {
            "parentRefs": [{ "name": "other" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "matches": [{ "headers": [{ "name": "version", "value": "two" }] }],
                        "backendRefs": [{ "name": "api", "port": 8080 }] }]
        }
    }));
    let mut inputs = inputs(vec![grpc_route(
        "echo",
        Some("http"),
        json!([{ "matches": [{ "method": { "method": "Say" } }],
                 "backendRefs": [{ "name": "grpc", "port": 8080 }] }]),
    )]);
    inputs.gateways = arcs(vec![gateway(), other_gw]);
    inputs.http_routes = arcs(vec![http]);
    let out = build(&h2c(), &inputs);
    let web = &route(&out, RouteKind::HttpRoute, "web").parents[0];
    assert!(web.accepted && web.problems.is_empty(), "{web:?}");
    let echo = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(echo.accepted && echo.problems.is_empty(), "{echo:?}");
    assert_eq!(out.ir.frontends.len(), 2);
}

/// Codex's shape: `pkg.Echo/Say` to one backend, the whole `pkg.Echo`
/// service to another, on one hostname, added in either order. Both are
/// programmed, and `Say` reaches its own backend in every order Sōzu may hold
/// the two — a fresh batch, an incremental add, a worker forked again.
#[test]
fn a_service_wide_match_never_takes_an_exact_methods_calls() {
    let say = json!({ "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                      "backendRefs": [{ "name": "grpc", "port": 8080 }] });
    let service = json!({ "matches": [{ "method": { "service": "pkg.Echo" } }],
                          "backendRefs": [{ "name": "api", "port": 8080 }] });
    for (first, second) in [(say.clone(), service.clone()), (service, say)] {
        let routes = vec![
            grpc_route_at(
                "a",
                "2025-01-01T00:00:00Z",
                Some("http"),
                Some(&["app.example.com"]),
                json!([first]),
            ),
            grpc_route_at(
                "b",
                "2026-01-01T00:00:00Z",
                Some("http"),
                Some(&["app.example.com"]),
                json!([second]),
            ),
        ];
        let out = build(&h2c(), &inputs(routes));
        for name in ["a", "b"] {
            let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
            assert!(parent.accepted && parent.problems.is_empty(), "{parent:?}");
        }
        let exact = out
            .ir
            .frontends
            .iter()
            .find(|f| matches!(f.path, ir::PathMatch::Exact(_)))
            .expect("the exact match");
        assert_eq!(exact.method.as_deref(), Some("POST"));
        assert_eq!(
            served(&out, &Call::post("/pkg.Echo/Say")),
            only("demo.grpc.8080")
        );
        assert_eq!(
            served(&out, &Call::post("/pkg.Echo/Other")),
            only("demo.api.8080.h2c")
        );
        assert_translates(&out);
    }
}

/// Plain matches the GRPCRoute order ranks but Sōzu would serve by the order
/// it holds them in: the lower one is skipped and reported, and the calls
/// both match keep reaching the higher one in every order.
#[test]
fn plain_matches_sozu_cannot_order_skip_the_lower_one() {
    let rule = |method: serde_json::Value, backend: &str| json!({ "matches": [{ "method": method }], "backendRefs": [{ "name": backend, "port": 8080 }] });
    let service = json!({ "service": "pkg.Echo" });
    let method_alone = json!({ "method": "Say" });
    let regex = json!({ "type": "RegularExpression", "service": "pkg\\..*" });
    let other_regex = json!({ "type": "RegularExpression", "method": "S.*" });
    let exact = json!({ "service": "pkg.Echo", "method": "Say" });
    for (higher, lower, skipped, call, backend) in [
        // A service alone outranks a method alone; two method-less regexes.
        (
            service.clone(),
            method_alone.clone(),
            "exact */Say",
            "/pkg.Echo/Say",
            "demo.grpc.8080",
        ),
        // An Exact match outranks a RegularExpression.
        (
            service.clone(),
            regex.clone(),
            "regex pkg\\..*/*",
            "/pkg.Echo/Say",
            "demo.grpc.8080",
        ),
        (
            method_alone.clone(),
            other_regex.clone(),
            "regex */S.*",
            "/x/Say",
            "demo.grpc.8080",
        ),
        // Two RegularExpressions: the earlier rule.
        (
            regex.clone(),
            other_regex.clone(),
            "regex */S.*",
            "/pkg.Echo/Say",
            "demo.grpc.8080",
        ),
    ] {
        let out = build(
            &h2c(),
            &inputs(vec![grpc_route(
                "echo",
                Some("http"),
                json!([rule(higher.clone(), "grpc"), rule(lower.clone(), "api")]),
            )]),
        );
        let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
        assert!(parent.accepted, "{parent:?}");
        assert!(
            matches!(
                &parent.problems[..],
                [Problem::GrpcMatchUnordered { method_match, route, .. }]
                    if method_match == skipped && route.starts_with("GRPCRoute demo/echo (")
            ),
            "{higher} {lower}: {:?}",
            parent.problems
        );
        assert_eq!(out.ir.frontends.len(), 1, "{higher} {lower}");
        assert_eq!(
            served(&out, &Call::post(call)),
            only(backend),
            "{higher} {lower}"
        );
    }

    // What Sōzu orders on its own is kept: an exact service and method over
    // a method alone or a regex (it names `POST`), anything over the root.
    for (higher, lower) in [
        (exact.clone(), method_alone.clone()),
        (exact.clone(), regex.clone()),
        (method_alone.clone(), json!({})),
        (regex.clone(), json!({})),
        (service.clone(), json!({})),
    ] {
        let lower_rule = if lower == json!({}) {
            json!({ "backendRefs": [{ "name": "api", "port": 8080 }] })
        } else {
            rule(lower.clone(), "api")
        };
        let out = build(
            &h2c(),
            &inputs(vec![grpc_route(
                "echo",
                Some("http"),
                json!([rule(higher.clone(), "grpc"), lower_rule]),
            )]),
        );
        let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
        assert!(
            parent.problems.is_empty(),
            "{higher} {lower}: {:?}",
            parent.problems
        );
        assert_eq!(out.ir.frontends.len(), 2);
        assert_eq!(
            served(&out, &Call::post("/pkg.Echo/Say")),
            only("demo.grpc.8080"),
            "{higher} {lower}"
        );
    }

    // Matches no call can meet, or to one backend, are never weighed.
    for (a, b, same) in [
        (method_alone.clone(), json!({ "method": "Shout" }), false),
        (
            json!({ "service": "pkg.Other" }),
            json!({ "type": "RegularExpression", "service": "pkg\\.E.*" }),
            false,
        ),
        (
            method_alone.clone(),
            json!({ "type": "RegularExpression", "method": "Shout" }),
            false,
        ),
        (service.clone(), method_alone.clone(), true),
    ] {
        let out = build(
            &h2c(),
            &inputs(vec![grpc_route(
                "echo",
                Some("http"),
                json!([
                    rule(a.clone(), "grpc"),
                    rule(b.clone(), if same { "grpc" } else { "api" })
                ]),
            )]),
        );
        let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
        assert!(parent.problems.is_empty(), "{a} {b}: {:?}", parent.problems);
        assert_eq!(out.ir.frontends.len(), 2, "{a} {b}");
    }
}

/// On a route without hostnames Sōzu serves the first matching rule it
/// holds: two plain matches one call can meet, to different backends, are
/// never both programmed — not even an exact method beside a catch-all.
#[test]
fn hostname_less_plain_matches_one_call_can_meet_are_not_both_programmed() {
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route_at(
            "echo",
            "2026-01-01T00:00:00Z",
            Some("http"),
            None,
            json!([
                { "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                  "backendRefs": [{ "name": "grpc", "port": 8080 }] },
                { "matches": [{ "method": { "service": "pkg.Echo", "method": "Shout" } }],
                  "backendRefs": [{ "name": "api", "port": 8080 }] },
                { "matches": [{ "method": { "service": "pkg.Echo" } }],
                  "backendRefs": [{ "name": "api", "port": 8080 }] },
                { "backendRefs": [{ "name": "api", "port": 8080 }] }
            ]),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted);
    let skipped: Vec<&str> = parent
        .problems
        .iter()
        .map(|p| match p {
            Problem::GrpcMatchUnordered {
                method_match,
                hostname,
                ..
            } => {
                assert_eq!(hostname, "*");
                method_match.as_str()
            }
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(skipped, ["exact pkg.Echo/*", "any method"]);
    let held: Vec<&ir::Frontend> = out.ir.frontends.iter().collect();
    assert_eq!(held.len(), 2, "the two exact methods, disjoint");
    assert_eq!(
        served(&out, &Call::post("/pkg.Echo/Say")),
        only("demo.grpc.8080")
    );
    assert_eq!(
        served(&out, &Call::post("/pkg.Echo/Shout")),
        only("demo.api.8080.h2c")
    );
}

/// Past the per-hostname bound, method-alone and RegularExpression matches
/// are skipped newest first, and say so.
#[test]
fn grpc_regex_matches_stop_at_a_per_hostname_limit() {
    let methods: Vec<serde_json::Value> = (0..=MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME)
        .map(|i| json!({ "method": { "method": format!("M{i}") } }))
        .collect();
    let (first, last) = methods.split_at(MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME);
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([
                { "matches": first, "backendRefs": [{ "name": "grpc", "port": 8080 }] },
                { "matches": last, "backendRefs": [{ "name": "grpc", "port": 8080 }] }
            ]),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert_eq!(
        parent.problems,
        [Problem::GrpcRegexMatchLimit {
            hostname: "app.example.com".into(),
            limit: MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME,
        }]
    );
    assert_eq!(out.ir.frontends.len(), MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME);

    // One past the bound answered UNAVAILABLE is not dropped: its route is
    // refused on the hostname.
    let out = build(
        &h2c(),
        &inputs(vec![
            grpc_route(
                "echo",
                Some("http"),
                json!([{ "matches": first, "backendRefs": [{ "name": "grpc", "port": 8080 }] }]),
            ),
            grpc_route_at(
                "late",
                "2026-01-01T00:00:00Z",
                Some("http"),
                Some(&["app.example.com"]),
                json!([{ "matches": last, "backendRefs": [{ "name": "nope", "port": 8080 }] }]),
            ),
        ]),
    );
    let late = &route(&out, RouteKind::GrpcRoute, "late").parents[0];
    assert_eq!(late.accepted_reason, "UnsupportedValue");
    assert!(
        matches!(
            &late.problems[..],
            [.., Problem::UnavailableMatchUnordered { cause, .. }] if cause.contains("more than 64")
        ),
        "{:?}",
        late.problems
    );
    assert!(route(&out, RouteKind::GrpcRoute, "echo").parents[0]
        .problems
        .is_empty());
    assert_eq!(out.ir.frontends.len(), MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME);
    assert!(!out
        .ir
        .frontends
        .iter()
        .any(|f| f.cluster_id.as_deref() == Some(UNAVAILABLE)));
}

/// Every report is an Event note, which the apiserver refuses past 1 kB and
/// the controller never retries: legal names at their longest (a GRPCRoute
/// service, method or regex takes 1024 characters, a route name 253, a
/// listener name and a hostname 253) never push one past it, nor does a cut
/// ever split a multi-byte character.
#[test]
fn reports_built_from_the_longest_legal_names_fit_an_event_note() {
    let long_service = format!("pkg.{}", "s".repeat(1020));
    let long_method = "M".repeat(1024);
    // 1023 bytes of three-byte characters.
    let wide = "日".repeat(341);
    let fits = |out: &BuildOutput, kind: RouteKind, name: &str, expected: &[&str]| {
        let problems = &route(out, kind, name).parents[0].problems;
        let reasons: Vec<&str> = problems.iter().map(Problem::reason).collect();
        for reason in expected {
            assert!(reasons.contains(reason), "{reason} in {reasons:?}");
        }
        for problem in problems {
            let note = problem.to_string();
            assert!(
                note.len() <= 900,
                "{}: {} bytes",
                problem.reason(),
                note.len()
            );
        }
    };

    // A long method named alone below a long service, two regexes Sōzu
    // cannot hold (an anchor between its slashes, an open group), in wide
    // characters.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([
                { "matches": [{ "method": { "service": long_service } }],
                  "backendRefs": [{ "name": "grpc", "port": 8080 }] },
                { "matches": [{ "method": { "method": long_method } }],
                  "backendRefs": [{ "name": "api", "port": 8080 }] },
                { "matches": [
                    { "method": { "type": "RegularExpression",
                                  "service": format!("{wide}^"), "method": wide } },
                    { "method": { "type": "RegularExpression",
                                  "service": format!("({wide}"), "method": wide } }
                  ],
                  "backendRefs": [{ "name": "api", "port": 8080 }] }
            ]),
        )]),
    );
    fits(
        &out,
        RouteKind::GrpcRoute,
        "echo",
        &["GrpcMatchUnordered", "GrpcMethodMatchRefused"],
    );

    // The same method answered UNAVAILABLE: its route is refused there.
    let out = build(
        &h2c(),
        &inputs(vec![
            grpc_route(
                "echo",
                Some("http"),
                json!([{ "matches": [{ "method": { "service": long_service } }],
                         "backendRefs": [{ "name": "grpc", "port": 8080 }] }]),
            ),
            grpc_route_at(
                &"e".repeat(253),
                "2026-01-01T00:00:00Z",
                Some("http"),
                Some(&["app.example.com"]),
                json!([{ "matches": [{ "method": { "method": long_method } }],
                         "backendRefs": [{ "name": "nope", "port": 8080 }] }]),
            ),
        ]),
    );
    fits(
        &out,
        RouteKind::GrpcRoute,
        &"e".repeat(253),
        &["UnavailableMatchUnordered"],
    );

    // A long method named alone with a header match, and a regex holding an
    // anchor in wide characters, both answered UNAVAILABLE: the route serves
    // nothing.
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "refused",
            Some("http"),
            json!([{ "matches": [
                        { "method": { "method": long_method },
                          "headers": [{ "name": "version", "value": "two" }] },
                        { "method": { "type": "RegularExpression",
                                      "service": format!("{wide}^"), "method": wide } }
                     ],
                     "backendRefs": [{ "name": "nope", "port": 8080 }] }]),
        )]),
    );
    fits(
        &out,
        RouteKind::GrpcRoute,
        "refused",
        &["UnavailableMatchRefused"],
    );
    let refusals: Vec<String> = route(&out, RouteKind::GrpcRoute, "refused").parents[0]
        .problems
        .iter()
        .filter(|p| p.reason() == "UnavailableMatchRefused")
        .map(Problem::to_string)
        .collect();
    assert_eq!(refusals.len(), 2, "{refusals:?}");
    // Each long piece is clipped, never the end of the message.
    assert!(
        refusals.iter().all(|r| r.ends_with("to a broader match")),
        "{refusals:?}"
    );

    // An HTTPRoute and a GRPCRoute with the longest names, on a listener and
    // a hostname as long as they can be.
    let label = "h".repeat(63);
    let hostname = format!("{label}.{label}.{label}.{}", "h".repeat(61));
    let listener = "l".repeat(253);
    let mut inputs = inputs(vec![grpc_route_at(
        "echo",
        "2026-01-01T00:00:00Z",
        Some(&listener),
        Some(&[hostname.as_str()]),
        echo_rule("grpc"),
    )]);
    inputs.gateways = arcs(vec![from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": listener, "protocol": "HTTP", "port": 80 }
        ]}
    }))]);
    let mut web = http_route(
        "web",
        "2025-01-01T00:00:00Z",
        Some(&listener),
        Some(&[hostname.as_str()]),
    );
    web.metadata.name = Some("w".repeat(253));
    inputs.http_routes = arcs(vec![web]);
    let out = build(&h2c(), &inputs);
    fits(&out, RouteKind::GrpcRoute, "echo", &["RouteKindConflict"]);
}

/// `gw` with its HTTP listener alone, so the requests below carry no
/// certificate.
fn http_gateway() -> Gateway {
    from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 }
        ]}
    }))
}

#[test]
fn grpc_route_translates_to_requests() {
    let echo = grpc_route(
        "echo",
        None,
        json!([
            {
                "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                "filters": [{ "type": "RequestHeaderModifier",
                    "requestHeaderModifier": { "set": [{ "name": "X-Tenant", "value": "a" }] } }],
                "backendRefs": [{ "name": "grpc", "port": 8080 }]
            },
            {
                "matches": [
                    { "method": { "service": "pkg.Other" },
                      "headers": [{ "name": "version", "value": "two" }] },
                    { "method": { "method": "Health" } },
                    { "method": { "type": "RegularExpression",
                                  "service": "^pkg\\.v[0-9]+\\.Echo$", "method": "Say|Shout" } }
                ],
                "backendRefs": [{ "name": "api", "port": 8080 }]
            }
        ]),
    );
    let mut inputs = inputs(vec![echo]);
    inputs.gateways = arcs(vec![http_gateway()]);
    let out = build(&h2c(), &inputs);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.problems.is_empty(), "{:?}", parent.problems);
    let requests = sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("translates");
    insta::assert_json_snapshot!(requests);
}

#[test]
fn a_port_declaring_h2c_moves_a_grpc_route_onto_its_own_cluster() {
    // `api` gains `kubernetes.io/h2c`: the GRPCRoute leaves the `.h2c`
    // cluster for the port's own, HTTP/2 now, and the `.h2c` one goes once
    // nothing routes to it — its frontend re-pointed before.
    let build_with = |app_protocol: Option<&str>| {
        let mut inputs = inputs(vec![grpc_route("echo", None, echo_rule("api"))]);
        inputs.gateways = arcs(vec![http_gateway()]);
        inputs.services = arcs(vec![service("demo", "api", app_protocol)]);
        inputs.endpointslices = arcs(vec![slice("demo", "api", "10.0.0.2")]);
        build(&h2c(), &inputs).ir
    };
    let before = build_with(None);
    let after = build_with(Some("kubernetes.io/h2c"));
    assert_eq!(
        before.frontends[0].cluster_id.as_deref(),
        Some("demo.api.8080.h2c")
    );
    assert_eq!(
        after.frontends[0].cluster_id.as_deref(),
        Some("demo.api.8080")
    );
    let requests = sozu_gw_translator::reconcile(&before, &after).expect("translates");
    insta::assert_json_snapshot!(requests);
    let back = sozu_gw_translator::reconcile(&after, &before).expect("translates");
    assert_eq!(back.len(), requests.len(), "the same moves, the other way");
    assert!(sozu_gw_translator::reconcile(&after, &after)
        .expect("translates")
        .is_empty());
}

// ---------------------------------------------------------------------------
// A model of Sōzu 2.3.7's selection among the frontends of one hostname
// (`select_tree_rule` / `select_listed_rule`, `lib/src/router/mod.rs`), the
// one `header_matches.rs` checks against Sōzu's measured precedence, cut to
// what a gRPC call exercises: every order it may hold them in is replayed.
// ---------------------------------------------------------------------------

/// One gRPC call: always a `POST`, to `/service/method`, with headers.
struct Call<'a> {
    target: &'a str,
    headers: &'a [(&'a str, &'a str)],
}

impl<'a> Call<'a> {
    fn post(target: &'a str) -> Self {
        Call {
            target,
            headers: &[],
        }
    }

    fn with(self, headers: &'a [(&'a str, &'a str)]) -> Self {
        Call { headers, ..self }
    }
}

fn anchored(pattern: &str) -> regex::bytes::Regex {
    regex::bytes::Regex::new(&format!("\\A(?:{pattern})\\z")).expect("a regex Sōzu compiles")
}

/// `PathRule::matches`: a prefix's length, `None` for a regex; `REGEX_PATH`
/// tests the path before its first `?`.
fn path_result(f: &ir::Frontend, target: &str) -> Option<Option<usize>> {
    match f.sozu_rule() {
        ir::SozuPathRule::Prefix(prefix) => {
            target.starts_with(&prefix).then_some(Some(prefix.len()))
        }
        ir::SozuPathRule::Regex(pattern) => anchored(&pattern)
            .is_match(target.as_bytes())
            .then_some(None),
        ir::SozuPathRule::RegexPath(pattern) => anchored(&pattern)
            .is_match(target.split('?').next().unwrap_or(target).as_bytes())
            .then_some(None),
    }
}

/// `MethodRule::matches` for a `POST`: `None` when it excludes the rule, else
/// whether it names the method.
fn method_result(f: &ir::Frontend) -> Option<bool> {
    match f.method.as_deref() {
        None => Some(false),
        Some(method) => (method == "POST").then_some(true),
    }
}

fn headers_hold(f: &ir::Frontend, headers: &[(&str, &str)]) -> bool {
    f.header_matches.iter().all(|m| {
        headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&m.name))
            .is_some_and(|(_, value)| match &m.kind {
                ir::HeaderMatchKind::Exact(expected) => value == expected,
                ir::HeaderMatchKind::Regex(pattern) => anchored(pattern).is_match(value.as_bytes()),
            })
    })
}

/// `TreeSelection::offer`.
#[derive(Default)]
struct TreeSelection<'a> {
    prefix_length: usize,
    matched: Option<&'a ir::Frontend>,
    exact: bool,
}

impl<'a> TreeSelection<'a> {
    fn offer(
        &mut self,
        prefix: Option<usize>,
        method_equals: bool,
        len: usize,
        f: &'a ir::Frontend,
    ) {
        match prefix {
            None if method_equals => {
                self.matched = Some(f);
                self.exact = true;
            }
            None => {
                self.prefix_length = len;
                self.matched = Some(f);
            }
            Some(size) if size >= self.prefix_length => {
                self.prefix_length = size;
                self.matched = Some(f);
            }
            Some(_) => {}
        }
    }
}

/// What Sōzu serves `call` with among one hostname's frontends held in
/// `order`.
fn sozu_selects<'a>(order: &[&'a ir::Frontend], call: &Call) -> Option<&'a ir::Frontend> {
    let matches =
        |f: &ir::Frontend| path_result(f, call.target).is_some() && method_result(f).is_some();
    if order.first().is_some_and(|f| f.hostname == "*") {
        let mut unpredicated = None;
        for f in order.iter().copied().filter(|f| matches(f)) {
            if f.header_matches.is_empty() {
                unpredicated = unpredicated.or(Some(f));
            } else if headers_hold(f, call.headers) {
                return Some(f);
            }
        }
        return unpredicated;
    }
    let mut predicated = TreeSelection::default();
    let mut unpredicated = TreeSelection::default();
    for f in order.iter().copied().filter(|f| matches(f)) {
        let class = if f.header_matches.is_empty() {
            &mut unpredicated
        } else if headers_hold(f, call.headers) {
            &mut predicated
        } else {
            continue;
        };
        if class.exact {
            continue;
        }
        let prefix = path_result(f, call.target).expect("matched above");
        let method_equals = method_result(f).expect("matched above");
        class.offer(prefix, method_equals, call.target.len(), f);
        if predicated.exact {
            break;
        }
    }
    predicated.matched.or(unpredicated.matched)
}

/// Every order of `items` (Heap's algorithm).
fn permutations<T: Copy>(items: &[T]) -> Vec<Vec<T>> {
    fn heap<T: Copy>(k: usize, items: &mut Vec<T>, out: &mut Vec<Vec<T>>) {
        if k <= 1 {
            out.push(items.clone());
            return;
        }
        for i in 0..k {
            heap(k - 1, items, out);
            let j = if k.is_multiple_of(2) { i } else { 0 };
            items.swap(j, k - 1);
        }
    }
    let mut items = items.to_vec();
    let mut out = Vec::new();
    heap(items.len(), &mut items, &mut out);
    out
}

/// The backends Sōzu serves `call` with on the HTTP listener, on the
/// hostname the frontends carry, across every order it may hold them in:
/// a fresh batch, an incremental add and a worker forked again among them.
fn served(out: &BuildOutput, call: &Call) -> BTreeSet<String> {
    let frontends: Vec<&ir::Frontend> = out.ir.frontends.iter().filter(|f| !f.tls).collect();
    let hostnames: BTreeSet<&str> = frontends.iter().map(|f| f.hostname.as_str()).collect();
    assert!(hostnames.len() <= 1, "one hostname: {hostnames:?}");
    let matching: Vec<&ir::Frontend> = frontends
        .into_iter()
        .filter(|f| path_result(f, call.target).is_some() && method_result(f).is_some())
        .collect();
    assert!(matching.len() <= 8, "{} matching frontends", matching.len());
    permutations(&matching)
        .iter()
        .map(|order| {
            sozu_selects(order, call)
                .and_then(|f| f.cluster_id.clone())
                .unwrap_or_else(|| "404".to_string())
        })
        .collect()
}

fn only(backend: &str) -> BTreeSet<String> {
    BTreeSet::from([backend.to_string()])
}

/// The IR translates (one bad frontend fails every reconcile) and is a fixed
/// point of the diff.
fn assert_translates(out: &BuildOutput) {
    sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("translates");
    assert!(sozu_gw_translator::reconcile(&out.ir, &out.ir)
        .expect("translates")
        .is_empty());
}

/// Of several header matches naming one header, in any case, only the first
/// counts, the GRPCRoute API says as the HTTPRoute one does: a later entry of
/// a type this build does not know is ignored with the rest of it, before
/// any type is looked at. A first entry of such a type rejects the route,
/// its other rules and matches still programmed.
#[test]
fn only_the_first_header_match_naming_a_header_is_read_for_its_type() {
    let ok = json!({ "matches": [{ "method": { "service": "pkg.Echo", "method": "Ok" } }],
                     "backendRefs": [{ "name": "grpc", "port": 8080 }] });
    let shadowed = grpc_route(
        "shadowed",
        Some("http"),
        json!([{
            "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" },
                          "headers": [
                              { "name": "version", "value": "two" },
                              { "name": "Version", "type": "AFutureMatchType", "value": "x" }
                          ] }],
            "backendRefs": [{ "name": "grpc", "port": 8080 }]
        }, ok.clone()]),
    );
    let out = build(&h2c(), &inputs(vec![shadowed]));
    let parent = &route(&out, RouteKind::GrpcRoute, "shadowed").parents[0];
    assert!(
        parent.accepted && parent.problems.is_empty() && parent.dropped_rules.is_empty(),
        "{parent:?}"
    );
    let say = out
        .ir
        .frontends
        .iter()
        .find(|f| f.path == ir::PathMatch::Exact("/pkg.Echo/Say".into()))
        .expect("the match is served");
    assert_eq!(
        say.header_matches,
        [ir::HeaderMatch {
            name: "version".into(),
            kind: ir::HeaderMatchKind::Exact("two".into()),
        }]
    );

    let first = grpc_route(
        "first",
        Some("http"),
        json!([{
            "matches": [
                { "method": { "service": "pkg.Echo", "method": "Say" },
                  "headers": [
                      { "name": "Version", "type": "AFutureMatchType", "value": "x" },
                      { "name": "version", "value": "two" }
                  ] },
                { "method": { "service": "pkg.Echo", "method": "Shout" } }
            ],
            "backendRefs": [{ "name": "grpc", "port": 8080 }]
        }, ok]),
    );
    let out = build(&h2c(), &inputs(vec![first]));
    let parent = &route(&out, RouteKind::GrpcRoute, "first").parents[0];
    assert!(!parent.accepted, "{parent:?}");
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert!(
        matches!(parent.dropped_rules.as_slice(),
            [d] if d.index == 0 && d.matches == Some(vec![0]) && d.unknown_value
                && matches!(d.problems.as_slice(),
                    [Problem::HeaderMatchRefused { header, .. }] if header == "Version")),
        "{:?}",
        parent.dropped_rules
    );
    assert_eq!(out.ir.frontends.len(), 2, "{:?}", out.ir.frontends);
}

/// A name more than one label under an HTTPS wildcard listener is beyond the
/// listener's certificate, as for an HTTPRoute: it is withheld and reported
/// (`HostnameWithoutCertificate`), never served with Sōzu's default
/// certificate, and a GRPCRoute left with nothing else is not attached there.
#[test]
fn a_grpc_route_deep_name_on_an_https_wildcard_listener_needs_a_certificate() {
    let mut inputs = inputs(vec![grpc_route_at(
        "echo",
        "2026-01-01T00:00:00Z",
        Some("https"),
        Some(&["a.b.example.com", "c.example.com"]),
        echo_rule("grpc"),
    )]);
    inputs.gateways = arcs(vec![from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "https", "protocol": "HTTPS", "port": 443, "hostname": "*.example.com",
              "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
        ]}
    }))]);
    let out = build(&h2c(), &inputs);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted, "the one-label name is served: {parent:?}");
    assert_eq!(
        parent.problems,
        [Problem::HostnameWithoutCertificate {
            hostname: "a.b.example.com".into(),
            listener: "https".into(),
        }]
    );
    let hosts: Vec<&str> = out
        .ir
        .frontends
        .iter()
        .map(|f| f.hostname.as_str())
        .collect();
    assert_eq!(hosts, ["c.example.com"]);
    assert!(out.ir.frontends.iter().all(|f| f.tls));

    // The deep name alone: nothing attached, and the reason is the cause.
    let mut alone = inputs;
    alone.grpc_routes = arcs(vec![grpc_route_at(
        "echo",
        "2026-01-01T00:00:00Z",
        Some("https"),
        Some(&["a.b.example.com"]),
        echo_rule("grpc"),
    )]);
    let out = build(&h2c(), &alone);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "HostnameWithoutCertificate");
    assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
    assert_eq!(listener(&out, "https").attached_routes, 0);
}

/// On an HTTPS listener without a hostname, a GRPCRoute's names no
/// certificate covers are served and reported, as an HTTPRoute's are.
#[test]
fn a_grpc_route_name_served_with_the_default_certificate_is_reported() {
    let mut inputs = inputs(vec![grpc_route_at(
        "echo",
        "2026-01-01T00:00:00Z",
        Some("https"),
        Some(&["app.example.com", "uncovered.example.org"]),
        echo_rule("grpc"),
    )]);
    inputs.gateways = arcs(vec![from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "https", "protocol": "HTTPS", "port": 443,
              "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
        ]}
    }))]);
    let out = build(&h2c(), &inputs);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted, "{parent:?}");
    assert_eq!(
        parent.problems,
        [Problem::DefaultCertificateServed {
            hostnames: vec!["uncovered.example.org".into()],
            listener: "https".into(),
        }]
    );
    assert_eq!(out.ir.frontends.len(), 2, "{:?}", out.ir.frontends);
}

/// Only the names still served once the frontends are arbitrated are
/// reported: on a hostname the route is refused on, or whose every match an
/// older route took, nothing of it is answered with any certificate. `error`
/// answers a method alone `UNAVAILABLE`, which `higher`'s service alone makes
/// Sōzu unable to order; `late` asks for the very match of `first`.
#[test]
fn a_name_arbitration_leaves_unserved_is_not_reported_with_the_default_certificate() {
    let on = |name: &str, created: &str, hostnames: &[&str], rules| {
        grpc_route_at(name, created, Some("https"), Some(hostnames), rules)
    };
    let mut inputs = inputs(vec![
        on(
            "higher",
            "2025-01-01T00:00:00Z",
            &["refused.example.org"],
            json!([{ "matches": [{ "method": { "service": "pkg.Echo" } }],
                     "backendRefs": [{ "name": "api", "port": 8080 }] }]),
        ),
        on(
            "error",
            "2026-01-01T00:00:00Z",
            &["refused.example.org", "kept.example.org"],
            json!([{ "matches": [{ "method": { "method": "Say" } }],
                     "backendRefs": [{ "name": "nope", "port": 8080 }] }]),
        ),
        on(
            "first",
            "2025-01-01T00:00:00Z",
            &["taken.example.org"],
            echo_rule("grpc"),
        ),
        on(
            "late",
            "2026-01-01T00:00:00Z",
            &["taken.example.org"],
            echo_rule("api"),
        ),
    ]);
    inputs.gateways = arcs(vec![from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "https", "protocol": "HTTPS", "port": 443,
              "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
        ]}
    }))]);
    let out = build(&h2c(), &inputs);
    let reported = |name: &str| -> Vec<String> {
        let parent = &route(&out, RouteKind::GrpcRoute, name).parents[0];
        parent
            .problems
            .iter()
            .filter_map(|p| match p {
                Problem::DefaultCertificateServed { hostnames, .. } => Some(hostnames.clone()),
                _ => None,
            })
            .flatten()
            .collect()
    };
    assert_eq!(reported("higher"), ["refused.example.org"]);
    assert_eq!(reported("error"), ["kept.example.org"]);
    assert_eq!(reported("first"), ["taken.example.org"]);
    assert!(reported("late").is_empty(), "{:?}", reported("late"));
    let reason = |name: &str| {
        route(&out, RouteKind::GrpcRoute, name).parents[0]
            .accepted_reason
            .to_string()
    };
    assert_eq!(reason("error"), "UnsupportedValue");
    assert_eq!(reason("late"), "RouteCollision");
}

/// An HTTPS listener asked to validate client certificates is refused, and
/// so takes no GRPCRoute either: a refused listener is no binding target, and
/// no HTTPS frontend is programmed for a call it would have carried.
#[test]
fn a_refused_https_listener_takes_no_grpc_route() {
    let mut inputs = inputs(vec![grpc_route("echo", Some("https"), echo_rule("grpc"))]);
    inputs.gateways = arcs(vec![from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu",
            "tls": { "frontend": { "default": { "validation": { "caCertificateRefs": [
                { "group": "", "kind": "ConfigMap", "name": "client-ca" }] } } } },
            "listeners": [
                { "name": "http", "protocol": "HTTP", "port": 80 },
                { "name": "https", "protocol": "HTTPS", "port": 443,
                  "hostname": "app.example.com",
                  "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
            ]}
    }))]);
    let out = build(&h2c(), &inputs);
    let https = listener(&out, "https");
    assert!(!https.accepted, "{https:?}");
    assert_eq!(https.attached_routes, 0);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(!parent.accepted, "{parent:?}");
    assert_eq!(parent.accepted_reason, "NotAllowedByListeners");
    assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
    assert!(out.ir.certificates.is_empty());

    // Without the section, the route is served on the HTTP listener alone.
    inputs.grpc_routes = arcs(vec![grpc_route("echo", None, echo_rule("grpc"))]);
    let out = build(&h2c(), &inputs);
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted, "{parent:?}");
    assert!(
        !out.ir.frontends.is_empty() && out.ir.frontends.iter().all(|f| !f.tls),
        "{:?}",
        out.ir.frontends
    );
}

/// A `BackendTLSPolicy` asks for TLS to a Service port, which Sōzu cannot
/// open: a GRPCRoute to it is closed as an HTTPRoute is, whichever cluster it
/// reaches the port through — the port's own when it declares
/// `kubernetes.io/h2c`, its `.h2c` variant otherwise. The cluster keeps its
/// frontends and no backend, so Sōzu answers the calls `503`, `UNAVAILABLE`
/// to a gRPC client, the parent reads `ResolvedRefs: False`, and its Gateway
/// is one of the policy's ancestors.
#[test]
fn a_grpc_route_to_a_port_a_backend_tls_policy_targets_is_closed() {
    let policy = |service: &str| -> BackendTlsPolicy {
        from_json(json!({
            "metadata": { "name": "btls", "namespace": "demo",
                "creationTimestamp": "2026-01-01T00:00:00Z" },
            "spec": {
                "targetRefs": [{ "group": "", "kind": "Service", "name": service }],
                "validation": { "hostname": "grpc.example.com",
                    "wellKnownCACertificates": "System" }
            }
        }))
    };
    for (service, cluster, open) in [
        ("grpc", "demo.grpc.8080", "demo.api.8080.h2c"),
        ("api", "demo.api.8080.h2c", "demo.grpc.8080"),
    ] {
        let mut inputs = inputs(vec![
            grpc_route("closed", Some("http"), echo_rule(service)),
            grpc_route(
                "open",
                Some("http"),
                json!([{
                    "matches": [{ "method": { "service": "pkg.Other" } }],
                    "backendRefs": [{
                        "name": open.split('.').nth(1).expect("a service"),
                        "port": 8080
                    }]
                }]),
            ),
        ]);
        inputs.backend_tls_policies = arcs(vec![policy(service)]);
        let out = build(&h2c(), &inputs);

        assert!(
            out.ir
                .frontends
                .iter()
                .any(|f| f.cluster_id.as_deref() == Some(cluster)),
            "{service}: the frontends stay: {:?}",
            out.ir.frontends
        );
        assert!(out.ir.clusters.iter().any(|c| c.id == cluster), "{service}");
        assert!(
            !out.ir.backends.iter().any(|b| b.cluster_id == cluster),
            "{service}: no backend is dialled cleartext"
        );
        assert!(
            out.ir.backends.iter().any(|b| b.cluster_id == open),
            "{service}: another Service is untouched"
        );
        assert_eq!(
            served(&out, &Call::post("/pkg.Echo/Say")),
            only(cluster),
            "{service}"
        );

        let parent = &route(&out, RouteKind::GrpcRoute, "closed").parents[0];
        assert!(parent.accepted, "{service}: {parent:?}");
        assert!(!parent.resolved_refs, "{service}");
        assert_eq!(parent.resolved_refs_reason, "UnsupportedProtocol");
        assert_eq!(
            parent.problems,
            [Problem::BackendTlsPolicyUnsupported {
                policy: "demo/btls".into(),
                service: format!("demo/{service}"),
                port: 8080,
                layer4: false,
            }],
            "{service}"
        );
        let other = &route(&out, RouteKind::GrpcRoute, "open").parents[0];
        assert!(
            other.resolved_refs && other.problems.is_empty(),
            "{other:?}"
        );

        let result = &out.backend_tls_policies[0];
        assert_eq!(
            result
                .ancestors
                .iter()
                .map(|a| (a.gateway_namespace.as_str(), a.gateway_name.as_str()))
                .collect::<Vec<_>>(),
            [("demo", "gw")],
            "{service}"
        );
        assert_translates(&out);
    }
}

/// A rule its filter takes out while none of its backendRefs can be served
/// is a dropped rule whose matches are answered `UNAVAILABLE`: beside a rule
/// it serves, the route stays accepted, the rule listed in
/// `PartiallyInvalid`. Should one of those matches be one this build cannot
/// read (a method match type it does not know), the parent is refused
/// whole, every rule dropped, and the match is told once, as the reason.
#[test]
fn a_dropped_rule_answered_unavailable_keeps_its_matches_or_refuses_its_parent() {
    let refused_filter = json!({ "type": "RequestHeaderModifier",
        "requestHeaderModifier": { "set": [{ "name": "X-A", "value": "" }] } });
    let ok = json!({ "matches": [{ "method": { "service": "pkg.Echo", "method": "Ok" } }],
                     "backendRefs": [{ "name": "grpc", "port": 8080 }] });
    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([{
                "matches": [{ "method": { "service": "pkg.Echo", "method": "Say" } }],
                "filters": [refused_filter.clone()],
                "backendRefs": [{ "name": "nope", "port": 8080 }]
            }, ok.clone()]),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(parent.accepted, "{parent:?}");
    assert!(!parent.resolved_refs);
    assert!(
        matches!(parent.dropped_rules.as_slice(),
            [d] if d.index == 0 && d.matches.is_none() && !d.rejects_route()),
        "{:?}",
        parent.dropped_rules
    );
    assert!(parent.problems.contains(&Problem::AnsweredUnavailable {
        cause: "none of its backendRefs can be served"
    }));
    assert_eq!(
        served(&out, &Call::post("/pkg.Echo/Say")),
        only(UNAVAILABLE)
    );
    assert_eq!(
        served(&out, &Call::post("/pkg.Echo/Ok")),
        only("demo.grpc.8080")
    );

    let out = build(
        &h2c(),
        &inputs(vec![grpc_route(
            "echo",
            Some("http"),
            json!([{
                "matches": [
                    { "method": { "service": "pkg.Echo", "method": "Say" } },
                    { "method": { "type": "AFutureMatchType", "service": "a" } }
                ],
                "filters": [refused_filter],
                "backendRefs": [{ "name": "nope", "port": 8080 }]
            }, ok]),
        )]),
    );
    let parent = &route(&out, RouteKind::GrpcRoute, "echo").parents[0];
    assert!(!parent.accepted, "{parent:?}");
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert_eq!(parent.dropped_rules.len(), 2, "{:?}", parent.dropped_rules);
    assert!(parent.dropped_rules.iter().all(|d| d.matches.is_none()));
    assert!(
        !parent
            .problems
            .iter()
            .any(|p| matches!(p, Problem::GrpcMethodMatchRefused { .. })),
        "told once, as the reason the parent is refused: {:?}",
        parent.problems
    );
    assert!(parent
        .problems
        .iter()
        .any(|p| matches!(p, Problem::UnavailableMatchRefused { .. })));
    assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
}
