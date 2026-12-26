//! Behavioural tests for the Gateway API -> IR mapping (Phase 2).

use std::collections::BTreeMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::ByteString;
use serde_json::json;

use sozu_gw_builder::{
    build, AddressType, BuildConfig, ExposedPort, ExposedProtocol, Inputs, Problem, RetryGap,
    RouteHolder,
};
use sozu_gw_gateway_api::{Gateway, GatewayClass, HttpRoute, TcpRoute, UdpRoute};
use sozu_gw_ir as ir;

const CERT_A: &str = include_str!("fixtures/cert_a.pem");
const KEY_A: &str = include_str!("fixtures/key_a.pem");
/// A valid RSA key that belongs to another certificate (`cert_b.pem`).
const KEY_B: &str = include_str!("fixtures/key_b.pem");

fn from_json<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

/// Wrap plain objects in the `Arc`s `Inputs` borrows (the controller passes
/// its reflector-cache `Arc`s straight through).
fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

/// The holder of a contested route key, in the loser's own namespace, `demo`.
fn demo_holder(kind: &'static str, name: &str) -> RouteHolder {
    RouteHolder {
        kind,
        object: format!("demo/{name}").into(),
        foreign: false,
    }
}

fn web_service() -> Service {
    from_json(json!({
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }))
}

fn web_slice() -> EndpointSlice {
    from_json(json!({
        "metadata": { "name": "web-1", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "web" } },
        "addressType": "IPv4",
        "ports": [{ "name": "http", "port": 8080 }],
        "endpoints": [
            { "addresses": ["10.244.0.5"], "conditions": { "ready": true } },
            { "addresses": ["10.244.0.6"], "conditions": { "ready": true } }
        ]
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

fn gateway_class(controller: &str) -> GatewayClass {
    from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": controller }
    }))
}

fn http_gateway() -> Gateway {
    from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo",
            "uid": "22222222-2222-2222-2222-222222222222" },
        "spec": { "gatewayClassName": "sozu",
            "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
    }))
}

fn https_gateway() -> Gateway {
    from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [{
            "name": "https", "protocol": "HTTPS", "port": 443,
            "hostname": "app.example.com",
            "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] }
        }]}
    }))
}

/// HTTPRoute to `web:80` with one prefix match. `extra_backend` adds a second
/// backendRef (to exercise the unsupported weighted-split path).
fn route_to_web(extra_backend: bool) -> HttpRoute {
    let mut backend_refs = vec![json!({ "name": "web", "port": 80 })];
    if extra_backend {
        backend_refs.push(json!({ "name": "web2", "port": 80, "weight": 50 }));
    }
    from_json(json!({
        "metadata": { "name": "route", "namespace": "demo",
            "uid": "33333333-3333-3333-3333-333333333333" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                "backendRefs": backend_refs
            }]
        }
    }))
}

#[test]
fn http_route_maps_to_ir() {
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.clusters.len(), 1);
    assert_eq!(out.ir.backends.len(), 2, "two pod IPs");
    assert_eq!(out.ir.frontends.len(), 1, "one HTTP frontend");
    assert!(!out.ir.frontends[0].tls);
    assert!(out.gateway_classes[0].accepted);
    assert!(out.gateways[0].accepted);
    assert_eq!(out.gateways[0].accepted_reason, "Accepted");
    assert!(out.gateways[0].programmed);
    assert_eq!(out.routes.len(), 1);
    assert!(out.routes[0].parents[0].resolved_refs);
    assert!(out.routes[0].parents[0].problems.is_empty());

    // Both owners carry their source object's uid, so a problem Event on
    // either is visible under `kubectl describe`.
    assert_eq!(
        out.gateways[0].uid.as_deref(),
        Some("22222222-2222-2222-2222-222222222222")
    );
    assert_eq!(
        out.routes[0].uid.as_deref(),
        Some("33333333-3333-3333-3333-333333333333")
    );

    insta::assert_json_snapshot!(out.ir);
}

#[test]
fn https_listener_loads_cert() {
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![https_gateway()]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.certificates.len(), 1, "listener cert loaded");
    assert_eq!(out.ir.frontends.len(), 1);
    assert!(out.ir.frontends[0].tls, "HTTPS frontend");
    assert!(out.routes[0].parents[0].resolved_refs);
}

#[test]
fn missing_listener_certificate_preserves_gateway_acceptance() {
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![https_gateway()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let gateway = &out.gateways[0];
    assert!(gateway.accepted);
    assert_eq!(gateway.accepted_reason, "Accepted");
    assert!(!gateway.programmed);
    let listener = &gateway.listeners[0];
    assert!(listener.accepted);
    assert!(!listener.programmed);
    assert!(!listener.resolved_refs);
    assert_eq!(listener.resolved_refs_reason, "InvalidCertificateRef");
}

#[test]
fn other_controller_is_ignored() {
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("other.io/controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(!out.gateway_classes[0].accepted, "not our controllerName");
    assert!(
        out.gateways.is_empty(),
        "gateway of a foreign class is skipped"
    );
    assert!(out.ir.clusters.is_empty());
    assert!(out.ir.frontends.is_empty());
    assert!(out.routes.is_empty());
}

#[test]
fn weighted_backends_are_unsupported() {
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route_to_web(true)]), // two backendRefs
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(
        out.ir.frontends.is_empty(),
        "rule rejected, no route created"
    );
    let parent = &out.routes[0].parents[0];
    assert!(!parent.resolved_refs);
    assert!(parent
        .problems
        .contains(&Problem::WeightedBackendsUnsupported));
}

#[test]
fn zero_weight_single_backend_is_drained_not_served() {
    // weight: 0 on the (single) backendRef is the standard drain pattern: the
    // backend must receive NO traffic (the spec even calls for a 500 when all
    // weights are zero). Sōzu cannot weight or synthesize the 500, so the
    // rule is reported and skipped — never served at 100%.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80, "weight": 0 }] }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));

    assert!(
        out.ir.frontends.is_empty(),
        "a drained backend gets nothing"
    );
    let p = &out.routes[0].parents[0];
    assert!(p.problems.contains(&Problem::ZeroWeightBackendUnsupported {
        service: "web".to_string(),
    }));
    // A skipped rule must show in the status, like every other skip path:
    // ResolvedRefs downgrades the same way the weighted-split rejection does.
    assert!(!p.resolved_refs, "the skipped rule must not read healthy");
    assert_eq!(p.resolved_refs_reason, "BackendNotFound");
}

#[test]
fn positive_weight_single_backend_still_routes() {
    // A single backendRef with any positive weight IS 100% — no problem.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80, "weight": 50 }] }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));

    assert_eq!(out.ir.frontends.len(), 1);
    assert!(out.routes[0].parents[0].problems.is_empty());
}

#[test]
fn route_timeouts_are_reported_unsupported() {
    // Sōzu has no per-route timeout knob: the rule still routes (RequestMirror
    // precedent — drop the unsupported piece, never half-apply), but the user
    // must see that the timeout took no effect.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "timeouts": { "request": "10s" },
                "backendRefs": [{ "name": "web", "port": 80 }]
            }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));

    assert_eq!(out.ir.frontends.len(), 1, "the rule still routes");
    assert!(out.routes[0].parents[0]
        .problems
        .contains(&Problem::TimeoutsUnsupported));
}

/// A route with one rule carrying `retry` on `/retry` and a plain sibling rule
/// on `/plain`, both to `web:80`.
fn route_with_retry(retry: serde_json::Value) -> HttpRoute {
    from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/retry" } }],
                    "retry": retry,
                    "backendRefs": [{ "name": "web", "port": 80 }]
                },
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }
            ]
        }
    }))
}

/// The path values the build programmed, as the route spells them.
fn programmed_paths(out: &sozu_gw_builder::BuildOutput) -> Vec<String> {
    out.ir
        .frontends
        .iter()
        .map(|f| match &f.path {
            ir::PathMatch::Prefix(v) | ir::PathMatch::Exact(v) | ir::PathMatch::Regex(v) => {
                v.clone()
            }
        })
        .collect()
}

fn retry_gaps_of(out: &sozu_gw_builder::BuildOutput) -> Vec<RetryGap> {
    out.routes[0].parents[0]
        .problems
        .iter()
        .filter_map(|p| match p {
            Problem::RetryUnsupported { gap } => Some(*gap),
            _ => None,
        })
        .collect()
}

/// The one dropped rule of a route built from [`route_with_retry`]: rule 0,
/// whole, for exactly `gaps`.
fn assert_retry_rule_dropped(out: &sozu_gw_builder::BuildOutput, gaps: &[RetryGap]) {
    let parent = &out.routes[0].parents[0];
    let [dropped] = parent.dropped_rules.as_slice() else {
        panic!("one dropped rule: {:?}", parent.dropped_rules);
    };
    assert_eq!((dropped.index, dropped.matches.as_ref()), (0, None));
    assert!(!dropped.unknown_value);
    let expected: Vec<Problem> = gaps
        .iter()
        .map(|&gap| Problem::RetryUnsupported { gap })
        .collect();
    assert_eq!(dropped.problems, expected);
}

#[test]
fn route_retry_backoff_is_refused() {
    // Sōzu re-dials a failed connection at once. The Gateway API asks such an
    // implementation for `Accepted: False` / `UnsupportedValue` on the route
    // whenever `backoff` is set: the rule is skipped as for a filter it
    // cannot honour, and the route reads rejected even though its sibling
    // still routes (no `PartiallyInvalid`, as for a value this build does
    // not know).
    let out = build(
        &BuildConfig::default(),
        &inputs_with(route_with_retry(
            json!({ "attempts": 2, "backoff": "100ms", "codes": [503] }),
        )),
    );

    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert_retry_rule_dropped(&out, &[RetryGap::Backoff]);
    assert!(parent.dropped_rules[0].rejects_route());
    let paths = programmed_paths(&out);
    assert_eq!(paths.len(), 1, "only the sibling rule: {paths:?}");
    assert!(paths[0].contains("plain"), "{paths:?}");
    // Only what skipped the rule: "routes without it" would be false.
    assert_eq!(retry_gaps_of(&out), vec![RetryGap::Backoff]);
    assert!(parent.problems[0]
        .to_string()
        .contains("the rule was skipped"));
}

#[test]
fn a_rule_dropped_by_its_matches_reports_no_served_gap() {
    // The retry and timeout gaps of a served rule say "the rule routes
    // without it", and the retry ones reach `Accepted: True`'s message. A
    // rule whose every match is refused is not served: it is listed in
    // `PartiallyInvalid` for its matches, and its served-rule gaps are not
    // told beside that.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                {
                    "matches": [{ "queryParams": [{ "name": "q", "value": "1" }] }],
                    "retry": { "attempts": 3, "codes": [503] },
                    "timeouts": { "request": "5s" },
                    "backendRefs": [{ "name": "web", "port": 80 }]
                },
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }
            ]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));

    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    let [dropped] = parent.dropped_rules.as_slice() else {
        panic!("one dropped rule: {:?}", parent.dropped_rules);
    };
    assert_eq!((dropped.index, dropped.matches.as_ref()), (0, None));
    assert_eq!(dropped.problems, vec![Problem::QueryMatchUnsupported]);
    assert_eq!(retry_gaps_of(&out), vec![]);
    assert!(
        !parent.problems.contains(&Problem::TimeoutsUnsupported),
        "{:?}",
        parent.problems
    );
    let paths = programmed_paths(&out);
    assert_eq!(paths.len(), 1, "only the sibling rule: {paths:?}");

    // The same rule with one servable match keeps both reports.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "matches": [
                    { "queryParams": [{ "name": "q", "value": "1" }] },
                    { "path": { "type": "PathPrefix", "value": "/served" } }
                ],
                "retry": { "attempts": 3, "codes": [503] },
                "timeouts": { "request": "5s" },
                "backendRefs": [{ "name": "web", "port": 80 }]
            }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    assert!(!retry_gaps_of(&out).is_empty());
    assert!(parent.problems.contains(&Problem::TimeoutsUnsupported));
}

#[test]
fn route_retry_attempts_zero_is_refused() {
    // `attempts: 0` MUST disable retries; Sōzu still fails a connection over
    // and re-sends an idempotent request on a closed idle connection, so
    // serving the rule would do what its author ruled out. The rule is
    // dropped like one with a filter Sōzu cannot honour: the API asks
    // nothing of the route here, so its sibling keeps it accepted, with the
    // rule listed (`PartiallyInvalid`).
    let out = build(
        &BuildConfig::default(),
        &inputs_with(route_with_retry(
            json!({ "attempts": 0, "codes": [500, 502, 503, 504] }),
        )),
    );

    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    assert_eq!(parent.accepted_reason, "Accepted");
    let paths = programmed_paths(&out);
    assert_eq!(paths.len(), 1, "only the sibling rule: {paths:?}");
    assert!(paths[0].contains("plain"), "{paths:?}");
    assert_eq!(
        retry_gaps_of(&out),
        vec![RetryGap::Disabled { attempts: 0 }]
    );
    assert_retry_rule_dropped(&out, &[RetryGap::Disabled { attempts: 0 }]);
    assert!(!parent.dropped_rules[0].rejects_route());
}

#[test]
fn route_retry_attempts_zero_on_the_only_rule_rejects_the_route() {
    // With no rule left the route reads `Accepted: False`, as for any
    // dropped rule.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "retry": { "attempts": 0 },
                "backendRefs": [{ "name": "web", "port": 80 }]
            }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert_retry_rule_dropped(&out, &[RetryGap::Disabled { attempts: 0 }]);
    assert!(out.ir.frontends.is_empty());
}

#[test]
fn route_retry_backoff_beside_a_refused_filter_still_rejects_the_route() {
    // A rule a filter already takes out is not looked at for `retry` any
    // further, but a `backoff` on it is the route's business too: the route
    // reads rejected, and the drop names both reasons.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/cors" } }],
                    "filters": [{ "type": "CORS", "cors": { "allowOrigins": ["https://a.example"] } }],
                    "retry": { "attempts": 0, "backoff": "1s" },
                    "backendRefs": [{ "name": "web", "port": 80 }]
                },
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }
            ]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    let [dropped] = parent.dropped_rules.as_slice() else {
        panic!("{:?}", parent.dropped_rules);
    };
    assert_eq!((dropped.index, dropped.matches.as_ref()), (0, None));
    assert!(dropped.rejects_route());
    assert_eq!(
        dropped.problems,
        [
            Problem::FilterUnsupported {
                kind: "CORS".into()
            },
            Problem::RetryUnsupported {
                gap: RetryGap::Backoff
            }
        ]
    );
    assert_eq!(retry_gaps_of(&out), vec![RetryGap::Backoff]);
    let paths = programmed_paths(&out);
    assert_eq!(paths.len(), 1, "only the sibling rule: {paths:?}");
    assert!(paths[0].contains("plain"), "{paths:?}");

    // Without the `backoff`, the same refused filter leaves the route
    // accepted, the rule dropped.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/cors" } }],
                    "filters": [{ "type": "CORS", "cors": { "allowOrigins": ["https://a.example"] } }],
                    "retry": { "attempts": 0 },
                    "backendRefs": [{ "name": "web", "port": 80 }]
                },
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }
            ]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    assert_eq!(
        parent.dropped_rules[0].problems,
        [Problem::FilterUnsupported {
            kind: "CORS".into()
        }],
        "a skipped rule reports only what skipped it"
    );
}

#[test]
fn route_retry_codes_and_attempts_are_reported_and_served() {
    // No response status is retried and the budget is Sōzu's own: the rule
    // is served as it would be without `retry`, and both gaps are reported.
    let out = build(
        &BuildConfig::default(),
        &inputs_with(route_with_retry(
            json!({ "attempts": 3, "codes": [500, 503] }),
        )),
    );

    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    assert_eq!(parent.accepted_reason, "Accepted");
    assert!(parent.resolved_refs);
    assert_eq!(programmed_paths(&out).len(), 2, "both rules route");
    assert_eq!(
        retry_gaps_of(&out),
        vec![RetryGap::Codes, RetryGap::Attempts { attempts: 3 }]
    );
    for problem in &parent.problems {
        assert_eq!(problem.reason(), "RetryUnsupported");
        assert!(problem.to_string().contains("the rule routes without it"));
    }
}

#[test]
fn route_retry_backoff_and_attempts_zero_report_both_and_nothing_else() {
    // Two reasons to skip the rule: both are said, and the served gaps
    // (`codes`) are not, since the rule does not route at all.
    let out = build(
        &BuildConfig::default(),
        &inputs_with(route_with_retry(
            json!({ "attempts": 0, "backoff": "1s", "codes": [503] }),
        )),
    );

    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert_eq!(programmed_paths(&out).len(), 1, "only the sibling rule");
    assert_eq!(
        retry_gaps_of(&out),
        vec![RetryGap::Backoff, RetryGap::Disabled { attempts: 0 }]
    );
    assert_retry_rule_dropped(
        &out,
        &[RetryGap::Backoff, RetryGap::Disabled { attempts: 0 }],
    );
}

#[test]
fn route_retry_attempts_alone_is_served_and_reported() {
    // HTTPRouteRetryConnectionError's shape: Sōzu fails a refused connection
    // over natively, so the rule must stay programmed and Accepted, but the
    // value is not read and that is said.
    let out = build(
        &BuildConfig::default(),
        &inputs_with(route_with_retry(json!({ "attempts": 100 }))),
    );
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    assert_eq!(programmed_paths(&out).len(), 2);
    assert_eq!(
        retry_gaps_of(&out),
        vec![RetryGap::Attempts { attempts: 100 }]
    );
}

#[test]
fn route_retry_asking_for_nothing_reports_nothing() {
    // `attempts` is unset only under an experimental-channel CRD older than
    // v1.7.0, where the number of retries is the implementation's (Sōzu's own
    // budget), and an empty `codes` list asks for no status: nothing here is
    // left undone, so nothing is reported.
    for retry in [json!({}), json!({ "codes": [] })] {
        let out = build(
            &BuildConfig::default(),
            &inputs_with(route_with_retry(retry.clone())),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "{retry}: {:?}", parent.problems);
        assert_eq!(programmed_paths(&out).len(), 2, "{retry}");
        assert!(retry_gaps_of(&out).is_empty(), "{retry}");
    }
}

/// A route with one redirect-only rule carrying `retry` on `/moved` and a
/// plain sibling rule on `/plain` to `web:80`.
fn redirect_route_with_retry(retry: serde_json::Value) -> HttpRoute {
    from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/moved" } }],
                    "filters": [{ "type": "RequestRedirect",
                        "requestRedirect": { "hostname": "new.example.com", "statusCode": 301 } }],
                    "retry": retry
                },
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }
            ]
        }
    }))
}

#[test]
fn route_retry_on_a_redirect_rule_is_met_as_written() {
    // Sōzu answers a redirect before it picks a cluster: the rule makes no
    // retry at all, which is what `attempts: 0` asks, and `codes` or a budget
    // have nothing to apply to. The redirect stays programmed, the route
    // Accepted, and nothing is reported.
    for retry in [
        json!({ "attempts": 0 }),
        json!({ "attempts": 0, "codes": [500, 502, 503, 504] }),
        json!({ "attempts": 3, "codes": [503] }),
    ] {
        let out = build(
            &BuildConfig::default(),
            &inputs_with(redirect_route_with_retry(retry.clone())),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "{retry}: {:?}", parent.problems);
        assert_eq!(parent.accepted_reason, "Accepted", "{retry}");
        assert!(parent.problems.is_empty(), "{retry}: {:?}", parent.problems);
        let redirect = out
            .ir
            .frontends
            .iter()
            .find(|f| f.cluster_id.is_none())
            .unwrap_or_else(|| panic!("{retry}: the redirect is programmed"));
        assert!(redirect.filters.redirect.is_some(), "{retry}");
        assert_eq!(out.ir.frontends.len(), 2, "{retry}");
    }
}

#[test]
fn route_retry_backoff_on_a_redirect_rule_is_still_refused() {
    // The Gateway API wants `Accepted: False` / `UnsupportedValue` whenever
    // `backoff` is set, from an implementation with no backoff, on any rule.
    let out = build(
        &BuildConfig::default(),
        &inputs_with(redirect_route_with_retry(
            json!({ "attempts": 0, "backoff": "1s", "codes": [503] }),
        )),
    );
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert_eq!(retry_gaps_of(&out), vec![RetryGap::Backoff]);
    assert_retry_rule_dropped(&out, &[RetryGap::Backoff]);
    let paths = programmed_paths(&out);
    assert_eq!(paths.len(), 1, "only the sibling rule: {paths:?}");
    assert!(paths[0].contains("plain"), "{paths:?}");
}

#[test]
fn route_retry_attempts_zero_without_a_backend_is_not_a_retry_refusal() {
    // A rule with no backendRef and nothing that answers is skipped for
    // that already, as it was before `retry` was read; `attempts: 0` asks
    // for nothing such a rule would do.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "retry": { "attempts": 0 } }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    assert!(!parent.resolved_refs);
    assert_eq!(parent.resolved_refs_reason, "BackendNotFound");
    assert!(retry_gaps_of(&out).is_empty());
    assert!(
        parent.dropped_rules.is_empty(),
        "a backend gap drops nothing"
    );
    assert!(out.ir.frontends.is_empty());
}

#[test]
fn a_route_collision_keeps_the_backoff_refusal() {
    // The route's `/` rule loses its key to an older-by-name redirect route
    // and its `/b` rule is refused for `backoff`: the parent keeps the
    // reason the Gateway API names for `backoff`, and both problems are said.
    let redirect: HttpRoute = from_json(json!({
        "metadata": { "name": "redirect", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "filters": [{ "type": "RequestRedirect",
                    "requestRedirect": { "scheme": "https", "statusCode": 301 } }]
            }]
        }
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                },
                {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/b" } }],
                    "retry": { "attempts": 2, "backoff": "100ms" },
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }
            ]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route, redirect]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    let loser = out.routes.iter().find(|r| r.name == "route").unwrap();
    let p = &loser.parents[0];
    assert!(!p.accepted);
    assert_eq!(p.accepted_reason, "UnsupportedValue");
    assert!(p.problems.contains(&Problem::RetryUnsupported {
        gap: RetryGap::Backoff
    }));
    assert!(
        p.problems
            .iter()
            .any(|problem| matches!(problem, Problem::RouteCollision { .. })),
        "{:?}",
        p.problems
    );
}

#[test]
fn route_retry_gaps_are_reported_once_per_parent() {
    // Two rules with the same gap make one report, and each parent the
    // route binds to carries it: the status and Events are per parent.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "a", "protocol": "HTTP", "port": 80, "hostname": "a.example.com" },
            { "name": "b", "protocol": "HTTP", "port": 80, "hostname": "b.example.com" }
        ]}
    }));
    let rule = |path: &str| {
        json!({
            "matches": [{ "path": { "type": "PathPrefix", "value": path } }],
            "retry": { "attempts": 2, "codes": [503] },
            "backendRefs": [{ "name": "web", "port": 80 }]
        })
    };
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [
                { "name": "gw", "sectionName": "a" },
                { "name": "gw", "sectionName": "b" }
            ],
            "rules": [rule("/one"), rule("/two")]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 4, "two rules on two hostnames");
    let parents = &out.routes[0].parents;
    assert_eq!(parents.len(), 2);
    for parent in parents {
        assert!(parent.accepted, "{:?}", parent.problems);
        assert_eq!(
            parent.problems,
            vec![
                Problem::RetryUnsupported {
                    gap: RetryGap::Codes
                },
                Problem::RetryUnsupported {
                    gap: RetryGap::Attempts { attempts: 2 }
                },
            ],
            "{:?}",
            parent.section_name
        );
    }
}

#[test]
fn retry_reports_fit_an_event_note() {
    // An Event note over 1 kB is refused, and Events are never retried.
    for gap in [
        RetryGap::Backoff,
        RetryGap::Disabled { attempts: i64::MIN },
        RetryGap::Codes,
        RetryGap::Attempts { attempts: i64::MAX },
    ] {
        let note = Problem::RetryUnsupported { gap }.to_string();
        assert!(note.len() < 1024, "{} bytes: {note}", note.len());
    }
}

#[test]
fn a_route_without_retry_reports_none() {
    let out = build(&BuildConfig::default(), &inputs_with(route_to_web(false)));
    assert!(retry_gaps_of(&out).is_empty());
}

#[test]
fn http_route_filters_map_to_ir() {
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                "filters": [
                    { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                        "set": [{ "name": "X-Env", "value": "prod" }],
                        "remove": ["X-Debug"] } },
                    { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                        "add": [{ "name": "X-Served-By", "value": "sozu" }] } },
                    { "type": "URLRewrite", "urlRewrite": {
                        "hostname": "backend.svc",
                        "path": { "type": "ReplaceFullPath", "replaceFullPath": "/v2" } } }
                ],
                "backendRefs": [{ "name": "web", "port": 80 }]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1);
    let f = &out.ir.frontends[0].filters;
    assert_eq!(f.header_mods.len(), 4);
    assert!(f
        .header_mods
        .iter()
        .any(|m| matches!(m.on, ir::HeaderTarget::Request)
            && m.key == "X-Env"
            && m.value.as_deref() == Some("prod")));
    assert!(f
        .header_mods
        .iter()
        .any(|m| matches!(m.on, ir::HeaderTarget::Request)
            && m.key == "X-Debug"
            && m.value.is_none())); // remove
    assert!(f
        .header_mods
        .iter()
        .any(|m| matches!(m.on, ir::HeaderTarget::Response) && m.key == "X-Served-By"));
    // A URLRewrite path on the root prefix is reported rather than mapped, and
    // the rule is served without it, hostname included: on Sōzu's own
    // `Prefix "/"` a literal path rewrite drops the query string (measured on
    // Sōzu 2.2.1, 2.3.2 and 2.3.6, PROTOCOL.md §13), and applying the hostname
    // alone would half-apply the filter.
    assert!(f.rewrite.is_none());
    assert!(out.routes[0].parents[0].problems.iter().any(
        |p| matches!(p, Problem::FilterUnsupported { kind } if kind.starts_with("URLRewrite path"))
    ));
    assert!(out.routes[0].parents[0].resolved_refs);
}

#[test]
fn redirect_filter_supported_and_unsupported_reported() {
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "filters": [
                    { "type": "RequestRedirect", "requestRedirect": { "scheme": "https", "statusCode": 301 } },
                    { "type": "RequestMirror", "requestMirror": { "backendRef": { "name": "mirror", "port": 80 } } }
                ]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    // Redirect-only route: a frontend with no cluster (backendRef-less).
    assert_eq!(out.ir.frontends.len(), 1);
    assert!(out.ir.frontends[0].cluster_id.is_none());
    let redirect = out.ir.frontends[0]
        .filters
        .redirect
        .as_ref()
        .expect("redirect");
    assert!(matches!(redirect.scheme, Some(ir::Scheme::Https)));
    assert!(matches!(
        redirect.status,
        ir::RedirectStatus::MovedPermanently
    ));
    // RequestMirror is not supported by Sōzu -> reported.
    assert!(out.routes[0].parents[0]
        .problems
        .iter()
        .any(|p| matches!(p, Problem::FilterUnsupported { .. })));
}

/// Build one HTTPRoute carrying a single `RequestRedirect` filter with the
/// given `requestRedirect` body, and return the resulting build.
fn build_with_redirect(request_redirect: serde_json::Value) -> sozu_gw_builder::BuildOutput {
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["old.example.com"],
            "rules": [{
                "filters": [
                    { "type": "RequestRedirect", "requestRedirect": request_redirect }
                ]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    build(&BuildConfig::default(), &inputs)
}

#[test]
fn hostname_path_and_port_redirect_targets_are_programmed() {
    // These three were refused wholesale, on the belief that Sōzu could express
    // only a redirect's *scheme*. Measured on 2.2.0 and re-measured unchanged
    // on 2.2.1, 2.3.2 and 2.3.6 (PROTOCOL.md §13), it builds the whole `Location` from
    // `rewrite_host`/`rewrite_path`/`rewrite_port` under every policy — so
    // refusing them was leaving a working feature on the floor, not protecting
    // anyone. (A literal path target drops the request's query, measured too.)
    for target in [
        json!({ "hostname": "new.example.com", "statusCode": 301 }),
        json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/v2" } }),
        json!({ "port": 8443, "scheme": "https" }),
    ] {
        let out = build_with_redirect(target.clone());
        assert_eq!(out.ir.frontends.len(), 1, "must program {target}");
        assert!(out.ir.frontends[0].filters.redirect.is_some(), "{target}");
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "{target}");
        assert!(
            parent.problems.is_empty(),
            "{target}: {:?}",
            parent.problems
        );
    }
}

#[test]
fn redirect_status_308_programs_natively() {
    // Sōzu has a PERMANENT_REDIRECT policy and it was going unused: 308 was
    // being served as 302 by the catch-all arm. The difference matters — 308
    // forbids the client rewriting the method to GET, which is why an author
    // picks it over 301.
    let out = build_with_redirect(json!({ "scheme": "https", "statusCode": 308 }));

    assert_eq!(out.ir.frontends.len(), 1);
    let redirect = out.ir.frontends[0]
        .filters
        .redirect
        .as_ref()
        .expect("redirect programmed");
    assert!(matches!(
        redirect.status,
        ir::RedirectStatus::PermanentRedirect
    ));
    assert!(out.routes[0].parents[0].accepted);
}

#[test]
fn a_redirect_status_sozu_cannot_emit_is_skipped_not_downgraded() {
    // v1.6.1 widened the allowed set from {301,302} to {301,302,303,307,308}.
    // 303 and 307 have no RedirectPolicy variant, and the catch-all used to
    // serve them as 302 — a different redirect than the one asked for, with no
    // signal to the author. A redirect naming only its status is refused on
    // that status too, now that such a redirect is otherwise programmed.
    for body in [303, 307].into_iter().flat_map(|code| {
        [
            json!({ "scheme": "https", "statusCode": code }),
            json!({ "statusCode": code }),
        ]
    }) {
        let code = body["statusCode"].as_u64().expect("a status code");
        let out = build_with_redirect(body.clone());
        assert!(
            out.ir.frontends.is_empty(),
            "statusCode {code} must not be served as something else"
        );
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted, "{code}");
        assert_eq!(parent.accepted_reason, "UnsupportedValue");
        assert!(
            parent.problems.iter().any(|p| matches!(
                p,
                Problem::FilterUnsupported { kind } if kind.contains(&code.to_string())
            )),
            "the rejected code must be named: {:?}",
            parent.problems
        );
    }
}

#[test]
fn the_default_and_302_still_map_to_found() {
    for body in [
        json!({ "scheme": "https" }),
        json!({ "scheme": "https", "statusCode": 302 }),
    ] {
        let out = build_with_redirect(body.clone());
        let redirect = out.ir.frontends[0]
            .filters
            .redirect
            .as_ref()
            .expect("redirect programmed");
        assert!(
            matches!(redirect.status, ir::RedirectStatus::Found),
            "{body}"
        );
    }
}

#[test]
fn redirect_port_matching_the_scheme_still_programs() {
    // Gateway API derives the redirect port from the scheme when unset, so
    // `scheme: https` and `scheme: https, port: 443` are the same redirect —
    // and Sōzu expresses both with `redirect_scheme` alone. Rejecting the
    // explicit spelling would break a route that works.
    for target in [
        json!({ "scheme": "https", "port": 443, "statusCode": 301 }),
        json!({ "scheme": "http", "port": 80, "statusCode": 302 }),
    ] {
        let out = build_with_redirect(target.clone());
        assert_eq!(out.ir.frontends.len(), 1, "must still program {target}");
        assert!(out.ir.frontends[0].filters.redirect.is_some());
        assert!(out.routes[0].parents[0].accepted, "{target}");
    }

    // The implied port is dropped rather than emitted, so the Location stays
    // free of a redundant `:443`.
    let out = build_with_redirect(json!({ "scheme": "https", "port": 443, "statusCode": 301 }));
    assert_eq!(
        out.ir.frontends[0].filters.redirect.as_ref().unwrap().port,
        None
    );

    // A port the scheme does not imply is carried through — measured to land in
    // the Location as an explicit `:8443`.
    let out = build_with_redirect(json!({ "scheme": "https", "port": 8443, "statusCode": 301 }));
    assert_eq!(
        out.ir.frontends[0].filters.redirect.as_ref().unwrap().port,
        Some(8443)
    );
    assert!(out.routes[0].parents[0].accepted);
}

#[test]
fn a_redirect_naming_only_its_status_is_programmed() {
    // The Gateway API defines every unset target as the request's own value,
    // so a redirect naming only its status answers with the URL the client
    // asked for, under that status: what HTTPRoute308Redirect asserts. Sōzu
    // builds that `Location` from the request when no rewrite field is set
    // (measured on 2.3.7), so it is programmed as written, the status alone.
    for (body, status) in [
        (
            json!({ "statusCode": 301 }),
            ir::RedirectStatus::MovedPermanently,
        ),
        (json!({ "statusCode": 302 }), ir::RedirectStatus::Found),
        (
            json!({ "statusCode": 308 }),
            ir::RedirectStatus::PermanentRedirect,
        ),
        // The CRD defaults `statusCode` to 302; a filter that reaches the
        // builder without one means the same.
        (json!({}), ir::RedirectStatus::Found),
    ] {
        let out = build_with_redirect(body.clone());
        assert_eq!(out.ir.frontends.len(), 1, "must program {body}");
        let frontend = &out.ir.frontends[0];
        assert!(frontend.cluster_id.is_none(), "{body}");
        assert_eq!(
            frontend.filters.redirect,
            Some(ir::Redirect {
                scheme: None,
                status,
                hostname: None,
                path: None,
                port: None,
            }),
            "{body}"
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "{body}");
        assert!(parent.problems.is_empty(), "{body}: {:?}", parent.problems);
    }
}

#[test]
fn the_308_redirect_conformance_route_is_programmed() {
    // HTTPRoute308Redirect's manifest (Gateway API v1.7.0), but for the names:
    // no hostnames, one `PathPrefix /permanent` match, a redirect with
    // `statusCode: 308` and nothing else. The suite wants the route Accepted
    // with ResolvedRefs True, then `308` and the request URL as `Location`.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "308-redirect", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{
                "matches": [{ "path": { "type": "PathPrefix", "value": "/permanent" } }],
                "filters": [{
                    "type": "RequestRedirect",
                    "requestRedirect": { "statusCode": 308 }
                }]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{:?}", parent.problems);
    assert!(parent.resolved_refs, "{:?}", parent.problems);
    assert!(parent.problems.is_empty(), "{:?}", parent.problems);
    assert_eq!(out.ir.frontends.len(), 1);
    let frontend = &out.ir.frontends[0];
    assert_eq!(frontend.path, ir::PathMatch::Prefix("/permanent".into()));
    assert!(frontend.cluster_id.is_none());
    assert_eq!(
        frontend.filters.redirect,
        Some(ir::Redirect {
            scheme: None,
            status: ir::RedirectStatus::PermanentRedirect,
            hostname: None,
            path: None,
            port: None,
        })
    );
}

#[test]
fn a_redirect_scheme_this_build_does_not_know_is_refused() {
    // A newer CRD may admit a scheme the generated types cannot name; it lands
    // on `Unknown`, and the spec asks for `Accepted=False`/`UnsupportedValue`.
    // Folded into an unset scheme it would be the request's own: served as a
    // redirect to itself when nothing else is set, and as a same-scheme
    // redirect beside a hostname, a path or a port.
    for body in [
        json!({ "scheme": "ftp" }),
        json!({ "scheme": "ftp", "statusCode": 301 }),
        json!({ "scheme": "ftp", "hostname": "x.example.com" }),
        json!({ "scheme": "ftp", "path": { "type": "ReplaceFullPath", "replaceFullPath": "/x" } }),
        json!({ "scheme": "ftp", "port": 8443 }),
    ] {
        let out = build_with_redirect(body.clone());
        assert!(out.ir.frontends.is_empty(), "must not program {body}");
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted, "{body}");
        assert_eq!(parent.accepted_reason, "UnsupportedValue", "{body}");
        assert!(
            parent.problems.iter().any(|p| matches!(
                p,
                Problem::FilterUnsupported { kind } if kind.contains("scheme")
            )),
            "{body}: {:?}",
            parent.problems
        );
    }
}

#[test]
fn scheme_only_redirect_still_programs() {
    // The supported shape must keep working untouched — this is what
    // examples/api-gateway/redirect.yaml and the e2e suite exercise.
    let out = build_with_redirect(json!({ "scheme": "https", "statusCode": 301 }));

    assert_eq!(out.ir.frontends.len(), 1);
    assert!(out.ir.frontends[0].cluster_id.is_none());
    let redirect = out.ir.frontends[0]
        .filters
        .redirect
        .as_ref()
        .expect("redirect programmed");
    assert!(matches!(redirect.scheme, Some(ir::Scheme::Https)));
    assert!(out.routes[0].parents[0].accepted);
}

#[test]
fn ingress_colliding_with_redirect_only_route_reports_the_ingress() {
    // A redirect-only HTTPRoute (cluster-less frontend) and an Ingress claim
    // the same host+path. The translator's dedup orders a cluster-less
    // frontend (None) before any cluster id, so the redirect wins; the losing
    // Ingress owner must see the collision.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "redirect", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "filters": [
                    { "type": "RequestRedirect",
                      "requestRedirect": { "scheme": "https", "statusCode": 301 } }
                ]
            }]
        }
    }));
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "rules": [{
            "host": "app.example.com",
            "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "web", "port": { "number": 80 } } } }] }
        }]}
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "one frontend per route key");
    assert!(
        out.ir.frontends[0].cluster_id.is_none(),
        "the redirect-only frontend wins"
    );
    assert_eq!(
        out.results[0].problems,
        vec![Problem::RouteCollision {
            hostname: "app.example.com".to_string(),
            path: "/".to_string(),
            winner: demo_holder("HTTPRoute", "redirect"),
            key_only: false,
            kind_twin: false,
        }],
        "the losing Ingress carries the collision"
    );
    assert!(
        out.routes[0].parents[0].problems.is_empty(),
        "the winning route stays clean"
    );
}

#[test]
fn losing_route_parent_is_not_accepted_with_route_collision_reason() {
    // Two HTTPRoutes claim app.example.com "/": without creation timestamps,
    // demo/redirect wins before demo/route alphabetically. The backend route
    // loses. The loser's parent must not read fully healthy: its
    // Accepted condition downgrades with the implementation-specific
    // RouteCollision reason, so kubectl shows the collision, not just a log.
    let redirect: HttpRoute = from_json(json!({
        "metadata": { "name": "redirect", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "filters": [
                    { "type": "RequestRedirect",
                      "requestRedirect": { "scheme": "https", "statusCode": 301 } }
                ]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route_to_web(false), redirect]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "one frontend per route key");
    assert!(out.ir.frontends[0].cluster_id.is_none(), "redirect wins");
    let loser = out
        .routes
        .iter()
        .find(|r| r.name == "route")
        .expect("losing route present");
    let p = &loser.parents[0];
    assert!(!p.accepted, "the losing parent must not read accepted");
    assert_eq!(p.accepted_reason, "RouteCollision");
    assert!(p.problems.contains(&Problem::RouteCollision {
        hostname: "app.example.com".to_string(),
        path: "/".to_string(),
        winner: demo_holder("HTTPRoute", "redirect"),
        key_only: false,
        kind_twin: false,
    }));
    let winner = out
        .routes
        .iter()
        .find(|r| r.name == "redirect")
        .expect("winning route present");
    assert!(winner.parents[0].accepted, "the winner stays clean");
    assert!(winner.parents[0].problems.is_empty());
    // attachedRoutes counts the routes Accepted on the listener: the winner.
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 1);
}

#[test]
fn collision_lands_on_the_parent_ref_that_produced_the_frontend() {
    // One route, TWO parentRefs to the SAME Gateway distinguished only by
    // sectionName. Only the frontend produced via listener "b" collides; the
    // attribution must key on the full parentRef identity (sectionName), not
    // stop at the first (gateway_namespace, gateway_name) match.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "a", "protocol": "HTTP", "port": 80, "hostname": "a.example.com" },
            { "name": "b", "protocol": "HTTP", "port": 80, "hostname": "b.example.com" }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [
                { "name": "gw", "sectionName": "a" },
                { "name": "gw", "sectionName": "b" }
            ],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    // Redirect-only route pinned to b.example.com: wins that key only.
    let redirect: HttpRoute = from_json(json!({
        "metadata": { "name": "redirect", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw", "sectionName": "b" }],
            "hostnames": ["b.example.com"],
            "rules": [{
                "filters": [
                    { "type": "RequestRedirect",
                      "requestRedirect": { "scheme": "https", "statusCode": 301 } }
                ]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route, redirect]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    let r = out.routes.iter().find(|r| r.name == "route").unwrap();
    assert_eq!(r.parents.len(), 2);
    let parent_a = r
        .parents
        .iter()
        .find(|p| p.section_name.as_deref() == Some("a"))
        .unwrap();
    assert!(parent_a.accepted, "listener a did not collide");
    assert!(parent_a.problems.is_empty());
    let parent_b = r
        .parents
        .iter()
        .find(|p| p.section_name.as_deref() == Some("b"))
        .unwrap();
    assert!(
        !parent_b.accepted,
        "the collision is on listener b's parent"
    );
    assert_eq!(parent_b.accepted_reason, "RouteCollision");
    assert!(parent_b.problems.contains(&Problem::RouteCollision {
        hostname: "b.example.com".to_string(),
        path: "/".to_string(),
        winner: demo_holder("HTTPRoute", "redirect"),
        key_only: false,
        kind_twin: false,
    }));
    // Each listener counts the parents Accepted on it: `a` the route, `b`
    // the redirect only.
    let attached: Vec<(&str, i32)> = out.gateways[0]
        .listeners
        .iter()
        .map(|l| (l.name.as_str(), l.attached_routes))
        .collect();
    assert_eq!(attached, [("a", 1), ("b", 1)]);
}

#[test]
fn gateway_and_ingress_share_one_cluster() {
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "rules": [{
            "host": "ing.example.com",
            "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "web", "port": { "number": 80 } } } }] }
        }]}
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    // Both APIs target demo/web:80 -> a single shared cluster + deduped backends.
    assert_eq!(out.ir.clusters.len(), 1, "shared cluster");
    assert_eq!(out.ir.backends.len(), 2, "deduped backends");
    // Two HTTP frontends: one per host (ingress + gateway route).
    assert_eq!(out.ir.frontends.len(), 2);
}

#[test]
fn gateway_hostless_route_maps_to_catch_all() {
    // A route with no hostnames on a listener with no hostname is a catch-all:
    // it must produce a single `*` frontend (Sōzu DomainRule::Any), not be skipped.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{
                "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                "backendRefs": [{ "name": "web", "port": 80 }]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(out.ir.frontends[0].hostname, "*");
    assert!(!out.ir.frontends[0].tls);
    assert!(out.routes[0].parents[0].resolved_refs);
    assert!(out.routes[0].parents[0].problems.is_empty());
}

#[test]
fn route_hostname_not_matching_listener_is_silently_skipped() {
    // Listener constrained to a.example.com; route serves only b.example.com.
    // The route attaches elsewhere, so emit no frontend here AND no problem
    // (this is not a hostless rule).
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80, "hostname": "a.example.com" }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["b.example.com"],
            "rules": [{
                "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                "backendRefs": [{ "name": "web", "port": 80 }]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(out.ir.frontends.is_empty());
    assert!(out.routes[0].parents[0].problems.is_empty());
}

#[test]
fn wildcard_route_on_specific_listener_narrows_to_the_listener_hostname() {
    // Listener pinned to test.example.com; route hostname *.example.com. The
    // Gateway API intersects the two: only test.example.com may be served, so
    // the frontend must carry the listener's (more specific) hostname — a
    // *.example.com frontend would also route other.example.com, which this
    // listener never admits.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80, "hostname": "test.example.com" }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["*.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(out.ir.frontends[0].hostname, "test.example.com");
    assert!(out.routes[0].parents[0].accepted);
}

#[test]
fn specific_route_on_wildcard_listener_uses_the_route_hostname() {
    // Listener *.example.com; route pinned to test.example.com: the route's
    // (more specific) hostname is the intersection and must be programmed.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80, "hostname": "*.example.com" }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["test.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(out.ir.frontends[0].hostname, "test.example.com");
}

#[test]
fn equal_route_and_listener_hostname_is_programmed_unchanged() {
    // https_gateway() pins app.example.com; the route serves the same name.
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![https_gateway()]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(out.ir.frontends[0].hostname, "app.example.com");
}

/// An HTTPRoute `name`, created at `created`, serving `hostnames` from
/// `service:80` on the Gateway `gw`.
fn route_on_hostnames(name: &str, created: &str, hostnames: &[&str], service: &str) -> HttpRoute {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": hostnames,
            "rules": [{ "backendRefs": [{ "name": service, "port": 80 }] }]
        }
    }))
}

/// Build `routes` on a Gateway `gw` with one HTTP listener pinned to
/// `listener_hostname`, the Services `web` and `api` both resolved.
fn build_on_listener(
    listener_hostname: &str,
    routes: Vec<HttpRoute>,
) -> sozu_gw_builder::BuildOutput {
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80, "hostname": listener_hostname }
        ]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(routes),
        services: arcs(vec![web_service(), l4_service("api", 80, "TCP")]),
        endpointslices: arcs(vec![web_slice(), l4_slice("api", 80, "TCP", "10.244.0.9")]),
        ..Default::default()
    };
    build(&BuildConfig::default(), &inputs)
}

fn frontend_hostnames(out: &sozu_gw_builder::BuildOutput) -> Vec<&str> {
    let mut hosts: Vec<&str> = out
        .ir
        .frontends
        .iter()
        .map(|f| f.hostname.as_str())
        .collect();
    hosts.sort_unstable();
    hosts
}

/// The shape `HTTPRouteHostnameIntersection` pins: a Gateway API wildcard is
/// a suffix match over one or more labels, so `foo.bar.wildcard.io` belongs to
/// a `*.wildcard.io` listener as much as `foo.wildcard.io` does. It used to be
/// dropped, and no frontend was ever added for it. An exact name is what Sōzu
/// serves natively, whatever its depth.
#[test]
fn an_exact_route_hostname_several_labels_under_a_wildcard_listener_is_served() {
    let route = route_on_hostnames(
        "route",
        "2026-01-01T00:00:00Z",
        &[
            "non.matching.com",
            "wildcard.io",
            "foo.wildcard.io",
            "bar.wildcard.io",
            "foo.bar.wildcard.io",
        ],
        "web",
    );
    let out = build_on_listener("*.wildcard.io", vec![route]);

    assert_eq!(
        frontend_hostnames(&out),
        ["bar.wildcard.io", "foo.bar.wildcard.io", "foo.wildcard.io"]
    );
    assert!(out.routes[0].parents[0].accepted);
    assert!(out.routes[0].parents[0].problems.is_empty());
}

/// A route whose only hostname lies several labels under the listener's
/// wildcard is attached to it: it used to read `NoMatchingListenerHostname`
/// and not count toward `attachedRoutes`.
#[test]
fn a_route_only_several_labels_under_a_wildcard_listener_is_attached() {
    let route = route_on_hostnames("route", "2026-01-01T00:00:00Z", &["a.b.example.com"], "web");
    let out = build_on_listener("*.example.com", vec![route]);

    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{}", parent.accepted_reason);
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 1);
    assert_eq!(frontend_hostnames(&out), ["a.b.example.com"]);
}

/// Two wildcards of different depth share the deeper one: `*.com` on a
/// `*.example.com` listener serves `*.example.com`, never `*.com`, and a
/// `*.com` route on an exact listener several labels down serves that name.
/// `HTTPRouteMultipleRoutesAttachmentSameHostnameIntersection` attaches such
/// routes; they used to read `NoMatchingListenerHostname`.
#[test]
fn route_wildcards_intersect_listener_hostnames_of_any_depth() {
    for (listener, route_host, served) in [
        ("*.example.com", "*.com", "*.example.com"),
        ("abc.example.com", "*.com", "abc.example.com"),
        ("*.foo.example.com", "*.example.com", "*.foo.example.com"),
        ("*.example.com", "*.foo.example.com", "*.foo.example.com"),
    ] {
        let route = route_on_hostnames("route", "2026-01-01T00:00:00Z", &[route_host], "web");
        let out = build_on_listener(listener, vec![route]);

        let parent = &out.routes[0].parents[0];
        assert!(
            parent.accepted,
            "{route_host} on {listener}: {}",
            parent.accepted_reason
        );
        assert_eq!(
            frontend_hostnames(&out),
            [served],
            "{route_host} on {listener}"
        );
    }

    // Disjoint wildcards still share nothing.
    let route = route_on_hostnames("route", "2026-01-01T00:00:00Z", &["*.example.net"], "web");
    let out = build_on_listener("*.example.com", vec![route]);
    assert!(!out.routes[0].parents[0].accepted);
    assert_eq!(
        out.routes[0].parents[0].accepted_reason,
        "NoMatchingListenerHostname"
    );
    assert!(out.ir.frontends.is_empty());
}

/// Routes narrowed to one name contend for its route keys like any other:
/// the oldest claimant keeps them, however specific its own hostname was.
/// Ranking them by the route's own hostname first
/// (`GatewayRouteHostnameIntersectionPrecedence`) is not implemented.
#[test]
fn routes_narrowed_to_one_name_contend_for_its_route_key() {
    let older = route_on_hostnames("older", "2026-01-01T00:00:00Z", &["*.com"], "web");
    let newer = route_on_hostnames("newer", "2026-01-01T00:00:01Z", &["*.example.com"], "api");
    let out = build_on_listener("*.example.com", vec![newer, older]);

    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(out.ir.frontends[0].hostname, "*.example.com");
    let older = out.routes.iter().find(|r| r.name == "older").unwrap();
    assert!(older.parents[0].accepted);
    let newer = out.routes.iter().find(|r| r.name == "newer").unwrap();
    assert_eq!(newer.parents[0].accepted_reason, "RouteCollision");
    assert!(newer.parents[0].problems.iter().any(|p| matches!(
        p,
        Problem::RouteCollision { hostname, .. } if hostname == "*.example.com"
    )));
    assert_eq!(
        out.ir.frontends[0].cluster_id,
        out.ir
            .clusters
            .iter()
            .find(|c| c.id.contains(".web."))
            .map(|c| c.id.clone())
    );
}

/// Pins a gap, not the Gateway API: listener isolation is not implemented.
/// The Gateway API sends a request to the most specific listener matching its
/// host, so a route on a `*.example.com` listener should not serve a name a
/// sibling listener of the same port declares. Here it does, and since route
/// keys are settled by age alone, the older route on the broad listener takes
/// `/` on that name from the newer route on the exact listener. That held for
/// a name one label down before routes met listeners at any depth, and now
/// holds at every depth. Listener isolation must flip both cases on purpose.
#[test]
fn a_route_on_a_broader_listener_takes_a_name_a_sibling_listener_declares() {
    for exact in ["api.example.com", "api.prod.example.com"] {
        let gw: Gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "wide", "protocol": "HTTP", "port": 80, "hostname": "*.example.com" },
                { "name": "exact", "protocol": "HTTP", "port": 80, "hostname": exact }
            ]}
        }));
        let tenant: HttpRoute = from_json(json!({
            "metadata": { "name": "tenant", "namespace": "demo",
                "creationTimestamp": "2026-01-01T00:00:00Z" },
            "spec": {
                "parentRefs": [{ "name": "gw", "sectionName": "wide" }],
                "hostnames": [exact],
                "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
            }
        }));
        let owner: HttpRoute = from_json(json!({
            "metadata": { "name": "owner", "namespace": "demo",
                "creationTimestamp": "2026-01-02T00:00:00Z" },
            "spec": {
                "parentRefs": [{ "name": "gw", "sectionName": "exact" }],
                "rules": [{ "backendRefs": [{ "name": "api", "port": 80 }] }]
            }
        }));
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![gw]),
            http_routes: arcs(vec![owner, tenant]),
            services: arcs(vec![web_service(), l4_service("api", 80, "TCP")]),
            endpointslices: arcs(vec![web_slice(), l4_slice("api", 80, "TCP", "10.244.0.9")]),
            ..Default::default()
        };
        let out = build(&BuildConfig::default(), &inputs);

        assert_eq!(out.ir.frontends.len(), 1, "{exact}");
        assert_eq!(out.ir.frontends[0].hostname, exact);
        assert!(
            out.ir.frontends[0]
                .cluster_id
                .as_deref()
                .is_some_and(|id| id.contains(".web.")),
            "{exact}: served by the route on the broader listener"
        );
        let tenant = out.routes.iter().find(|r| r.name == "tenant").unwrap();
        assert!(tenant.parents[0].accepted, "{exact}");
        let owner = out.routes.iter().find(|r| r.name == "owner").unwrap();
        assert_eq!(
            owner.parents[0].accepted_reason, "RouteCollision",
            "{exact}"
        );
    }
}

/// An HTTPS listener `name` on `port`, pinned to `hostname` when given,
/// terminating TLS with the Secret `app-tls`.
fn https_listener(name: &str, port: u16, hostname: Option<&str>) -> serde_json::Value {
    json!({
        "name": name, "protocol": "HTTPS", "port": port, "hostname": hostname,
        "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] }
    })
}

/// An HTTPRoute `route` attached to the listener `section` of `gw` only,
/// serving `hostnames` from `web:80`.
fn route_on_section(section: &str, hostnames: &[&str]) -> HttpRoute {
    from_json(json!({
        "metadata": { "name": "route", "namespace": "demo",
            "creationTimestamp": "2026-01-01T00:00:00Z" },
        "spec": {
            "parentRefs": [{ "name": "gw", "sectionName": section }],
            "hostnames": hostnames,
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }))
}

/// Build `route` and `ingresses` beside a Gateway `gw` made of `listeners`,
/// with `web` resolved and the Secret `app-tls` holding `crt`.
fn build_https(
    cfg: &BuildConfig,
    listeners: Vec<serde_json::Value>,
    route: HttpRoute,
    ingresses: Vec<Ingress>,
    crt: &str,
) -> sozu_gw_builder::BuildOutput {
    build(cfg, &https_inputs(listeners, vec![route], ingresses, crt))
}

/// The inputs [`build_https`] builds, for `routes`.
fn https_inputs(
    listeners: Vec<serde_json::Value>,
    routes: Vec<HttpRoute>,
    ingresses: Vec<Ingress>,
    crt: &str,
) -> Inputs {
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": listeners }
    }));
    let mut secret = tls_secret();
    secret
        .data
        .as_mut()
        .unwrap()
        .insert("tls.crt".to_string(), ByteString(crt.as_bytes().to_vec()));
    Inputs {
        ingresses: arcs(ingresses),
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(routes),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![secret]),
        ..Default::default()
    }
}

/// The HTTPS frontends of `out`, by hostname.
fn tls_hostnames(out: &sozu_gw_builder::BuildOutput) -> Vec<&str> {
    let mut hosts: Vec<&str> = out
        .ir
        .frontends
        .iter()
        .filter(|f| f.tls)
        .map(|f| f.hostname.as_str())
        .collect();
    hosts.sort_unstable();
    hosts
}

fn without_certificate(hostname: &str, listener: &str) -> Problem {
    Problem::HostnameWithoutCertificate {
        hostname: hostname.to_string(),
        listener: listener.to_string(),
    }
}

/// A name several labels under an HTTPS wildcard listener is beyond the
/// listener's certificate, registered under `*.example.com`, which covers one
/// label for Sōzu's SNI lookup as for a TLS client: an HTTPS frontend for it
/// would be answered with Sōzu's built-in default certificate. With no other
/// certificate registered for it, the name is withheld and reported, and a
/// route left with nothing else is not attached: it reads
/// `HostnameWithoutCertificate`, the cause, not `NoMatchingListenerHostname`,
/// since its hostnames do intersect the listener's. The listener's
/// certificate keeps its own name: the intersection never widens what a
/// certificate is served for.
#[test]
fn a_deep_name_on_an_https_wildcard_listener_needs_a_certificate_of_its_own() {
    let out = build_https(
        &BuildConfig::default(),
        vec![https_listener("https", 443, Some("*.example.com"))],
        route_on_section("https", &["a.b.example.com", "*.b.example.com"]),
        vec![],
        CERT_A,
    );

    assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "HostnameWithoutCertificate");
    assert_eq!(
        parent.problems,
        [
            without_certificate("a.b.example.com", "https"),
            without_certificate("*.b.example.com", "https"),
        ]
    );
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 0);
    assert_eq!(out.ir.certificates.len(), 1);
    assert_eq!(out.ir.certificates[0].names, ["*.example.com"]);
}

/// The route's reason names what keeps it unattached. Where its hostnames
/// intersect a listener's and only a missing certificate withholds them, it
/// is `HostnameWithoutCertificate`, whatever the other listeners it addresses
/// share with it; adding or removing a certificate never turns that into a
/// hostname mismatch. Where they intersect none, it stays
/// `NoMatchingListenerHostname`, an HTTPS listener's included, and nothing is
/// reported withheld.
#[test]
fn a_route_unattached_for_want_of_a_certificate_says_so() {
    let elsewhere = json!({ "name": "elsewhere", "protocol": "HTTP", "port": 80,
        "hostname": "app.example.net" });
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["a.b.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let out = build_https(
        &BuildConfig::default(),
        vec![
            elsewhere,
            https_listener("https", 443, Some("*.example.com")),
        ],
        route,
        vec![],
        CERT_A,
    );
    assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "HostnameWithoutCertificate");
    assert_eq!(
        parent.problems,
        [without_certificate("a.b.example.com", "https")]
    );
    assert!(out.gateways[0]
        .listeners
        .iter()
        .all(|l| l.attached_routes == 0));

    let out = build_https(
        &BuildConfig::default(),
        vec![https_listener("https", 443, Some("*.example.com"))],
        route_on_section("https", &["*.example.net", "example.com"]),
        vec![],
        CERT_A,
    );
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "NoMatchingListenerHostname");
    assert!(parent.problems.is_empty(), "{:?}", parent.problems);
}

/// A withheld name takes only its own HTTPS frontend: the route's other names
/// stay served on the HTTPS listener, every name stays served on an HTTP one,
/// and the route stays attached to both.
#[test]
fn a_withheld_https_name_leaves_the_rest_of_the_route_served() {
    let http = json!({ "name": "http", "protocol": "HTTP", "port": 80,
        "hostname": "*.example.com" });
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["a.example.com", "a.b.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let out = build_https(
        &BuildConfig::default(),
        vec![http, https_listener("https", 443, Some("*.example.com"))],
        route,
        vec![],
        CERT_A,
    );

    assert_eq!(
        frontend_hostnames(&out),
        ["a.b.example.com", "a.example.com", "a.example.com"]
    );
    assert_eq!(tls_hostnames(&out), ["a.example.com"]);
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{}", parent.accepted_reason);
    assert_eq!(
        parent.problems,
        [without_certificate("a.b.example.com", "https")]
    );
    assert!(out.gateways[0]
        .listeners
        .iter()
        .all(|l| l.attached_routes == 1));
}

/// The name is served once a certificate at the same Sōzu listener is
/// registered under it, exactly or under a `*.` one label above it: what
/// Sōzu's SNI lookup selects. Here a sibling listener's certificate is, the
/// route staying attached to the wildcard listener alone. A deeper or
/// unrelated name does not cover it, nor does an exact name cover a wildcard.
#[test]
fn a_deep_name_is_served_under_a_certificate_registered_for_it() {
    for (sibling, route_host, served) in [
        ("a.b.example.com", "a.b.example.com", true),
        ("*.b.example.com", "a.b.example.com", true),
        ("*.b.example.com", "*.b.example.com", true),
        ("a.b.example.com", "*.b.example.com", false),
        ("x.a.b.example.com", "a.b.example.com", false),
        ("*.c.example.com", "a.b.example.com", false),
    ] {
        let out = build_https(
            &BuildConfig::default(),
            vec![
                https_listener("wide", 443, Some("*.example.com")),
                https_listener("sibling", 443, Some(sibling)),
            ],
            route_on_section("wide", &[route_host]),
            vec![],
            CERT_A,
        );

        let parent = &out.routes[0].parents[0];
        if served {
            assert_eq!(
                tls_hostnames(&out),
                [route_host],
                "{route_host} / {sibling}"
            );
            assert!(parent.accepted, "{route_host} / {sibling}");
            assert!(parent.problems.is_empty(), "{route_host} / {sibling}");
        } else {
            assert!(out.ir.frontends.is_empty(), "{route_host} / {sibling}");
            assert_eq!(
                parent.problems,
                [without_certificate(route_host, "wide")],
                "{route_host} / {sibling}"
            );
        }
    }
}

/// A Gateway listener's `hostname` overrides the names its certificate is
/// registered under, so a SAN naming the deeper name does not serve it on
/// that listener (`cert_gateway.pem` carries `*.wildcard.org`, which covers
/// `a.wildcard.org`). The same certificate on a listener without a hostname
/// is registered under its SANs, and then it does: at the same Sōzu listener,
/// Sōzu selects it for that SNI.
#[test]
fn a_san_counts_only_where_no_listener_hostname_overrides_it() {
    const CERT_SANS: &str = include_str!("fixtures/cert_gateway.pem");

    let out = build_https(
        &BuildConfig::default(),
        vec![https_listener("org", 443, Some("*.org"))],
        route_on_section("org", &["a.wildcard.org"]),
        vec![],
        CERT_SANS,
    );
    assert!(out.ir.frontends.is_empty());
    assert_eq!(
        out.routes[0].parents[0].problems,
        [without_certificate("a.wildcard.org", "org")]
    );

    let out = build_https(
        &BuildConfig::default(),
        vec![
            https_listener("org", 443, Some("*.org")),
            https_listener("any", 443, None),
        ],
        route_on_section("org", &["a.wildcard.org"]),
        vec![],
        CERT_SANS,
    );
    assert_eq!(tls_hostnames(&out), ["a.wildcard.org"]);
    assert!(out.routes[0].parents[0].accepted);
    assert!(out.ir.certificates[0]
        .names
        .contains(&"*.wildcard.org".to_string()));
}

/// Any certificate registered at the Sōzu listener counts, an Ingress's
/// `tls.hosts` included, and only there: a certificate registered for the
/// name on another HTTPS port of the gateway is not what Sōzu selects on this
/// one.
#[test]
fn a_deep_name_is_served_under_a_certificate_at_the_same_sozu_listener_only() {
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "tenant", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu",
            "tls": [{ "hosts": ["a.b.example.com"], "secretName": "app-tls" }] }
    }));
    let out = build_https(
        &BuildConfig::default(),
        vec![https_listener("https", 443, Some("*.example.com"))],
        route_on_section("https", &["a.b.example.com"]),
        vec![ingress],
        CERT_A,
    );
    assert_eq!(tls_hostnames(&out), ["a.b.example.com"]);
    assert!(out.routes[0].parents[0].accepted);

    let mut cfg = BuildConfig::default();
    cfg.exposure.push(ExposedPort {
        name: "https-alt".into(),
        port: 8443,
        bind: 9443,
        protocol: ExposedProtocol::Https,
        transport: None,
        owner: None,
    });
    let out = build_https(
        &cfg,
        vec![
            https_listener("wide", 443, Some("*.example.com")),
            https_listener("alt", 8443, Some("a.b.example.com")),
        ],
        route_on_section("wide", &["a.b.example.com"]),
        vec![],
        CERT_A,
    );
    assert!(out.ir.frontends.is_empty());
    assert_eq!(
        out.routes[0].parents[0].problems,
        [without_certificate("a.b.example.com", "wide")]
    );
}

/// A tenant sets how many names are registered at a Sōzu listener (an
/// Ingress lists as many `tls.hosts` as it holds) and how many deep names its
/// routes put on a wildcard listener, so looking each name up among the
/// registered ones must cost no more than the lookup: this runs inline in the
/// global reconcile, ahead of every other tenant's endpoint changes.
#[test]
fn deep_names_are_looked_up_among_many_registered_names_quickly() {
    const NAMES: usize = 50_000;
    const ROUTES: usize = 1_000;
    // Names nothing here covers, then two that cover route 0's names (all
    // of them, under a wildcard one label above) and one of route 1's.
    let mut registered: Vec<String> = (0..NAMES - 2)
        .map(|i| format!("n{i}.example.org"))
        .collect();
    registered.extend(["*.r0.example.com", "d0.r1.example.com"].map(str::to_string));
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "tenant", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu",
            "tls": [{ "hosts": registered, "secretName": "app-tls" }] }
    }));
    let routes: Vec<HttpRoute> = (0..ROUTES)
        .map(|r| {
            let hostnames: Vec<String> =
                (0..16).map(|d| format!("d{d}.r{r}.example.com")).collect();
            from_json(json!({
                "metadata": { "name": format!("route-{r:04}"), "namespace": "demo",
                    "creationTimestamp": "2026-01-01T00:00:00Z" },
                "spec": {
                    "parentRefs": [{ "name": "gw", "sectionName": "wide" }],
                    "hostnames": hostnames,
                    "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
                }
            }))
        })
        .collect();
    let inputs = https_inputs(
        vec![https_listener("wide", 443, Some("*.example.com"))],
        routes,
        vec![ingress],
        CERT_A,
    );

    let started = std::time::Instant::now();
    let out = build(&BuildConfig::default(), &inputs);
    let elapsed = started.elapsed();
    // 0.3 s in a debug build. A scan of every registered name per name
    // looked up, as a first version did, took 30 s on the same input.
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "{} deep names among {NAMES} registered names took {elapsed:?}",
        ROUTES * 16
    );

    let parent = |r: usize| &out.routes[r].parents[0];
    assert_eq!(out.routes.len(), ROUTES);
    assert!(parent(0).accepted, "{:?}", parent(0).problems);
    assert!(parent(0).problems.is_empty(), "{:?}", parent(0).problems);
    assert!(parent(1).accepted, "{:?}", parent(1).problems);
    assert_eq!(parent(1).problems.len(), 15);
    for r in 2..ROUTES {
        assert!(!parent(r).accepted, "route {r}");
        assert_eq!(parent(r).accepted_reason, "HostnameWithoutCertificate");
        assert_eq!(parent(r).problems.len(), 16, "route {r}");
    }
    assert_eq!(tls_hostnames(&out).len(), 17);
}

fn default_certificate(hostnames: &[&str], listener: &str) -> Problem {
    Problem::DefaultCertificateServed {
        hostnames: hostnames.iter().map(|h| h.to_string()).collect(),
        listener: listener.to_string(),
    }
}

/// An HTTPS listener without a hostname takes every name a route brings, but
/// its certificate is registered under its SANs alone (`app.example.com`
/// here): Sōzu answers the other names with its default certificate. They stay
/// served, the route accepted and counted, and the route is told, once per
/// listener, wildcards included. Repeating a name does not repeat it there.
#[test]
fn names_served_with_the_default_certificate_are_reported() {
    let out = build_https(
        &BuildConfig::default(),
        vec![https_listener("any", 443, None)],
        route_on_section(
            "any",
            &[
                "app.example.com",
                "uncovered.example.org",
                "*.example.com",
                "uncovered.example.org",
            ],
        ),
        vec![],
        CERT_A,
    );
    assert!(tls_hostnames(&out).contains(&"uncovered.example.org"));
    assert!(tls_hostnames(&out).contains(&"*.example.com"));
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted, "{}", parent.accepted_reason);
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 1);
    assert_eq!(
        parent.problems,
        [default_certificate(
            &["uncovered.example.org", "*.example.com"],
            "any"
        )]
    );
}

/// What Sōzu's SNI lookup selects at that Sōzu listener decides, wherever the
/// certificate comes from: a sibling listener's hostname covers a name, and so
/// does a SAN one label above it. A bare `*` SAN answers for a single label
/// only (`cert_gateway.pem` names `*`, `*.org` and `*.wildcard.org`). A route
/// without hostnames names nothing to check.
#[test]
fn names_a_certificate_covers_are_not_reported_on_a_listener_without_hostname() {
    const CERT_SANS: &str = include_str!("fixtures/cert_gateway.pem");
    for (hostnames, crt, uncovered) in [
        (&["app.example.com"][..], CERT_A, &[][..]),
        (&["deep.sibling.example.net"], CERT_A, &[]),
        (&[], CERT_A, &[]),
        (
            &["example.org", "a.wildcard.org", "intranet"],
            CERT_SANS,
            &[],
        ),
        (
            &["a.b.wildcard.org", "app.example.com"],
            CERT_SANS,
            &["a.b.wildcard.org", "app.example.com"],
        ),
    ] {
        let out = build_https(
            &BuildConfig::default(),
            vec![
                https_listener("any", 443, None),
                https_listener("sibling", 443, Some("*.sibling.example.net")),
            ],
            route_on_section("any", hostnames),
            vec![],
            crt,
        );
        let expected: Vec<Problem> = (!uncovered.is_empty())
            .then(|| default_certificate(uncovered, "any"))
            .into_iter()
            .collect();
        assert_eq!(out.routes[0].parents[0].problems, expected, "{hostnames:?}");
        assert_eq!(tls_hostnames(&out).len(), hostnames.len().max(1));
    }
}

/// Nothing is served with the default certificate where nothing is served:
/// over plain HTTP, on a listener whose certificate did not load, for a route
/// whose backend does not exist, or for a name Sōzu cannot parse, which is
/// reported as such.
#[test]
fn names_not_served_over_https_are_not_reported_with_the_default_certificate() {
    let reported = |out: &sozu_gw_builder::BuildOutput| {
        out.routes[0].parents[0]
            .problems
            .iter()
            .any(|p| p.reason() == "DefaultCertificateServed")
    };
    let https = || vec![https_listener("any", 443, None)];
    let uncovered = || route_on_section("any", &["uncovered.example.org"]);
    let cfg = BuildConfig::default();

    let http = json!({ "name": "any", "protocol": "HTTP", "port": 80 });
    assert!(!reported(&build_https(
        &cfg,
        vec![http],
        uncovered(),
        vec![],
        CERT_A
    )));

    let mut inputs = https_inputs(https(), vec![uncovered()], vec![], CERT_A);
    assert!(reported(&build(&cfg, &inputs)));
    inputs.services.clear();
    assert!(!reported(&build(&cfg, &inputs)));

    let mut inputs = https_inputs(https(), vec![uncovered()], vec![], CERT_A);
    inputs.secrets.clear();
    assert!(!reported(&build(&cfg, &inputs)));

    let out = build_https(
        &cfg,
        https(),
        route_on_section("any", &["app.example.com", "xn--a.example.com"]),
        vec![],
        CERT_A,
    );
    assert_eq!(tls_hostnames(&out), ["app.example.com"]);
    assert!(!reported(&out), "{:?}", out.routes[0].parents[0].problems);
}

/// The message lists a few names and counts the others, and fits an Event
/// note uncut whatever their length, its advice included.
#[test]
fn the_default_certificate_message_is_bounded() {
    let short = default_certificate(&["a.example.org", "b.example.org"], "any").to_string();
    assert!(
        short.contains(r#"for "a.example.org", "b.example.org": still served"#),
        "{short}"
    );
    assert!(!short.contains("wildcard"), "{short}");

    let long: Vec<String> = (0..16)
        .map(|i| format!("*.n{i}.{}", "x".repeat(245)))
        .collect();
    let long: Vec<&str> = long.iter().map(String::as_str).collect();
    let note = default_certificate(&long, &"l".repeat(253)).to_string();
    assert!(note.len() <= 900, "{} bytes", note.len());
    assert!(
        note.contains("\"*.n2.x") && !note.contains("*.n3."),
        "{note}"
    );
    assert!(note.contains(" and 13 more"), "{note}");
    assert!(note.contains("under a wildcard"), "{note}");
    assert!(note.ends_with("to the listener"), "{note}");
}

fn inputs_with(route: HttpRoute) -> Inputs {
    Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    }
}

#[test]
fn referenced_services_cover_httproute_backends_resolved_or_not() {
    // Two rules: one resolves to `web`, one targets a Service that does not
    // exist. Both must land in `referenced_services` — the EndpointSlice ping
    // filter feeds on it, and a slice appearing later for the still-missing
    // backend has to wake the reconcile loop.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                { "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                  "backendRefs": [{ "name": "web", "port": 80 }] },
                { "matches": [{ "path": { "type": "PathPrefix", "value": "/missing" } }],
                  "backendRefs": [{ "name": "missing", "port": 80 }] }
            ]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));

    let referenced: Vec<&str> = out.referenced_services.iter().map(|s| s.as_str()).collect();
    assert_eq!(referenced, vec!["demo/missing", "demo/web"]);
    // Sanity: the second backend really did fail to resolve.
    assert!(out.routes[0].parents[0]
        .problems
        .contains(&Problem::ServiceNotFound {
            service: "missing".to_string()
        }));
}

#[test]
fn a_regex_match_sozu_cannot_compile_refuses_the_rule_not_the_route() {
    // Same measured failure as the Ingress side: the pattern reaches Sōzu
    // verbatim and fails every reconcile. Refused like a query match or a
    // refused header match — that one match is skipped and reported, while the
    // rule's other match, and the route's other rules, still program and the
    // route stays Accepted.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [
                { "matches": [
                    { "path": { "type": "PathPrefix", "value": "/ok" } },
                    { "path": { "type": "RegularExpression", "value": "/foo([" } }
                  ],
                  "backendRefs": [{ "name": "web", "port": 80 }] },
                { "matches": [{ "path": { "type": "RegularExpression", "value": "^/api/v[0-9]+" } }],
                  "backendRefs": [{ "name": "web", "port": 80 }] }
            ]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));

    // The invalid match is dropped; the first rule's valid sibling match
    // (`/ok`) and the second rule both still program.
    let paths: Vec<&ir::PathMatch> = out.ir.frontends.iter().map(|f| &f.path).collect();
    assert_eq!(
        paths,
        vec![
            &ir::PathMatch::Prefix("/ok".to_string()),
            &ir::PathMatch::Regex("^/api/v[0-9]+".to_string()),
        ]
    );
    let parent = &out.routes[0].parents[0];
    assert!(
        parent.accepted,
        "a route that still serves valid matches stays Accepted"
    );
    assert!(parent.resolved_refs, "the backend itself is fine");
    assert!(
        matches!(
            &parent.problems[..],
            [Problem::InvalidPathRegex { path, .. }] if path == "/foo(["
        ),
        "the dropped match is still reported (surfaces as a Warning Event): {:?}",
        parent.problems
    );
}

#[test]
fn https_listener_refuses_a_key_that_does_not_match_its_certificate() {
    // The Gateway listener path loads Secrets through the same extractor as
    // Ingress TLS, so the pairing check covers it: the listener stays
    // unprogrammed with InvalidCertificateRef rather than handing Sōzu a
    // pair that fails every handshake, and the route attaches to nothing.
    let mut secret = tls_secret();
    secret
        .data
        .as_mut()
        .unwrap()
        .insert("tls.key".to_string(), ByteString(KEY_B.as_bytes().to_vec()));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![https_gateway()]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![secret]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(out.ir.certificates.is_empty());
    assert!(out.ir.frontends.is_empty());
    let listener = &out.gateways[0].listeners[0];
    assert!(!listener.programmed);
    assert!(!listener.resolved_refs);
    assert_eq!(listener.resolved_refs_reason, "InvalidCertificateRef");
    assert!(
        out.gateways[0].problems.iter().any(|p| matches!(
            p,
            Problem::InvalidCertificate { secret, reason }
                if secret == "app-tls" && reason == "tls.key does not match tls.crt"
        )),
        "{:?}",
        out.gateways[0].problems
    );
}

#[test]
fn parentref_section_name_not_matching_listener_is_not_accepted() {
    // sectionName matches no listener -> Accepted=False / NoMatchingParent.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw", "sectionName": "does-not-exist" }],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let p = &out.routes[0].parents[0];
    assert!(!p.accepted);
    assert_eq!(p.accepted_reason, "NoMatchingParent");
    assert!(out.ir.frontends.is_empty());
}

#[test]
fn non_service_backend_ref_is_invalid_kind() {
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "group": "x.io", "kind": "Foo", "name": "web", "port": 80 }] }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let p = &out.routes[0].parents[0];
    assert!(p.accepted);
    assert!(!p.resolved_refs);
    assert_eq!(p.resolved_refs_reason, "InvalidKind");
}

#[test]
fn nonexistent_backend_ref_is_backend_not_found() {
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "name": "ghost", "port": 80 }] }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let p = &out.routes[0].parents[0];
    assert!(!p.resolved_refs);
    assert_eq!(p.resolved_refs_reason, "BackendNotFound");
}

#[test]
fn cross_namespace_backend_without_grant_is_ref_not_permitted() {
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "namespace": "other", "name": "web", "port": 80 }] }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let p = &out.routes[0].parents[0];
    assert!(!p.resolved_refs);
    assert_eq!(p.resolved_refs_reason, "RefNotPermitted");
}

#[test]
fn cross_namespace_route_to_same_listener_is_not_allowed() {
    // http_gateway() (ns "demo") has no allowedRoutes -> default `Same`. A route in
    // another namespace must NOT bind: Accepted=False / NotAllowedByListeners.
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "other" },
        "spec": {
            "parentRefs": [{ "name": "gw", "namespace": "demo" }],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let out = build(&BuildConfig::default(), &inputs_with(route));
    let p = &out.routes[0].parents[0];
    assert!(!p.accepted);
    assert_eq!(p.accepted_reason, "NotAllowedByListeners");
    assert!(out.ir.frontends.is_empty());
}

#[test]
fn cross_namespace_route_to_all_listener_is_accepted() {
    // A listener with `allowedRoutes.namespaces.from: All` admits routes from any
    // namespace (the backend ref is unrelated to this assertion).
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80,
              "allowedRoutes": { "namespaces": { "from": "All" } } }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "other" },
        "spec": {
            "parentRefs": [{ "name": "gw", "namespace": "demo" }],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let p = &out.routes[0].parents[0];
    assert!(p.accepted);
    assert_eq!(p.accepted_reason, "Accepted");
}

/// A Namespace carrying `labels`, so a selector has something to match on.
fn namespace(name: &str, labels: &[(&str, &str)]) -> k8s_openapi::api::core::v1::Namespace {
    let labels: serde_json::Map<String, serde_json::Value> = labels
        .iter()
        .map(|(k, v)| (k.to_string(), json!(v)))
        .collect();
    from_json(json!({ "metadata": { "name": name, "labels": labels } }))
}

#[test]
fn a_selector_listener_admits_exactly_the_namespaces_it_selects() {
    // `from: Selector` is evaluated against the Namespace cache's labels. It
    // *replaces* `Same` rather than extending it, so the Gateway's own
    // namespace is admitted only if its labels match — like any other.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80,
              "allowedRoutes": { "namespaces": { "from": "Selector",
                  "selector": { "matchLabels": { "team": "web" } } } } }
        ]}
    }));
    let admitted: HttpRoute = from_json(json!({
        "metadata": { "name": "admitted", "namespace": "other" },
        "spec": {
            "parentRefs": [{ "name": "gw", "namespace": "demo" }],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let refused: HttpRoute = from_json(json!({
        "metadata": { "name": "refused", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![admitted, refused]),
        // `other` carries the label; `demo` — the Gateway's own namespace —
        // does not.
        namespaces: arcs(vec![
            namespace("other", &[("team", "web")]),
            namespace("demo", &[("team", "infra")]),
        ]),
        // The admitted route lives in `other`, so its backendRef resolves
        // there: give that namespace its own Service, or the route would be
        // admitted and then route nowhere.
        services: arcs(vec![
            web_service(),
            from_json(json!({
                "metadata": { "name": "web", "namespace": "other" },
                "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
            })),
        ]),
        endpointslices: arcs(vec![
            web_slice(),
            from_json(json!({
                "metadata": { "name": "web-1", "namespace": "other",
                    "labels": { "kubernetes.io/service-name": "web" } },
                "addressType": "IPv4",
                "ports": [{ "name": "http", "port": 8080 }],
                "endpoints": [{ "addresses": ["10.244.1.5"], "conditions": { "ready": true } }]
            })),
        ]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    let admitted = out.routes.iter().find(|r| r.name == "admitted").unwrap();
    assert!(admitted.parents[0].accepted, "the labelled namespace is in");
    assert_eq!(admitted.parents[0].accepted_reason, "Accepted");
    let refused = out.routes.iter().find(|r| r.name == "refused").unwrap();
    assert!(
        !refused.parents[0].accepted,
        "Selector replaces Same: the Gateway's own namespace is not special"
    );
    assert_eq!(refused.parents[0].accepted_reason, "NotAllowedByListeners");

    // The listener is ordinary now: programmed, no problem reported, and it
    // counts only the route it actually admits.
    let l = &out.gateways[0].listeners[0];
    assert!(
        l.programmed,
        "a selector that parses is just an admission policy"
    );
    assert_eq!(l.attached_routes, 1);
    assert!(out.gateways[0].problems.is_empty());
    assert_eq!(out.ir.frontends.len(), 1);
}

#[test]
fn a_selector_listener_loads_its_certificates() {
    // The old fail-closed stance skipped cert loading, because material for a
    // listener that serves nothing has no business in Sōzu. A selector that
    // parses serves routes, so its certificates load like any other listener's.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [{
            "name": "https", "protocol": "HTTPS", "port": 443,
            "hostname": "app.example.com",
            "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] },
            "allowedRoutes": { "namespaces": { "from": "Selector",
                "selector": { "matchLabels": { "team": "web" } } } }
        }]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route_to_web(false)]),
        namespaces: arcs(vec![namespace("demo", &[("team", "web")])]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.certificates.len(), 1);
    assert!(!out.ir.frontends.is_empty());
    let l = &out.gateways[0].listeners[0];
    assert!(l.programmed);
    assert!(out.gateways[0].problems.is_empty());
}

#[test]
fn a_selector_that_cannot_be_evaluated_still_fails_closed() {
    // `operator` is a bare string in the CRD, so a newer Gateway API can add
    // one this build cannot name. That is the case the fail-closed stance is
    // for: admit nothing, do not read cleanly Programmed, load no certificate,
    // and say why — never widen a restriction into `All` by guessing.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [{
            "name": "https", "protocol": "HTTPS", "port": 443,
            "hostname": "app.example.com",
            "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] },
            "allowedRoutes": { "namespaces": { "from": "Selector", "selector": {
                "matchExpressions": [{ "key": "team", "operator": "Sorta", "values": ["web"] }]
            } } }
        }]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route_to_web(false)]),
        namespaces: arcs(vec![namespace("demo", &[("team", "web")])]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(out.ir.frontends.is_empty(), "no route admitted");
    assert!(out.ir.certificates.is_empty(), "and no certificate loaded");
    let l = &out.gateways[0].listeners[0];
    assert!(!l.programmed);
    assert_eq!(l.programmed_reason, "Invalid");
    assert!(out.gateways[0].problems.iter().any(|p| matches!(
        p,
        Problem::NamespaceSelectorInvalid { listener, reason }
            if listener == "https" && reason.contains("Sorta")
    )));
    assert_eq!(
        out.routes[0].parents[0].accepted_reason,
        "NotAllowedByListeners"
    );
}

#[test]
fn a_selector_naming_an_impossible_label_admits_no_namespace() {
    // The CRD takes any string as a key or a value, so a typo reaches the
    // controller. Read literally, a negative operator on a label nobody can
    // have admits every namespace, the restricted one included.
    for selector in [
        json!({ "matchExpressions": [
            { "key": "restricted", "operator": "NotIn", "values": ["yes!"] }] }),
        json!({ "matchExpressions": [{ "key": "tenant tier", "operator": "DoesNotExist" }] }),
    ] {
        let gw: Gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [{
                "name": "http", "protocol": "HTTP", "port": 80,
                "allowedRoutes": { "namespaces": { "from": "Selector", "selector": selector } }
            }]}
        }));
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![gw]),
            http_routes: arcs(vec![route_to_web(false)]),
            namespaces: arcs(vec![namespace("demo", &[("restricted", "yes")])]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            ..Default::default()
        };
        let out = build(&BuildConfig::default(), &inputs);

        assert!(out.ir.frontends.is_empty(), "no route admitted");
        assert_eq!(
            out.routes[0].parents[0].accepted_reason,
            "NotAllowedByListeners"
        );
        let l = &out.gateways[0].listeners[0];
        assert!(!l.programmed);
        assert_eq!(l.programmed_reason, "Invalid");
        assert!(out.gateways[0].problems.iter().any(|p| matches!(
            p,
            Problem::NamespaceSelectorInvalid { listener, .. } if listener == "http"
        )));
    }
}

#[test]
fn a_namespace_missing_from_the_cache_admits_nothing() {
    // Only reachable in the window before the Namespace cache syncs. A route
    // whose namespace we cannot look up cannot be matched against the
    // selector, so it is refused rather than waved through; the next event
    // re-evaluates it.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80,
              "allowedRoutes": { "namespaces": { "from": "Selector",
                  "selector": {} } } }
        ]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route_to_web(false)]),
        namespaces: arcs(vec![]), // cache still empty
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    // The selector itself is valid and matches everything, so nothing is
    // *reported* — there is no gap to report, only a namespace we cannot see.
    assert!(out.ir.frontends.is_empty());
    assert!(out.gateways[0].problems.is_empty());
    assert_eq!(
        out.routes[0].parents[0].accepted_reason,
        "NotAllowedByListeners"
    );
}

#[test]
fn listener_port_mismatch_is_reported_and_not_programmed() {
    // The advertised gateway ports default to 80/443: a listener declaring
    // port 8080 is not served on any client-visible port. Its routes must
    // NOT silently land on :80 — fail closed and report the mismatch — and
    // a route whose ONLY matching listener is port-mismatched must not read
    // healthy or count toward attachedRoutes.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http-alt", "protocol": "HTTP", "port": 8080 }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(out.ir.frontends.is_empty(), "no traffic on the wrong port");
    assert!(!out.gateways[0].accepted);
    assert_eq!(out.gateways[0].accepted_reason, "ListenersNotValid");
    assert!(out.gateways[0].problems.contains(&Problem::PortNotExposed {
        listener: "http-alt".to_string(),
        declared: 8080,
        protocol: "HTTP".to_string(),
        // The message names what the author could have written instead.
        exposed: vec![80],
    }));
    let l = &out.gateways[0].listeners[0];
    assert!(!l.accepted);
    assert_eq!(l.accepted_reason, "PortUnavailable");
    assert!(!l.programmed);
    assert_eq!(l.programmed_reason, "Invalid");
    assert_eq!(
        l.attached_routes, 0,
        "a mismatched listener carries no routes"
    );
    let p = &out.routes[0].parents[0];
    assert!(!p.accepted, "the route must not read healthy");
    assert_eq!(p.accepted_reason, "NotAllowedByListeners");
}

/// A table with a single HTTP-family protocol, which only a controller run
/// without the chart can be given: a Gateway with a listener of each keeps the
/// one it can serve, and the other says why it is not.
#[test]
fn a_gateway_keeps_the_listener_whose_protocol_is_exposed() {
    let http = json!({ "name": "http", "protocol": "HTTP", "port": 80 });
    let https = https_listener("https", 443, Some("app.example.com"));
    let build_on = |cfg: &BuildConfig, route: HttpRoute| {
        build_https(
            cfg,
            vec![http.clone(), https.clone()],
            route,
            vec![],
            CERT_A,
        )
    };
    for (missing, (refused, protocol, port), served) in [
        (ExposedProtocol::Https, ("https", "HTTPS", 443), "http"),
        (ExposedProtocol::Http, ("http", "HTTP", 80), "https"),
    ] {
        let mut cfg = BuildConfig::default();
        cfg.exposure.retain(|e| e.protocol != missing);
        let served_tls = served == "https";

        // Attached to both listeners, the route is served by the exposed one.
        let out = build_on(&cfg, route_to_web(false));
        let gw = &out.gateways[0];
        assert_eq!(
            gw.problems,
            vec![Problem::PortNotExposed {
                listener: refused.to_string(),
                declared: port,
                protocol: protocol.to_string(),
                exposed: vec![],
            }]
        );
        for l in &gw.listeners {
            let is_served = l.name == served;
            assert_eq!(l.accepted, is_served, "{missing:?}: {}", l.name);
            assert_eq!(l.programmed, is_served, "{missing:?}: {}", l.name);
            assert_eq!(l.attached_routes, i32::from(is_served), "{}", l.name);
            if !is_served {
                assert_eq!(l.accepted_reason, "PortUnavailable");
            }
        }
        assert!(out.routes[0].parents[0].accepted);
        assert!(out.routes[0].parents[0].problems.is_empty());
        let [frontend] = out.ir.frontends.as_slice() else {
            panic!("{missing:?}: one frontend: {:?}", out.ir.frontends);
        };
        assert_eq!(frontend.tls, served_tls);
        assert_eq!(out.ir.backends.len(), 2);
        assert_eq!(out.ir.certificates.len(), usize::from(served_tls));

        // Naming the refused listener alone, it is told so and serves nothing.
        let out = build_on(&cfg, route_on_section(refused, &["app.example.com"]));
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted, "{missing:?}");
        assert_eq!(parent.accepted_reason, "NotAllowedByListeners");
        assert!(out.ir.frontends.is_empty());
    }
}

#[test]
fn listener_on_the_advertised_port_is_programmed() {
    // The check compares against the *configured* advertised port, not a
    // hardcoded 80: with gateway_http_port overridden to 8080, a listener
    // declaring 8080 programs fine.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 8080 }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    // Advertise HTTP on 8080 instead of 80: a listener declaring 80 is then
    // no longer on the menu.
    let cfg = BuildConfig {
        exposure: vec![ExposedPort {
            name: "http".into(),
            port: 8080,
            bind: 8080,
            protocol: ExposedProtocol::Http,
            transport: None,
            owner: None,
        }],
        ..Default::default()
    };
    let out = build(&cfg, &inputs);

    assert_eq!(out.ir.frontends.len(), 1);
    let l = &out.gateways[0].listeners[0];
    assert!(l.accepted && l.programmed);
    assert!(out.gateways[0].problems.is_empty());
}

#[test]
fn standard_gateway_ports_are_accepted_on_unprivileged_binds() {
    // The shipped chart binds the pod on 8080/8443 while the LoadBalancer
    // Service exposes 80/443. `listener.port` is the client-visible port, so
    // a standard Gateway declaring 80/443 MUST be accepted under that config
    // — comparing against the bind ports would reject every default install.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 },
            { "name": "https", "protocol": "HTTPS", "port": 443,
              "hostname": "app.example.com",
              "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] } }
        ]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    };
    // The chart's real shape: 80/443 advertised, bound unprivileged. The two
    // ports of an entry differing is the normal case, not an edge one.
    let cfg = BuildConfig {
        exposure: vec![
            ExposedPort {
                name: "http".into(),
                port: 80,
                bind: 8080,
                protocol: ExposedProtocol::Http,
                transport: None,
                owner: None,
            },
            ExposedPort {
                name: "https".into(),
                port: 443,
                bind: 8443,
                protocol: ExposedProtocol::Https,
                transport: None,
                owner: None,
            },
        ],
        ..Default::default()
    };
    let out = build(&cfg, &inputs);

    assert!(out.gateways[0].problems.is_empty(), "no port mismatch");
    for l in &out.gateways[0].listeners {
        assert!(l.accepted && l.programmed, "listener {} healthy", l.name);
    }
    assert_eq!(out.ir.frontends.len(), 2, "HTTP + HTTPS frontends emitted");
    assert_eq!(out.ir.certificates.len(), 1, "listener cert loaded");
    assert!(out.routes[0].parents[0].accepted);
}

fn with_parameters(mut gateway: Gateway, reference: serde_json::Value) -> Gateway {
    gateway.spec.infrastructure = Some(from_json(json!({ "parametersRef": reference })));
    gateway
}

#[test]
fn unsupported_gateway_parameters_block_routes_and_certificates() {
    // Even an existing Secret is unsupported as infrastructure configuration;
    // the rejection must not pretend that a referent lookup failed.
    for reference in [
        json!({ "group": "invalid.io", "kind": "InvalidParameters", "name": "invalid" }),
        json!({ "group": "", "kind": "Secret", "name": "app-tls" }),
    ] {
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![with_parameters(https_gateway(), reference)]),
            http_routes: arcs(vec![route_to_web(false)]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            secrets: arcs(vec![tls_secret()]),
            ..Default::default()
        };
        let out = build(&BuildConfig::default(), &inputs);
        let gateway = &out.gateways[0];
        assert!(!gateway.accepted);
        assert_eq!(gateway.accepted_reason, "InvalidParameters");
        assert!(!gateway.programmed);
        assert!(matches!(
            gateway.problems.as_slice(),
            [Problem::GatewayParametersUnsupported { .. }]
        ));
        let message = gateway.problems[0].to_string();
        assert!(message.contains("infrastructure.parametersRef"));
        assert!(message.contains("not supported"));
        assert!(!message.contains("not found"));
        assert!(!gateway.listeners[0].accepted);
        assert!(!gateway.listeners[0].programmed);
        assert_eq!(gateway.listeners[0].attached_routes, 0);
        assert!(!out.routes[0].parents[0].accepted);
        assert_eq!(
            out.routes[0].parents[0].accepted_reason,
            "NotAllowedByListeners"
        );
        assert!(out.ir.frontends.is_empty());
        assert!(out.ir.certificates.is_empty());
        assert!(out.ir.clusters.is_empty());
        assert!(out.ir.backends.is_empty());
    }
}

/// A Gateway rejected for its `parametersRef` or for an address type programs
/// nothing, and takes nothing from the other Gateways or the Ingresses.
#[test]
fn rejecting_a_gateway_preserves_other_gateways_and_ingresses() {
    let mut healthy = https_gateway();
    healthy.metadata.name = Some("healthy".to_string());
    let mut healthy_route = route_to_web(false);
    healthy_route.metadata.name = Some("healthy-route".to_string());
    healthy_route.spec.parent_refs.as_mut().unwrap()[0].name = "healthy".to_string();
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "rules": [{
            "host": "ing.example.com",
            "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "web", "port": { "number": 80 } } } }] }
        }]}
    }));
    let mut inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![healthy.clone()]),
        http_routes: arcs(vec![healthy_route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    };
    let expected = build(&BuildConfig::default(), &inputs);
    assert!(
        expected
            .ir
            .frontends
            .iter()
            .any(|f| f.hostname == "ing.example.com"),
        "the Ingress is part of what must survive"
    );
    inputs.http_routes.push(Arc::new(route_to_web(false)));
    for (rejected, reason) in [
        (
            with_parameters(
                https_gateway(),
                json!({
                    "group": "invalid.io", "kind": "InvalidParameters", "name": "invalid"
                }),
            ),
            "InvalidParameters",
        ),
        (
            with_addresses(
                https_gateway(),
                json!([{ "type": "NamedAddress", "value": "pool" }]),
            ),
            "UnsupportedAddress",
        ),
    ] {
        for gateways in [
            vec![healthy.clone(), rejected.clone()],
            vec![rejected.clone(), healthy.clone()],
        ] {
            inputs.gateways = arcs(gateways);
            let out = build(&BuildConfig::default(), &inputs);
            assert_eq!(
                out.ir, expected.ir,
                "{reason}: another Gateway's and the Ingress's routes and certificates must \
                 survive"
            );
            let rejected = out.gateways.iter().find(|g| g.name != "healthy").unwrap();
            assert!(!rejected.accepted);
            assert_eq!(rejected.accepted_reason, reason);
            let healthy = out.gateways.iter().find(|g| g.name == "healthy").unwrap();
            assert!(healthy.accepted && healthy.programmed);
            assert_eq!(healthy.listeners[0].attached_routes, 1);
            assert!(out.results.iter().all(|i| i.problems.is_empty()));
        }
    }
}

fn with_addresses(mut gateway: Gateway, addresses: serde_json::Value) -> Gateway {
    gateway.spec.addresses = Some(from_json(addresses));
    gateway
}

/// The inputs of an HTTPS Gateway with one route, a Service behind it and a
/// certificate, so a rejection shows on everything it could program.
fn served_https_gateway(gateway: Gateway) -> Inputs {
    Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gateway]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    }
}

/// The Gateway API rejects a Gateway requesting an address type the
/// implementation does not support (`Accepted: False` / `UnsupportedAddress`,
/// what `GatewayStaticAddresses` checks first). A rejected Gateway programs
/// nothing, as one with an unsupported `parametersRef` does.
#[test]
fn an_unsupported_address_type_rejects_the_gateway() {
    for address in [
        json!({ "type": "test/fake-invalid-type", "value": "fake address teehee!" }),
        json!({ "type": "NamedAddress", "value": "my-ip-address" }),
        json!({ "type": "example.com/pool" }),
    ] {
        let gateway = with_addresses(
            https_gateway(),
            json!([{ "type": "IPAddress", "value": "198.51.100.4" }, address.clone()]),
        );
        let out = build(&BuildConfig::default(), &served_https_gateway(gateway));
        let gateway = &out.gateways[0];
        assert!(!gateway.accepted, "{address}");
        assert_eq!(gateway.accepted_reason, "UnsupportedAddress");
        assert!(!gateway.programmed);
        let [Problem::GatewayAddressUnsupported {
            address_type,
            value,
        }] = gateway.problems.as_slice()
        else {
            panic!("one address problem: {:?}", gateway.problems);
        };
        assert_eq!(address_type, address["type"].as_str().unwrap());
        assert_eq!(value.as_deref(), address["value"].as_str());
        let message = gateway.problems[0].to_string();
        assert!(message.contains(address_type.as_str()), "{message}");
        assert!(message.contains("cannot be accepted"), "{message}");
        assert!(!gateway.listeners[0].accepted);
        assert_eq!(gateway.listeners[0].accepted_reason, "Invalid");
        assert!(!gateway.listeners[0].programmed);
        assert_eq!(gateway.listeners[0].attached_routes, 0);
        assert!(!out.routes[0].parents[0].accepted);
        assert!(out.ir.frontends.is_empty());
        assert!(out.ir.certificates.is_empty());
        assert!(out.ir.clusters.is_empty());
    }
}

/// `IPAddress` (also as the unset type, the CRD default) and `Hostname` are the
/// addresses a Service has: requesting them neither rejects the Gateway nor
/// changes what it programs. Whether the gateway has them is the controller's
/// call, against the publish Service, so they travel with the result, an empty
/// value as none (`GatewayAddressEmpty`).
#[test]
fn supported_address_requests_are_carried_to_the_controller() {
    let plain = build(
        &BuildConfig::default(),
        &served_https_gateway(https_gateway()),
    );
    assert!(plain.gateways[0].requested_addresses.is_empty());
    let gateway = with_addresses(
        https_gateway(),
        json!([
            { "type": "IPAddress", "value": "198.51.100.4" },
            { "value": "2001:db8::4" },
            { "type": "Hostname", "value": "lb.example.com" },
            { "type": "IPAddress" },
            { "type": "Hostname", "value": "" }
        ]),
    );
    let out = build(&BuildConfig::default(), &served_https_gateway(gateway));
    let gateway = &out.gateways[0];
    assert!(gateway.accepted && gateway.programmed);
    assert_eq!(gateway.accepted_reason, "Accepted");
    assert!(gateway.problems.is_empty(), "{:?}", gateway.problems);
    assert_eq!(out.ir, plain.ir, "an address request programs nothing");
    let requested: Vec<_> = gateway
        .requested_addresses
        .iter()
        .map(|a| (a.address_type, a.value.as_deref()))
        .collect();
    assert_eq!(
        requested,
        [
            (AddressType::IpAddress, Some("198.51.100.4")),
            (AddressType::IpAddress, Some("2001:db8::4")),
            (AddressType::Hostname, Some("lb.example.com")),
            (AddressType::IpAddress, None),
            (AddressType::Hostname, None),
        ]
    );
}

#[test]
fn invalid_parameters_and_an_unsupported_address_keep_one_reason_and_both_reports() {
    let gateway = with_addresses(
        with_parameters(
            https_gateway(),
            json!({ "group": "invalid.io", "kind": "InvalidParameters", "name": "invalid" }),
        ),
        json!([{ "type": "NamedAddress", "value": "pool" }]),
    );
    let out = build(&BuildConfig::default(), &served_https_gateway(gateway));
    let gateway = &out.gateways[0];
    assert!(!gateway.accepted);
    assert_eq!(gateway.accepted_reason, "InvalidParameters");
    assert_eq!(gateway.problems.len(), 2, "{:?}", gateway.problems);
    assert!(out.ir.frontends.is_empty());
}

/// The report is a Warning Event note, which the apiserver refuses past 1 kB,
/// and the value of a type the CRD does not know has no grammar at all.
#[test]
fn an_unsupported_address_report_stays_within_an_event_note() {
    let value: String = "\u{1}".repeat(253);
    let problem = Problem::GatewayAddressUnsupported {
        address_type: format!("example.com/{}", "a".repeat(240)),
        value: Some(value),
    };
    let message = problem.to_string();
    assert!(message.len() <= 900, "{} bytes", message.len());
    assert!(message.contains("example.com/"), "{message}");
}

/// A listener's `tls.options` are not read: the listener is served as without
/// them, and each listener setting some is told, by name, which it set.
#[test]
fn listener_tls_options_are_reported_and_change_nothing_served() {
    let plain = build(
        &BuildConfig::default(),
        &served_https_gateway(https_gateway()),
    );
    let with_options = |options: serde_json::Value| {
        let mut gateway = https_gateway();
        gateway.spec.listeners[0].tls.as_mut().unwrap().options = Some(from_json(options));
        build(&BuildConfig::default(), &served_https_gateway(gateway))
    };

    let out = with_options(json!({ "example.com/min-tls-version": "1.3" }));
    let gateway = &out.gateways[0];
    assert!(gateway.accepted && gateway.programmed);
    assert_eq!(gateway.accepted_reason, "Accepted");
    assert_eq!(gateway.listeners, plain.gateways[0].listeners);
    assert_eq!(out.ir, plain.ir);
    let [problem] = gateway.problems.as_slice() else {
        panic!("one report: {:?}", gateway.problems);
    };
    assert_eq!(problem.reason(), "ListenerTlsOptionsUnsupported");
    assert_eq!(
        problem.listener(),
        Some(gateway.listeners[0].name.as_str()),
        "the listener's own conditions can cite it"
    );
    let message = problem.to_string();
    assert!(message.contains("example.com/min-tls-version"), "{message}");
    assert!(message.contains("not read"), "{message}");

    // An empty map asks for nothing.
    let out = with_options(json!({}));
    assert!(out.gateways[0].problems.is_empty());
}

/// A listener refused for another reason is told of its options too, so both
/// are fixed in one round.
#[test]
fn a_refused_listener_still_reports_its_tls_options() {
    let mut gateway = https_gateway();
    gateway.spec.listeners[0].port = 9443;
    gateway.spec.listeners[0].tls.as_mut().unwrap().options =
        Some(from_json(json!({ "example.com/min-tls-version": "1.3" })));
    let out = build(&BuildConfig::default(), &served_https_gateway(gateway));
    let reasons: Vec<_> = out.gateways[0]
        .problems
        .iter()
        .map(|p| p.reason())
        .collect();
    assert_eq!(reasons, ["ListenerTlsOptionsUnsupported", "PortNotExposed"]);
    assert_eq!(
        out.gateways[0].listeners[0].accepted_reason,
        "PortUnavailable"
    );
}

/// The report is an Event note: sixteen options (the CRD's limit) of the
/// longest names stay within it, the ones not listed counted.
#[test]
fn a_tls_options_report_stays_within_an_event_note() {
    let options: BTreeMap<String, String> = (0..16)
        .map(|i| {
            (
                format!("{i:02}{}/{}", "a".repeat(240), "b".repeat(63)),
                "v".into(),
            )
        })
        .collect();
    let mut gateway = https_gateway();
    gateway.spec.listeners[0].name = "l".repeat(253);
    gateway.spec.listeners[0].tls.as_mut().unwrap().options = Some(options);
    let out = build(&BuildConfig::default(), &served_https_gateway(gateway));
    let message = out.gateways[0].problems[0].to_string();
    assert!(message.len() <= 900, "{} bytes", message.len());
    assert!(message.contains("and 13 more"), "{message}");
    assert!(message.contains("not read"), "{message}");
}

/// A class is ours by its `controllerName` alone: a `parametersRef`, which is
/// not read, never takes its Gateways out of service.
#[test]
fn a_class_with_parameters_still_serves_its_gateways() {
    let mut inputs = served_https_gateway(https_gateway());
    let plain = build(&BuildConfig::default(), &inputs);
    let mut class = gateway_class("sozu.io/gateway-controller");
    class.spec.parameters_ref = Some(from_json(json!({
        "group": "example.com", "kind": "GatewayConfig", "name": "internal"
    })));
    inputs.gateway_classes = arcs(vec![class]);
    let out = build(&BuildConfig::default(), &inputs);
    assert!(out.gateway_classes[0].accepted);
    assert_eq!(out.gateways, plain.gateways);
    assert_eq!(out.ir, plain.ir);
}

#[test]
fn infrastructure_without_parameters_does_not_reject_the_gateway() {
    let mut gateway = http_gateway();
    gateway.spec.infrastructure = Some(from_json(json!({
        "labels": { "example.com/team": "networking" }
    })));
    let out = build(
        &BuildConfig::default(),
        &Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![gateway]),
            ..Default::default()
        },
    );
    assert!(out.gateways[0].accepted && out.gateways[0].programmed);
    assert_eq!(out.gateways[0].accepted_reason, "Accepted");
}

#[test]
fn gateway_without_accepted_listeners_is_rejected() {
    let mut gw = http_gateway();
    gw.spec.listeners[0].protocol = "example.com/unsupported".to_string();
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let gateway = &out.gateways[0];

    assert!(!gateway.accepted);
    assert_eq!(gateway.accepted_reason, "ListenersNotValid");
    assert!(!gateway.programmed);
    let listener = &gateway.listeners[0];
    assert!(!listener.accepted);
    assert_eq!(listener.accepted_reason, "UnsupportedProtocol");
    assert!(listener.supported_kinds.is_empty());
    assert_eq!(listener.attached_routes, 0);
}

#[test]
fn gateway_keeps_valid_listeners_when_another_protocol_is_unsupported() {
    let mut gw = http_gateway();
    let mut invalid = gw.spec.listeners[0].clone();
    invalid.name = "invalid".to_string();
    invalid.protocol = "example.com/unsupported".to_string();
    gw.spec.listeners.push(invalid);
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let gateway = &out.gateways[0];

    assert!(gateway.accepted);
    assert_eq!(gateway.accepted_reason, "ListenersNotValid");
    assert!(gateway.programmed);
    assert!(gateway.listeners[0].accepted);
    assert_eq!(gateway.listeners[0].accepted_reason, "Accepted");
    assert!(!gateway.listeners[1].accepted);
    assert_eq!(gateway.listeners[1].accepted_reason, "UnsupportedProtocol");
    assert_eq!(gateway.listeners[0].attached_routes, 1);
    assert_eq!(gateway.listeners[1].attached_routes, 0);
    assert_eq!(
        out.ir.frontends.len(),
        1,
        "the valid listener still serves its route"
    );
}

#[test]
fn gateway_listener_status_counts_attached_routes() {
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 },
            { "name": "http-unattached", "protocol": "HTTP", "port": 80 }
        ]}
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw", "sectionName": "http" }],
            "hostnames": ["app.example.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let g = &out.gateways[0];
    assert_eq!(g.listeners.len(), 2, "status for every declared listener");
    let http = g.listeners.iter().find(|l| l.name == "http").unwrap();
    assert_eq!(http.attached_routes, 1);
    assert_eq!(http.supported_kinds, vec!["HTTPRoute".to_string()]);
    assert!(http.accepted && http.programmed && http.resolved_refs);
    let unattached = g
        .listeners
        .iter()
        .find(|l| l.name == "http-unattached")
        .unwrap();
    assert_eq!(unattached.attached_routes, 0);
}

#[test]
fn gateway_listener_invalid_route_kind() {
    // allowedRoutes.kinds requests a kind we don't serve -> supportedKinds empty,
    // ResolvedRefs=False / InvalidRouteKinds.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80,
              "allowedRoutes": { "kinds": [{ "kind": "TCPRoute" }] } }
        ]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let l = &out.gateways[0].listeners[0];
    assert!(l.supported_kinds.is_empty());
    assert!(!l.resolved_refs);
    assert_eq!(l.resolved_refs_reason, "InvalidRouteKinds");
    assert_eq!(l.attached_routes, 0);
}

#[test]
fn cross_namespace_cert_without_grant_is_ref_not_permitted() {
    // HTTPS listener whose certificateRef is in another namespace, with no
    // ReferenceGrant -> listener ResolvedRefs=False / RefNotPermitted, unprogrammed.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [{
            "name": "https", "protocol": "HTTPS", "port": 443,
            "hostname": "app.example.com",
            "tls": { "mode": "Terminate",
                     "certificateRefs": [{ "name": "app-tls", "namespace": "certs" }] }
        }]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let l = &out.gateways[0].listeners[0];
    assert!(!l.programmed);
    assert!(!l.resolved_refs);
    assert_eq!(l.resolved_refs_reason, "RefNotPermitted");
}

#[test]
fn cert_grant_with_wrong_from_group_is_not_permitted() {
    // A ReferenceGrant in the right namespace but with a non-matching `from.group`
    // must NOT permit the ref (group is part of the match).
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [{
            "name": "https", "protocol": "HTTPS", "port": 443, "hostname": "app.example.com",
            "tls": { "mode": "Terminate",
                     "certificateRefs": [{ "name": "app-tls", "namespace": "certs" }] }
        }]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        reference_grants: arcs(vec![from_json(json!({
            "metadata": { "name": "g", "namespace": "certs" },
            "spec": {
                "from": [{ "group": "wrong.group", "kind": "Gateway", "namespace": "demo" }],
                "to": [{ "group": "", "kind": "Secret" }]
            }
        }))]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    let l = &out.gateways[0].listeners[0];
    assert!(!l.resolved_refs);
    assert_eq!(l.resolved_refs_reason, "RefNotPermitted");
}

// ---------------------------------------------------------------------------
// Layer-4 routes (TCPRoute / UDPRoute)
// ---------------------------------------------------------------------------

/// The chart defaults plus one exposed TCP port and one exposed UDP port.
fn l4_config() -> BuildConfig {
    let mut cfg = BuildConfig::default();
    cfg.exposure.push(ExposedPort {
        name: "postgres".to_string(),
        port: 5432,
        bind: 5432,
        protocol: ExposedProtocol::Tcp,
        transport: Some("TCP".to_string()),
        owner: None,
    });
    cfg.exposure.push(ExposedPort {
        name: "dns".to_string(),
        port: 5353,
        bind: 5353,
        protocol: ExposedProtocol::Udp,
        transport: Some("UDP".to_string()),
        owner: None,
    });
    cfg
}

fn l4_gateway() -> Gateway {
    from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "postgres", "protocol": "TCP", "port": 5432 },
            { "name": "dns", "protocol": "UDP", "port": 5353 }
        ]}
    }))
}

/// A Service exposing `port` over `protocol` (`TCP`, `UDP`), with one ready pod
/// IP ([`l4_slice`]), so an L4 route of that protocol resolves to a real
/// backend.
fn l4_service(name: &str, port: i32, protocol: &str) -> Service {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": { "ports": [
            { "name": "svc", "port": port, "protocol": protocol, "targetPort": port }
        ] }
    }))
}

fn l4_slice(name: &str, port: i32, protocol: &str, ip: &str) -> EndpointSlice {
    from_json(json!({
        "metadata": { "name": format!("{name}-1"), "namespace": "demo",
            "labels": { "kubernetes.io/service-name": name } },
        "addressType": "IPv4",
        "ports": [{ "name": "svc", "port": port, "protocol": protocol }],
        "endpoints": [{ "addresses": [ip], "conditions": { "ready": true } }]
    }))
}

fn tcp_route(name: &str, created: Option<&str>, backend: serde_json::Value) -> TcpRoute {
    let mut meta = json!({ "name": name, "namespace": "demo",
        "uid": format!("44444444-4444-4444-4444-{name:0>12}") });
    if let Some(created) = created {
        meta["creationTimestamp"] = json!(created);
    }
    from_json(json!({
        "metadata": meta,
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": backend }]
        }
    }))
}

fn udp_route(name: &str) -> UdpRoute {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "coredns", "port": 53 }] }]
        }
    }))
}

fn l4_inputs(tcp: Vec<TcpRoute>, udp: Vec<UdpRoute>) -> Inputs {
    Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![l4_gateway()]),
        tcp_routes: arcs(tcp),
        udp_routes: arcs(udp),
        services: arcs(vec![
            l4_service("postgres", 5432, "TCP"),
            l4_service("postgres-b", 5432, "TCP"),
            l4_service("coredns", 53, "UDP"),
        ]),
        endpointslices: arcs(vec![
            l4_slice("postgres", 5432, "TCP", "10.244.0.10"),
            l4_slice("postgres-b", 5432, "TCP", "10.244.0.11"),
            l4_slice("coredns", 53, "UDP", "10.244.0.12"),
        ]),
        ..Default::default()
    }
}

#[test]
fn unsupported_gateway_parameters_block_tcp_and_udp_routes() {
    let mut inputs = l4_inputs(
        vec![tcp_route(
            "db",
            None,
            json!([{ "name": "postgres", "port": 5432 }]),
        )],
        vec![udp_route("dns")],
    );
    inputs.gateways = arcs(vec![with_parameters(
        l4_gateway(),
        json!({
            "group": "invalid.io", "kind": "InvalidParameters", "name": "invalid"
        }),
    )]);
    let out = build(&l4_config(), &inputs);
    assert!(!out.gateways[0].accepted && !out.gateways[0].programmed);
    assert_eq!(out.gateways[0].accepted_reason, "InvalidParameters");
    for listener in &out.gateways[0].listeners {
        assert!(!listener.accepted && !listener.programmed);
        assert_eq!(listener.attached_routes, 0);
    }
    for route in &out.routes {
        assert!(!route.parents[0].accepted);
        assert_eq!(route.parents[0].accepted_reason, "NotAllowedByListeners");
    }
    assert_eq!(out.routes.len(), 2);
    assert!(out.ir.l4_frontends.is_empty());
    assert!(out.ir.clusters.is_empty());
    assert!(out.ir.backends.is_empty());
}

#[test]
fn tcp_and_udp_routes_map_to_l4_frontends() {
    let inputs = l4_inputs(
        vec![tcp_route(
            "db",
            Some("2026-01-01T00:00:00Z"),
            json!([{ "name": "postgres", "port": 5432 }]),
        )],
        vec![udp_route("dns")],
    );
    let out = build(&l4_config(), &inputs);

    assert_eq!(out.ir.l4_frontends.len(), 2, "one TCP + one UDP frontend");
    let tcp = out
        .ir
        .l4_frontends
        .iter()
        .find(|f| f.protocol == ir::L4Protocol::Tcp)
        .expect("a TCP frontend");
    assert_eq!(tcp.listener.port(), 5432, "the exposure entry's bind");
    assert_eq!(tcp.cluster_id, "demo.postgres.5432");
    let udp = out
        .ir
        .l4_frontends
        .iter()
        .find(|f| f.protocol == ir::L4Protocol::Udp)
        .expect("a UDP frontend");
    assert_eq!(udp.cluster_id, "demo.coredns.53");

    // Both routes report themselves accepted on their listener, and each
    // listener counts its attached route.
    assert_eq!(out.routes.len(), 2);
    for r in &out.routes {
        assert!(r.parents[0].accepted, "{} not accepted", r.name);
        assert!(r.parents[0].resolved_refs, "{} refs unresolved", r.name);
        assert!(r.parents[0].problems.is_empty());
    }
    for l in &out.gateways[0].listeners {
        assert!(l.programmed, "listener {} not programmed", l.name);
        assert_eq!(l.attached_routes, 1, "listener {}", l.name);
    }
    assert_eq!(out.gateways[0].listeners[0].supported_kinds, ["TCPRoute"]);
    assert_eq!(out.gateways[0].listeners[1].supported_kinds, ["UDPRoute"]);
}

/// Attachment status counts both routes, while only the oldest backend can
/// receive traffic. Cache ordering must change neither decision.
#[test]
fn the_older_route_keeps_a_contested_socket() {
    for protocol in [ir::L4Protocol::Tcp, ir::L4Protocol::Udp] {
        for reverse in [false, true] {
            let route = |name, created, service| {
                json!({
                    "metadata": { "name": name, "namespace": "demo",
                        "creationTimestamp": created },
                    "spec": {
                        "parentRefs": [{ "name": "gw" }],
                        "rules": [{ "backendRefs": [{ "name": service, "port": 5432 }] }]
                    }
                })
            };
            let mut routes = vec![
                route("younger", "2026-02-01T00:00:00Z", "postgres-b"),
                route("older", "2026-01-01T00:00:00Z", "postgres"),
            ];
            if reverse {
                routes.reverse();
            }
            let inputs = match protocol {
                ir::L4Protocol::Tcp => {
                    l4_inputs(routes.into_iter().map(from_json).collect(), vec![])
                }
                ir::L4Protocol::Udp => {
                    let mut inputs = l4_inputs(vec![], routes.into_iter().map(from_json).collect());
                    // The same two Services, serving the port over UDP.
                    inputs.services = arcs(vec![
                        l4_service("postgres", 5432, "UDP"),
                        l4_service("postgres-b", 5432, "UDP"),
                    ]);
                    inputs.endpointslices = arcs(vec![
                        l4_slice("postgres", 5432, "UDP", "10.244.0.10"),
                        l4_slice("postgres-b", 5432, "UDP", "10.244.0.11"),
                    ]);
                    inputs
                }
            };
            let out = build(&l4_config(), &inputs);

            assert_eq!(out.ir.l4_frontends.len(), 1, "a socket carries one route");
            assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.postgres.5432");
            assert_eq!(out.ir.l4_frontends[0].protocol, protocol);
            for route in &out.routes {
                assert!(route.parents[0].accepted, "{}", route.name);
                assert_eq!(route.parents[0].accepted_reason, "Accepted");
                assert!(route.parents[0].resolved_refs);
            }
            let younger = out.routes.iter().find(|r| r.name == "younger").unwrap();
            let (port, protocol_name, listener) = match protocol {
                ir::L4Protocol::Tcp => (5432, "TCP", "postgres"),
                ir::L4Protocol::Udp => (5353, "UDP", "dns"),
            };
            assert_eq!(
                younger.parents[0].problems,
                [Problem::L4RouteConflict {
                    port,
                    protocol: protocol_name,
                    winner: "demo/older".into(),
                }]
            );
            let older = out.routes.iter().find(|r| r.name == "older").unwrap();
            assert!(older.parents[0].problems.is_empty());
            for status in &out.gateways[0].listeners {
                assert_eq!(
                    status.attached_routes,
                    if status.name == listener { 2 } else { 0 },
                    "listener {}",
                    status.name
                );
            }
        }
    }
}

/// `creationTimestamp` has one-second granularity, so two routes applied
/// together tie routinely. Without the name as a second key the winner would
/// follow cache iteration order and flip between reconciles.
#[test]
fn a_creation_timestamp_tie_is_broken_by_name() {
    let same = Some("2026-01-01T00:00:00Z");
    let build_with = |order: [&str; 2]| {
        let routes = order
            .iter()
            .map(|n| {
                let svc = if *n == "aaa" {
                    "postgres"
                } else {
                    "postgres-b"
                };
                tcp_route(n, same, json!([{ "name": svc, "port": 5432 }]))
            })
            .collect();
        build(&l4_config(), &l4_inputs(routes, vec![]))
    };
    for order in [["aaa", "zzz"], ["zzz", "aaa"]] {
        let out = build_with(order);
        assert_eq!(out.ir.l4_frontends.len(), 1);
        assert_eq!(
            out.ir.l4_frontends[0].cluster_id, "demo.postgres.5432",
            "input order {order:?} must not decide the winner"
        );
        assert!(out.routes.iter().all(|r| r.parents[0].accepted));
        assert_eq!(out.gateways[0].listeners[0].attached_routes, 2);
    }
}

/// A route with no `creationTimestamp` sorts last: an established route must
/// not lose its socket to one whose age cannot be established.
#[test]
fn a_route_without_a_creation_timestamp_never_evicts_one_with_it() {
    let inputs = l4_inputs(
        vec![
            tcp_route(
                "aaa-undated",
                None,
                json!([{ "name": "postgres-b", "port": 5432 }]),
            ),
            tcp_route(
                "zzz-dated",
                Some("2026-06-01T00:00:00Z"),
                json!([{ "name": "postgres", "port": 5432 }]),
            ),
        ],
        vec![],
    );
    let out = build(&l4_config(), &inputs);
    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.postgres.5432");
}

#[test]
fn accepted_l4_routes_with_unresolved_backends_count_as_attached() {
    let mut udp = udp_route("dns");
    udp.spec.rules[0].backend_refs[0].name = "missing".into();
    let inputs = l4_inputs(
        vec![tcp_route(
            "db",
            None,
            json!([{ "name": "missing", "port": 5432 }]),
        )],
        vec![udp],
    );
    let out = build(&l4_config(), &inputs);
    assert!(out.ir.l4_frontends.is_empty());
    for route in &out.routes {
        let parent = &route.parents[0];
        assert!(parent.accepted);
        assert_eq!(parent.accepted_reason, "Accepted");
        assert!(!parent.resolved_refs);
        assert_eq!(parent.resolved_refs_reason, "BackendNotFound");
    }
    for listener in &out.gateways[0].listeners {
        assert_eq!(listener.attached_routes, 1);
    }
}

#[test]
fn a_missing_l4_service_releases_the_socket_but_empty_endpoints_do_not() {
    let mut inputs = l4_inputs(
        vec![
            tcp_route(
                "older",
                Some("2026-01-01T00:00:00Z"),
                json!([{ "name": "postgres", "port": 5432 }]),
            ),
            tcp_route(
                "younger",
                Some("2026-02-01T00:00:00Z"),
                json!([{ "name": "postgres-b", "port": 5432 }]),
            ),
        ],
        vec![],
    );
    let before = build(&l4_config(), &inputs);
    assert_eq!(before.ir.l4_frontends[0].cluster_id, "demo.postgres.5432");

    inputs
        .endpointslices
        .retain(|slice| slice.metadata.name.as_deref() != Some("postgres-1"));
    let empty = build(&l4_config(), &inputs);
    assert_eq!(empty.ir.l4_frontends[0].cluster_id, "demo.postgres.5432");

    inputs
        .services
        .retain(|service| service.metadata.name.as_deref() != Some("postgres"));
    let missing = build(&l4_config(), &inputs);
    assert_eq!(missing.ir.l4_frontends.len(), 1);
    assert_eq!(
        missing.ir.l4_frontends[0].cluster_id,
        "demo.postgres-b.5432"
    );
    assert_eq!(missing.gateways[0].listeners[0].attached_routes, 2);
    assert!(missing.routes.iter().all(|route| route.parents[0].accepted));
    let older = missing
        .routes
        .iter()
        .find(|route| route.name == "older")
        .unwrap();
    assert!(!older.parents[0].resolved_refs);
    assert_eq!(older.parents[0].resolved_refs_reason, "BackendNotFound");
}

/// The addresses of a cluster's backends.
fn l4_backend_addrs(out: &sozu_gw_builder::BuildOutput, cluster_id: &str) -> Vec<String> {
    out.ir
        .backends
        .iter()
        .filter(|b| b.cluster_id == cluster_id)
        .map(|b| b.address.to_string())
        .collect()
}

/// A Service exposing 53 over TCP and over UDP, each entry with its own pod
/// port: a TCPRoute reaches the TCP entry's, a UDPRoute the UDP entry's,
/// wherever the Service lists them. A UDPRoute used to take the first entry
/// carrying the number, and with the TCP one listed first its datagrams went
/// to the TCP entry's pod port. Each entry keeps its own cluster, the first
/// listed under the bare id.
#[test]
fn tcp_and_udp_routes_to_one_number_reach_their_own_pod_ports() {
    for tcp_first in [true, false] {
        let mut service_ports = vec![
            json!({ "name": "dns-tcp", "port": 53, "protocol": "TCP", "targetPort": 5300 }),
            json!({ "name": "dns-udp", "port": 53, "protocol": "UDP", "targetPort": 5301 }),
        ];
        if !tcp_first {
            service_ports.reverse();
        }
        let mut inputs = l4_inputs(
            vec![tcp_route(
                "dns-tcp",
                None,
                json!([{ "name": "coredns", "port": 53 }]),
            )],
            vec![udp_route("dns")],
        );
        inputs.services = arcs(vec![from_json(json!({
            "metadata": { "name": "coredns", "namespace": "demo" },
            "spec": { "ports": service_ports }
        }))]);
        inputs.endpointslices = arcs(vec![from_json(json!({
            "metadata": { "name": "coredns-1", "namespace": "demo",
                "labels": { "kubernetes.io/service-name": "coredns" } },
            "addressType": "IPv4",
            "ports": [
                { "name": "dns-tcp", "port": 5300, "protocol": "TCP" },
                { "name": "dns-udp", "port": 5301, "protocol": "UDP" }
            ],
            "endpoints": [{ "addresses": ["10.244.0.12"], "conditions": { "ready": true } }]
        }))]);
        let out = build(&l4_config(), &inputs);

        let (tcp_id, udp_id) = if tcp_first {
            ("demo.coredns.53", "demo.coredns.53.udp")
        } else {
            ("demo.coredns.53.tcp", "demo.coredns.53")
        };
        let frontends: BTreeMap<ir::L4Protocol, &str> = out
            .ir
            .l4_frontends
            .iter()
            .map(|f| (f.protocol, f.cluster_id.as_str()))
            .collect();
        assert_eq!(
            frontends,
            BTreeMap::from([(ir::L4Protocol::Tcp, tcp_id), (ir::L4Protocol::Udp, udp_id)]),
            "TCP entry first: {tcp_first}"
        );
        assert_eq!(l4_backend_addrs(&out, tcp_id), ["10.244.0.12:5300"]);
        assert_eq!(l4_backend_addrs(&out, udp_id), ["10.244.0.12:5301"]);
        assert_eq!(out.ir.clusters.len(), 2);
        for route in &out.routes {
            let parent = &route.parents[0];
            assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
            assert!(parent.problems.is_empty(), "{parent:?}");
        }
    }
}

/// A layer-4 route resolves the Service port of its own protocol and no
/// other: a UDPRoute to a port the Service exposes over TCP only — the
/// default when a port leaves `protocol` out — or a TCPRoute to a UDP-only
/// one resolves nothing, and says which protocols the number is exposed over.
#[test]
fn an_l4_route_to_a_port_of_another_protocol_resolves_nothing() {
    let tcp_to_53 = || tcp_route("db", None, json!([{ "name": "app", "port": 53 }]));
    let udp_to_53 = || {
        let mut udp = udp_route("dns");
        udp.spec.rules[0].backend_refs[0].name = "app".into();
        udp
    };
    let mismatch =
        |protocol: &'static str, exposed: &[&str]| Problem::ServicePortProtocolMismatch {
            service: "app".into(),
            port: 53,
            protocol,
            exposed: exposed.iter().map(|p| p.to_string()).collect(),
        };
    for (ports, tcp, udp, expected) in [
        (
            json!([{ "name": "dns", "port": 53 }]),
            vec![],
            vec![udp_to_53()],
            mismatch("UDP", &["TCP"]),
        ),
        (
            json!([{ "name": "dns", "port": 53, "protocol": "UDP" }]),
            vec![tcp_to_53()],
            vec![],
            mismatch("TCP", &["UDP"]),
        ),
        (
            json!([
                { "name": "dns", "port": 53, "protocol": "TCP" },
                { "name": "dns-sctp", "port": 53, "protocol": "SCTP" }
            ]),
            vec![],
            vec![udp_to_53()],
            mismatch("UDP", &["TCP", "SCTP"]),
        ),
        // A number the Service does not expose at all, as before.
        (
            json!([{ "name": "dns", "port": 5353, "protocol": "UDP" }]),
            vec![],
            vec![udp_to_53()],
            Problem::ServicePortNotFound {
                service: "app".into(),
                port: "53".into(),
            },
        ),
    ] {
        let mut inputs = l4_inputs(tcp, udp);
        inputs.services = arcs(vec![from_json(json!({
            "metadata": { "name": "app", "namespace": "demo" },
            "spec": { "ports": ports }
        }))]);
        inputs.endpointslices = arcs(vec![l4_slice("app", 53, "TCP", "10.244.0.12")]);
        let out = build(&l4_config(), &inputs);

        assert!(out.ir.l4_frontends.is_empty(), "{expected:?}");
        assert!(out.ir.clusters.is_empty(), "{expected:?}");
        assert!(out.ir.backends.is_empty(), "{expected:?}");
        assert!(out.referenced_services.contains("demo/app"));
        assert_eq!(out.routes.len(), 1);
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "{parent:?}");
        assert!(!parent.resolved_refs, "{parent:?}");
        assert_eq!(parent.resolved_refs_reason, "BackendNotFound");
        assert_eq!(parent.problems, [expected]);
        let attached: i32 = out.gateways[0]
            .listeners
            .iter()
            .map(|l| l.attached_routes)
            .sum();
        assert_eq!(attached, 1, "still attached to its listener");
    }

    let problem = mismatch("UDP", &["TCP", "SCTP"]);
    assert_eq!(problem.reason(), "ServicePortProtocolMismatch");
    assert_eq!(
        problem.to_string(),
        "Service \"app\" exposes port 53 over TCP and SCTP but not over UDP, which this route \
         forwards"
    );
}

/// An older route whose port its Service exposes only over another protocol
/// keeps its claim on the socket, and the socket forwards nothing: a younger
/// route with a resolved backend does not take it over, and is told which
/// route holds it. Such a route resolved the other protocol's entry before
/// layer-4 routes chose it by protocol, and held the socket; refusing it must
/// not hand its port to another tenant's route. Two such claims on one socket
/// are benign, and once the Service gives the number an entry of the route's
/// own protocol, the route forwards from the socket it kept.
#[test]
fn an_l4_route_to_a_port_of_another_protocol_keeps_its_socket() {
    for protocol in [ir::L4Protocol::Tcp, ir::L4Protocol::Udp] {
        // The older route's Service port and the younger one's, the listener's
        // advertised port, and the route's protocol and the other one.
        let (mismatched, resolved, advertised, own, other) = match protocol {
            ir::L4Protocol::Tcp => (("coredns", 53), ("postgres", 5432), 5432, "TCP", "UDP"),
            ir::L4Protocol::Udp => (("postgres", 5432), ("coredns", 53), 5353, "UDP", "TCP"),
        };
        let route = |name: &str, created: &str, (service, port): (&str, i32)| {
            json!({
                "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
                "spec": {
                    "parentRefs": [{ "name": "gw" }],
                    "rules": [{ "backendRefs": [{ "name": service, "port": port }] }]
                }
            })
        };
        let inputs_of = |routes: Vec<serde_json::Value>| match protocol {
            ir::L4Protocol::Tcp => l4_inputs(routes.into_iter().map(from_json).collect(), vec![]),
            ir::L4Protocol::Udp => l4_inputs(vec![], routes.into_iter().map(from_json).collect()),
        };
        let mismatch = Problem::ServicePortProtocolMismatch {
            service: mismatched.0.into(),
            port: mismatched.1,
            protocol: own,
            exposed: vec![other.into()],
        };

        for reverse in [false, true] {
            let mut routes = vec![
                route("older", "2026-01-01T00:00:00Z", mismatched),
                route("younger", "2026-02-01T00:00:00Z", resolved),
            ];
            if reverse {
                routes.reverse();
            }
            let out = build(&l4_config(), &inputs_of(routes));

            assert!(
                out.ir.l4_frontends.is_empty(),
                "{protocol:?}: forwards nothing"
            );
            let parent =
                |name: &str| &out.routes.iter().find(|r| r.name == name).unwrap().parents[0];
            assert!(parent("older").accepted);
            assert!(!parent("older").resolved_refs);
            assert_eq!(parent("older").resolved_refs_reason, "BackendNotFound");
            assert_eq!(parent("older").problems, std::slice::from_ref(&mismatch));
            assert!(parent("younger").accepted && parent("younger").resolved_refs);
            assert_eq!(
                parent("younger").problems,
                [Problem::L4RouteConflict {
                    port: advertised,
                    protocol: own,
                    winner: "demo/older".into(),
                }],
                "{protocol:?}, reversed: {reverse}"
            );
            let attached: i32 = out.gateways[0]
                .listeners
                .iter()
                .map(|l| l.attached_routes)
                .sum();
            assert_eq!(attached, 2);
        }

        // Two refused claims on one socket: neither forwards, no conflict.
        let out = build(
            &l4_config(),
            &inputs_of(vec![
                route("older", "2026-01-01T00:00:00Z", mismatched),
                route("younger", "2026-02-01T00:00:00Z", mismatched),
            ]),
        );
        assert!(out.ir.l4_frontends.is_empty());
        for route in &out.routes {
            assert_eq!(
                route.parents[0].problems,
                std::slice::from_ref(&mismatch),
                "{}",
                route.name
            );
        }

        // The older route's Service gains an entry of the route's protocol,
        // listed second: the older route forwards to it, the younger still
        // loses.
        let mut inputs = inputs_of(vec![
            route("older", "2026-01-01T00:00:00Z", mismatched),
            route("younger", "2026-02-01T00:00:00Z", resolved),
        ]);
        let (service, port) = mismatched;
        let mut services: Vec<Service> = inputs
            .services
            .iter()
            .filter(|s| s.metadata.name.as_deref() != Some(service))
            .map(|s| (**s).clone())
            .collect();
        services.push(from_json(json!({
            "metadata": { "name": service, "namespace": "demo" },
            "spec": { "ports": [
                { "name": "svc", "port": port, "protocol": other, "targetPort": port },
                { "name": "own", "port": port, "protocol": own, "targetPort": port + 1 }
            ] }
        })));
        inputs.services = arcs(services);
        let mut slices: Vec<EndpointSlice> = inputs
            .endpointslices
            .iter()
            .filter(|s| s.metadata.name.as_deref() != Some(&format!("{service}-1")))
            .map(|s| (**s).clone())
            .collect();
        slices.push(from_json(json!({
            "metadata": { "name": format!("{service}-1"), "namespace": "demo",
                "labels": { "kubernetes.io/service-name": service } },
            "addressType": "IPv4",
            "ports": [
                { "name": "svc", "port": port, "protocol": other },
                { "name": "own", "port": port + 1, "protocol": own }
            ],
            "endpoints": [{ "addresses": ["10.244.0.20"], "conditions": { "ready": true } }]
        })));
        inputs.endpointslices = arcs(slices);
        let out = build(&l4_config(), &inputs);
        let cluster_id = format!("demo.{service}.{port}.{}", own.to_lowercase());
        assert_eq!(out.ir.l4_frontends.len(), 1);
        assert_eq!(out.ir.l4_frontends[0].cluster_id, cluster_id);
        assert_eq!(
            l4_backend_addrs(&out, &cluster_id),
            [format!("10.244.0.20:{}", port + 1)]
        );
        let parent = |name: &str| &out.routes.iter().find(|r| r.name == name).unwrap().parents[0];
        assert!(parent("older").resolved_refs && parent("older").problems.is_empty());
        assert_eq!(
            parent("younger").problems,
            [Problem::L4RouteConflict {
                port: advertised,
                protocol: own,
                winner: "demo/older".into(),
            }]
        );
    }
}

#[test]
fn overlapping_l4_parent_refs_count_each_route_once_per_listener() {
    // API validation rejects overlapping references. The pure builder still
    // counts routes, not parentRefs, if such an input reaches it.
    let refs = json!([
        { "name": "gw" },
        { "name": "gw", "sectionName": "postgres" },
        { "name": "gw", "port": 5432 }
    ]);
    let mut tcp = tcp_route("db", None, json!([{ "name": "postgres", "port": 5432 }]));
    tcp.spec.parent_refs = Some(from_json(refs));
    let mut udp = udp_route("dns");
    udp.spec.parent_refs = Some(from_json(json!([
        { "name": "gw" },
        { "name": "gw", "sectionName": "dns" },
        { "name": "gw", "port": 5353 }
    ])));
    let out = build(&l4_config(), &l4_inputs(vec![tcp], vec![udp]));
    assert_eq!(out.ir.l4_frontends.len(), 2);
    for route in &out.routes {
        assert_eq!(route.parents.len(), 3);
        assert!(route.parents.iter().all(|p| p.accepted));
        assert!(route.parents.iter().all(|p| p.problems.is_empty()));
    }
    for listener in &out.gateways[0].listeners {
        assert_eq!(listener.attached_routes, 1);
    }
}

/// The weight-0 drain of a single backendRef is refused at layer 4 as on an
/// HTTPRoute, and is the one rejection easy to forget down here. Several
/// weighted backendRefs are split instead: see `tests/l4_weights.rs`.
#[test]
fn a_single_drained_backend_is_refused() {
    let zero = build(
        &l4_config(),
        &l4_inputs(
            vec![tcp_route(
                "db",
                None,
                json!([{ "name": "postgres", "port": 5432, "weight": 0 }]),
            )],
            vec![],
        ),
    );
    assert!(
        zero.ir.l4_frontends.is_empty(),
        "a drained backend routes nothing"
    );
    assert!(!zero.routes[0].parents[0].resolved_refs);
    assert!(zero.routes[0].parents[0]
        .problems
        .iter()
        .any(|p| matches!(p, Problem::ZeroWeightBackendUnsupported { .. })));
}

/// A listener serves exactly one route kind. A TCPRoute pointed at an
/// HTTP-only Gateway has no parent to bind to — it must say so, not attach
/// silently to a listener that cannot carry it.
#[test]
fn a_tcp_route_does_not_bind_to_an_http_listener() {
    let mut inputs = l4_inputs(
        vec![tcp_route(
            "db",
            None,
            json!([{ "name": "postgres", "port": 5432 }]),
        )],
        vec![],
    );
    inputs.gateways = arcs(vec![http_gateway()]);
    let out = build(&l4_config(), &inputs);

    assert!(out.ir.l4_frontends.is_empty());
    // The parentRef did address a listener; that listener just does not serve
    // TCPRoute — which the Gateway API spells `NotAllowedByListeners`.
    assert_eq!(
        out.routes[0].parents[0].accepted_reason,
        "NotAllowedByListeners"
    );
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 0);
}

/// A layer-4 port the exposure table does not carry has no Service port
/// routing to it, so a listener on it could never receive traffic.
#[test]
fn an_unexposed_l4_listener_port_is_refused() {
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "postgres", "protocol": "TCP", "port": 9999 }
        ]}
    }));
    let mut inputs = l4_inputs(
        vec![tcp_route(
            "db",
            None,
            json!([{ "name": "postgres", "port": 5432 }]),
        )],
        vec![],
    );
    inputs.gateways = arcs(vec![gw]);
    let out = build(&l4_config(), &inputs);

    assert!(out.ir.l4_frontends.is_empty());
    let l = &out.gateways[0].listeners[0];
    assert!(!l.accepted);
    assert_eq!(l.accepted_reason, "PortUnavailable");
    assert!(out.gateways[0]
        .problems
        .iter()
        .any(|p| matches!(p, Problem::PortNotExposed { declared: 9999, .. })));
    // The listener still declares which kind it would have served.
    assert_eq!(l.supported_kinds, ["TCPRoute"]);
}

/// A layer-4 socket carries exactly one route and has no hostname to
/// arbitrate with, so the exposure table may name the namespace allowed to
/// claim it — and a Gateway from anywhere else is refused, not served.
#[test]
fn an_l4_listener_honours_the_ports_owner() {
    let mut cfg = l4_config();
    cfg.exposure
        .iter_mut()
        .find(|e| e.name == "postgres")
        .unwrap()
        .owner = Some("infra".to_string());
    let inputs = l4_inputs(
        vec![tcp_route(
            "db",
            None,
            json!([{ "name": "postgres", "port": 5432 }]),
        )],
        vec![],
    );
    let out = build(&cfg, &inputs);

    assert!(out.ir.l4_frontends.is_empty());
    let l = &out.gateways[0].listeners[0];
    assert!(!l.accepted);
    assert_eq!(l.accepted_reason, "PortUnavailable");
    assert!(out.gateways[0].problems.iter().any(|p| matches!(
        p,
        Problem::ListenerPortNotOwned { port: 5432, owner, claimed_by, .. }
            if owner == "infra" && claimed_by == "demo"
    )));
}

/// A listener attaches to the exposure entry that serves *its own* port, not
/// to the first entry of its protocol. With several HTTPS ports exposed,
/// picking the first would land a Gateway's routes — and its certificate — on
/// a port it never declared.
///
/// The chart renders every configured HTTPS bind. The builder must select
/// the corresponding entry rather than guessing from the protocol.
#[test]
fn a_listener_binds_to_the_entry_serving_its_own_port() {
    let cfg = BuildConfig {
        exposure: vec![
            ExposedPort {
                name: "https".to_string(),
                port: 443,
                bind: 8443,
                protocol: ExposedProtocol::Https,
                transport: Some("TCP".to_string()),
                owner: None,
            },
            ExposedPort {
                name: "https-alt".to_string(),
                port: 9443,
                bind: 9444,
                protocol: ExposedProtocol::Https,
                transport: Some("TCP".to_string()),
                owner: None,
            },
        ],
        ..Default::default()
    };
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [{
            "name": "https", "protocol": "HTTPS", "port": 9443,
            "hostname": "app.example.com",
            "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] }
        }]}
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route_to_web(false)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        ..Default::default()
    };
    let out = build(&cfg, &inputs);

    assert_eq!(out.ir.certificates.len(), 1);
    assert_eq!(out.ir.certificates[0].listener.port(), 9444);
    assert!(!out.ir.frontends.is_empty());
    for f in &out.ir.frontends {
        assert_eq!(f.listener.port(), 9444, "frontends follow their listener");
    }
}

#[test]
fn a_route_sharing_no_hostname_with_its_listener_is_not_accepted() {
    // The shape the conformance suite pins: a listener with a hostname, two
    // routes that inherit it, and one whose own hostname intersects nothing.
    //
    // The odd one out is attached to nothing, so it must say so — reading
    // Accepted while serving no traffic is the silent-acceptance this project
    // exists to avoid — and it must not inflate the listener's attachedRoutes,
    // which is the count of routes actually bound to it.
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80, "hostname": "foo.example.com" }
        ]}
    }));
    let inherits: HttpRoute = from_json(json!({
        "metadata": { "name": "inherits", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let elsewhere: HttpRoute = from_json(json!({
        "metadata": { "name": "elsewhere", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["not-accepted.test.com"],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![inherits, elsewhere]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    let inherits = out.routes.iter().find(|r| r.name == "inherits").unwrap();
    assert!(inherits.parents[0].accepted);
    let elsewhere = out.routes.iter().find(|r| r.name == "elsewhere").unwrap();
    assert!(!elsewhere.parents[0].accepted, "it is attached to nothing");
    assert_eq!(
        elsewhere.parents[0].accepted_reason,
        "NoMatchingListenerHostname"
    );

    assert_eq!(
        out.gateways[0].listeners[0].attached_routes, 1,
        "only the route the listener actually carries counts"
    );
    // And nothing was programmed for the route that matches no hostname.
    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(out.ir.frontends[0].hostname, "foo.example.com");
}

#[test]
fn an_empty_hostname_list_attaches_like_an_absent_one() {
    // The apiserver keeps an explicit `hostnames: []`, and a chart rendering
    // `{{ toYaml .Values.hostnames }}` writes one. The Gateway API reads it as
    // a route that specifies no hostname: it must bind, count and route exactly
    // as the same route without the field — it used to read
    // `NoMatchingListenerHostname` with nothing programmed.
    let build_with = |listener_hostname: Option<&str>, hostnames: Option<serde_json::Value>| {
        let mut listener = json!({ "name": "http", "protocol": "HTTP", "port": 80 });
        if let Some(h) = listener_hostname {
            listener["hostname"] = json!(h);
        }
        let gw: Gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [listener] }
        }));
        let mut route = json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "rules": [{
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/app" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }]
            }
        });
        if let Some(h) = hostnames {
            route["spec"]["hostnames"] = h;
        }
        let route: HttpRoute = from_json(route);
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![gw]),
            http_routes: arcs(vec![route]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            ..Default::default()
        };
        (
            inputs.http_routes[0].spec.hostnames.clone(),
            build(&BuildConfig::default(), &inputs),
        )
    };

    for (listener_hostname, served) in [
        (None, "*"),
        (Some("app.example.com"), "app.example.com"),
        (Some("*.example.com"), "*.example.com"),
    ] {
        let (absent_spec, absent) = build_with(listener_hostname, None);
        let (empty_spec, empty) = build_with(listener_hostname, Some(json!([])));
        assert_eq!(absent_spec, None);
        assert_eq!(empty_spec, Some(vec![]), "the empty list survives decoding");

        assert_eq!(empty, absent, "listener hostname {listener_hostname:?}");
        let parent = &empty.routes[0].parents[0];
        assert!(parent.accepted, "listener hostname {listener_hostname:?}");
        assert_eq!(parent.accepted_reason, "Accepted");
        assert_eq!(empty.gateways[0].listeners[0].attached_routes, 1);
        assert_eq!(empty.ir.frontends.len(), 1);
        assert_eq!(empty.ir.frontends[0].hostname, served);
    }
}

// ---------------------------------------------------------------------------
// RequestRedirect targets (hostname / path / port)
// ---------------------------------------------------------------------------

/// An HTTPRoute with one redirect-only rule carrying `requestRedirect`.
fn redirect_route(request_redirect: serde_json::Value) -> HttpRoute {
    from_json(json!({
        "metadata": { "name": "redir", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                "filters": [{ "type": "RequestRedirect", "requestRedirect": request_redirect }]
            }]
        }
    }))
}

fn build_redirect(request_redirect: serde_json::Value) -> sozu_gw_builder::BuildOutput {
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![redirect_route(request_redirect)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    build(&BuildConfig::default(), &inputs)
}

/// The exact shape `HTTPRouteRedirectHostAndStatus` pins: a hostname target,
/// no scheme and no statusCode. It used to be refused wholesale — the
/// scheme-less guard existed because without a target the `Location` echoes the
/// request and the client loops. A hostname *is* a target, so there is no loop.
#[test]
fn a_hostname_redirect_needs_neither_scheme_nor_status() {
    let out = build_redirect(json!({ "hostname": "example.org" }));

    assert!(out.routes[0].parents[0].accepted);
    assert!(out.routes[0].parents[0].problems.is_empty());
    let redirect = out.ir.frontends[0]
        .filters
        .redirect
        .as_ref()
        .expect("programmed");
    assert_eq!(redirect.hostname.as_deref(), Some("example.org"));
    // Unset scheme and path keep the request's own — Sōzu's USE_SAME.
    assert_eq!(redirect.scheme, None);
    assert_eq!(redirect.path, None);
    // Gateway API's default statusCode is 302.
    assert_eq!(redirect.status, ir::RedirectStatus::Found);
}

#[test]
fn a_redirect_carries_status_path_and_port_targets() {
    let out = build_redirect(json!({
        "statusCode": 301,
        "hostname": "example.org",
        "port": 8443,
        "path": { "type": "ReplaceFullPath", "replaceFullPath": "/moved" }
    }));
    let redirect = out.ir.frontends[0].filters.redirect.as_ref().unwrap();
    assert_eq!(redirect.status, ir::RedirectStatus::MovedPermanently);
    assert_eq!(redirect.hostname.as_deref(), Some("example.org"));
    assert_eq!(redirect.path.as_deref(), Some("/moved"));
    assert_eq!(redirect.port, Some(8443));
}

/// A path target is admitted only as a literal absolute path Sōzu can carry
/// the request's query after: a template sigil, a query or a fragment of
/// its own, and anything Sōzu would write unchecked into the `Location`
/// header are refused, the rule with them, instead of being programmed with
/// a broken `Location`. So is a hostname target carrying a control character
/// or whitespace, which its CRD pattern already excludes.
#[test]
fn a_redirect_target_that_is_not_a_plain_literal_is_refused() {
    for (target, needle) in [
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "" } }),
            "absolute",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "moved" } }),
            "absolute",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/moved?x=1" } }),
            "'?'",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/moved#top" } }),
            "'#'",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/new\r\nX-Smuggled: 1" } }),
            "control character",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/a b" } }),
            "whitespace",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/a\u{7f}" } }),
            "control",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/caf\u{e9}" } }),
            "percent-encoded",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/a|b" } }),
            "percent-encoded",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/{id}" } }),
            "percent-encoded",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/a\\b" } }),
            "percent-encoded",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/100%" } }),
            "percent-encoded",
        ),
        (
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/a%zz" } }),
            "percent-encoded",
        ),
        (
            json!({ "hostname": "example.org\r\nX-Smuggled: 1" }),
            "control character",
        ),
        (json!({ "hostname": "example .org" }), "whitespace"),
    ] {
        let out = build_redirect(target.clone());
        assert!(
            out.ir.frontends.is_empty(),
            "{target} must not be programmed"
        );
        assert!(!out.routes[0].parents[0].accepted, "{target}");
        assert_eq!(out.routes[0].parents[0].accepted_reason, "UnsupportedValue");
        assert!(
            out.routes[0].parents[0].problems.iter().any(|p| matches!(
                p,
                Problem::FilterUnsupported { kind }
                    if kind.starts_with("RequestRedirect") && kind.contains(needle)
            )),
            "{target}: {:?}",
            out.routes[0].parents[0].problems
        );
    }
}

/// A path target holding only what the Gateway API admits in a path match —
/// RFC 3986's path characters, percent-encodings included — is programmed as
/// written: a `?` or `#` meant as path data goes through percent-encoded.
#[test]
fn a_redirect_path_target_in_the_path_character_set_is_programmed() {
    let target = "/a%3Fb%23c/~user/-._!&'()*+,;=:@";
    let out = build_redirect(json!({
        "path": { "type": "ReplaceFullPath", "replaceFullPath": target }
    }));
    assert!(out.routes[0].parents[0].accepted);
    assert!(
        out.routes[0].parents[0].problems.is_empty(),
        "{:?}",
        out.routes[0].parents[0].problems
    );
    let redirect = out.ir.frontends[0].filters.redirect.as_ref().unwrap();
    assert_eq!(redirect.path.as_deref(), Some(target));
}

/// A path target keeps the request's query wherever Sōzu can carry it: on a
/// path-only (`REGEX_PATH`) frontend, every match but the root prefix. On the
/// root, Sōzu's own `Prefix "/"`, it drops it (measured), and the redirect is
/// programmed there as it always was.
#[test]
fn a_redirect_path_target_rides_on_a_path_only_rule_except_on_the_root() {
    use sozu_command_lib::proto::command::{request::RequestType, PathRuleKind};
    let route = |path: serde_json::Value| -> HttpRoute {
        from_json(json!({
            "metadata": { "name": "redir", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [{
                    "matches": [{ "path": path }],
                    "filters": [{ "type": "RequestRedirect", "requestRedirect": {
                        "path": { "type": "ReplaceFullPath", "replaceFullPath": "/new" } } }]
                }]
            }
        }))
    };
    for (path, kind) in [
        (
            json!({ "type": "PathPrefix", "value": "/old" }),
            PathRuleKind::RegexPath,
        ),
        (
            json!({ "type": "Exact", "value": "/old" }),
            PathRuleKind::RegexPath,
        ),
        (
            json!({ "type": "Exact", "value": "/" }),
            PathRuleKind::RegexPath,
        ),
        (
            json!({ "type": "RegularExpression", "value": "^/old/[0-9]+$" }),
            PathRuleKind::RegexPath,
        ),
        (
            json!({ "type": "PathPrefix", "value": "/" }),
            PathRuleKind::Prefix,
        ),
    ] {
        let out = build(&BuildConfig::default(), &inputs_with(route(path.clone())));
        assert!(out.routes[0].parents[0].accepted, "{path}");
        assert!(out.routes[0].parents[0].problems.is_empty(), "{path}");
        let front = &out.ir.frontends[0];
        assert_eq!(front.cluster_id, None, "{path}");
        assert_eq!(front.path_only, kind == PathRuleKind::RegexPath, "{path}");
        let requests =
            sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("translates");
        let payload = requests
            .iter()
            .find_map(|r| match &r.request_type {
                Some(RequestType::AddHttpFrontend(f)) => Some(f),
                _ => None,
            })
            .expect("one frontend");
        assert_eq!(payload.path.kind, kind as i32, "{path}");
        assert_eq!(payload.rewrite_path.as_deref(), Some("/new"), "{path}");
    }
}

/// `ReplacePrefixMatch` needs the matched prefix's remainder, and `$PATH[n]`
/// indexes the path rule's regex captures — the regex a Kubernetes prefix
/// compiles to has exactly one group, the element boundary. Measured, so this
/// is a refusal with a reason rather than a gap.
#[test]
fn replace_prefix_match_is_refused() {
    let out = build_redirect(json!({
        "hostname": "example.org",
        "path": { "type": "ReplacePrefixMatch", "replacePrefixMatch": "/prefix" }
    }));
    assert!(out.ir.frontends.is_empty(), "the rule is skipped");
    assert!(!out.routes[0].parents[0].accepted);
    assert_eq!(out.routes[0].parents[0].accepted_reason, "UnsupportedValue");
}

/// The one that would take the cluster down. `$` opens Sōzu's rewrite-template
/// grammar and an unparseable template makes it **reject the frontend**;
/// translation is all-or-nothing, so a single such route would fail every
/// reconcile, for every tenant. Refused in the builder instead.
#[test]
fn a_dollar_in_a_redirect_target_is_refused_not_forwarded() {
    for target in [
        json!({ "hostname": "ex$ample.org" }),
        json!({ "hostname": "example.org",
                "path": { "type": "ReplaceFullPath", "replaceFullPath": "/price$100" } }),
    ] {
        let out = build_redirect(target.clone());
        assert!(
            out.ir.frontends.is_empty(),
            "{target} must not be programmed"
        );
        assert!(out.routes[0].parents[0]
            .problems
            .iter()
            .any(|p| matches!(p, Problem::FilterUnsupported { kind } if kind.contains('$'))));
    }
}

/// A redirect target and a URLRewrite compile to the *same* three Sōzu fields,
/// so one would silently overwrite the other.
#[test]
fn a_redirect_combined_with_url_rewrite_is_refused() {
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "redir", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": ["app.example.com"],
            "rules": [{
                "matches": [{ "path": { "type": "PathPrefix", "value": "/" } }],
                "filters": [
                    { "type": "RequestRedirect", "requestRedirect": { "hostname": "example.org" } },
                    { "type": "URLRewrite", "urlRewrite": { "hostname": "other.example.com" } }
                ]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![http_gateway()]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(out.ir.frontends.is_empty());
    assert!(out.routes[0].parents[0]
        .problems
        .iter()
        .any(|p| matches!(p, Problem::FilterUnsupported { kind }
            if kind.contains("combined with RequestRedirect"))));
}

/// The port a redirect's `Location` names is the Gateway API's
/// (`HTTPRequestRedirectFilter.port`): the rule's own, else the well-known
/// port of its scheme, else the port of the listener the request came in on —
/// written only when it is not the well-known port of the `Location`'s scheme.
/// Sōzu strips the request's port and writes back `rewrite_port` alone, so the
/// listener's port has to be settled per listener, from the port the Gateway
/// declared (the exposure entry's advertised port), never from the bind. Only
/// that case gains a `rewrite_port`: every other redirect keeps the frontend
/// an earlier build programmed.
mod redirect_port {
    use super::*;
    use sozu_command_lib::proto::command::request::RequestType;
    use sozu_command_lib::proto::command::{RedirectScheme, RequestHttpFrontend};

    fn entry(name: &str, port: u16, bind: u16, protocol: ExposedProtocol) -> ExposedPort {
        ExposedPort {
            name: name.to_string(),
            port,
            bind,
            protocol,
            transport: Some("TCP".to_string()),
            owner: None,
        }
    }

    /// The chart's 80/443, bound unprivileged, plus an HTTP and an HTTPS port
    /// advertised at 8080 and 8443 and bound elsewhere — the shape the v1.7.0
    /// conformance run exposed 8080 with. Every bind differs from every
    /// advertised port, so a port taken from the bind cannot pass.
    fn config() -> BuildConfig {
        BuildConfig {
            exposure: vec![
                entry("http", 80, 8080, ExposedProtocol::Http),
                entry("https", 443, 8443, ExposedProtocol::Https),
                entry("http-8080", 8080, 18080, ExposedProtocol::Http),
                entry("https-8443", 8443, 18443, ExposedProtocol::Https),
            ],
            ..Default::default()
        }
    }

    fn gateway(name: &str, protocol: &str, port: u16) -> Gateway {
        let mut listener = json!({ "name": "l", "protocol": protocol, "port": port });
        if protocol == "HTTPS" {
            listener["hostname"] = json!("app.example.com");
            listener["tls"] = json!({ "mode": "Terminate",
                "certificateRefs": [{ "name": "app-tls" }] });
        }
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [listener] }
        }))
    }

    /// A route on `gateway` with one redirect-only rule per `(path, filter)`.
    fn route(gateway: &str, rules: &[(&str, serde_json::Value)]) -> HttpRoute {
        let rules: Vec<_> = rules
            .iter()
            .map(|(path, redirect)| {
                json!({
                    "matches": [{ "path": { "type": "PathPrefix", "value": path } }],
                    "filters": [{ "type": "RequestRedirect", "requestRedirect": redirect }]
                })
            })
            .collect();
        from_json(json!({
            "metadata": { "name": format!("to-{gateway}"), "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": gateway }],
                "hostnames": ["app.example.com"],
                "rules": rules
            }
        }))
    }

    /// The scheme and port Sōzu 2.3.7 writes into the `Location` of a redirect
    /// frontend (`resolve_redirect_scheme` and `build_redirect_location` in
    /// the upstream source; the port measured, PROTOCOL.md §13): the
    /// frontend's scheme, else the request's — HTTPS on a TLS listener; the
    /// port from `rewrite_port` alone, left out when it is the well-known
    /// port of that scheme.
    fn location(payload: &RequestHttpFrontend, tls: bool) -> (&'static str, Option<u32>) {
        let scheme = match payload.redirect_scheme.map(RedirectScheme::try_from) {
            Some(Ok(RedirectScheme::UseHttps)) => "https",
            Some(Ok(RedirectScheme::UseHttp)) => "http",
            _ if tls => "https",
            _ => "http",
        };
        let port = match (payload.rewrite_port, scheme) {
            (Some(80), "http") | (Some(443), "https") => None,
            (port, _) => port,
        };
        (scheme, port)
    }

    /// Gateway, its listener's protocol and port, the rule's path and
    /// `requestRedirect`, the scheme and port the `Location` names, then the
    /// `rewrite_port` programmed for it.
    type Case = (
        &'static str,
        &'static str,
        u16,
        &'static str,
        serde_json::Value,
        &'static str,
        Option<u32>,
        Option<u32>,
    );

    /// Gateway API v1.7.0 `HTTPRouteRedirectPortAndScheme`, case for case,
    /// plus an HTTPS listener off 443 and a scheme naming the 8080 listener's
    /// own, which the suite does not exercise. The `Location` must name the
    /// listener's port when the rule names neither scheme nor port: the
    /// suite's one failing case was the 8080 listener's, answered with no port
    /// at all.
    ///
    /// The last column is what Sōzu is sent. It is the rule's own port, the
    /// well-known port of its own `scheme` dropped, on every row but the two
    /// that name neither on a listener off its scheme's well-known port: those
    /// gain the listener's, and every other frontend is the one an earlier
    /// build programmed, its `Location` already right — Sōzu leaves the
    /// well-known port out of it.
    #[test]
    fn the_location_names_the_gateway_api_port_on_every_listener() {
        // Every rule of the suite redirects to `example.org`.
        let to = |extra: serde_json::Value| {
            let mut redirect = json!({ "hostname": "example.org" });
            for (k, v) in extra.as_object().expect("object").iter() {
                redirect[k] = v.clone();
            }
            redirect
        };
        #[rustfmt::skip]
        let cases: &[Case] = &[
            ("gw-80", "HTTP", 80, "/scheme-nil-and-port-nil", to(json!({})), "http", None, None),
            ("gw-80", "HTTP", 80, "/scheme-nil-and-port-80", to(json!({ "port": 80 })), "http", None, Some(80)),
            ("gw-80", "HTTP", 80, "/scheme-nil-and-port-8080", to(json!({ "port": 8080 })), "http", Some(8080), Some(8080)),
            ("gw-80", "HTTP", 80, "/scheme-https-and-port-nil", to(json!({ "scheme": "https" })), "https", None, None),
            ("gw-80", "HTTP", 80, "/scheme-https-and-port-443", to(json!({ "scheme": "https", "port": 443 })), "https", None, None),
            ("gw-80", "HTTP", 80, "/scheme-https-and-port-8443", to(json!({ "scheme": "https", "port": 8443 })), "https", Some(8443), Some(8443)),
            ("gw-8080", "HTTP", 8080, "/scheme-nil-and-port-nil", to(json!({})), "http", Some(8080), Some(8080)),
            ("gw-8080", "HTTP", 8080, "/scheme-nil-and-port-80", to(json!({ "port": 80 })), "http", None, Some(80)),
            ("gw-8080", "HTTP", 8080, "/scheme-https-and-port-nil", to(json!({ "scheme": "https" })), "https", None, None),
            // The listener's own scheme, named: its well-known port, not the
            // listener's, which only a scheme-less redirect keeps.
            ("gw-8080", "HTTP", 8080, "/scheme-http-and-port-nil", to(json!({ "scheme": "http" })), "http", None, None),
            ("gw-443", "HTTPS", 443, "/scheme-nil-and-port-nil", to(json!({})), "https", None, None),
            ("gw-443", "HTTPS", 443, "/scheme-nil-and-port-443", to(json!({ "port": 443 })), "https", None, Some(443)),
            ("gw-443", "HTTPS", 443, "/scheme-nil-and-port-8443", to(json!({ "port": 8443 })), "https", Some(8443), Some(8443)),
            ("gw-443", "HTTPS", 443, "/scheme-http-and-port-nil", to(json!({ "scheme": "http" })), "http", None, None),
            ("gw-443", "HTTPS", 443, "/scheme-http-and-port-80", to(json!({ "scheme": "http", "port": 80 })), "http", None, None),
            ("gw-443", "HTTPS", 443, "/scheme-http-and-port-8080", to(json!({ "scheme": "http", "port": 8080 })), "http", Some(8080), Some(8080)),
            ("gw-8443", "HTTPS", 8443, "/scheme-nil-and-port-nil", to(json!({})), "https", Some(8443), Some(8443)),
            ("gw-8443", "HTTPS", 8443, "/scheme-nil-and-port-80", to(json!({ "port": 80 })), "https", Some(80), Some(80)),
            ("gw-8443", "HTTPS", 8443, "/scheme-nil-and-port-443", to(json!({ "port": 443 })), "https", None, Some(443)),
            ("gw-8443", "HTTPS", 8443, "/scheme-http-and-port-nil", to(json!({ "scheme": "http" })), "http", None, None),
            ("gw-8443", "HTTPS", 8443, "/scheme-https-and-port-nil", to(json!({ "scheme": "https" })), "https", None, None),
        ];

        let mut gateways = BTreeMap::new();
        let mut rules: BTreeMap<&str, Vec<(&str, serde_json::Value)>> = BTreeMap::new();
        for (gw, protocol, port, path, filter, ..) in cases {
            gateways.insert(*gw, gateway(gw, protocol, *port));
            rules.entry(*gw).or_default().push((*path, filter.clone()));
        }
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(gateways.into_values().collect()),
            http_routes: arcs(rules.iter().map(|(gw, rules)| route(gw, rules)).collect()),
            secrets: arcs(vec![tls_secret()]),
            ..Default::default()
        };
        let cfg = config();
        let out = build(&cfg, &inputs);
        for r in &out.routes {
            assert!(r.parents[0].accepted, "{}: {:?}", r.name, r.parents[0]);
            assert!(
                r.parents[0].problems.is_empty(),
                "{}: {:?}",
                r.name,
                r.parents[0]
            );
        }
        assert_eq!(out.ir.frontends.len(), cases.len());

        let requests =
            sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("translates");
        let payloads: BTreeMap<String, (bool, &RequestHttpFrontend)> = requests
            .iter()
            .filter_map(|r| match &r.request_type {
                Some(RequestType::AddHttpFrontend(p)) => Some((p.to_string(), (false, p))),
                Some(RequestType::AddHttpsFrontend(p)) => Some((p.to_string(), (true, p))),
                _ => None,
            })
            .collect();
        for (_, protocol, port, path, filter, scheme, want, programmed) in cases {
            let bind = cfg
                .exposure
                .iter()
                .find(|e| {
                    e.port == *port
                        && (protocol == &"HTTPS") == (e.protocol == ExposedProtocol::Https)
                })
                .expect("exposed")
                .bind;
            let f = out
                .ir
                .frontends
                .iter()
                .find(|f| {
                    f.listener.port() == bind && f.path == ir::PathMatch::Prefix(path.to_string())
                })
                .unwrap_or_else(|| panic!("{protocol} {port} {path}: no frontend"));
            let (tls, payload) = payloads[&f.sozu_route_key().key];
            assert_eq!(tls, f.tls);
            assert_eq!(
                location(payload, tls),
                (*scheme, *want),
                "{protocol} listener on {port}, {path} ({filter})"
            );
            assert_eq!(
                payload.rewrite_port, *programmed,
                "{protocol} {port} {path}"
            );
        }
    }

    /// An upgrade re-sends only the redirects whose `Location` was wrong.
    /// Sōzu serves a request two method-less regex rules of one hostname both
    /// match from the one it added last (#80), so a frontend removed and added
    /// again can take requests a more specific rule served until then. Here a
    /// prefix redirect naming its listener's port overlaps an `Exact` redirect
    /// beneath it, on the 80 listener and on the 8080 one: neither may move,
    /// and only the scheme- and port-less redirect on 8080 is sent again.
    #[test]
    fn an_upgrade_resends_only_the_redirects_whose_location_was_wrong() {
        let gw: Gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "protocol": "HTTP", "port": 80 },
                { "name": "http-8080", "protocol": "HTTP", "port": 8080 }
            ]}
        }));
        let rule = |kind: &str, path: &str, redirect: serde_json::Value| {
            json!({
                "matches": [{ "path": { "type": kind, "value": path } }],
                "filters": [{ "type": "RequestRedirect", "requestRedirect": redirect }]
            })
        };
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "moves", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [
                    rule("PathPrefix", "/foo", json!({ "hostname": "a.example", "port": 80 })),
                    rule("Exact", "/foo/bar", json!({ "hostname": "b.example", "scheme": "http" })),
                    rule("PathPrefix", "/moved", json!({ "hostname": "c.example" })),
                ]
            }
        }));
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![gw]),
            http_routes: arcs(vec![route]),
            ..Default::default()
        };
        let out = build(&config(), &inputs);
        assert!(out.routes[0].parents[0].accepted);
        assert_eq!(out.ir.frontends.len(), 6);

        // What an earlier build programmed on both listeners: each rule's
        // redirect as written.
        let earlier = |path: &ir::PathMatch| match path {
            ir::PathMatch::Prefix(p) if p == "/foo" => (None, "a.example", Some(80)),
            ir::PathMatch::Exact(p) if p == "/foo/bar" => {
                (Some(ir::Scheme::Http), "b.example", None)
            }
            ir::PathMatch::Prefix(p) if p == "/moved" => (None, "c.example", None),
            other => panic!("unexpected path {other:?}"),
        };
        let mut shadow = out.ir.clone();
        for (f, before) in out.ir.frontends.iter().zip(&mut shadow.frontends) {
            let redirect = f.filters.redirect.as_ref().expect("a redirect");
            let (scheme, hostname, port) = earlier(&f.path);
            assert_eq!(redirect.scheme, scheme);
            assert_eq!(redirect.hostname.as_deref(), Some(hostname));
            let moved = f.listener.port() == 18080 && hostname == "c.example";
            assert_eq!(
                redirect.port,
                if moved { Some(8080) } else { port },
                "{:?} on {}",
                f.path,
                f.listener
            );
            before.filters.redirect.as_mut().expect("a redirect").port = port;
        }

        let reqs = sozu_gw_translator::reconcile(&shadow, &out.ir).expect("reconcile");
        let [removed, added] = reqs.as_slice() else {
            panic!("one frontend sent again, got {reqs:?}");
        };
        let (
            Some(RequestType::RemoveHttpFrontend(removed)),
            Some(RequestType::AddHttpFrontend(added)),
        ) = (&removed.request_type, &added.request_type)
        else {
            panic!("removed, then added: {reqs:?}");
        };
        for (payload, port) in [(removed, None), (added, Some(8080))] {
            assert_eq!(payload.rewrite_host.as_deref(), Some("c.example"));
            assert_eq!(payload.rewrite_port, port);
            assert_eq!(payload.address.port, 18080);
        }
    }

    /// One rule attached to two listeners of one Gateway is two frontends, and
    /// each names its own listener's port. The rule's filters used to be one
    /// value copied onto every listener, which is how the 8080 listener's
    /// `Location` lost its port.
    #[test]
    fn one_rule_on_two_listeners_names_each_listener_port() {
        let gw: Gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "protocol": "HTTP", "port": 80 },
                { "name": "http-8080", "protocol": "HTTP", "port": 8080 }
            ]}
        }));
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![gw]),
            http_routes: arcs(vec![route(
                "gw",
                &[("/moved", json!({ "hostname": "example.org" }))],
            )]),
            ..Default::default()
        };
        let out = build(&config(), &inputs);
        assert!(out.routes[0].parents[0].accepted);
        let mut ports: Vec<_> = out
            .ir
            .frontends
            .iter()
            .map(|f| {
                let redirect = f.filters.redirect.as_ref().expect("a redirect");
                assert_eq!(redirect.hostname.as_deref(), Some("example.org"));
                (f.listener.port(), redirect.port)
            })
            .collect();
        ports.sort();
        assert_eq!(ports, [(8080, None), (18080, Some(8080))]);
    }

    /// A redirect naming only its status (HTTPRoute308Redirect's shape) names
    /// no scheme and no port either, so its `Location` is the request URL on
    /// the listener's port: `:8080` on an HTTP listener declared at 8080 and
    /// `:8443` on an HTTPS one at 8443, nothing on 80 and 443. Sōzu drops the
    /// port the client sent, so a status-only redirect programmed without the
    /// listener's sent a client of the 8080 listener to port 80.
    #[test]
    fn a_status_only_redirect_keeps_the_listener_port() {
        let cases: &[(&str, &str, u16, &str, Option<u32>)] = &[
            ("gw-80", "HTTP", 80, "http", None),
            ("gw-8080", "HTTP", 8080, "http", Some(8080)),
            ("gw-443", "HTTPS", 443, "https", None),
            ("gw-8443", "HTTPS", 8443, "https", Some(8443)),
        ];
        for body in [json!({ "statusCode": 308 }), json!({})] {
            let inputs = Inputs {
                gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
                gateways: arcs(
                    cases
                        .iter()
                        .map(|(gw, protocol, port, ..)| gateway(gw, protocol, *port))
                        .collect(),
                ),
                http_routes: arcs(
                    cases
                        .iter()
                        .map(|(gw, ..)| route(gw, &[("/permanent", body.clone())]))
                        .collect(),
                ),
                secrets: arcs(vec![tls_secret()]),
                ..Default::default()
            };
            let cfg = config();
            let out = build(&cfg, &inputs);
            for r in &out.routes {
                let parent = &r.parents[0];
                assert!(parent.accepted, "{body} {}: {parent:?}", r.name);
                assert!(parent.problems.is_empty(), "{body} {}: {parent:?}", r.name);
            }
            assert_eq!(out.ir.frontends.len(), cases.len(), "{body}");

            let requests =
                sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("translates");
            for (_, protocol, port, scheme, want) in cases {
                let tls = *protocol == "HTTPS";
                let bind = cfg
                    .exposure
                    .iter()
                    .find(|e| e.port == *port && tls == (e.protocol == ExposedProtocol::Https))
                    .expect("exposed")
                    .bind;
                let payload = requests
                    .iter()
                    .find_map(|r| match &r.request_type {
                        Some(RequestType::AddHttpFrontend(p))
                        | Some(RequestType::AddHttpsFrontend(p))
                            if p.address.port == u32::from(bind) =>
                        {
                            Some(p)
                        }
                        _ => None,
                    })
                    .unwrap_or_else(|| panic!("{body} {protocol} {port}: no frontend"));
                assert_eq!(payload.cluster_id, None, "{body} {protocol} {port}");
                assert_eq!(payload.redirect_scheme, None, "{body} {protocol} {port}");
                assert_eq!(payload.rewrite_host, None, "{body} {protocol} {port}");
                assert_eq!(payload.rewrite_path, None, "{body} {protocol} {port}");
                assert_eq!(payload.rewrite_port, *want, "{body} {protocol} {port}");
                assert_eq!(
                    location(payload, tls),
                    (*scheme, *want),
                    "{body} {protocol} listener on {port}"
                );
            }
        }
    }

    /// The v1.7.0 conformance objects as a run applies them: hostname-less
    /// routes (Sōzu's `*` host), the same paths on the 80 and the 8080
    /// listener, the HTTPS Gateway's four listeners, and each test's routes
    /// added, then deleted (`HTTPRoute308Redirect`, then
    /// `HTTPRouteRedirectHostAndStatus`, then `HTTPRouteRedirectPortAndScheme`
    /// beside a status-only redirect on the 8080 listener), every step diffed
    /// against the last. A redirect naming neither scheme nor port, the
    /// status-only one included, keeps its own listener's port whatever
    /// shares its paths and whatever came before: `:8080` on the 8080
    /// listener, none on 80 and 443.
    #[test]
    fn the_conformance_redirects_keep_the_listener_port_across_reconciles() {
        let http = |name: &str, port: u16| -> Gateway {
            from_json(json!({
                "metadata": { "name": name, "namespace": "demo" },
                "spec": { "gatewayClassName": "sozu", "listeners": [
                    { "name": "http", "protocol": "HTTP", "port": port } ] }
            }))
        };
        let https_listener = |name: &str, hostname: Option<&str>| {
            let mut l = json!({ "name": name, "protocol": "HTTPS", "port": 443,
                "tls": { "certificateRefs": [{ "name": "app-tls" }] } });
            if let Some(h) = hostname {
                l["hostname"] = json!(h);
            }
            l
        };
        let https: Gateway = from_json(json!({
            "metadata": { "name": "same-namespace-with-https-listener", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                https_listener("https", None),
                https_listener("https-with-hostname", Some("second-example.org")),
                https_listener("https-with-wildcard-hostname", Some("*.wildcard.org")),
                https_listener("https-with-hostname-matching-wildcard",
                    Some("fourth-example.wildcard.org")),
            ]}
        }));
        let route = |name: &str, gateway: &str, rules: &[(&str, serde_json::Value)]| {
            let rules: Vec<_> = rules
                .iter()
                .map(|(path, redirect)| {
                    json!({
                        "matches": [{ "path": { "type": "PathPrefix", "value": path } }],
                        "filters": [{ "type": "RequestRedirect", "requestRedirect": redirect }]
                    })
                })
                .collect();
            from_json::<HttpRoute>(json!({
                "metadata": { "name": name, "namespace": "demo" },
                "spec": { "parentRefs": [{ "name": gateway }], "rules": rules }
            }))
        };
        let to = |extra: serde_json::Value| {
            let mut redirect = json!({ "hostname": "example.org" });
            for (k, v) in extra.as_object().expect("object").iter() {
                redirect[k] = v.clone();
            }
            redirect
        };
        let on_80 = route(
            "http-route-for-listener-on-port-80",
            "same-namespace",
            &[
                ("/scheme-nil-and-port-nil", to(json!({}))),
                ("/scheme-nil-and-port-80", to(json!({ "port": 80 }))),
                ("/scheme-nil-and-port-8080", to(json!({ "port": 8080 }))),
                (
                    "/scheme-https-and-port-nil",
                    to(json!({ "scheme": "https" })),
                ),
                (
                    "/scheme-https-and-port-443",
                    to(json!({ "scheme": "https", "port": 443 })),
                ),
                (
                    "/scheme-https-and-port-8443",
                    to(json!({ "scheme": "https", "port": 8443 })),
                ),
            ],
        );
        let on_8080 = route(
            "http-route-for-listener-on-port-8080",
            "same-namespace-with-http-listener-on-8080",
            &[
                ("/scheme-nil-and-port-nil", to(json!({}))),
                ("/scheme-nil-and-port-80", to(json!({ "port": 80 }))),
                (
                    "/scheme-https-and-port-nil",
                    to(json!({ "scheme": "https" })),
                ),
            ],
        );
        let on_443 = route(
            "http-route-for-listener-on-port-443",
            "same-namespace-with-https-listener",
            &[
                ("/scheme-nil-and-port-nil", to(json!({}))),
                ("/scheme-nil-and-port-443", to(json!({ "port": 443 }))),
                ("/scheme-nil-and-port-8443", to(json!({ "port": 8443 }))),
                ("/scheme-http-and-port-nil", to(json!({ "scheme": "http" }))),
                (
                    "/scheme-http-and-port-80",
                    to(json!({ "scheme": "http", "port": 80 })),
                ),
                (
                    "/scheme-http-and-port-8080",
                    to(json!({ "scheme": "http", "port": 8080 })),
                ),
            ],
        );
        let status_only_8080 = route(
            "308-redirect-on-8080",
            "same-namespace-with-http-listener-on-8080",
            &[("/permanent", json!({ "statusCode": 308 }))],
        );
        let gateways = vec![http("same-namespace", 80), https.clone()];
        let mut with_8080 = gateways.clone();
        with_8080.push(http("same-namespace-with-http-listener-on-8080", 8080));
        let steps = [
            (
                gateways.clone(),
                vec![route(
                    "308-redirect",
                    "same-namespace",
                    &[("/permanent", json!({ "statusCode": 308 }))],
                )],
            ),
            (gateways.clone(), vec![]),
            (
                gateways.clone(),
                vec![route(
                    "redirect-host-and-status",
                    "same-namespace",
                    &[
                        ("/hostname-redirect", to(json!({}))),
                        ("/host-and-status", to(json!({ "statusCode": 301 }))),
                    ],
                )],
            ),
            (with_8080, vec![on_80, on_8080, on_443, status_only_8080]),
        ];

        let cfg = config();
        let mut shadow = ir::Ir::default();
        let mut last = Vec::new();
        for (gateways, routes) in steps {
            let inputs = Inputs {
                gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
                gateways: arcs(gateways),
                http_routes: arcs(routes),
                secrets: arcs(vec![tls_secret()]),
                ..Default::default()
            };
            let out = build(&cfg, &inputs);
            for r in &out.routes {
                for parent in &r.parents {
                    assert!(parent.accepted, "{}: {parent:?}", r.name);
                    assert!(parent.problems.is_empty(), "{}: {parent:?}", r.name);
                }
            }
            last = sozu_gw_translator::reconcile(&shadow, &out.ir).expect("translates");
            shadow = out.ir;
        }
        // 6 rules on 80, 3 + 1 on 8080, 6 on each of the four HTTPS listeners.
        assert_eq!(shadow.frontends.len(), 34);

        // What the last step adds: every frontend, none of them held before.
        let added: BTreeMap<String, (bool, &RequestHttpFrontend)> = last
            .iter()
            .filter_map(|r| match &r.request_type {
                Some(RequestType::AddHttpFrontend(p)) => Some((p.to_string(), (false, p))),
                Some(RequestType::AddHttpsFrontend(p)) => Some((p.to_string(), (true, p))),
                _ => None,
            })
            .collect();
        assert_eq!(added.len(), shadow.frontends.len());
        // The port a rule's path names: `…-and-port-8443` is 8443.
        let rule_port = |path: &str| -> Option<u32> { path.rsplit('-').next()?.parse().ok() };
        let mut from_listener = 0;
        for f in &shadow.frontends {
            let redirect = f.filters.redirect.as_ref().expect("a redirect");
            let (tls, payload) = added[&f.sozu_route_key().key];
            assert_eq!(tls, f.tls);
            let ir::PathMatch::Prefix(path) = &f.path else {
                panic!("a prefix: {:?}", f.path)
            };
            let (scheme, port) = match f.listener.port() {
                // The 8080 listener, bound at 18080: the rule's own target,
                // else the listener's port.
                18080 => match (path.as_str(), redirect.scheme) {
                    ("/scheme-https-and-port-nil", _) => ("https", None),
                    ("/scheme-nil-and-port-80", _) => ("http", None),
                    ("/scheme-nil-and-port-nil" | "/permanent", None) => {
                        from_listener += 1;
                        ("http", Some(8080))
                    }
                    other => panic!("unexpected rule on 8080: {other:?}"),
                },
                // 80 and 443, bound at 8080 and 8443: the rule's own port,
                // left out when it is the well-known one of the `Location`'s
                // scheme, and never the listener's.
                8080 | 8443 => {
                    let scheme = match (redirect.scheme, f.tls) {
                        (Some(ir::Scheme::Https), _) | (None, true) => "https",
                        _ => "http",
                    };
                    let port = rule_port(path)
                        .filter(|p| !matches!((scheme, *p), ("http", 80) | ("https", 443)));
                    (scheme, port)
                }
                other => panic!("unexpected bind {other}"),
            };
            assert_eq!(
                location(payload, tls),
                (scheme, port),
                "{} {path} ({redirect:?})",
                f.listener
            );
            assert_eq!(payload.address.port, u32::from(f.listener.port()));
        }
        // The conformance rule naming neither scheme nor port and the
        // status-only redirect, both on the 8080 listener.
        assert_eq!(from_listener, 2);
    }
}

/// A redirect is Sōzu's own answer, which never carries the frontend's
/// response header edits (measured on 2.3.7,
/// `docs/probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt`): a rule
/// asking for both is refused rather than served without the edits. Request
/// edits have no request to apply to beside a redirect, and stay programmed.
mod redirect_beside_header_modifiers {
    use super::*;

    const REFUSAL: &str = "ResponseHeaderModifier beside a RequestRedirect";

    /// One redirect rule carrying `filters` (and `backend_refs`, which the CRD
    /// forbids beside a redirect but an older one let through), followed, with
    /// `sibling`, by a plain rule that must keep routing whatever happens to
    /// the first.
    fn build_route(
        filters: serde_json::Value,
        backend_refs: serde_json::Value,
        sibling: bool,
    ) -> sozu_gw_builder::BuildOutput {
        let mut rules = vec![json!({
            "matches": [{ "path": { "type": "PathPrefix", "value": "/old" } }],
            "filters": filters,
            "backendRefs": backend_refs
        })];
        if sibling {
            rules.push(json!({
                "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                "backendRefs": [{ "name": "web", "port": 80 }]
            }));
        }
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": rules
            }
        }));
        build(&BuildConfig::default(), &inputs_with(route))
    }

    fn build_rule(
        filters: serde_json::Value,
        backend_refs: serde_json::Value,
    ) -> sozu_gw_builder::BuildOutput {
        build_route(filters, backend_refs, true)
    }

    fn redirected(out: &sozu_gw_builder::BuildOutput) -> Option<&ir::Frontend> {
        out.ir
            .frontends
            .iter()
            .find(|f| f.path == ir::PathMatch::Prefix("/old".into()))
    }

    fn plain_routes(out: &sozu_gw_builder::BuildOutput) -> bool {
        out.ir
            .frontends
            .iter()
            .any(|f| f.path == ir::PathMatch::Prefix("/plain".into()))
    }

    fn redirect() -> serde_json::Value {
        json!({ "type": "RequestRedirect", "requestRedirect": {
            "path": { "type": "ReplaceFullPath", "replaceFullPath": "/new" } } })
    }

    #[test]
    fn response_header_edits_beside_a_redirect_refuse_the_rule() {
        for modifier in [
            json!({ "set": [{ "name": "Cache-Control", "value": "no-store" }] }),
            json!({ "add": [{ "name": "X-Moved", "value": "yes" }] }),
            json!({ "remove": ["Sozu-Id"] }),
        ] {
            let edit =
                json!({ "type": "ResponseHeaderModifier", "responseHeaderModifier": modifier });
            for (filters, backend_refs) in [
                (json!([redirect(), edit.clone()]), json!([])),
                // Whatever the filter order: Sōzu's answer does not depend on it.
                (json!([edit.clone(), redirect()]), json!([])),
                // Past an older CRD, a redirect beside a backendRef still wins
                // over the cluster in Sōzu, so the edits are lost the same way.
                (
                    json!([redirect(), edit.clone()]),
                    json!([{ "name": "web", "port": 80 }]),
                ),
            ] {
                // The refused rule is a dropped rule: beside a rule left
                // serving the route stays accepted with it listed
                // (`PartiallyInvalid`); alone, the route has no rule left and
                // reads rejected.
                for sibling in [false, true] {
                    let out = build_route(filters.clone(), backend_refs.clone(), sibling);
                    let parent = &out.routes[0].parents[0];
                    assert!(redirected(&out).is_none(), "{filters}: not programmed");
                    let [dropped] = parent.dropped_rules.as_slice() else {
                        panic!("{filters}: {:?}", parent.dropped_rules);
                    };
                    assert_eq!((dropped.index, dropped.matches.as_ref()), (0, None));
                    assert!(!dropped.rejects_route(), "{filters}");
                    assert!(dropped.problems.iter().any(|p| matches!(p,
                        Problem::FilterUnsupported { kind } if kind.starts_with(REFUSAL))));
                    if sibling {
                        assert!(
                            plain_routes(&out),
                            "{filters}: the sibling rule keeps routing"
                        );
                        assert!(parent.accepted, "{filters}");
                        assert_eq!(parent.accepted_reason, "Accepted", "{filters}");
                    } else {
                        assert!(!parent.accepted, "{filters}");
                        assert_eq!(parent.accepted_reason, "UnsupportedValue", "{filters}");
                    }
                    assert_eq!(
                        parent
                            .problems
                            .iter()
                            .filter(|p| matches!(p, Problem::FilterUnsupported { kind }
                                if kind.starts_with(REFUSAL)))
                            .count(),
                        1,
                        "{filters}: {:?}",
                        parent.problems
                    );
                }
            }
        }
    }

    /// A redirect refused for its own sake still names the response edits, so
    /// fixing the status alone does not meet a second refusal unannounced.
    #[test]
    fn a_redirect_refused_otherwise_still_names_the_response_edits() {
        let out = build_rule(
            json!([
                { "type": "RequestRedirect", "requestRedirect": { "scheme": "https", "statusCode": 307 } },
                { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                    "add": [{ "name": "X-Moved", "value": "yes" }] } }
            ]),
            json!([]),
        );
        let problems = &out.routes[0].parents[0].problems;
        assert!(redirected(&out).is_none());
        assert!(problems
            .iter()
            .any(|p| matches!(p, Problem::FilterUnsupported { kind } if kind.contains("307"))));
        assert!(problems.iter().any(
            |p| matches!(p, Problem::FilterUnsupported { kind } if kind.starts_with(REFUSAL))
        ));
        // Both reasons are the dropped rule's too, so `PartiallyInvalid`
        // names them: 307 is a known status this build refuses, no unknown
        // value, so the sibling keeps the route accepted.
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted);
        let [dropped] = parent.dropped_rules.as_slice() else {
            panic!("{:?}", parent.dropped_rules);
        };
        assert!(!dropped.unknown_value);
        assert_eq!(dropped.problems.len(), 2, "{:?}", dropped.problems);
    }

    /// A ResponseHeaderModifier naming no header asks for nothing, which the
    /// redirect honours as it is.
    #[test]
    fn a_response_header_modifier_naming_no_header_keeps_the_redirect() {
        for modifier in [json!({}), json!({ "set": [], "add": [], "remove": [] })] {
            let out = build_rule(
                json!([
                    redirect(),
                    { "type": "ResponseHeaderModifier", "responseHeaderModifier": modifier }
                ]),
                json!([]),
            );
            let parent = &out.routes[0].parents[0];
            assert!(parent.accepted, "{modifier}");
            assert!(
                parent.problems.is_empty(),
                "{modifier}: {:?}",
                parent.problems
            );
            let front = redirected(&out).expect("the redirect is programmed");
            assert!(front.filters.redirect.is_some());
            assert!(front.filters.header_mods.is_empty());
        }
    }

    /// Request edits beside a redirect are programmed as they always were:
    /// the redirect forwards no request, so they have nothing to edit.
    #[test]
    fn request_header_edits_beside_a_redirect_are_programmed_as_before() {
        let out = build_rule(
            json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "X-Env", "value": "prod" }],
                    "add": [{ "name": "X-Extra", "value": "yes" }],
                    "remove": ["X-Debug"]
                } },
                redirect()
            ]),
            json!([]),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted);
        assert!(parent.problems.is_empty(), "{:?}", parent.problems);
        let front = redirected(&out).expect("the redirect is programmed");
        assert!(front.cluster_id.is_none());
        assert_eq!(
            front
                .filters
                .redirect
                .as_ref()
                .and_then(|r| r.path.as_deref()),
            Some("/new")
        );
        assert_eq!(front.filters.header_mods.len(), 4);
        assert!(front
            .filters
            .header_mods
            .iter()
            .all(|m| m.on == ir::HeaderTarget::Request));
    }
}

/// HTTPRoute `URLRewrite`: the `hostname` is wired onto Sōzu's `rewrite_host`
/// (one `Host` line since Sōzu 2.3.4, measured), a `ReplaceFullPath` path onto
/// `rewrite_path` wherever Sōzu keeps the request's query after it — every
/// match but the root prefix (`REGEX_PATH`, 2.3.4, measured on 2.3.6).
mod url_rewrite {
    use super::*;
    use sozu_command_lib::proto::command::request::RequestType;
    use sozu_gw_translator::reconcile;

    /// One rule to `web:80` carrying `filters`, plus a plain sibling rule that
    /// must keep routing whatever happens to the first.
    fn build_rule(filters: serde_json::Value) -> sozu_gw_builder::BuildOutput {
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [
                    {
                        "matches": [{ "path": { "type": "PathPrefix", "value": "/rewritten" } }],
                        "filters": filters,
                        "backendRefs": [{ "name": "web", "port": 80 }]
                    },
                    {
                        "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                        "backendRefs": [{ "name": "web", "port": 80 }]
                    }
                ]
            }
        }));
        build(&BuildConfig::default(), &inputs_with(route))
    }

    fn rewritten(out: &sozu_gw_builder::BuildOutput) -> Option<&ir::Frontend> {
        out.ir
            .frontends
            .iter()
            .find(|f| f.path == ir::PathMatch::Prefix("/rewritten".into()))
    }

    fn plain_routes(out: &sozu_gw_builder::BuildOutput) -> bool {
        out.ir
            .frontends
            .iter()
            .any(|f| f.path == ir::PathMatch::Prefix("/plain".into()))
    }

    fn reported(out: &sozu_gw_builder::BuildOutput, needle: &str) -> bool {
        out.routes[0].parents[0]
            .problems
            .iter()
            .any(|p| matches!(p, Problem::FilterUnsupported { kind } if kind.contains(needle)))
    }

    /// The rule is refused whole: not programmed, and listed as a dropped
    /// rule (`PartiallyInvalid`), while the sibling rule still routes and so
    /// keeps the route `Accepted`.
    fn assert_refused(out: &sozu_gw_builder::BuildOutput, needle: &str) {
        assert!(rewritten(out).is_none(), "the rule must not be programmed");
        assert!(plain_routes(out), "the sibling rule keeps routing");
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "the sibling rule is served");
        assert_eq!(parent.accepted_reason, "Accepted");
        let [dropped] = parent.dropped_rules.as_slice() else {
            panic!("one dropped rule: {:?}", parent.dropped_rules);
        };
        assert_eq!((dropped.index, dropped.matches.as_ref()), (0, None));
        assert!(
            dropped
                .problems
                .iter()
                .any(|p| matches!(p, Problem::FilterUnsupported { kind } if kind.contains(needle))),
            "the drop must say why: {:?}",
            dropped.problems
        );
        assert!(
            reported(out, needle),
            "expected a FilterUnsupported naming {needle:?}: {:?}",
            parent.problems
        );
    }

    #[test]
    fn a_hostname_rewrite_is_programmed_as_rewrite_host() {
        let out = build_rule(json!([
            { "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } }
        ]));
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted);
        assert_eq!(parent.accepted_reason, "Accepted");
        assert!(parent.resolved_refs);
        assert!(parent.problems.is_empty(), "{:?}", parent.problems);

        let front = rewritten(&out).expect("the rule is programmed");
        assert_eq!(
            front.filters.rewrite,
            Some(ir::Rewrite {
                hostname: Some("internal.example.com".into()),
                path: None,
            })
        );
        assert!(front.filters.redirect.is_none());
        assert!(
            front.cluster_id.is_some(),
            "a rewrite forwards to its backend"
        );

        // Down to the wire: the frontend carries `rewrite_host` and nothing
        // that would turn it into a redirect or a path rewrite.
        let requests = reconcile(&ir::Ir::default(), &out.ir).expect("reconcile");
        let payloads: Vec<_> = requests
            .iter()
            .filter_map(|r| match &r.request_type {
                Some(RequestType::AddHttpFrontend(f)) => Some(f),
                _ => None,
            })
            .collect();
        let with_rewrite: Vec<_> = payloads
            .iter()
            .filter(|f| f.rewrite_host.is_some())
            .collect();
        assert_eq!(with_rewrite.len(), 1, "only the rewritten rule");
        let f = with_rewrite[0];
        assert_eq!(f.rewrite_host.as_deref(), Some("internal.example.com"));
        assert_eq!(f.rewrite_path, None);
        assert_eq!(f.rewrite_port, None);
        assert_eq!(f.redirect, None);
        assert_eq!(f.redirect_scheme, None);
    }

    /// `ReplaceFullPath` becomes `rewrite_path`, beside the hostname when
    /// the rewrite has one, on a path-only frontend: Sōzu then appends the
    /// request's query to the rewritten path, as the Gateway API asks.
    #[test]
    fn a_full_path_rewrite_is_programmed_as_rewrite_path() {
        for with_hostname in [false, true] {
            let mut rewrite =
                json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/v2/api" } });
            if with_hostname {
                rewrite["hostname"] = json!("internal.example.com");
            }
            let out = build_rule(json!([{ "type": "URLRewrite", "urlRewrite": rewrite }]));
            let parent = &out.routes[0].parents[0];
            assert!(parent.accepted, "{rewrite}");
            assert!(
                parent.problems.is_empty(),
                "{rewrite}: {:?}",
                parent.problems
            );
            let front = rewritten(&out).expect("the rule is programmed");
            assert!(front.path_only, "the rewrite rides on a REGEX_PATH rule");
            assert_eq!(
                front.filters.rewrite,
                Some(ir::Rewrite {
                    hostname: with_hostname.then(|| "internal.example.com".to_string()),
                    path: Some("/v2/api".to_string()),
                })
            );

            let requests = reconcile(&ir::Ir::default(), &out.ir).expect("reconcile");
            let f = requests
                .iter()
                .find_map(|r| match &r.request_type {
                    Some(RequestType::AddHttpFrontend(f)) if f.rewrite_path.is_some() => Some(f),
                    _ => None,
                })
                .expect("the rewritten rule");
            assert_eq!(
                f.path.kind,
                sozu_command_lib::proto::command::PathRuleKind::RegexPath as i32
            );
            assert_eq!(f.rewrite_path.as_deref(), Some("/v2/api"));
            assert_eq!(
                f.rewrite_host.as_deref(),
                with_hostname.then_some("internal.example.com")
            );
            assert_eq!(f.redirect, None);
        }
    }

    /// One rule, `matches` and a `ReplaceFullPath` rewrite, beside the plain
    /// sibling rule.
    fn build_matches(matches: serde_json::Value, hostname: bool) -> sozu_gw_builder::BuildOutput {
        let mut rewrite =
            json!({ "path": { "type": "ReplaceFullPath", "replaceFullPath": "/v2" } });
        if hostname {
            rewrite["hostname"] = json!("internal.example.com");
        }
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [
                    {
                        "matches": matches,
                        "filters": [{ "type": "URLRewrite", "urlRewrite": rewrite }],
                        "backendRefs": [{ "name": "web", "port": 80 }]
                    },
                    {
                        "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                        "backendRefs": [{ "name": "web", "port": 80 }]
                    }
                ]
            }
        }));
        build(&BuildConfig::default(), &inputs_with(route))
    }

    /// On the root prefix, Sōzu's own `Prefix "/"`, a rewritten path loses the
    /// request's query (measured, PROTOCOL.md §13). A rule with such a match
    /// — a rule without matches included — is served without the rewrite on
    /// every match, its hostname too, and reported; `Exact` `/` compiles to
    /// a path-only regex and keeps it, and a query match, never programmed,
    /// does not count.
    #[test]
    fn a_path_rewrite_on_a_rule_matching_the_root_prefix_is_not_applied() {
        for matches in [
            json!(null),
            json!([]),
            json!([{ "path": { "type": "PathPrefix", "value": "/" } }]),
            json!([{}]),
            json!([
                { "path": { "type": "Exact", "value": "/v1" } },
                { "path": { "type": "PathPrefix", "value": "/" } }
            ]),
        ] {
            for hostname in [false, true] {
                let out = build_matches(matches.clone(), hostname);
                let parent = &out.routes[0].parents[0];
                assert!(parent.accepted, "{matches}");
                assert!(
                    reported(&out, "root prefix"),
                    "{matches}: {:?}",
                    parent.problems
                );
                assert_eq!(
                    reported(&out, "its hostname included"),
                    hostname,
                    "{matches}"
                );
                let served: Vec<_> = out
                    .ir
                    .frontends
                    .iter()
                    .filter(|f| f.path != ir::PathMatch::Prefix("/plain".into()))
                    .collect();
                assert!(!served.is_empty(), "{matches}: the rule is still served");
                assert!(
                    served.iter().all(|f| f.filters.rewrite.is_none()),
                    "{matches}: {served:?}"
                );
            }
        }
        for matches in [
            json!([{ "path": { "type": "Exact", "value": "/" } }]),
            json!([
                { "path": { "type": "PathPrefix", "value": "/" },
                  "queryParams": [{ "name": "q", "value": "1" }] },
                { "path": { "type": "PathPrefix", "value": "/api" } }
            ]),
        ] {
            let out = build_matches(matches.clone(), true);
            assert!(!reported(&out, "root prefix"), "{matches}");
            let front = out
                .ir
                .frontends
                .iter()
                .find(|f| f.path != ir::PathMatch::Prefix("/plain".into()))
                .expect("the rule is programmed");
            assert!(front.path_only, "{matches}");
            assert_eq!(
                front
                    .filters
                    .rewrite
                    .as_ref()
                    .and_then(|r| r.path.as_deref()),
                Some("/v2"),
                "{matches}"
            );
        }
    }

    /// `ReplacePrefixMatch` needs the matched prefix's remainder, which the
    /// path rules emitted here do not capture: reported, and the rule served
    /// without the rewrite, the hostname not applied on its own.
    #[test]
    fn a_prefix_rewrite_is_reported_and_not_applied_at_all() {
        let path = json!({ "type": "ReplacePrefixMatch", "replacePrefixMatch": "/v2" });
        for with_hostname in [true, false] {
            let mut rewrite = json!({ "path": path.clone() });
            if with_hostname {
                rewrite["hostname"] = json!("internal.example.com");
            }
            let out = build_rule(json!([{ "type": "URLRewrite", "urlRewrite": rewrite }]));
            let front = rewritten(&out).expect("the rule is still served");
            assert_eq!(front.filters.rewrite, None, "{rewrite}");
            assert!(out.routes[0].parents[0].accepted, "{rewrite}");
            assert!(
                reported(&out, "URLRewrite path ReplacePrefixMatch"),
                "{rewrite}"
            );
            // The report names the hostname only when the route set one.
            assert_eq!(
                reported(&out, "its hostname included"),
                with_hostname,
                "{rewrite}"
            );
        }
    }

    /// The same literal-path admission as a redirect target: anything but a
    /// plain absolute path Sōzu can append the query to is refused, the rule
    /// with it, rather than programmed. A path type this build does not know
    /// rejects the whole route (`Accepted: False` / `UnsupportedValue`), as
    /// the CRD asks, its sibling rule still served.
    #[test]
    fn a_path_rewrite_that_is_not_a_plain_literal_is_refused() {
        for (value, needle) in [
            ("", "absolute"),
            ("v2", "absolute"),
            ("/price$100", "'$'"),
            ("/v2?x=1", "'?'"),
            ("/v2#top", "'#'"),
            ("/v2\r\nX-Injected: 1", "control character"),
            ("/v 2", "whitespace"),
            ("/caf\u{e9}", "percent-encoded"),
            ("/a<b>", "percent-encoded"),
            ("/a%2", "percent-encoded"),
        ] {
            let rewrite = json!({
                "hostname": "internal.example.com",
                "path": { "type": "ReplaceFullPath", "replaceFullPath": value }
            });
            let out = build_rule(json!([{ "type": "URLRewrite", "urlRewrite": rewrite }]));
            assert_refused(&out, needle);
        }
        let out = build_rule(json!([{ "type": "URLRewrite", "urlRewrite": {
            "path": { "type": "ReplaceSomethingElse", "replaceFullPath": "/v2" } } }]));
        assert!(rewritten(&out).is_none(), "the rule must not be programmed");
        assert!(plain_routes(&out), "the sibling rule keeps routing");
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted, "an unknown value rejects the route");
        assert_eq!(parent.accepted_reason, "UnsupportedValue");
        assert!(reported(
            &out,
            "path.type this controller build does not know"
        ));
        assert!(parent.dropped_rules[0].unknown_value);
    }

    /// A hostname that could never be programmed refuses the rule whatever
    /// its path: also beside a path the rule is served without (on the root
    /// prefix, or `ReplacePrefixMatch`), where it used to go unchecked.
    #[test]
    fn an_invalid_hostname_refuses_the_rule_whatever_its_path() {
        let full = json!({ "type": "ReplaceFullPath", "replaceFullPath": "/v2" });
        let prefix = json!({ "type": "ReplacePrefixMatch", "replacePrefixMatch": "/v2" });
        for (hostname, needle) in [
            ("internal$.example.com", "'$'"),
            ("Internal.example.com", "hostname grammar"),
            ("internal.example.com:8080", "hostname grammar"),
        ] {
            for (matches, path) in [
                (
                    json!([{ "path": { "type": "PathPrefix", "value": "/" } }]),
                    full.clone(),
                ),
                (json!(null), full.clone()),
                (
                    json!([{ "path": { "type": "PathPrefix", "value": "/api" } }]),
                    prefix.clone(),
                ),
                (
                    json!([{ "path": { "type": "PathPrefix", "value": "/api" } }]),
                    full.clone(),
                ),
            ] {
                let route: HttpRoute = from_json(json!({
                    "metadata": { "name": "route", "namespace": "demo" },
                    "spec": {
                        "parentRefs": [{ "name": "gw" }],
                        "hostnames": ["app.example.com"],
                        "rules": [
                            {
                                "matches": matches,
                                "filters": [{ "type": "URLRewrite", "urlRewrite": {
                                    "hostname": hostname, "path": path } }],
                                "backendRefs": [{ "name": "web", "port": 80 }]
                            },
                            {
                                "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                                "backendRefs": [{ "name": "web", "port": 80 }]
                            }
                        ]
                    }
                }));
                let out = build(&BuildConfig::default(), &inputs_with(route));
                let parent = &out.routes[0].parents[0];
                // The `/plain` rule keeps the route accepted; the refused
                // rule is the one dropped.
                assert!(parent.accepted, "{hostname} {matches} {path}");
                assert_eq!(
                    parent
                        .dropped_rules
                        .iter()
                        .map(|d| (d.index, d.matches.is_none()))
                        .collect::<Vec<_>>(),
                    [(0, true)],
                    "{hostname} {matches} {path}"
                );
                assert!(reported(&out, needle), "{hostname}: {:?}", parent.problems);
                assert!(
                    out.ir
                        .frontends
                        .iter()
                        .all(|f| f.path == ir::PathMatch::Prefix("/plain".into())),
                    "{hostname} {matches} {path}: {:?}",
                    out.ir.frontends
                );
            }
        }
    }

    /// Both fields are optional; a rewrite naming neither changes nothing, so
    /// the rule is served as it is and nothing is reported.
    #[test]
    fn a_rewrite_naming_nothing_is_a_no_op() {
        let out = build_rule(json!([{ "type": "URLRewrite", "urlRewrite": {} }]));
        let front = rewritten(&out).expect("the rule is served");
        assert_eq!(front.filters, ir::FrontendFilters::default());
        assert!(out.routes[0].parents[0].accepted);
        assert!(out.routes[0].parents[0].problems.is_empty());
    }

    /// `$` opens Sōzu's rewrite-template grammar and an unparseable template
    /// makes it reject the frontend, which an all-or-nothing translation turns
    /// into a failed reconcile for everyone. The CRD pattern excludes it; the
    /// builder refuses it anyway.
    #[test]
    fn a_dollar_in_the_hostname_is_refused() {
        let out = build_rule(json!([
            { "type": "URLRewrite", "urlRewrite": { "hostname": "in$ternal.example.com" } }
        ]));
        assert_refused(&out, "'$'");
    }

    /// Sōzu forwards the value unchecked as the request's authority, so a
    /// CR/LF would write header lines into the backend request. Anything the
    /// CRD's `PreciseHostname` pattern refuses is refused here too, for a CRD
    /// that did not.
    #[test]
    fn a_hostname_outside_the_crd_grammar_is_refused() {
        for hostname in [
            "internal.example.com\r\nX-Injected: 1",
            "Internal.example.com",
            "internal.example.com:8080",
            "*.example.com",
            "-internal.example.com",
            "internal-.example.com",
            "internal..example.com",
            "internal.example.com.",
            // Present but empty is below the CRD's minimum length, not an
            // absent hostname: refused, never taken for the no-op above.
            "",
        ] {
            let out = build_rule(json!([
                { "type": "URLRewrite", "urlRewrite": { "hostname": hostname } }
            ]));
            assert_refused(&out, "hostname grammar");
        }
        let too_long = format!("{}.example.com", ["a"; 121].join("."));
        assert_eq!(too_long.len(), 253);
        let out = build_rule(json!([
            { "type": "URLRewrite", "urlRewrite": { "hostname": too_long } }
        ]));
        assert!(rewritten(&out).is_some(), "253 bytes is the CRD's maximum");
        let out = build_rule(json!([
            { "type": "URLRewrite", "urlRewrite": { "hostname": format!("a.{too_long}") } }
        ]));
        assert_refused(&out, "hostname grammar");

        // Digits and inner hyphens are labels like any other.
        let out = build_rule(json!([
            { "type": "URLRewrite", "urlRewrite": { "hostname": "10-0.internal1.example.com" } }
        ]));
        assert!(rewritten(&out).is_some_and(|f| f.filters.rewrite.is_some()));
    }

    /// Refused whatever the order: the CRD forbids the pair, and both write
    /// the same Sōzu fields.
    #[test]
    fn a_rewrite_before_a_redirect_is_refused_too() {
        let out = build_rule(json!([
            { "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } },
            { "type": "RequestRedirect", "requestRedirect": { "hostname": "example.org" } }
        ]));
        assert_refused(&out, "combined with RequestRedirect");
    }

    /// The CRD forbids a second URLRewrite in one rule; letting the last one
    /// win would pick a rewrite by list order.
    #[test]
    fn a_repeated_rewrite_is_refused() {
        let out = build_rule(json!([
            { "type": "URLRewrite", "urlRewrite": { "hostname": "one.example.com" } },
            { "type": "URLRewrite", "urlRewrite": { "hostname": "two.example.com" } }
        ]));
        assert_refused(&out, "repeated");
    }

    /// On a host rewrite Sōzu writes its own `X-Forwarded-Host` after the
    /// frontend's edits, so a `set` or `remove` of that header cannot take
    /// effect (read in the upstream source); an `add` appends to it as asked.
    #[test]
    fn deleting_x_forwarded_host_beside_a_hostname_rewrite_is_refused() {
        for modifier in [
            json!({ "set": [{ "name": "x-forwarded-host", "value": "public.example.com" }] }),
            json!({ "remove": ["X-Forwarded-Host"] }),
        ] {
            let out = build_rule(json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": modifier },
                { "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } }
            ]));
            assert_refused(&out, "X-Forwarded-Host");
        }

        // `add` is honoured, and so is a `set` without a host rewrite or on
        // the response side.
        for filters in [
            json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "add": [{ "name": "X-Forwarded-Host", "value": "public.example.com" }] } },
                { "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } }
            ]),
            json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "X-Forwarded-Host", "value": "public.example.com" }] } }
            ]),
            json!([
                { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                    "set": [{ "name": "X-Forwarded-Host", "value": "public.example.com" }] } },
                { "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } }
            ]),
        ] {
            let out = build_rule(filters.clone());
            assert!(rewritten(&out).is_some(), "{filters}");
            assert!(out.routes[0].parents[0].accepted, "{filters}");
            assert!(out.routes[0].parents[0].problems.is_empty(), "{filters}");
        }
    }
}

mod header_modifiers {
    use super::*;
    use sozu_command_lib::proto::command::{request::RequestType, HeaderPosition, Request};
    use sozu_gw_translator::reconcile;

    fn inputs(filters: serde_json::Value) -> Inputs {
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [
                    {
                        "matches": [{ "path": { "type": "PathPrefix", "value": "/filtered" } }],
                        "filters": filters,
                        "backendRefs": [{ "name": "web", "port": 80 }]
                    },
                    {
                        "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                        "backendRefs": [{ "name": "web", "port": 80 }]
                    }
                ]
            }
        }));
        Inputs {
            gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
            gateways: arcs(vec![http_gateway()]),
            http_routes: arcs(vec![route]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            ..Default::default()
        }
    }

    #[test]
    fn set_add_and_remove_keep_distinct_wire_operations_on_both_sides() {
        // Keep the same mixed-case name on request and response: the two
        // directions must stay independent. Comma-separated values are one
        // insertion, not separate edits that could lose their ordering.
        let out = build(
            &BuildConfig::default(),
            &inputs(json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "x-Mixed-Case", "value": "request-new" }],
                    "add": [{ "name": "X-Append", "value": "one,two" }],
                    "remove": ["X-Remove"]
                } },
                { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                    "set": [{ "name": "x-Mixed-Case", "value": "response-new" }],
                    "add": [{ "name": "X-Append", "value": "three,four" }],
                    "remove": ["X-Remove"]
                } }
            ])),
        );
        assert!(out.routes[0].parents[0].accepted);
        assert!(out.routes[0].parents[0].problems.is_empty());

        // The persisted IR must retain both edits with the same name. A map
        // or name-based deduplication here would turn replacement into append
        // again. Exercise the command serialization boundary too.
        let restored: ir::Ir =
            serde_json::from_str(&serde_json::to_string(&out.ir).unwrap()).unwrap();
        assert_eq!(restored, out.ir);
        let requests = reconcile(&ir::Ir::default(), &restored).unwrap();
        let decoded: Vec<Request> =
            serde_json::from_str(&serde_json::to_string(&requests).unwrap()).unwrap();
        let headers = decoded
            .iter()
            .find_map(|r| match &r.request_type {
                Some(RequestType::AddHttpFrontend(f)) if !f.headers.is_empty() => Some(&f.headers),
                _ => None,
            })
            .unwrap();
        let edits: Vec<_> = headers
            .iter()
            .map(|h| (h.position(), h.key.as_str(), h.val.as_str()))
            .collect();
        assert_eq!(
            edits,
            vec![
                (HeaderPosition::Request, "x-Mixed-Case", ""),
                (HeaderPosition::Request, "x-Mixed-Case", "request-new"),
                (HeaderPosition::Request, "X-Append", "one,two"),
                (HeaderPosition::Request, "X-Remove", ""),
                (HeaderPosition::Response, "x-Mixed-Case", ""),
                (HeaderPosition::Response, "x-Mixed-Case", "response-new"),
                (HeaderPosition::Response, "X-Append", "three,four"),
                (HeaderPosition::Response, "X-Remove", ""),
            ]
        );
        assert!(reconcile(&restored, &out.ir).unwrap().is_empty());
    }

    #[test]
    fn request_and_response_filter_order_does_not_change_either_edit_list() {
        let filters = vec![
            json!({ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "X-Same-Name", "value": "request" }]
            } }),
            json!({ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "add": [{ "name": "x-same-name", "value": "response" }]
            } }),
        ];
        let mods = |filters: Vec<serde_json::Value>| {
            let out = build(&BuildConfig::default(), &inputs(json!(filters)));
            out.ir
                .frontends
                .into_iter()
                .find(|f| !f.filters.header_mods.is_empty())
                .unwrap()
                .filters
                .header_mods
        };
        let first = mods(filters.clone());
        let reversed = mods(filters.into_iter().rev().collect());
        for target in [ir::HeaderTarget::Request, ir::HeaderTarget::Response] {
            assert_eq!(
                first.iter().filter(|m| m.on == target).collect::<Vec<_>>(),
                reversed
                    .iter()
                    .filter(|m| m.on == target)
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn empty_set_and_add_values_refuse_only_the_affected_rule() {
        for (filter, field) in [
            ("RequestHeaderModifier", "requestHeaderModifier"),
            ("ResponseHeaderModifier", "responseHeaderModifier"),
        ] {
            for operation in ["set", "add"] {
                let out = build(
                    &BuildConfig::default(),
                    &inputs(json!([
                        { "type": filter, (field): {
                            (operation): [{ "name": "X-Empty", "value": "" }],
                            "remove": ["X-Sensitive"]
                        } }
                    ])),
                );
                let parent = &out.routes[0].parents[0];
                // Served by its other rule, the route stays accepted, and
                // the refused rule reads as dropped (`PartiallyInvalid`).
                assert!(parent.accepted, "{filter}.{operation}");
                assert_eq!(
                    parent
                        .dropped_rules
                        .iter()
                        .map(|d| (d.index, d.matches.is_none()))
                        .collect::<Vec<_>>(),
                    [(0, true)],
                    "{filter}.{operation} must not read as fully valid"
                );
                assert!(parent.problems.iter().any(|p| matches!(p,
                    Problem::FilterUnsupported { kind }
                        if kind == &format!("{filter}.{operation} X-Empty with an empty value")
                )));
                assert_eq!(
                    out.ir.frontends.len(),
                    1,
                    "only the unfiltered rule remains"
                );
                assert_eq!(
                    out.ir.frontends[0].path,
                    ir::PathMatch::Prefix("/plain".into())
                );
                assert!(out.ir.frontends[0].filters.header_mods.is_empty());
                assert_eq!(
                    out.ir.backends.len(),
                    2,
                    "the other rule keeps its backends"
                );
            }
        }
    }

    /// Sōzu writes a header edit's value unchecked into the request or the
    /// response, where a CR/LF writes header lines of its own (measured for a
    /// request edit on 2.3.6), and the CRD sets no pattern on it: a value
    /// holding a control character RFC 9110 keeps out of a field value is
    /// refused, the rule with it. A tab is a field value's own whitespace.
    #[test]
    fn a_header_value_with_a_control_character_refuses_the_rule() {
        for (filter, field) in [
            ("RequestHeaderModifier", "requestHeaderModifier"),
            ("ResponseHeaderModifier", "responseHeaderModifier"),
        ] {
            for operation in ["set", "add"] {
                for value in ["a\r\nX-Smuggled: 1", "a\nb", "a\u{0}b", "a\u{7f}"] {
                    let out = build(
                        &BuildConfig::default(),
                        &inputs(json!([
                            { "type": filter, (field): {
                                (operation): [{ "name": "X-Env", "value": value }]
                            } }
                        ])),
                    );
                    let parent = &out.routes[0].parents[0];
                    assert!(parent.accepted, "{filter}.{operation} {value:?}");
                    assert_eq!(
                        parent.dropped_rules.len(),
                        1,
                        "{filter}.{operation} {value:?}"
                    );
                    assert!(
                        parent.problems.iter().any(|p| matches!(p,
                            Problem::FilterUnsupported { kind }
                                if kind.starts_with(&format!("{filter}.{operation} X-Env"))
                                    && kind.contains("control character"))),
                        "{:?}",
                        parent.problems
                    );
                    assert!(
                        out.ir
                            .frontends
                            .iter()
                            .all(|f| f.filters.header_mods.is_empty()),
                        "{filter}.{operation} {value:?} must not be programmed"
                    );
                }
            }
        }
        let out = build(
            &BuildConfig::default(),
            &inputs(json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "X-Env", "value": "a\tb" }]
                } }
            ])),
        );
        assert!(out.routes[0].parents[0].accepted);
        assert!(out.ir.frontends.iter().any(|f| f
            .filters
            .header_mods
            .iter()
            .any(|m| m.value.as_deref() == Some("a\tb"))));
    }

    /// The `/filtered` rule (rule 0) is dropped whole, for a reason that
    /// rejects nothing more: the `/plain` rule keeps the route accepted, and
    /// the drop is what `PartiallyInvalid` reports.
    fn assert_rule_dropped(parent: &sozu_gw_builder::RouteParentResult, what: &str) {
        assert!(parent.accepted, "{what}: the /plain rule is served");
        assert_eq!(parent.accepted_reason, "Accepted", "{what}");
        let [dropped] = parent.dropped_rules.as_slice() else {
            panic!("{what}: one dropped rule: {:?}", parent.dropped_rules);
        };
        assert_eq!(
            (dropped.index, dropped.matches.as_ref()),
            (0, None),
            "{what}"
        );
        assert!(!dropped.rejects_route(), "{what}");
        assert!(
            !dropped.problems.is_empty()
                && dropped.problems.iter().all(|p| parent.problems.contains(p)),
            "{what}: the drop says why, and the reasons reach the Events: {:?}",
            dropped.problems
        );
    }

    /// The edit as a filter list: `operation` of `name` on one side.
    fn edit(filter: &str, field: &str, operation: &str, name: &str) -> serde_json::Value {
        let edit = if operation == "remove" {
            json!([name])
        } else {
            json!([{ "name": name, "value": "5" }])
        };
        json!([{ "type": filter, (field): { (operation): edit } }])
    }

    /// Sōzu writes a header edit as given, so an edit of a header that frames
    /// the message or governs the connection puts what it writes out of step
    /// with the body it forwards: after a response `set Content-Length: 5` the
    /// client reads the rest of the body as the next response, after a request
    /// `remove Content-Length` the backend reads the body as a request of its
    /// own (measured on 2.3.7, `docs/probes/framing-headers_*`). Those names
    /// are refused in every operation, on both sides, in any case, the rule
    /// with them; the route's other rules keep serving.
    #[test]
    fn a_framing_or_hop_by_hop_header_refuses_the_rule() {
        for (filter, field) in [
            ("RequestHeaderModifier", "requestHeaderModifier"),
            ("ResponseHeaderModifier", "responseHeaderModifier"),
        ] {
            for operation in ["set", "add", "remove"] {
                for name in [
                    "Content-Length",
                    "transfer-encoding",
                    "TRAILER",
                    "Connection",
                    "Proxy-Connection",
                    "Keep-Alive",
                    "TE",
                    "Upgrade",
                ] {
                    let out = build(
                        &BuildConfig::default(),
                        &inputs(edit(filter, field, operation, name)),
                    );
                    let parent = &out.routes[0].parents[0];
                    assert_rule_dropped(parent, &format!("{filter}.{operation} {name}"));
                    assert!(
                        parent.problems.iter().any(|p| matches!(p,
                            Problem::FilterUnsupported { kind }
                                if kind.starts_with(&format!("{filter}.{operation} {name}:"))
                                    && kind.contains("frames the message"))),
                        "{:?}",
                        parent.problems
                    );
                    assert_eq!(
                        out.ir.frontends.len(),
                        1,
                        "{filter}.{operation} {name}: only the unfiltered rule remains"
                    );
                    assert_eq!(
                        out.ir.frontends[0].path,
                        ir::PathMatch::Prefix("/plain".into())
                    );
                    assert!(out.ir.frontends[0].filters.header_mods.is_empty());
                }
            }
        }
    }

    /// The list is exact names, not prefixes or substrings, and `Host` keeps
    /// its documented meaning (Sōzu ≥ 2.3.4 makes a request edit of it the
    /// backend authority).
    #[test]
    fn headers_merely_resembling_framing_ones_and_host_stay_editable() {
        for operation in ["set", "add", "remove"] {
            for name in [
                "Host",
                "Content-Type",
                "Content-Length-Hint",
                "X-Content-Length",
                "Tes",
                "Upgrade-Insecure-Requests",
                "Connection-Id",
            ] {
                let out = build(
                    &BuildConfig::default(),
                    &inputs(edit(
                        "RequestHeaderModifier",
                        "requestHeaderModifier",
                        operation,
                        name,
                    )),
                );
                let parent = &out.routes[0].parents[0];
                assert!(
                    parent.accepted && parent.problems.is_empty(),
                    "{operation} {name}: {:?}",
                    parent.problems
                );
                assert!(
                    out.ir.frontends.iter().any(|f| f
                        .filters
                        .header_mods
                        .iter()
                        .any(|m| m.key == name)),
                    "{operation} {name} must be programmed"
                );
            }
        }
    }

    /// `Expect` is refused where a request edit writes it: a `100-continue`
    /// the client never sent tells the backend to wait for an interim answer
    /// before the body Sōzu has already forwarded. A removal writes nothing
    /// and stays a common workaround for a backend that mishandles
    /// `100-continue`, and the field means nothing on a response, so both are
    /// programmed as before.
    #[test]
    fn expect_is_refused_only_where_a_request_edit_writes_it() {
        for operation in ["set", "add"] {
            for name in ["Expect", "EXPECT"] {
                let out = build(
                    &BuildConfig::default(),
                    &inputs(edit(
                        "RequestHeaderModifier",
                        "requestHeaderModifier",
                        operation,
                        name,
                    )),
                );
                let parent = &out.routes[0].parents[0];
                assert_rule_dropped(parent, &format!("{operation} {name}"));
                assert!(
                    parent.problems.iter().any(|p| matches!(p,
                        Problem::FilterUnsupported { kind }
                            if kind.starts_with(&format!(
                                "RequestHeaderModifier.{operation} {name}:"
                            )) && kind.contains("expectation"))),
                    "{:?}",
                    parent.problems
                );
                assert!(out
                    .ir
                    .frontends
                    .iter()
                    .all(|f| f.filters.header_mods.is_empty()));
            }
        }
        for (filter, field, operation) in [
            ("RequestHeaderModifier", "requestHeaderModifier", "remove"),
            ("ResponseHeaderModifier", "responseHeaderModifier", "set"),
            ("ResponseHeaderModifier", "responseHeaderModifier", "add"),
            ("ResponseHeaderModifier", "responseHeaderModifier", "remove"),
        ] {
            let out = build(
                &BuildConfig::default(),
                &inputs(edit(filter, field, operation, "Expect")),
            );
            let parent = &out.routes[0].parents[0];
            assert!(
                parent.accepted && parent.problems.is_empty(),
                "{filter}.{operation} Expect: {:?}",
                parent.problems
            );
            assert!(
                out.ir.frontends.iter().any(|f| f
                    .filters
                    .header_mods
                    .iter()
                    .any(|m| m.key == "Expect")),
                "{filter}.{operation} Expect must be programmed"
            );
        }
    }

    /// The CRD holds a `set` or `add` name to an RFC 9110 `token`; a name past
    /// an older or hand-edited CRD that is not one is refused too, since Sōzu
    /// writes it unchecked: a CR/LF in it would write a framing header of its
    /// own past the list above.
    #[test]
    fn a_written_header_name_that_is_not_a_token_refuses_the_rule() {
        for operation in ["set", "add"] {
            for name in [
                "X-Env\r\nContent-Length",
                "X-Env\n",
                "Content-Length ",
                "X:Env",
                "X Env",
                "",
                "X-Énv",
            ] {
                let out = build(
                    &BuildConfig::default(),
                    &inputs(edit(
                        "ResponseHeaderModifier",
                        "responseHeaderModifier",
                        operation,
                        name,
                    )),
                );
                let parent = &out.routes[0].parents[0];
                assert_rule_dropped(parent, &format!("{operation} {name:?}"));
                assert!(
                    parent.problems.iter().any(|p| matches!(p,
                        Problem::FilterUnsupported { kind }
                            if kind.starts_with(&format!(
                                "ResponseHeaderModifier.{operation} {name:?}:"
                            )) && kind.contains("not an RFC 9110 header name"))),
                    "{:?}",
                    parent.problems
                );
                assert!(out
                    .ir
                    .frontends
                    .iter()
                    .all(|f| f.filters.header_mods.is_empty()));
            }
        }
    }

    /// A `remove` name has no pattern in the CRD, and Sōzu never writes the
    /// name of a removal: one that is not a token writes nothing, so it is
    /// programmed as it was before names were checked. Only the exact
    /// framing names are refused there.
    #[test]
    fn a_removed_name_that_is_not_a_token_is_programmed_as_before() {
        for (filter, field, on) in [
            (
                "RequestHeaderModifier",
                "requestHeaderModifier",
                ir::HeaderTarget::Request,
            ),
            (
                "ResponseHeaderModifier",
                "responseHeaderModifier",
                ir::HeaderTarget::Response,
            ),
        ] {
            for name in [
                "X Env",
                "",
                "Content-Length ",
                "X-Env\n",
                "Connection\n",
                "X-Énv",
            ] {
                let out = build(
                    &BuildConfig::default(),
                    &inputs(edit(filter, field, "remove", name)),
                );
                let parent = &out.routes[0].parents[0];
                assert!(
                    parent.accepted && parent.problems.is_empty(),
                    "{filter}.remove {name:?}: {:?}",
                    parent.problems
                );
                assert!(
                    out.ir.frontends.iter().any(|f| f.filters.header_mods
                        == vec![ir::HeaderMod {
                            on,
                            key: name.to_string(),
                            value: None,
                        }]),
                    "{filter}.remove {name:?} must be programmed"
                );
            }
        }
    }

    /// One refused name takes the whole rule out, the admissible edits beside
    /// it included: serving the rule with only part of its filter would answer
    /// with something its author never asked for.
    #[test]
    fn a_refused_name_takes_the_rule_out_with_its_other_edits() {
        let out = build(
            &BuildConfig::default(),
            &inputs(json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "X-Tenant", "value": "a" }],
                    "remove": ["X-Debug", "Connection"]
                } },
                { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                    "add": [{ "name": "X-Served", "value": "b" }]
                } }
            ])),
        );
        let parent = &out.routes[0].parents[0];
        assert_rule_dropped(parent, "");
        assert_eq!(
            parent
                .problems
                .iter()
                .filter(|p| matches!(p, Problem::FilterUnsupported { .. }))
                .count(),
            1,
            "{:?}",
            parent.problems
        );
        assert_eq!(out.ir.frontends.len(), 1);
        assert_eq!(
            out.ir.frontends[0].path,
            ir::PathMatch::Prefix("/plain".into())
        );
        assert!(out.ir.frontends[0].filters.header_mods.is_empty());
    }

    /// A refusal quotes the header name, which nothing bounds past a CRD
    /// without `HeaderName`'s 256 bytes, and which escaping grows. Quoted
    /// whole, it would make an Event note the apiserver refuses past 1 kB and,
    /// five such, a condition message past its 32 768 bytes, so the route
    /// would never say why its rule is gone. The name is cut, on a character
    /// boundary and once escaped, and the reason survives the cut.
    #[test]
    fn a_refusal_quoting_an_oversized_header_name_stays_publishable() {
        let long = "X".repeat(40_000);
        for (operation, name, value, why) in [
            (
                "set",
                format!("{long}:"),
                "5",
                ": not an RFC 9110 header name",
            ),
            // Each control byte is quoted as `\u{1}`, five bytes for one.
            (
                "add",
                "\u{1}".repeat(40_000),
                "5",
                ": not an RFC 9110 header name",
            ),
            // Three-byte characters: no cut at a fixed offset lands between two.
            (
                "set",
                "€".repeat(20_000),
                "5",
                ": not an RFC 9110 header name",
            ),
            // A token, refused for its value.
            ("set", long.clone(), "", " with an empty value"),
            (
                "add",
                long.clone(),
                "a\r\nb",
                " with a control character in its value",
            ),
        ] {
            let out = build(
                &BuildConfig::default(),
                &inputs(json!([{
                    "type": "ResponseHeaderModifier",
                    "responseHeaderModifier": {
                        (operation): [{ "name": name, "value": value }]
                    }
                }])),
            );
            let parent = &out.routes[0].parents[0];
            assert_rule_dropped(parent, &format!("{operation}{why}"));
            let [problem] = parent.problems.as_slice() else {
                panic!("{operation}{why}: {} problems", parent.problems.len());
            };
            let Problem::FilterUnsupported { kind } = problem else {
                panic!("{operation}{why}: {problem:?}");
            };
            assert!(kind.len() <= 900, "{operation}{why}: {} bytes", kind.len());
            assert!(
                problem.to_string().len() <= 1024,
                "{operation}{why}: the Event note takes {} bytes",
                problem.to_string().len()
            );
            assert!(
                kind.starts_with(&format!("ResponseHeaderModifier.{operation} ")),
                "{kind}"
            );
            assert!(kind.contains(&format!("…{why}")), "{kind}");
            assert!(out
                .ir
                .frontends
                .iter()
                .all(|f| f.filters.header_mods.is_empty()));
        }
        // Nor does a long `remove` name, unbounded by the CRD, make a report:
        // it frames nothing, and Sōzu never writes it.
        let name = format!("{long}:");
        let out = build(
            &BuildConfig::default(),
            &inputs(edit(
                "ResponseHeaderModifier",
                "responseHeaderModifier",
                "remove",
                &name,
            )),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted && parent.problems.is_empty());
        assert!(out.ir.frontends.iter().any(|f| f
            .filters
            .header_mods
            .iter()
            .any(|m| m.key == name)));
    }

    #[test]
    fn replacing_a_legacy_append_filter_updates_the_frontend_once() {
        let desired = build(
            &BuildConfig::default(),
            &inputs(json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "X-Replace", "value": "new" }]
                } }
            ])),
        )
        .ir;
        let mut previous = desired.clone();
        let frontend = previous
            .frontends
            .iter_mut()
            .find(|f| !f.filters.header_mods.is_empty())
            .unwrap();
        // This is the former shadow representation of Gateway set: an append
        // without the preceding deletion. No new IR fields are needed to fix it.
        frontend.filters.header_mods.retain(|m| m.value.is_some());
        let previous: ir::Ir =
            serde_json::from_str(&serde_json::to_string(&previous).unwrap()).unwrap();
        let requests = reconcile(&previous, &desired).unwrap();
        assert_eq!(requests.len(), 2);
        assert!(matches!(
            requests[0].request_type,
            Some(RequestType::RemoveHttpFrontend(_))
        ));
        let Some(RequestType::AddHttpFrontend(frontend)) = &requests[1].request_type else {
            panic!("the changed frontend must be added after its old route key is removed");
        };
        assert_eq!(frontend.headers.len(), 2);
        assert_eq!(frontend.headers[0].key, "X-Replace");
        assert!(frontend.headers[0].val.is_empty());
        assert_eq!(frontend.headers[1].key, "X-Replace");
        assert_eq!(frontend.headers[1].val, "new");
        assert!(reconcile(&desired, &desired).unwrap().is_empty());
    }
}

fn collision_route(
    namespace: &str,
    name: &str,
    created: Option<&str>,
    backend: Option<&str>,
) -> HttpRoute {
    let rule = match backend {
        Some(name) => json!({"backendRefs":[{"name":name,"port":80}]}),
        None => {
            json!({"filters":[{"type":"RequestRedirect","requestRedirect":{"scheme":"https"}}]})
        }
    };
    from_json(json!({
        "metadata":{"namespace":namespace,"name":name,"creationTimestamp":created},
        "spec":{"parentRefs":[{"name":"gw","namespace":"demo"}],"hostnames":["app.example.com"],"rules":[rule]}
    }))
}

fn colliding_routes(routes: Vec<HttpRoute>) -> Inputs {
    let mut inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class("sozu.io/gateway-controller")]),
        gateways: arcs(vec![from_json(json!({
            "metadata":{"namespace":"demo","name":"gw"},
            "spec":{"gatewayClassName":"sozu","listeners":[{"name":"http","protocol":"HTTP","port":80,"allowedRoutes":{"namespaces":{"from":"All"}}}]}
        }))]),
        http_routes: arcs(routes),
        ..Default::default()
    };
    for namespace in ["demo", "a", "a-b"] {
        for name in ["a", "z"] {
            let mut service = web_service();
            service.metadata.namespace = Some(namespace.into());
            service.metadata.name = Some(name.into());
            inputs.services.push(Arc::new(service));
            let mut slice = web_slice();
            slice.metadata.namespace = Some(namespace.into());
            slice.metadata.name = Some(format!("{name}-pods"));
            slice
                .metadata
                .labels
                .as_mut()
                .unwrap()
                .insert("kubernetes.io/service-name".into(), name.into());
            inputs.endpointslices.push(Arc::new(slice));
        }
    }
    inputs
}

#[test]
fn oldest_http_route_wins_regardless_of_backend_and_cache_order() {
    for (old_backend, new_backend) in [("z", "a"), ("a", "z")] {
        for reverse in [false, true] {
            let mut routes = vec![
                collision_route(
                    "demo",
                    "z-old",
                    Some("2026-01-01T00:00:00Z"),
                    Some(old_backend),
                ),
                collision_route(
                    "demo",
                    "a-new",
                    Some("2026-01-01T00:00:01Z"),
                    Some(new_backend),
                ),
            ];
            if reverse {
                routes.reverse();
            }
            let out = build(&BuildConfig::default(), &colliding_routes(routes));
            let expected = format!("demo.{old_backend}.80");
            assert_eq!(out.ir.frontends.len(), 1);
            assert_eq!(
                out.ir.frontends[0].cluster_id.as_deref(),
                Some(expected.as_str())
            );
            let winner = out.routes.iter().find(|r| r.name == "z-old").unwrap();
            assert!(winner.parents[0].accepted);
            assert!(winner.parents[0].problems.is_empty());
            let loser = out.routes.iter().find(|r| r.name == "a-new").unwrap();
            assert!(!loser.parents[0].accepted);
            assert!(loser.parents[0]
                .problems
                .contains(&Problem::RouteCollision {
                    hostname: "app.example.com".into(),
                    path: "/".into(),
                    winner: demo_holder("HTTPRoute", "z-old"),
                    key_only: false,
                    kind_twin: false,
                }));
        }
    }
}

#[test]
fn equal_timestamps_use_the_alphabetical_namespace_slash_name() {
    let time = Some("2026-01-01T00:00:00Z");
    for (first, second, expected) in [
        (
            collision_route("demo", "a", time, Some("z")),
            collision_route("demo", "z", time, Some("a")),
            "demo.z.80",
        ),
        // Compare the full namespace/name spelling: '-' sorts before '/',
        // whereas comparing (namespace, name) tuples would reverse this pair.
        (
            collision_route("a-b", "z", time, Some("z")),
            collision_route("a", "a", time, Some("a")),
            "a-b.z.80",
        ),
        (
            collision_route("demo", "a", None, Some("z")),
            collision_route("demo", "z", None, Some("a")),
            "demo.z.80",
        ),
        (
            collision_route("demo", "z", time, Some("z")),
            collision_route("demo", "a", None, Some("a")),
            "demo.z.80",
        ),
    ] {
        for routes in [
            vec![first.clone(), second.clone()],
            vec![second.clone(), first.clone()],
        ] {
            let out = build(&BuildConfig::default(), &colliding_routes(routes));
            assert_eq!(out.ir.frontends.len(), 1);
            assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some(expected));
        }
    }
}

#[test]
fn equivalent_prefix_spellings_obey_route_precedence() {
    let mut older = collision_route("demo", "z-old", Some("2026-01-01T00:00:00Z"), Some("z"));
    let mut newer = collision_route("demo", "a-new", Some("2026-01-01T00:00:01Z"), Some("a"));
    for (route, path) in [(&mut older, "/api/"), (&mut newer, "/api")] {
        route.spec.rules.as_mut().unwrap()[0].matches = Some(vec![from_json(json!({
            "path": {"type": "PathPrefix", "value": path}
        }))]);
    }
    for routes in [
        vec![newer.clone(), older.clone()],
        vec![older.clone(), newer.clone()],
    ] {
        let out = build(&BuildConfig::default(), &colliding_routes(routes));
        assert_eq!(out.ir.frontends.len(), 1);
        assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some("demo.z.80"));
        assert_eq!(
            out.ir.frontends[0].path,
            ir::PathMatch::Prefix("/api".into())
        );
        let loser = out.routes.iter().find(|r| r.name == "a-new").unwrap();
        assert!(loser.parents[0]
            .problems
            .contains(&Problem::RouteCollision {
                hostname: "app.example.com".into(),
                path: "/api".into(),
                winner: demo_holder("HTTPRoute", "z-old"),
                key_only: false,
                kind_twin: false,
            }));
    }
    // Exact paths retain their significant trailing slash and do not collide.
    for route in [&mut older, &mut newer] {
        route.spec.rules.as_mut().unwrap()[0]
            .matches
            .as_mut()
            .unwrap()[0]
            .path
            .as_mut()
            .unwrap()
            .r#type = Some(from_json(json!("Exact")));
    }
    let out = build(
        &BuildConfig::default(),
        &colliding_routes(vec![newer, older]),
    );
    assert_eq!(out.ir.frontends.len(), 2);
    assert!(out.routes.iter().all(|r| r.parents[0].problems.is_empty()));
}

/// A TLS Ingress `namespace/name` holding `app.example.com/`, older than any
/// [`collision_route`] of these tests: its port-80 frontend is the automatic
/// redirect to HTTPS.
fn older_tls_ingress(namespace: &str, name: &str) -> Ingress {
    from_json(json!({
        "metadata": { "name": name, "namespace": namespace,
            "creationTimestamp": "2025-01-01T00:00:00Z" },
        "spec": {
            "ingressClassName": "sozu",
            "tls": [{ "hosts": ["app.example.com"], "secretName": "app-tls" }],
            "rules": [{
                "host": "app.example.com",
                "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                    "backend": { "service": { "name": "a", "port": { "number": 80 } } } }] }
            }]
        }
    }))
}

/// A host moved from an Ingress to an HTTPRoute, the route applied before the
/// Ingress is deleted: what the team must find is the Ingress. In the loser's
/// own namespace the report names it, redirect or not; in another one it says
/// so and gives the kind, but no name of that tenant's: not the object's, nor
/// its namespace's or its Service's.
#[test]
fn a_collision_names_the_object_holding_the_route_within_one_namespace_only() {
    for (holder_namespace, holder) in [
        ("demo", "Ingress demo/legacy-ingress"),
        ("a-b", "another namespace's Ingress"),
    ] {
        let mut secret = tls_secret();
        secret.metadata.namespace = Some(holder_namespace.into());
        secret.metadata.name = Some("app-tls".into());
        let mut inputs = colliding_routes(vec![collision_route(
            "demo",
            "app",
            Some("2026-01-01T00:00:00Z"),
            Some("z"),
        )]);
        inputs.ingresses = arcs(vec![older_tls_ingress(holder_namespace, "legacy-ingress")]);
        inputs.secrets = arcs(vec![secret]);
        let out = build(&BuildConfig::default(), &inputs);
        assert!(
            out.ir
                .frontends
                .iter()
                .any(|f| f.filters.redirect.is_some()),
            "the Ingress redirects to HTTPS: {:?}",
            out.ir.frontends
        );
        let parent = &out.routes[0].parents[0];
        assert_eq!(parent.accepted_reason, "RouteCollision");
        let messages: Vec<String> = parent.problems.iter().map(|p| p.to_string()).collect();
        assert_eq!(
            messages,
            [format!(
                "host+path app.example.com/ is already served by {holder}; this route was dropped"
            )]
        );
    }
}

/// The other two wordings (one Sōzu key for two matches, one pattern in the
/// two regex kinds) keep another namespace's names to themselves too.
#[test]
fn every_collision_wording_names_the_holder_within_one_namespace_only() {
    for (namespace, holder) in [
        ("demo", "the frontend of HTTPRoute demo/holder"),
        ("a-b", "the frontend of another namespace's HTTPRoute"),
    ] {
        let older = with_matches(
            collision_route(namespace, "holder", Some("2025-01-01T00:00:00Z"), Some("a")),
            json!([{ "path": { "type": "RegularExpression", "value": "/x" }, "method": "GET" }]),
        );
        let newer = with_matches(
            collision_route("demo", "app", Some("2026-01-01T00:00:00Z"), Some("z")),
            json!([{ "path": { "type": "RegularExpression", "value": "/x;GET" } }]),
        );
        // The same key text in the other regex kind.
        let twin: Ingress = from_json(json!({
            "metadata": { "name": "twin", "namespace": "demo",
                "creationTimestamp": "2026-01-01T00:00:00Z" },
            "spec": { "ingressClassName": "sozu", "rules": [{
                "host": "app.example.com",
                "http": { "paths": [{ "path": "/x;GET", "pathType": "ImplementationSpecific",
                    "backend": { "service": { "name": "z", "port": { "number": 80 } } } }] }
            }]}
        }));
        let mut inputs = colliding_routes(vec![older, newer]);
        inputs.ingresses = arcs(vec![twin]);
        let out = build(&BuildConfig::default(), &inputs);
        let loser = out.routes.iter().find(|r| r.name == "app").unwrap();
        for (problems, wording) in [
            (&loser.parents[0].problems, "shares Sōzu's route key"),
            (&out.results[0].problems, "in the other regex kind"),
        ] {
            let [problem] = &problems[..] else {
                panic!("one report: {problems:?}");
            };
            let message = problem.to_string();
            assert!(message.contains(wording), "{message}");
            assert!(message.contains(holder), "{message}");
            assert!(
                namespace == "demo" || !message.contains(namespace),
                "{message}"
            );
        }
    }
}

/// The holder comes after the loser's own host and path, which a tenant can
/// make long enough to fill an Event note: they are clipped first, so the
/// longest legal names still leave the holder readable.
#[test]
fn a_long_path_does_not_push_the_holder_out_of_a_collision() {
    let path = format!("/{}", "日".repeat(400));
    let namespace = "n".repeat(63);
    let holder = "h".repeat(253);
    let ingress = |name: &str, service: &str, created: &str| -> Ingress {
        from_json(json!({
            "metadata": { "name": name, "namespace": namespace, "creationTimestamp": created },
            "spec": { "ingressClassName": "sozu", "rules": [{
                "host": "app.example.com",
                "http": { "paths": [{ "path": path, "pathType": "Prefix",
                    "backend": { "service": { "name": service, "port": { "number": 80 } } } }] }
            }]}
        }))
    };
    let mut inputs = colliding_routes(vec![]);
    for object in &mut inputs.services {
        Arc::make_mut(object).metadata.namespace = Some(namespace.clone());
    }
    for object in &mut inputs.endpointslices {
        Arc::make_mut(object).metadata.namespace = Some(namespace.clone());
    }
    inputs.ingresses = arcs(vec![
        ingress(&holder, "a", "2025-01-01T00:00:00Z"),
        ingress("newer", "z", "2026-01-01T00:00:00Z"),
    ]);
    let out = build(&BuildConfig::default(), &inputs);
    let loser = out.results.iter().find(|r| r.name == "newer").unwrap();
    let message = loser.problems[0].to_string();
    assert!(message.len() <= 900, "{} bytes", message.len());
    assert!(
        message.ends_with(&format!(
            "is already served by Ingress {namespace}/{holder}; this route was dropped"
        )),
        "{message}"
    );
}

/// Two contested paths that differ only late are two reports: a path is cut
/// only for what the message has no room left for, or both would read the same
/// and make one Event.
#[test]
fn long_contested_paths_are_told_apart_in_a_collision() {
    let paths = ["a", "b"].map(|end| format!("/{}{end}", "p".repeat(400)));
    let ingress = |name: &str, service: &str, created: &str| -> Ingress {
        let paths: Vec<_> = paths
            .iter()
            .map(|path| {
                json!({ "path": path, "pathType": "Prefix",
                    "backend": { "service": { "name": service, "port": { "number": 80 } } } })
            })
            .collect();
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
            "spec": { "ingressClassName": "sozu", "rules": [{
                "host": "app.example.com", "http": { "paths": paths }
            }]}
        }))
    };
    let mut inputs = colliding_routes(vec![]);
    inputs.ingresses = arcs(vec![
        ingress("older", "a", "2025-01-01T00:00:00Z"),
        ingress("newer", "z", "2026-01-01T00:00:00Z"),
    ]);
    let out = build(&BuildConfig::default(), &inputs);
    let loser = out.results.iter().find(|r| r.name == "newer").unwrap();
    let messages: Vec<String> = loser.problems.iter().map(|p| p.to_string()).collect();
    assert_eq!(messages.len(), 2, "{messages:?}");
    for path in &paths {
        let expected = format!(
            "host+path app.example.com{path} is already served by Ingress demo/older; this \
             route was dropped"
        );
        assert!(messages.contains(&expected), "{messages:?}");
    }
}

/// Replace a route's single rule matches with `matches`.
fn with_matches(mut route: HttpRoute, matches: serde_json::Value) -> HttpRoute {
    route.spec.rules.as_mut().unwrap()[0].matches = Some(from_json(matches));
    route
}

/// Sōzu stores a frontend under `{address};{hostname};R{regex}[;{method}]`,
/// unescaped, so a regex `/x;GET` with no method and a regex `/x` restricted
/// to GET are one key to it. Unarbitrated, both reach Sōzu's state and the
/// translation of the whole shared instance fails on every pass.
#[test]
fn a_semicolon_regex_and_a_method_match_on_one_sozu_key_are_arbitrated() {
    let older = with_matches(
        collision_route("demo", "z-old", Some("2026-01-01T00:00:00Z"), Some("z")),
        json!([{ "path": { "type": "RegularExpression", "value": "/x" }, "method": "GET" }]),
    );
    let newer = with_matches(
        collision_route("demo", "a-new", Some("2026-01-01T00:00:01Z"), Some("a")),
        json!([{ "path": { "type": "RegularExpression", "value": "/x;GET" } }]),
    );
    for routes in [
        vec![newer.clone(), older.clone()],
        vec![older.clone(), newer.clone()],
    ] {
        let out = build(&BuildConfig::default(), &colliding_routes(routes));
        assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
        assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some("demo.z.80"));
        assert_eq!(out.ir.frontends[0].method.as_deref(), Some("GET"));
        let loser = out.routes.iter().find(|r| r.name == "a-new").unwrap();
        assert!(!loser.parents[0].accepted);
        assert_eq!(loser.parents[0].accepted_reason, "RouteCollision");
        assert!(loser.parents[0]
            .problems
            .contains(&Problem::RouteCollision {
                hostname: "app.example.com".into(),
                path: "/x;GET".into(),
                winner: demo_holder("HTTPRoute", "z-old"),
                key_only: true,
                kind_twin: false,
            }));
        let winner = out.routes.iter().find(|r| r.name == "z-old").unwrap();
        assert!(winner.parents[0].problems.is_empty());
        sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir)
            .expect("the arbitrated IR translates");
    }
}

#[test]
fn one_routes_matches_on_one_sozu_key_report_the_dropped_match() {
    // Two matches of a single route that differ as matches but not as Sōzu's
    // key: the second is not served, so it is reported rather than folded
    // away like a repeated match — and the rest of the instance still applies.
    let route = with_matches(
        collision_route("demo", "r", Some("2026-01-01T00:00:00Z"), Some("z")),
        json!([
            { "path": { "type": "RegularExpression", "value": "/x;GET" } },
            { "path": { "type": "RegularExpression", "value": "/x" }, "method": "GET" }
        ]),
    );
    let out = build(&BuildConfig::default(), &colliding_routes(vec![route]));
    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert_eq!(out.ir.frontends[0].method, None, "rule order decides");
    assert!(out.routes[0].parents[0]
        .problems
        .contains(&Problem::RouteCollision {
            hostname: "app.example.com".into(),
            path: "/x".into(),
            winner: demo_holder("HTTPRoute", "r"),
            key_only: true,
            kind_twin: false,
        }));
    // The dropped match covers other requests than the kept one, so the
    // message must not claim they are served.
    let message = out.routes[0].parents[0].problems[0].to_string();
    assert_eq!(
        message,
        "the match on host+path app.example.com/x shares Sōzu's route key with the \
         frontend of HTTPRoute demo/r and was dropped"
    );
    assert!(!message.contains("already served"), "{message}");
    sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir)
        .expect("the arbitrated IR translates");

    // A regex that merely contains `;` and a repeated identical match stay
    // benign: one frontend each, no problem.
    let route = with_matches(
        collision_route("demo", "r", Some("2026-01-01T00:00:00Z"), Some("z")),
        json!([
            { "path": { "type": "RegularExpression", "value": "/x;v=1" } },
            { "path": { "type": "RegularExpression", "value": "/x;v=1" } },
            { "path": { "type": "RegularExpression", "value": "/x" }, "method": "GET" }
        ]),
    );
    let out = build(&BuildConfig::default(), &colliding_routes(vec![route]));
    assert_eq!(out.ir.frontends.len(), 2, "{:?}", out.ir.frontends);
    assert!(out.routes[0].parents[0].problems.is_empty());
    assert!(out.routes[0].parents[0].accepted);
    sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("both keys translate");
}

#[test]
fn an_ingress_regex_and_a_method_route_on_one_sozu_key_are_arbitrated() {
    // An Ingress `ImplementationSpecific` path is a user regex too, so an
    // Ingress can spell the key of an HTTPRoute method match. The older
    // claimant wins whichever kind it is. The HTTPRoute regex reads the path
    // alone, so to Sōzu the two keys now differ by their kind letter
    // (`R/x;GET`, `Q/x;GET`); they are still arbitrated as one, as when both
    // were `REGEX` (`kind_twin`).
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "legacy", "namespace": "demo",
            "creationTimestamp": "2025-01-01T00:00:00Z" },
        "spec": { "ingressClassName": "sozu", "rules": [{
            "host": "app.example.com",
            "http": { "paths": [{ "path": "/x;GET", "pathType": "ImplementationSpecific",
                "backend": { "service": { "name": "a", "port": { "number": 80 } } } }] }
        }]}
    }));
    let route = with_matches(
        collision_route("demo", "r", Some("2026-01-01T00:00:00Z"), Some("z")),
        json!([{ "path": { "type": "RegularExpression", "value": "/x" }, "method": "GET" }]),
    );
    let mut inputs = colliding_routes(vec![route]);
    inputs.ingresses = arcs(vec![ingress]);
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some("demo.a.80"));
    assert!(out.results[0].problems.is_empty(), "the Ingress wins");
    assert!(!out.routes[0].parents[0].accepted);
    assert!(out.routes[0].parents[0]
        .problems
        .contains(&Problem::RouteCollision {
            hostname: "app.example.com".into(),
            path: "/x".into(),
            winner: demo_holder("Ingress", "legacy"),
            key_only: true,
            kind_twin: true,
        }));
    sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir)
        .expect("the arbitrated IR translates");
}

/// Every HTTPRoute path but the root prefix is matched against the request
/// path alone (`REGEX_PATH`): the Gateway API matches a path, never its
/// query, and a `RegularExpression` `^/api/v2$` must take `/api/v2?x=1`. The
/// root prefix stays Sōzu's own `Prefix "/"`; an `Exact` `/` is a regex like
/// any other exact path.
#[test]
fn http_route_paths_are_read_without_the_query_but_the_root_prefix() {
    use sozu_command_lib::proto::command::{request::RequestType, PathRuleKind};
    let route = with_matches(
        collision_route("demo", "r", Some("2026-01-01T00:00:00Z"), Some("z")),
        json!([
            { "path": { "type": "PathPrefix", "value": "/" } },
            { "path": { "type": "PathPrefix", "value": "/api/" } },
            { "path": { "type": "Exact", "value": "/" } },
            { "path": { "type": "Exact", "value": "/v1" } },
            { "path": { "type": "RegularExpression", "value": "^/api/v2$" } }
        ]),
    );
    let out = build(&BuildConfig::default(), &colliding_routes(vec![route]));
    assert!(out.routes[0].parents[0].problems.is_empty());
    let kinds: BTreeMap<String, (bool, i32)> = out
        .ir
        .frontends
        .iter()
        .map(|f| {
            let requests = sozu_gw_translator::reconcile(
                &ir::Ir::default(),
                &ir::Ir {
                    clusters: out.ir.clusters.clone(),
                    frontends: vec![f.clone()],
                    ..Default::default()
                },
            )
            .expect("translates");
            let kind = requests
                .iter()
                .find_map(|r| match &r.request_type {
                    Some(RequestType::AddHttpFrontend(p)) => Some(p.path.kind),
                    _ => None,
                })
                .expect("one frontend");
            (format!("{:?}", f.path), (f.path_only, kind))
        })
        .collect();
    let path_only = (true, PathRuleKind::RegexPath as i32);
    assert_eq!(
        kinds,
        BTreeMap::from([
            (
                "Prefix(\"/\")".to_string(),
                (false, PathRuleKind::Prefix as i32)
            ),
            ("Prefix(\"/api\")".to_string(), path_only),
            ("Exact(\"/\")".to_string(), path_only),
            ("Exact(\"/v1\")".to_string(), path_only),
            ("Regex(\"^/api/v2$\")".to_string(), path_only),
        ])
    );
}

/// An Ingress `ImplementationSpecific` regex keeps reading the target with
/// its query (`REGEX`), an HTTPRoute `RegularExpression` reads the path alone
/// (`REGEX_PATH`): one pattern, two Sōzu keys (`R…` and `Q…`). Programmed side
/// by side they would rank in one class where the one Sōzu holds last wins,
/// so they still contend for one route, as they did when both were `REGEX`:
/// the older claimant keeps it, the other is reported, whichever kind is
/// older — as a twin in the other kind, not as a shared key. The pattern
/// starts with `/`, as the apiserver requires of an Ingress path.
#[test]
fn an_ingress_regex_and_an_http_route_regex_of_one_pattern_have_one_owner() {
    let ingress = |created: &str| -> Ingress {
        from_json(json!({
            "metadata": { "name": "legacy", "namespace": "demo", "creationTimestamp": created },
            "spec": { "ingressClassName": "sozu", "rules": [{
                "host": "app.example.com",
                "http": { "paths": [{ "path": "/api", "pathType": "ImplementationSpecific",
                    "backend": { "service": { "name": "a", "port": { "number": 80 } } } }] }
            }]}
        }))
    };
    let route = |created: &str| {
        with_matches(
            collision_route("demo", "r", Some(created), Some("z")),
            json!([{ "path": { "type": "RegularExpression", "value": "/api" } }]),
        )
    };
    for ingress_is_older in [true, false] {
        let (ingress_at, route_at) = if ingress_is_older {
            ("2025-01-01T00:00:00Z", "2026-01-01T00:00:00Z")
        } else {
            ("2026-01-01T00:00:00Z", "2025-01-01T00:00:00Z")
        };
        let mut inputs = colliding_routes(vec![route(route_at)]);
        inputs.ingresses = arcs(vec![ingress(ingress_at)]);
        let out = build(&BuildConfig::default(), &inputs);
        assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
        let kept = &out.ir.frontends[0];
        assert_eq!(kept.path_only, !ingress_is_older);
        let (winner, holder, loser_problems) = if ingress_is_older {
            assert!(out.results[0].problems.is_empty());
            assert!(!out.routes[0].parents[0].accepted);
            (
                "demo.a.80",
                demo_holder("Ingress", "legacy"),
                out.routes[0].parents[0].problems.clone(),
            )
        } else {
            assert!(out.routes[0].parents[0].problems.is_empty());
            (
                "demo.z.80",
                demo_holder("HTTPRoute", "r"),
                out.results[0].problems.clone(),
            )
        };
        assert_eq!(kept.cluster_id.as_deref(), Some(winner));
        assert_eq!(
            loser_problems,
            vec![Problem::RouteCollision {
                hostname: "app.example.com".into(),
                path: "/api".into(),
                winner: holder,
                key_only: true,
                kind_twin: true,
            }]
        );
        // The two are not one Sōzu key, and the message does not say so.
        let message = loser_problems[0].to_string();
        assert!(
            message.contains("in the other regex kind") && !message.contains("shares"),
            "{message}"
        );
        sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir)
            .expect("the arbitrated IR translates");
    }
}

#[test]
fn the_first_matching_rule_wins_without_rejecting_its_route() {
    let mut route = collision_route("demo", "route", None, Some("z"));
    let second = collision_route("demo", "route", None, Some("a"));
    route
        .spec
        .rules
        .as_mut()
        .unwrap()
        .extend(second.spec.rules.unwrap());
    for expected in ["demo.z.80", "demo.a.80"] {
        let out = build(
            &BuildConfig::default(),
            &colliding_routes(vec![route.clone()]),
        );
        assert_eq!(out.ir.frontends.len(), 1);
        assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some(expected));
        assert!(out.routes[0].parents[0].accepted);
        assert!(out.routes[0].parents[0].problems.is_empty());
        route.spec.rules.as_mut().unwrap().reverse();
    }
}

#[test]
fn a_redirect_does_not_override_an_older_forwarding_route() {
    let older = collision_route("demo", "z-old", Some("2026-01-01T00:00:00Z"), Some("z"));
    let newer = collision_route("demo", "a-redirect", Some("2026-01-01T00:00:01Z"), None);
    let out = build(
        &BuildConfig::default(),
        &colliding_routes(vec![newer.clone(), older]),
    );
    assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some("demo.z.80"));
    let mut youngest = collision_route("demo", "z-young", Some("2026-01-01T00:00:02Z"), Some("z"));
    youngest.metadata.name = Some("0-first-name".into());
    let out = build(
        &BuildConfig::default(),
        &colliding_routes(vec![youngest, newer]),
    );
    assert!(out.ir.frontends[0].cluster_id.is_none());
}

/// A route some of whose rules are dropped stays accepted, attached and
/// served by the rest; only a route left with no rule is rejected. What is
/// dropped is listed per parent (`dropped_rules`), which the controller
/// writes as `PartiallyInvalid`.
mod partially_invalid {
    use super::*;

    /// A rule to `web` on the prefix `path`, with `filters`.
    fn rule(path: &str, filters: serde_json::Value) -> serde_json::Value {
        json!({
            "matches": [{ "path": { "type": "PathPrefix", "value": path } }],
            "filters": filters,
            "backendRefs": [{ "name": "web", "port": 80 }]
        })
    }

    fn cors() -> serde_json::Value {
        json!([{ "type": "CORS", "cors": { "allowOrigins": ["https://a.example.com"] } }])
    }

    fn build_rules(rules: serde_json::Value) -> sozu_gw_builder::BuildOutput {
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": rules
            }
        }));
        build(&BuildConfig::default(), &inputs_with(route))
    }

    fn attached(out: &sozu_gw_builder::BuildOutput) -> i32 {
        out.gateways[0].listeners[0].attached_routes
    }

    fn served(out: &sozu_gw_builder::BuildOutput) -> Vec<ir::PathMatch> {
        out.ir.frontends.iter().map(|f| f.path.clone()).collect()
    }

    /// The reasons a dropped rule gives are the parent's problems too, which
    /// is what the Warning Events are published from.
    fn assert_reported(parent: &sozu_gw_builder::RouteParentResult) {
        for dropped in &parent.dropped_rules {
            assert!(!dropped.problems.is_empty(), "{dropped:?}");
            for problem in &dropped.problems {
                assert!(parent.problems.contains(problem), "{problem:?}");
            }
        }
    }

    #[test]
    fn a_fully_valid_route_drops_nothing() {
        let out = build_rules(json!([rule("/a", json!([])), rule("/b", json!([]))]));
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted);
        assert_eq!(parent.accepted_reason, "Accepted");
        assert!(parent.dropped_rules.is_empty());
        assert_eq!(attached(&out), 1);
    }

    #[test]
    fn one_dropped_rule_leaves_the_route_accepted_and_attached() {
        let mut named = rule("/cors", cors());
        named["name"] = json!("cross-origin");
        let out = build_rules(json!([rule("/plain", json!([])), named]));
        assert_eq!(served(&out), [ir::PathMatch::Prefix("/plain".into())]);
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "the /plain rule is served");
        assert_eq!(parent.accepted_reason, "Accepted");
        assert!(parent.resolved_refs, "{:?}", parent.problems);
        let [dropped] = parent.dropped_rules.as_slice() else {
            panic!("{:?}", parent.dropped_rules);
        };
        assert_eq!(dropped.index, 1);
        assert_eq!(dropped.name.as_deref(), Some("cross-origin"));
        assert_eq!(dropped.matches, None);
        assert_eq!(
            dropped.problems,
            [Problem::FilterUnsupported {
                kind: "CORS".into()
            }]
        );
        assert_reported(parent);
        assert_eq!(attached(&out), 1, "an accepted route counts as attached");
    }

    #[test]
    fn a_route_with_every_rule_dropped_is_rejected_and_not_attached() {
        let out = build_rules(json!([rule("/a", cors()), rule("/b", cors())]));
        assert!(served(&out).is_empty());
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted);
        assert_eq!(parent.accepted_reason, "UnsupportedValue");
        assert_eq!(
            parent
                .dropped_rules
                .iter()
                .map(|d| (d.index, d.matches.clone()))
                .collect::<Vec<_>>(),
            [(0, None), (1, None)]
        );
        assert_reported(parent);
        assert_eq!(attached(&out), 0, "a route not accepted is not attached");
    }

    /// A match Sōzu cannot serve drops that match alone, so the rule is still
    /// implemented: only its refused matches are listed. A rule with every
    /// match refused is a dropped rule like any other.
    #[test]
    fn refused_matches_drop_the_match_and_a_rule_left_without_one() {
        let out = build_rules(json!([
            {
                "matches": [
                    { "path": { "type": "PathPrefix", "value": "/q" },
                      "queryParams": [{ "name": "a", "value": "b" }] },
                    { "path": { "type": "PathPrefix", "value": "/kept" } },
                    { "path": { "type": "PathPrefix", "value": "/h" },
                      "headers": [{ "name": "Host", "value": "x" }] }
                ],
                "backendRefs": [{ "name": "web", "port": 80 }]
            },
            {
                "matches": [{ "path": { "type": "RegularExpression", "value": "/(" } }],
                "backendRefs": [{ "name": "web", "port": 80 }]
            }
        ]));
        assert_eq!(served(&out), [ir::PathMatch::Prefix("/kept".into())]);
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "/kept is served");
        let [partly, whole] = parent.dropped_rules.as_slice() else {
            panic!("{:?}", parent.dropped_rules);
        };
        assert_eq!(
            (partly.index, partly.matches.as_deref()),
            (0, Some(&[0, 2][..]))
        );
        assert!(matches!(
            partly.problems.as_slice(),
            [
                Problem::QueryMatchUnsupported,
                Problem::HeaderMatchRefused { .. }
            ]
        ));
        assert_eq!((whole.index, whole.matches.as_ref()), (1, None));
        assert!(matches!(
            whole.problems.as_slice(),
            [Problem::InvalidPathRegex { .. }]
        ));
        assert_reported(parent);
        assert_eq!(attached(&out), 1);

        // The same refusal with nothing else to serve leaves no rule.
        let out = build_rules(json!([{
            "matches": [
                { "path": { "type": "PathPrefix", "value": "/q" },
                  "queryParams": [{ "name": "a", "value": "b" }] }
            ],
            "backendRefs": [{ "name": "web", "port": 80 }]
        }]));
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted);
        assert_eq!(parent.accepted_reason, "UnsupportedValue");
        assert_eq!(attached(&out), 0);
    }

    /// Whether a rule is dropped follows what its matches ask for, not
    /// whether its backend resolves: a refused match counts while the Service
    /// is missing, so creating the Service leaves `Accepted`, the dropped
    /// rules and `attachedRoutes` as they were.
    #[test]
    fn refused_matches_count_whether_or_not_the_backend_resolves() {
        let query_only = json!({
            "matches": [{ "path": { "type": "PathPrefix", "value": "/q" },
                          "queryParams": [{ "name": "a", "value": "b" }] }],
            "backendRefs": [{ "name": "web", "port": 80 }]
        });
        let partly = json!({
            "matches": [
                { "path": { "type": "PathPrefix", "value": "/kept" } },
                { "path": { "type": "PathPrefix", "value": "/q" },
                  "queryParams": [{ "name": "a", "value": "b" }] }
            ],
            "backendRefs": [{ "name": "web", "port": 80 }]
        });
        for rules in [
            json!([query_only.clone()]),
            json!([query_only, rule("/other", json!([]))]),
            json!([partly]),
        ] {
            let route: HttpRoute = from_json(json!({
                "metadata": { "name": "route", "namespace": "demo" },
                "spec": {
                    "parentRefs": [{ "name": "gw" }],
                    "hostnames": ["app.example.com"],
                    "rules": rules
                }
            }));
            let with_service = build(&BuildConfig::default(), &inputs_with(route.clone()));
            let without_service = build(
                &BuildConfig::default(),
                &Inputs {
                    services: Vec::new(),
                    endpointslices: Vec::new(),
                    ..inputs_with(route)
                },
            );
            let missing = &without_service.routes[0].parents[0];
            assert!(
                missing.problems.contains(&Problem::ServiceNotFound {
                    service: "web".into()
                }),
                "{rules}: {:?}",
                missing.problems
            );
            assert!(!missing.resolved_refs, "{rules}");
            let present = &with_service.routes[0].parents[0];
            assert!(present.resolved_refs, "{rules}: {:?}", present.problems);
            assert_eq!(missing.accepted, present.accepted, "{rules}");
            assert_eq!(missing.accepted_reason, present.accepted_reason, "{rules}");
            assert_eq!(missing.dropped_rules, present.dropped_rules, "{rules}");
            assert!(!present.dropped_rules.is_empty(), "{rules}");
            assert_eq!(
                attached(&without_service),
                attached(&with_service),
                "{rules}"
            );
        }
    }

    /// An unresolved backend reference is a `ResolvedRefs` matter: the
    /// Gateway API keeps that rule (answering `500`) and the route accepted,
    /// which its conformance tests check (`HTTPRouteInvalidCrossNamespaceBackendRef`,
    /// `HTTPRoutePartiallyInvalidViaInvalidReferenceGrant`). It is no dropped
    /// rule.
    #[test]
    fn an_unresolved_backend_is_not_a_dropped_rule() {
        let not_granted = json!({
            "matches": [{ "path": { "type": "PathPrefix", "value": "/v2" } }],
            "backendRefs": [{ "name": "web", "namespace": "other", "port": 80 }]
        });
        for rules in [
            json!([not_granted.clone(), rule("/", json!([]))]),
            json!([not_granted]),
        ] {
            let out = build_rules(rules.clone());
            let parent = &out.routes[0].parents[0];
            assert!(parent.accepted, "{rules}");
            assert!(!parent.resolved_refs, "{rules}");
            assert_eq!(parent.resolved_refs_reason, "RefNotPermitted");
            assert!(parent.dropped_rules.is_empty(), "{rules}");
            assert_eq!(attached(&out), 1, "{rules}");
        }
    }

    /// Rule validity does not depend on the parent: every parent that binds
    /// lists the same dropped rules, and one that does not bind lists none.
    #[test]
    fn every_accepted_parent_lists_the_dropped_rules() {
        let gw: Gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "a", "protocol": "HTTP", "port": 80 },
                { "name": "b", "protocol": "HTTP", "port": 80 }
            ]}
        }));
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [
                    { "name": "gw", "sectionName": "a" },
                    { "name": "gw", "sectionName": "b" },
                    { "name": "gw", "sectionName": "missing" }
                ],
                "hostnames": ["app.example.com"],
                "rules": [rule("/plain", json!([])), rule("/cors", cors())]
            }
        }));
        let out = build(
            &BuildConfig::default(),
            &Inputs {
                gateways: arcs(vec![gw]),
                ..inputs_with(route)
            },
        );
        let parents = &out.routes[0].parents;
        assert_eq!(parents.len(), 3);
        for parent in &parents[..2] {
            assert!(parent.accepted, "{parent:?}");
            assert_eq!(parent.dropped_rules.len(), 1, "{parent:?}");
        }
        assert!(!parents[2].accepted);
        assert_eq!(parents[2].accepted_reason, "NoMatchingParent");
        assert!(parents[2].dropped_rules.is_empty());
        for listener in &out.gateways[0].listeners {
            assert_eq!(listener.attached_routes, 1, "{}", listener.name);
        }
    }

    /// A rule to `web` matching `matches`.
    fn matching(matches: serde_json::Value) -> serde_json::Value {
        json!({ "matches": matches, "backendRefs": [{ "name": "web", "port": 80 }] })
    }

    /// A cluster-less redirect rule on the prefix `/unknown`.
    fn redirect(redirect: serde_json::Value) -> serde_json::Value {
        json!({
            "matches": [{ "path": { "type": "PathPrefix", "value": "/unknown" } }],
            "filters": [{ "type": "RequestRedirect", "requestRedirect": redirect }]
        })
    }

    fn prefix(path: &str) -> serde_json::Value {
        json!({ "path": { "type": "PathPrefix", "value": path } })
    }

    /// The parent of a route whose only reason for `Accepted: False` is a
    /// value this build does not know: the valid rule is still programmed,
    /// as before, but the route is rejected, not counted in
    /// `attachedRoutes`, and the reason names the value.
    fn assert_rejected_for(out: &sozu_gw_builder::BuildOutput, needle: &str, case: &str) {
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted, "{case}");
        assert_eq!(parent.accepted_reason, "UnsupportedValue", "{case}");
        assert!(
            parent
                .dropped_rules
                .iter()
                .any(|d| d.unknown_value
                    && d.problems.iter().any(|p| p.to_string().contains(needle))),
            "{case}: {:?}",
            parent.dropped_rules
        );
        assert_reported(parent);
        assert_eq!(attached(out), 0, "{case}: a rejected route is not attached");
    }

    /// Every enum field the Gateway API declares open says what a value the
    /// implementation does not know must do: set `Accepted: False` with
    /// `UnsupportedValue` on the route. That holds beside a valid rule too,
    /// so such a value rejects the route instead of making it
    /// `PartiallyInvalid`; the value's own rule or match is never guessed at
    /// (an unknown path type is not served as a prefix), and the rest is
    /// programmed as before. `PartiallyInvalid` stays for the other drops.
    #[test]
    fn a_value_this_build_does_not_know_rejects_the_route_beside_a_valid_rule() {
        let filter_cases = [
            (
                "filter type",
                rule("/unknown", json!([{ "type": "FutureFilter" }])),
                "a filter type this controller build does not know",
            ),
            (
                "redirect scheme",
                redirect(json!({ "scheme": "ftp", "hostname": "b.example.com" })),
                "RequestRedirect scheme this controller build does not know",
            ),
            (
                "redirect statusCode",
                redirect(json!({ "scheme": "https", "statusCode": 305 })),
                "RequestRedirect statusCode 305",
            ),
            (
                "redirect path type",
                redirect(json!({ "path": { "type": "ReplaceSuffix", "replaceFullPath": "/x" } })),
                "RequestRedirect path.type this controller build does not know",
            ),
            (
                "redirect path type beside a refused status",
                redirect(json!({ "statusCode": 303,
                    "path": { "type": "ReplaceSuffix", "replaceFullPath": "/x" } })),
                "RequestRedirect path.type this controller build does not know",
            ),
            (
                "rewrite path type",
                rule(
                    "/unknown",
                    json!([{ "type": "URLRewrite", "urlRewrite": {
                        "path": { "type": "ReplaceSuffix", "replaceFullPath": "/x" } } }]),
                ),
                "URLRewrite path.type this controller build does not know",
            ),
            (
                "rewrite path type beside a redirect",
                rule(
                    "/unknown",
                    json!([
                        { "type": "RequestRedirect", "requestRedirect": { "scheme": "https" } },
                        { "type": "URLRewrite", "urlRewrite": {
                            "path": { "type": "ReplaceSuffix", "replaceFullPath": "/x" } } }
                    ]),
                ),
                "URLRewrite path.type this controller build does not know",
            ),
            (
                "a match's method beside a refused filter",
                json!({
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/unknown" },
                                  "method": "QUERY" }],
                    "filters": cors(),
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }),
                "match method holds a value this controller build does not know",
            ),
        ];
        for (case, unknown, needle) in filter_cases {
            let out = build_rules(json!([rule("/plain", json!([])), unknown]));
            assert_eq!(
                served(&out),
                [ir::PathMatch::Prefix("/plain".into())],
                "{case}"
            );
            assert_rejected_for(&out, needle, case);
            let [dropped] = out.routes[0].parents[0].dropped_rules.as_slice() else {
                panic!("{case}: {:?}", out.routes[0].parents[0].dropped_rules);
            };
            assert_eq!(
                (dropped.index, dropped.matches.as_ref()),
                (1, None),
                "{case}"
            );
        }

        // In a match: the match is dropped, the rule's other match kept.
        let match_cases = [
            (
                "path type",
                json!({ "path": { "type": "Template", "value": "/unknown" } }),
                "match path.type holds a value this controller build does not know",
            ),
            (
                "method",
                json!({ "path": { "type": "PathPrefix", "value": "/unknown" }, "method": "QUERY" }),
                "match method holds a value this controller build does not know",
            ),
            (
                "header type",
                json!({ "path": { "type": "PathPrefix", "value": "/unknown" },
                        "headers": [{ "name": "x-a", "type": "Contains", "value": "a" }] }),
                "the match type is not supported",
            ),
            (
                "header type beside a refused header",
                json!({ "path": { "type": "PathPrefix", "value": "/unknown" },
                        "headers": [{ "name": "Host", "value": "x" },
                                    { "name": "x-a", "type": "Contains", "value": "a" }] }),
                "\"x-a\"",
            ),
            (
                "query type",
                json!({ "path": { "type": "PathPrefix", "value": "/unknown" },
                        "queryParams": [{ "name": "a", "type": "Contains", "value": "b" }] }),
                "match queryParams[].type holds a value this controller build does not know",
            ),
        ];
        for (case, unknown, needle) in match_cases {
            let out = build_rules(json!([
                rule("/plain", json!([])),
                matching(json!([prefix("/kept"), unknown]))
            ]));
            assert_eq!(
                served(&out),
                [
                    ir::PathMatch::Prefix("/plain".into()),
                    ir::PathMatch::Prefix("/kept".into())
                ],
                "{case}: the unknown match is never served, widened or not"
            );
            assert_rejected_for(&out, needle, case);
            let [dropped] = out.routes[0].parents[0].dropped_rules.as_slice() else {
                panic!("{case}: {:?}", out.routes[0].parents[0].dropped_rules);
            };
            assert_eq!(
                (dropped.index, dropped.matches.as_deref()),
                (1, Some(&[1][..])),
                "{case}"
            );
        }
    }

    /// Beside a value this build does not know, the other drops are still
    /// listed, but the route is rejected rather than `PartiallyInvalid`;
    /// without it, the same drops leave the route accepted.
    #[test]
    fn other_drops_beside_an_unknown_value_are_listed_but_reject_nothing_alone() {
        let unknown = matching(json!([{
            "path": { "type": "PathPrefix", "value": "/unknown" }, "method": "QUERY"
        }]));
        let out = build_rules(json!([
            rule("/plain", json!([])),
            rule("/cors", cors()),
            unknown
        ]));
        let parent = &out.routes[0].parents[0];
        assert!(!parent.accepted);
        assert_eq!(parent.accepted_reason, "UnsupportedValue");
        assert_eq!(
            parent
                .dropped_rules
                .iter()
                .map(|d| (d.index, d.unknown_value))
                .collect::<Vec<_>>(),
            [(1, false), (2, true)]
        );

        let out = build_rules(json!([rule("/plain", json!([])), rule("/cors", cors())]));
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted);
        assert!(!parent.dropped_rules[0].unknown_value);
    }
}

/// Filters on a backendRef run "if and only if the request is being forwarded
/// to the backend defined here" (Gateway API v1.7.0 `httproute_types.go:1896`):
/// on a rule with a single backendRef, every request the rule matches, after
/// the rule's own filters (`:146-148`: matching, processing, forwarding).
mod backend_ref_filters {
    use super::*;

    /// One rule matching `/filtered` with `rule_filters` and one backendRef to
    /// `web:80` with `backend_filters` (either `null` for none), beside a
    /// plain rule that must keep routing whatever happens to the first.
    fn build_rule(
        rule_filters: serde_json::Value,
        backend_filters: serde_json::Value,
    ) -> sozu_gw_builder::BuildOutput {
        let mut backend = json!({ "name": "web", "port": 80 });
        if !backend_filters.is_null() {
            backend["filters"] = backend_filters;
        }
        let mut rule = json!({
            "matches": [{ "path": { "type": "PathPrefix", "value": "/filtered" } }],
            "backendRefs": [backend]
        });
        if !rule_filters.is_null() {
            rule["filters"] = rule_filters;
        }
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [rule, {
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }]
            }
        }));
        build(&BuildConfig::default(), &inputs_with(route))
    }

    fn filtered(out: &sozu_gw_builder::BuildOutput) -> Option<&ir::Frontend> {
        out.ir
            .frontends
            .iter()
            .find(|f| f.path == ir::PathMatch::Prefix("/filtered".into()))
    }

    fn plain_routes(out: &sozu_gw_builder::BuildOutput) -> bool {
        out.ir
            .frontends
            .iter()
            .any(|f| f.path == ir::PathMatch::Prefix("/plain".into()))
    }

    fn reported(out: &sozu_gw_builder::BuildOutput, needle: &str) -> bool {
        out.routes[0].parents[0]
            .problems
            .iter()
            .any(|p| matches!(p, Problem::FilterUnsupported { kind } if kind.contains(needle)))
    }

    /// The rule is refused whole: not programmed, and dropped (rule 0, every
    /// match) for a reason naming `needle`, which rejects nothing more. The
    /// sibling rule still routes, so the route stays `Accepted` and the drop
    /// is what `PartiallyInvalid` reports; its reasons reach the Events.
    fn assert_refused(out: &sozu_gw_builder::BuildOutput, needle: &str) {
        let parent = &out.routes[0].parents[0];
        assert!(filtered(out).is_none(), "the rule must not be programmed");
        assert!(plain_routes(out), "the sibling rule keeps routing");
        assert!(parent.accepted, "{needle}: {:?}", parent.problems);
        assert_eq!(parent.accepted_reason, "Accepted");
        let [dropped] = parent.dropped_rules.as_slice() else {
            panic!("one dropped rule: {:?}", parent.dropped_rules);
        };
        assert_eq!((dropped.index, dropped.matches.as_ref()), (0, None));
        assert!(!dropped.rejects_route(), "{dropped:?}");
        assert!(
            dropped
                .problems
                .iter()
                .any(|p| matches!(p, Problem::FilterUnsupported { kind } if kind.contains(needle))),
            "expected the drop to name {needle:?}: {:?}",
            dropped.problems
        );
        assert!(
            dropped.problems.iter().all(|p| parent.problems.contains(p)),
            "the drop's reasons reach the Events: {:?}",
            dropped.problems
        );
        assert!(
            reported(out, needle),
            "expected a FilterUnsupported naming {needle:?}: {:?}",
            parent.problems
        );
    }

    type Edit<'a> = (ir::HeaderTarget, &'a str, Option<&'a str>);

    /// The edits of the frontend serving `/filtered`.
    fn mods(out: &sozu_gw_builder::BuildOutput) -> Vec<Edit<'_>> {
        filtered(out)
            .expect("the rule is programmed")
            .filters
            .header_mods
            .iter()
            .map(|m| (m.on, m.key.as_str(), m.value.as_deref()))
            .collect()
    }

    /// One backendRef's filters are its rule's: programmed alike, refused
    /// alike, reported alike — the backendRef's reports name it. Every filter
    /// kind and every outcome: programmed, served without a part that is
    /// reported, and refused.
    #[test]
    fn a_single_backend_refs_filters_are_handled_as_the_rules() {
        let cases = [
            // HTTPRouteBackendRequestHeaderModifier's `/multiple` rule.
            json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "X-Header-Set-1", "value": "header-set-1" },
                        { "name": "X-Header-Set-2", "value": "header-set-2" }],
                "add": [{ "name": "X-Header-Add-1", "value": "header-add-1" },
                        { "name": "X-Header-Add-2", "value": "header-add-2" },
                        { "name": "X-Header-Add-3", "value": "header-add-3" }],
                "remove": ["X-Header-Remove-1", "X-Header-Remove-2"] } }]),
            json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "X-Env", "value": "prod" }] } },
                { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                    "add": [{ "name": "X-Served-By", "value": "sozu" }],
                    "remove": ["Server"] } }
            ]),
            json!([{ "type": "URLRewrite", "urlRewrite": {
                "hostname": "internal.example.com",
                "path": { "type": "ReplaceFullPath", "replaceFullPath": "/v2" } } }]),
            // Served without the part, and reported.
            json!([{ "type": "URLRewrite", "urlRewrite": {
                "path": { "type": "ReplacePrefixMatch", "replacePrefixMatch": "/v2" } } }]),
            json!([{ "type": "RequestMirror", "requestMirror": {
                "backendRef": { "name": "mirror", "port": 80 } } }]),
            json!([{ "type": "ExtensionRef", "extensionRef": {
                "group": "example.com", "kind": "Filter", "name": "f" } }]),
            // Refused.
            json!([{ "type": "CORS", "cors": { "allowOrigins": ["https://a.example"] } }]),
            json!([{ "type": "ExternalAuth" }]),
            json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "X-Empty", "value": "" }] } }]),
            json!([{ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "add": [{ "name": "X-Split", "value": "a\r\nX-Injected: 1" }] } }]),
            json!([{ "type": "URLRewrite", "urlRewrite": {
                "path": { "type": "ReplaceFullPath", "replaceFullPath": "/price$1" } } }]),
            json!([{ "type": "URLRewrite", "urlRewrite": { "hostname": "Internal.example.com" } }]),
            json!([{ "type": "RequestRedirect", "requestRedirect": {
                "statusCode": 303, "scheme": "https" } }]),
            json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "remove": ["X-Forwarded-Host"] } },
                { "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } }
            ]),
            json!([
                { "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } },
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "Host", "value": "other.example.com" }] } }
            ]),
            json!([
                { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{ "name": "Host", "value": "other.example.com" }] } },
                { "type": "RequestRedirect", "requestRedirect": { "scheme": "https" } }
            ]),
            // A RequestRedirect beside a ResponseHeaderModifier, refused on
            // the rule's own list too (`response_edits_beside_a_redirect`).
            json!([
                { "type": "RequestRedirect", "requestRedirect": { "scheme": "https" } },
                { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                    "set": [{ "name": "Cache-Control", "value": "no-store" }] } }
            ]),
            // Framing and connection headers, `Expect` and a name that is no
            // token: checked by the same calls on either level.
            json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "Content-Length", "value": "0" }] } }]),
            json!([{ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "set": [{ "name": "content-length", "value": "5" }] } }]),
            json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "remove": ["Transfer-Encoding"] } }]),
            json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "add": [{ "name": "Expect", "value": "100-continue" }] } }]),
            json!([{ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "add": [{ "name": "X-Split:", "value": "1" }] } }]),
            // Programmed: a redirect naming only its status, the request URL.
            json!([{ "type": "RequestRedirect", "requestRedirect": { "statusCode": 301 } }]),
        ];
        for filters in cases {
            let on_rule = build_rule(filters.clone(), json!(null));
            let on_backend = build_rule(json!(null), filters.clone());
            assert_eq!(filtered(&on_backend), filtered(&on_rule), "{filters}");
            assert!(plain_routes(&on_backend), "{filters}");
            let rule = &on_rule.routes[0].parents[0];
            let backend = &on_backend.routes[0].parents[0];
            assert_eq!(
                (backend.accepted, backend.accepted_reason),
                (rule.accepted, rule.accepted_reason),
                "{filters}"
            );
            assert_eq!(
                (backend.resolved_refs, backend.resolved_refs_reason),
                (rule.resolved_refs, rule.resolved_refs_reason),
                "{filters}"
            );
            let named = |problems: &[Problem]| -> Vec<Problem> {
                problems
                    .iter()
                    .map(|p| match p {
                        Problem::FilterUnsupported { kind } => Problem::FilterUnsupported {
                            kind: format!("on backendRef web, {kind}"),
                        },
                        other => other.clone(),
                    })
                    .collect()
            };
            assert_eq!(backend.problems, named(&rule.problems), "{filters}");
            // Dropped alike, for the same reasons: `PartiallyInvalid` and the
            // route's acceptance read the same whichever level carries them.
            let dropped: Vec<_> = rule
                .dropped_rules
                .iter()
                .map(|d| sozu_gw_builder::DroppedRule {
                    problems: named(&d.problems),
                    ..d.clone()
                })
                .collect();
            assert_eq!(backend.dropped_rules, dropped, "{filters}");
        }
    }

    /// HTTPRouteBackendRequestHeaderModifier: the backendRef's edits reach
    /// the frontend, and the route reads healthy.
    #[test]
    fn a_backend_ref_header_modifier_is_programmed() {
        let out = build_rule(
            json!(null),
            json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "X-Header-Set", "value": "header-set" }],
                "add": [{ "name": "X-Header-Add", "value": "header-add" }],
                "remove": ["X-Header-Remove"] } }]),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
        assert!(parent.problems.is_empty(), "{:?}", parent.problems);
        assert_eq!(
            mods(&out),
            vec![
                (ir::HeaderTarget::Request, "X-Header-Set", None),
                (
                    ir::HeaderTarget::Request,
                    "X-Header-Set",
                    Some("header-set")
                ),
                (
                    ir::HeaderTarget::Request,
                    "X-Header-Add",
                    Some("header-add")
                ),
                (ir::HeaderTarget::Request, "X-Header-Remove", None),
            ]
        );
        assert_eq!(
            filtered(&out).unwrap().cluster_id.as_deref(),
            Some("demo.web.80")
        );
    }

    /// HTTPRouteBackendURLRewrite: a `ReplaceFullPath` on the backendRef is
    /// programmed; a `ReplacePrefixMatch` is reported and its rule served
    /// without it, as on a rule, and neither touches `ResolvedRefs`.
    #[test]
    fn a_backend_ref_url_rewrite_is_programmed_as_a_rules() {
        let out = build_rule(
            json!(null),
            json!([{ "type": "URLRewrite", "urlRewrite": {
                "path": { "type": "ReplaceFullPath", "replaceFullPath": "/rewritten-full" } } }]),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
        assert!(parent.problems.is_empty(), "{:?}", parent.problems);
        let front = filtered(&out).expect("the rule is programmed");
        assert!(front.path_only, "the rewrite keeps the query");
        assert_eq!(
            front.filters.rewrite,
            Some(ir::Rewrite {
                hostname: None,
                path: Some("/rewritten-full".into()),
            })
        );

        let out = build_rule(
            json!(null),
            json!([{ "type": "URLRewrite", "urlRewrite": { "path": {
                "type": "ReplacePrefixMatch", "replacePrefixMatch": "/rewritten-prefix" } } }]),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
        assert!(reported(
            &out,
            "on backendRef web, URLRewrite path ReplacePrefixMatch"
        ));
        let front = filtered(&out).expect("served without the rewrite");
        assert_eq!(front.filters, ir::FrontendFilters::default());
    }

    /// The rule's filters run first, then the backendRef's: a header the
    /// backendRef's filter deletes (`set`, `remove`) loses what the rule's
    /// appended, which Sōzu, deleting before it appends, would otherwise keep.
    /// Names compare case-insensitively, and the two sides stay apart.
    #[test]
    fn backend_ref_header_edits_run_after_the_rules() {
        use ir::HeaderTarget::{Request, Response};
        let request = |modifier: serde_json::Value| json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": modifier }]);
        let response = |modifier: serde_json::Value| json!([{ "type": "ResponseHeaderModifier", "responseHeaderModifier": modifier }]);
        let cases: Vec<(serde_json::Value, serde_json::Value, Vec<Edit>)> = vec![
            // set, then set: the backendRef's value alone.
            (
                request(json!({ "set": [{ "name": "X-Env", "value": "rule" }] })),
                request(json!({ "set": [{ "name": "X-Env", "value": "backend" }] })),
                vec![
                    (Request, "X-Env", None),
                    (Request, "X-Env", None),
                    (Request, "X-Env", Some("backend")),
                ],
            ),
            // set, then add: both values, the rule's first.
            (
                request(json!({ "set": [{ "name": "X-Env", "value": "rule" }] })),
                request(json!({ "add": [{ "name": "X-Env", "value": "backend" }] })),
                vec![
                    (Request, "X-Env", None),
                    (Request, "X-Env", Some("rule")),
                    (Request, "X-Env", Some("backend")),
                ],
            ),
            // add, then add.
            (
                request(json!({ "add": [{ "name": "X-Env", "value": "rule" }] })),
                request(json!({ "add": [{ "name": "X-Env", "value": "backend" }] })),
                vec![
                    (Request, "X-Env", Some("rule")),
                    (Request, "X-Env", Some("backend")),
                ],
            ),
            // add, then remove under another case: nothing is left.
            (
                request(json!({ "add": [{ "name": "x-env", "value": "rule" }] })),
                request(json!({ "remove": ["X-ENV"] })),
                vec![(Request, "X-ENV", None)],
            ),
            // remove, then add: the backendRef's value alone.
            (
                request(json!({ "remove": ["X-Env"] })),
                request(json!({ "add": [{ "name": "X-Env", "value": "backend" }] })),
                vec![
                    (Request, "X-Env", None),
                    (Request, "X-Env", Some("backend")),
                ],
            ),
            // Other names are left alone.
            (
                request(json!({ "add": [{ "name": "X-Rule", "value": "rule" }] })),
                request(json!({ "set": [{ "name": "X-Backend", "value": "backend" }] })),
                vec![
                    (Request, "X-Rule", Some("rule")),
                    (Request, "X-Backend", None),
                    (Request, "X-Backend", Some("backend")),
                ],
            ),
            // A request edit leaves the response alone.
            (
                response(json!({ "add": [{ "name": "X-Env", "value": "rule" }] })),
                request(json!({ "remove": ["X-Env"] })),
                vec![(Response, "X-Env", Some("rule")), (Request, "X-Env", None)],
            ),
            // The same order on the response side.
            (
                response(json!({ "add": [{ "name": "X-Env", "value": "rule" }] })),
                response(json!({ "set": [{ "name": "X-Env", "value": "backend" }] })),
                vec![
                    (Response, "X-Env", None),
                    (Response, "X-Env", Some("backend")),
                ],
            ),
        ];
        for (rule, backend, expected) in cases {
            let out = build_rule(rule.clone(), backend.clone());
            let parent = &out.routes[0].parents[0];
            assert!(parent.accepted, "{rule} {backend}");
            assert!(
                parent.problems.is_empty(),
                "{rule} {backend}: {:?}",
                parent.problems
            );
            assert_eq!(mods(&out), expected, "{rule} {backend}");
        }
    }

    /// Header names compare case-insensitively, and of several entries of one
    /// list naming one header the Gateway API keeps the first. The CRD keys
    /// its lists on the name as written, so it admits the others; Sōzu would
    /// append every value of a `set` or `add`.
    #[test]
    fn only_the_first_entry_of_a_list_naming_a_header_is_programmed() {
        use ir::HeaderTarget::{Request, Response};
        for (side, filter, field) in [
            (Request, "RequestHeaderModifier", "requestHeaderModifier"),
            (Response, "ResponseHeaderModifier", "responseHeaderModifier"),
        ] {
            let filters = json!([{ "type": filter, (field): {
                "set": [
                    { "name": "X-User", "value": "a" },
                    { "name": "X-Other", "value": "o" },
                    { "name": "x-user", "value": "b" },
                    // Ignored whole: an empty value here refuses nothing.
                    { "name": "X-USER", "value": "" }
                ],
                "add": [
                    { "name": "x-tag", "value": "1" },
                    { "name": "X-Tag", "value": "2" }
                ],
                "remove": ["X-Gone", "x-gone"] } }]);
            for (rule, backend) in [(filters.clone(), json!(null)), (json!(null), filters)] {
                let out = build_rule(rule.clone(), backend.clone());
                let parent = &out.routes[0].parents[0];
                assert!(
                    parent.accepted && parent.dropped_rules.is_empty(),
                    "{rule} {backend}: {parent:?}"
                );
                assert!(parent.problems.is_empty(), "{:?}", parent.problems);
                assert_eq!(
                    mods(&out),
                    vec![
                        (side, "X-User", None),
                        (side, "X-User", Some("a")),
                        (side, "X-Other", None),
                        (side, "X-Other", Some("o")),
                        (side, "x-tag", Some("1")),
                        (side, "X-Gone", None),
                    ],
                    "{rule} {backend}"
                );
            }
        }

        // Each list is read on its own: an `add` beside a `set`, and the
        // backendRef's filter after the rule's, still append.
        let request = |modifier: serde_json::Value| json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": modifier }]);
        let out = build_rule(
            request(json!({
                "set": [{ "name": "X-Env", "value": "set" }],
                "add": [{ "name": "x-env", "value": "added" }] })),
            request(json!({ "add": [{ "name": "X-ENV", "value": "backend" }] })),
        );
        assert_eq!(
            mods(&out),
            vec![
                (Request, "X-Env", None),
                (Request, "X-Env", Some("set")),
                (Request, "x-env", Some("added")),
                (Request, "X-ENV", Some("backend")),
            ]
        );

        // So a header that cannot be joined, a cookie, can still get two lines
        // without deleting the backend's own.
        let cookie = |name: &str, value: &str| {
            json!([{ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "add": [{ "name": name, "value": value }] } }])
        };
        let out = build_rule(cookie("Set-Cookie", "a=1"), cookie("set-cookie", "b=2"));
        assert_eq!(
            mods(&out),
            vec![
                (Response, "Set-Cookie", Some("a=1")),
                (Response, "set-cookie", Some("b=2")),
            ]
        );

        // The first entry counts even when it is the one refused: the rule is
        // dropped, never served with a later entry's value.
        let out = build_rule(
            request(json!({ "set": [
                { "name": "X-Env", "value": "" },
                { "name": "x-env", "value": "later" }] })),
            json!(null),
        );
        assert_refused(&out, "RequestHeaderModifier.set X-Env with an empty value");
    }

    /// A rule takes one URLRewrite, never beside a RequestRedirect, and its
    /// backendRef's filters count: the CRD checks each list alone, so the
    /// pair reaches the builder, which refuses it whatever the level.
    #[test]
    fn a_rewrite_or_redirect_on_both_levels_is_refused() {
        let rewrite = |hostname: &str| json!([{ "type": "URLRewrite", "urlRewrite": { "hostname": hostname } }]);
        let redirect =
            json!([{ "type": "RequestRedirect", "requestRedirect": { "scheme": "https" } }]);

        let out = build_rule(rewrite("one.example.com"), rewrite("two.example.com"));
        assert_refused(
            &out,
            "across the rule and backendRef web, URLRewrite repeated in one rule",
        );

        for (rule, backend) in [
            (rewrite("one.example.com"), redirect.clone()),
            (redirect.clone(), rewrite("one.example.com")),
        ] {
            let out = build_rule(rule, backend);
            assert_refused(
                &out,
                "across the rule and backendRef web, URLRewrite combined with RequestRedirect",
            );
        }

        // The CRD refuses a redirect on a rule with backendRefs; past it, one
        // on each level would let the order pick the target.
        let out = build_rule(redirect.clone(), redirect);
        assert_refused(
            &out,
            "across the rule and backendRef web, RequestRedirect repeated in one rule",
        );
    }

    /// A hostname rewrite on one level beside a deletion of
    /// `X-Forwarded-Host` on the other is refused as on one level: Sōzu writes
    /// its own after the edits.
    #[test]
    fn x_forwarded_host_is_checked_across_levels() {
        let out = build_rule(
            json!([{ "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "remove": ["X-Forwarded-Host"] } }]),
            json!([{ "type": "URLRewrite", "urlRewrite": { "hostname": "internal.example.com" } }]),
        );
        assert_refused(
            &out,
            "across the rule and backendRef web, URLRewrite hostname with a \
             RequestHeaderModifier that sets or removes X-Forwarded-Host",
        );
    }

    /// A redirect on the backendRef answers every request of the rule. Its
    /// frontend keeps the cluster: Sōzu answers the redirect before it looks
    /// at one, the shape of every redirect case `rewrite_redirect_probe`
    /// records.
    #[test]
    fn a_backend_ref_redirect_is_programmed() {
        let out = build_rule(
            json!(null),
            json!([{ "type": "RequestRedirect", "requestRedirect": {
                "scheme": "https", "statusCode": 301 } }]),
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
        assert!(parent.problems.is_empty(), "{:?}", parent.problems);
        let front = filtered(&out).expect("the redirect is programmed");
        assert_eq!(front.cluster_id.as_deref(), Some("demo.web.80"));
        assert_eq!(
            front.filters.redirect,
            Some(ir::Redirect {
                scheme: Some(ir::Scheme::Https),
                status: ir::RedirectStatus::MovedPermanently,
                hostname: None,
                path: None,
                port: None,
            })
        );
    }

    /// Filters on one backendRef among several run only on the requests sent
    /// to it, which no frontend filter can say: the rule is not served, and
    /// the filters are reported on their own, not only the split.
    #[test]
    fn filters_on_one_backend_ref_among_several_are_refused() {
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [{
                    "backendRefs": [
                        { "name": "web", "port": 80, "weight": 10, "filters": [
                            { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                                "set": [{ "name": "Backend", "value": "web" }] } }
                        ] },
                        { "name": "web2", "port": 80, "weight": 10 }
                    ]
                }]
            }
        }));
        let out = build(&BuildConfig::default(), &inputs_with(route));
        assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
        let parent = &out.routes[0].parents[0];
        assert!(!parent.resolved_refs);
        assert!(parent
            .problems
            .contains(&Problem::WeightedBackendsUnsupported));
        let filter_reports: Vec<&str> = parent
            .problems
            .iter()
            .filter_map(|p| match p {
                Problem::FilterUnsupported { kind } => Some(kind.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(filter_reports.len(), 1, "{filter_reports:?}");
        assert!(
            filter_reports[0]
                .starts_with("on backendRef web, filters of one backendRef among several"),
            "{filter_reports:?}"
        );
        // A split is a backend reference the rule cannot serve, told in
        // `ResolvedRefs` alone like any other: no dropped rule, and the route
        // stays accepted.
        assert!(
            parent.dropped_rules.is_empty(),
            "{:?}",
            parent.dropped_rules
        );
        assert!(parent.accepted, "{:?}", parent.problems);
    }

    /// The kinds of the `FilterUnsupported` reports on the route.
    fn filter_reports(out: &sozu_gw_builder::BuildOutput) -> Vec<&str> {
        out.routes[0].parents[0]
            .problems
            .iter()
            .filter_map(|p| match p {
                Problem::FilterUnsupported { kind } => Some(kind.as_str()),
                _ => None,
            })
            .collect()
    }

    /// Sōzu forwards a request's last `Host` value as its authority, a
    /// hostname rewrite above any of them, and never removes it. So the
    /// order filters run in, the rule's then the backendRef's, is kept where
    /// those rules give the same result, and the rule is refused where a
    /// later value would be lost: a `Host` edit after a hostname rewrite. A
    /// removal of `Host` does nothing, as documented for a lone one: the
    /// value an earlier filter gave it is kept, never dropped for the
    /// client's.
    #[test]
    fn host_edits_keep_their_order_or_refuse_the_rule() {
        use ir::HeaderTarget::Request;
        let rewrite =
            json!({ "type": "URLRewrite", "urlRewrite": { "hostname": "a.example.com" } });
        let modifier = |m: serde_json::Value| json!({ "type": "RequestHeaderModifier", "requestHeaderModifier": m });
        let set_host =
            |value: &str| modifier(json!({ "set": [{ "name": "Host", "value": value }] }));

        for (rule, backend, needle) in [
            (
                json!([rewrite.clone()]),
                json!([set_host("b.example.com")]),
                "across the rule and backendRef web, RequestHeaderModifier setting Host after a \
                 URLRewrite hostname",
            ),
            (
                json!([rewrite.clone()]),
                json!([modifier(
                    json!({ "add": [{ "name": "host", "value": "b.example.com" }] })
                )]),
                "across the rule and backendRef web, RequestHeaderModifier setting Host after a \
                 URLRewrite hostname",
            ),
        ] {
            let out = build_rule(rule.clone(), backend.clone());
            assert_refused(&out, needle);
            assert_eq!(filter_reports(&out).len(), 1, "{rule} {backend}");
        }

        // The same order in the rule's own list.
        let out = build_rule(
            json!([rewrite.clone(), set_host("b.example.com")]),
            json!(null),
        );
        assert_refused(
            &out,
            "RequestHeaderModifier setting Host after a URLRewrite hostname",
        );
        assert!(filter_reports(&out)[0].starts_with("RequestHeaderModifier"));

        // Programmed: the edit runs first and the rewrite wins, the last
        // value wins, a removal is overridden, a removal alone removes
        // nothing in Sōzu (as on a rule), and a removal after a value keeps
        // it: Sōzu forwards `b.example.com` (or the rewritten host), not the
        // host the client sent, `app.example.com`.
        for (rule, backend, expected) in [
            (
                json!([set_host("b.example.com")]),
                json!([modifier(json!({ "remove": ["Host"] }))]),
                vec![
                    (Request, "Host", None),
                    (Request, "Host", Some("b.example.com")),
                    (Request, "Host", None),
                ],
            ),
            (
                json!([modifier(
                    json!({ "add": [{ "name": "host", "value": "b.example.com" }] })
                )]),
                json!([modifier(json!({ "remove": ["HOST"] }))]),
                vec![
                    (Request, "host", Some("b.example.com")),
                    (Request, "HOST", None),
                ],
            ),
            (
                json!([rewrite.clone()]),
                json!([modifier(json!({ "remove": ["HOST"] }))]),
                vec![(Request, "HOST", None)],
            ),
            (
                json!([set_host("b.example.com")]),
                json!([rewrite.clone()]),
                vec![
                    (Request, "Host", None),
                    (Request, "Host", Some("b.example.com")),
                ],
            ),
            (
                json!([set_host("b.example.com"), rewrite.clone()]),
                json!(null),
                vec![
                    (Request, "Host", None),
                    (Request, "Host", Some("b.example.com")),
                ],
            ),
            (
                json!([set_host("b.example.com")]),
                json!([set_host("c.example.com")]),
                vec![
                    (Request, "Host", None),
                    (Request, "Host", None),
                    (Request, "Host", Some("c.example.com")),
                ],
            ),
            (
                json!([modifier(json!({ "remove": ["Host"] }))]),
                json!([set_host("c.example.com")]),
                vec![
                    (Request, "Host", None),
                    (Request, "Host", None),
                    (Request, "Host", Some("c.example.com")),
                ],
            ),
            (
                json!(null),
                json!([modifier(json!({ "remove": ["Host"] }))]),
                vec![(Request, "Host", None)],
            ),
        ] {
            let out = build_rule(rule.clone(), backend.clone());
            let parent = &out.routes[0].parents[0];
            assert!(parent.accepted, "{rule} {backend}: {:?}", parent.problems);
            assert!(
                parent.problems.is_empty(),
                "{rule} {backend}: {:?}",
                parent.problems
            );
            assert_eq!(mods(&out), expected, "{rule} {backend}");
            let rewritten = filtered(&out)
                .unwrap()
                .filters
                .rewrite
                .as_ref()
                .and_then(|r| r.hostname.as_deref());
            let rewrites = rule.to_string().contains("URLRewrite")
                || backend.to_string().contains("URLRewrite");
            assert_eq!(
                rewritten,
                rewrites.then_some("a.example.com"),
                "{rule} {backend}"
            );
        }
    }

    /// A rule refused for its filters, on either level, still has its
    /// backendRef checked, so `ResolvedRefs` says what it resolves to
    /// ("In all cases", v1.7.0 `httproute_types.go:1855-1858`); nothing is
    /// programmed for it, not even its Service's cluster.
    #[test]
    fn a_refused_rules_backend_ref_is_still_resolved() {
        let cors = json!([{ "type": "CORS", "cors": { "allowOrigins": ["https://a.example"] } }]);
        // The refused rule alone, or beside a `/plain` rule to `web:80`.
        let route = |backend: serde_json::Value, rule_filters: serde_json::Value, sibling: bool| {
            let mut rule = json!({ "backendRefs": [backend] });
            if !rule_filters.is_null() {
                rule["filters"] = rule_filters;
            }
            let mut rules = vec![rule];
            if sibling {
                rules.push(json!({
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/plain" } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }));
            }
            let route: HttpRoute = from_json(json!({
                "metadata": { "name": "route", "namespace": "demo" },
                "spec": {
                    "parentRefs": [{ "name": "gw" }],
                    "hostnames": ["app.example.com"],
                    "rules": rules
                }
            }));
            build(&BuildConfig::default(), &inputs_with(route))
        };
        for (backend, reason, problem) in [
            (
                json!({ "name": "missing", "port": 80 }),
                "BackendNotFound",
                Some(Problem::ServiceNotFound {
                    service: "missing".into(),
                }),
            ),
            (
                json!({ "name": "web", "namespace": "other", "port": 80 }),
                "RefNotPermitted",
                Some(Problem::BackendRefNotPermitted {
                    reference: "Service other/web".into(),
                }),
            ),
            (
                json!({ "name": "web", "kind": "Bucket", "group": "example.com" }),
                "InvalidKind",
                Some(Problem::NonServiceBackend),
            ),
            (json!({ "name": "web", "port": 80 }), "ResolvedRefs", None),
        ] {
            let mut on_backend = backend.clone();
            on_backend["filters"] = cors.clone();
            for sibling in [false, true] {
                for out in [
                    route(on_backend.clone(), json!(null), sibling),
                    route(backend.clone(), cors.clone(), sibling),
                ] {
                    let parent = &out.routes[0].parents[0];
                    let case = format!("{backend}, sibling {sibling}");
                    if sibling {
                        // The sibling keeps the route accepted; the refused
                        // rule is what `PartiallyInvalid` lists.
                        assert_eq!(
                            (parent.accepted, parent.accepted_reason),
                            (true, "Accepted"),
                            "{case}"
                        );
                        let paths: Vec<_> = out.ir.frontends.iter().map(|f| &f.path).collect();
                        assert_eq!(
                            paths,
                            vec![&ir::PathMatch::Prefix("/plain".into())],
                            "{case}"
                        );
                    } else {
                        assert!(out.ir.frontends.is_empty(), "{case}");
                        assert!(out.ir.clusters.is_empty(), "{case}: {:?}", out.ir.clusters);
                        assert_eq!(
                            (parent.accepted, parent.accepted_reason),
                            (false, "UnsupportedValue"),
                            "{case}"
                        );
                    }
                    let [dropped] = parent.dropped_rules.as_slice() else {
                        panic!("{case}: one dropped rule: {:?}", parent.dropped_rules);
                    };
                    assert_eq!(
                        (dropped.index, dropped.matches.as_ref()),
                        (0, None),
                        "{case}"
                    );
                    assert!(!dropped.rejects_route(), "{case}");
                    assert_eq!(
                        (parent.resolved_refs, parent.resolved_refs_reason),
                        (problem.is_none(), reason),
                        "{case}"
                    );
                    if let Some(problem) = &problem {
                        assert!(parent.problems.contains(problem), "{:?}", parent.problems);
                        // What the reference resolves to is no reason the
                        // rule was dropped.
                        assert!(!dropped.problems.contains(problem), "{case}");
                    }
                    assert!(filter_reports(&out).iter().any(|k| k.ends_with("CORS")));
                }
            }
        }
    }

    /// Sōzu answers a redirect itself, without the frontend's response edits
    /// (measured on 2.3.7, `redirect_beside_header_modifiers`), so a rule
    /// pairing the two is refused, whichever level carries each: the refusal
    /// a rule's own list gets, worded the same, naming where the filters sit.
    #[test]
    fn response_edits_beside_a_redirect() {
        let reason = "ResponseHeaderModifier beside a RequestRedirect (Sōzu answers the redirect \
                      without the rule's response header edits)";
        let response = json!([{ "type": "ResponseHeaderModifier", "responseHeaderModifier": {
            "set": [{ "name": "X-Policy", "value": "enforced" }] } }]);
        let redirect = json!([{ "type": "RequestRedirect", "requestRedirect": {
            "scheme": "https", "statusCode": 301 } }]);
        let both = json!([redirect[0].clone(), response[0].clone()]);
        let reversed = json!([response[0].clone(), redirect[0].clone()]);
        for (rule, backend, origin) in [
            (
                response.clone(),
                redirect.clone(),
                "across the rule and backendRef web, ",
            ),
            (json!(null), both.clone(), "on backendRef web, "),
            // Whatever the order.
            (json!(null), reversed, "on backendRef web, "),
            // A rule-level redirect beside a backendRef, past the CRD.
            (
                redirect.clone(),
                response.clone(),
                "across the rule and backendRef web, ",
            ),
            // Both on the rule's own list, as `redirect_beside_header_modifiers`
            // refuses them: no level named.
            (both.clone(), json!(null), ""),
        ] {
            let out = build_rule(rule.clone(), backend.clone());
            assert_refused(&out, "ResponseHeaderModifier beside a RequestRedirect");
            assert!(out.routes[0].parents[0].resolved_refs);
            assert_eq!(
                filter_reports(&out),
                vec![format!("{origin}{reason}")],
                "{rule} {backend}"
            );
        }

        // A redirect rule's own list, no backendRef: the report names no
        // level, and the route, left with no rule, is rejected.
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [{ "filters": both }]
            }
        }));
        let out = build(&BuildConfig::default(), &inputs_with(route));
        let parent = &out.routes[0].parents[0];
        assert_eq!(
            (parent.accepted, parent.accepted_reason),
            (false, "UnsupportedValue")
        );
        assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
        assert_eq!(filter_reports(&out), vec![reason]);

        // No response edit, nothing to report.
        let out = build_rule(json!(null), redirect);
        assert!(out.routes[0].parents[0].problems.is_empty());
    }

    /// Sōzu builds a redirect's `Location` from the host the client sent, or
    /// from the redirect's own hostname, and answers it before any request
    /// header edit runs (the 2.3.7 router returns the redirect before it
    /// applies them). A `Host` edit that runs before a redirect naming no
    /// hostname would be lost, where the Gateway API takes the host of the
    /// request as edited: the rule is refused, on either level and in a
    /// redirect rule's own list alike.
    #[test]
    fn a_host_edit_before_a_redirect_without_a_hostname_is_refused() {
        let modifier = |m: serde_json::Value| json!({ "type": "RequestHeaderModifier", "requestHeaderModifier": m });
        let set_host = modifier(json!({ "set": [{ "name": "Host", "value": "b.example.com" }] }));
        let add_host = modifier(json!({ "add": [{ "name": "host", "value": "b.example.com" }] }));
        let remove_host = modifier(json!({ "remove": ["HOST"] }));
        let redirect = json!({ "type": "RequestRedirect", "requestRedirect": {
            "scheme": "https", "statusCode": 301 } });
        let reason = "RequestHeaderModifier editing Host before a RequestRedirect without a \
                      hostname (Sōzu builds the Location from the host the client sent)";
        for (rule, backend, origin) in [
            (
                json!([set_host.clone()]),
                json!([redirect.clone()]),
                "across the rule and backendRef web, ",
            ),
            (
                json!(null),
                json!([add_host.clone(), redirect.clone()]),
                "on backendRef web, ",
            ),
            (
                json!(null),
                json!([remove_host.clone(), redirect.clone()]),
                "on backendRef web, ",
            ),
        ] {
            let out = build_rule(rule.clone(), backend.clone());
            assert_refused(&out, reason);
            assert_eq!(
                filter_reports(&out),
                vec![format!("{origin}{reason}")],
                "{rule} {backend}"
            );
        }

        // A redirect rule's own list, no backendRef: the report names no level.
        let redirect_rule = |filters: serde_json::Value| {
            let route: HttpRoute = from_json(json!({
                "metadata": { "name": "route", "namespace": "demo" },
                "spec": {
                    "parentRefs": [{ "name": "gw" }],
                    "hostnames": ["app.example.com"],
                    "rules": [{ "filters": filters }]
                }
            }));
            build(&BuildConfig::default(), &inputs_with(route))
        };
        let out = redirect_rule(json!([set_host.clone(), redirect.clone()]));
        assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
        let parent = &out.routes[0].parents[0];
        assert_eq!(
            (parent.accepted, parent.accepted_reason),
            (false, "UnsupportedValue")
        );
        assert_eq!(filter_reports(&out), vec![reason]);

        // Programmed: a redirect naming its own hostname, which the `Host`
        // edit could not change; a `Host` edit after the redirect, which
        // never runs on a request Sōzu answers itself; another header before
        // it.
        let to_c = json!({ "type": "RequestRedirect", "requestRedirect": {
            "hostname": "c.example.com" } });
        for (rule, backend) in [
            (json!([set_host.clone()]), json!([to_c.clone()])),
            (json!(null), json!([redirect.clone(), set_host.clone()])),
            (
                json!([modifier(
                    json!({ "set": [{ "name": "X-Env", "value": "prod" }] })
                )]),
                json!([redirect.clone()]),
            ),
        ] {
            let out = build_rule(rule.clone(), backend.clone());
            let parent = &out.routes[0].parents[0];
            assert!(parent.accepted, "{rule} {backend}: {:?}", parent.problems);
            assert!(
                parent.problems.is_empty(),
                "{rule} {backend}: {:?}",
                parent.problems
            );
            assert!(
                filtered(&out).unwrap().filters.redirect.is_some(),
                "{rule} {backend}"
            );
        }
        let out = redirect_rule(json!([redirect.clone(), set_host.clone()]));
        assert!(out.routes[0].parents[0].accepted);
        assert_eq!(out.ir.frontends.len(), 1);
    }

    /// A backendRef's redirect keeps its cluster but answers every request
    /// itself, and a route it outranks on a key is told which route holds it.
    #[test]
    fn a_backend_ref_redirect_wins_a_key_as_a_redirect() {
        let older: HttpRoute = from_json(json!({
            "metadata": { "namespace": "demo", "name": "z-redirect",
                "creationTimestamp": "2026-01-01T00:00:00Z" },
            "spec": {
                "parentRefs": [{ "name": "gw", "namespace": "demo" }],
                "hostnames": ["app.example.com"],
                "rules": [{ "backendRefs": [{ "name": "z", "port": 80, "filters": [
                    { "type": "RequestRedirect", "requestRedirect": { "scheme": "https" } }
                ] }] }]
            }
        }));
        let newer = collision_route("demo", "a-plain", Some("2026-01-01T00:00:01Z"), Some("a"));
        let out = build(
            &BuildConfig::default(),
            &colliding_routes(vec![newer, older]),
        );
        assert_eq!(out.ir.frontends.len(), 1);
        assert!(out.ir.frontends[0].filters.redirect.is_some());
        assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some("demo.z.80"));
        let loser = out
            .routes
            .iter()
            .find(|r| r.name == "a-plain")
            .expect("the losing route");
        assert!(
            loser.parents[0].problems.iter().any(|p| matches!(
                p,
                Problem::RouteCollision { winner, .. } if *winner == demo_holder("HTTPRoute", "z-redirect")
            )),
            "{:?}",
            loser.parents[0].problems
        );
    }

    /// A backendRef's header edits go through the checks a rule's do: a
    /// header that frames the message or governs the connection is Sōzu's to
    /// write, whichever level asks for the edit, and the refusal names the
    /// backendRef (measured on 2.3.7,
    /// `docs/probes/framing-headers_sozu-2.3.7_2026-12-03.txt`, where a
    /// request `set Content-Length: 0` hands the body to the backend as a
    /// request of its own).
    #[test]
    fn a_backend_ref_edit_of_a_framing_header_drops_the_rule() {
        let why = ": a header that frames the message or governs the connection, which only \
                   Sōzu may write";
        for (filter, field, operation, name) in [
            (
                "RequestHeaderModifier",
                "requestHeaderModifier",
                "set",
                "Content-Length",
            ),
            (
                "ResponseHeaderModifier",
                "responseHeaderModifier",
                "set",
                "Content-Length",
            ),
            (
                "RequestHeaderModifier",
                "requestHeaderModifier",
                "add",
                "Transfer-Encoding",
            ),
            (
                "RequestHeaderModifier",
                "requestHeaderModifier",
                "remove",
                "Content-Length",
            ),
        ] {
            let edit = if operation == "remove" {
                json!([name])
            } else {
                json!([{ "name": name, "value": "0" }])
            };
            let out = build_rule(
                json!(null),
                json!([{ "type": filter, (field): { (operation): edit } }]),
            );
            let needle = format!("on backendRef web, {filter}.{operation} {name}{why}");
            assert_refused(&out, &needle);
            assert_eq!(filter_reports(&out).len(), 1, "{needle}");
            // Nothing of the edit reaches a frontend.
            assert!(
                out.ir
                    .frontends
                    .iter()
                    .all(|f| f.filters.header_mods.is_empty()),
                "{needle}"
            );
        }
    }

    /// The backendRef's name goes in front of a report that quotes a header
    /// name, which [`header_modifiers`]' budget already holds to 900 bytes:
    /// the prefixed report stays within it too, so its Event note fits the
    /// apiserver's 1 kB, and the reason survives.
    #[test]
    fn a_backend_ref_refusal_quoting_a_long_header_name_stays_publishable() {
        let backend = "w".repeat(253);
        let why = ": not an RFC 9110 header name (Sōzu would write it unchecked into the message)";
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [{ "backendRefs": [{ "name": backend, "port": 80, "filters": [
                    { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                        "set": [{ "name": format!("{}:", "X".repeat(40_000)), "value": "1" }] } }
                ] }] }]
            }
        }));
        let out = build(&BuildConfig::default(), &inputs_with(route));
        let reports: Vec<&Problem> = out.routes[0].parents[0]
            .problems
            .iter()
            .filter(|p| matches!(p, Problem::FilterUnsupported { .. }))
            .collect();
        let [problem] = reports.as_slice() else {
            panic!("one report: {reports:?}");
        };
        let Problem::FilterUnsupported { kind } = problem else {
            unreachable!()
        };
        assert!(kind.len() <= 900, "{} bytes", kind.len());
        assert!(problem.to_string().len() <= 1024, "{problem}");
        assert!(
            kind.starts_with(&format!("on backendRef {}…, ", "w".repeat(197))),
            "{kind}"
        );
        assert!(kind.ends_with(why), "{kind}");
        assert!(out.ir.frontends.is_empty());
    }

    /// A filter type this build does not know, or a redirect scheme, is the
    /// route's business on a backendRef as on the rule: the Gateway API asks
    /// for `Accepted: False` / `UnsupportedValue` on the route whatever its
    /// other rules, which keep routing.
    #[test]
    fn a_value_this_build_does_not_know_on_a_backend_ref_rejects_the_route() {
        for filters in [
            json!([{ "type": "ExternalAuth" }]),
            json!([{ "type": "RequestRedirect", "requestRedirect": { "scheme": "ftp" } }]),
        ] {
            let out = build_rule(json!(null), filters.clone());
            let parent = &out.routes[0].parents[0];
            assert_eq!(
                (parent.accepted, parent.accepted_reason),
                (false, "UnsupportedValue"),
                "{filters}"
            );
            let [dropped] = parent.dropped_rules.as_slice() else {
                panic!("{filters}: one dropped rule: {:?}", parent.dropped_rules);
            };
            assert!(
                dropped.unknown_value && dropped.rejects_route(),
                "{filters}"
            );
            assert!(filtered(&out).is_none(), "{filters}");
            assert!(plain_routes(&out), "{filters}");
            assert!(
                filter_reports(&out)
                    .iter()
                    .all(|k| k.starts_with("on backendRef web, ")),
                "{filters}"
            );
        }
    }

    /// A backendRef's redirect is the rule's: one naming only its status is
    /// served as the request URL, and one naming neither `scheme` nor `port`
    /// keeps the port of the listener the request came in on, the advertised
    /// one, where Sōzu would drop it.
    #[test]
    fn a_backend_ref_redirect_keeps_its_listener_port() {
        let exposed = |name: &str, port: u16, bind: u16| ExposedPort {
            name: name.to_string(),
            port,
            bind,
            protocol: ExposedProtocol::Http,
            transport: Some("TCP".to_string()),
            owner: None,
        };
        let cfg = BuildConfig {
            exposure: vec![exposed("http", 80, 8080), exposed("http-8080", 8080, 18080)],
            ..Default::default()
        };
        let gw: Gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "protocol": "HTTP", "port": 80 },
                { "name": "http-8080", "protocol": "HTTP", "port": 8080 }
            ]}
        }));
        let route: HttpRoute = from_json(json!({
            "metadata": { "name": "route", "namespace": "demo" },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [{
                    "matches": [{ "path": { "type": "PathPrefix", "value": "/filtered" } }],
                    "backendRefs": [{ "name": "web", "port": 80, "filters": [
                        { "type": "RequestRedirect", "requestRedirect": { "statusCode": 301 } }
                    ] }]
                }]
            }
        }));
        let inputs = Inputs {
            gateways: arcs(vec![gw]),
            ..inputs_with(route)
        };
        let out = build(&cfg, &inputs);
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
        assert!(parent.problems.is_empty(), "{:?}", parent.problems);
        let mut ports: Vec<_> = out
            .ir
            .frontends
            .iter()
            .map(|f| {
                assert_eq!(f.cluster_id.as_deref(), Some("demo.web.80"));
                let redirect = f.filters.redirect.as_ref().expect("a redirect");
                assert_eq!(
                    (
                        redirect.scheme,
                        redirect.status,
                        redirect.hostname.as_deref(),
                        redirect.path.as_deref()
                    ),
                    (None, ir::RedirectStatus::MovedPermanently, None, None)
                );
                (f.listener.port(), redirect.port)
            })
            .collect();
        ports.sort();
        assert_eq!(ports, vec![(8080, None), (18080, Some(8080))]);
    }
}
