//! A backend Service of `type: ExternalName`: the name it points to is never
//! resolved, so every object routing to it is told that the type is not
//! supported, never to wait for a pod or to fix a port. What is programmed is
//! what any Service without a ready pod, or without the port, gets.

use std::sync::Arc;

use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use serde_json::{json, Value};

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol, Inputs, Problem,
    RouteParentResult,
};
use sozu_gw_gateway_api::{Gateway, GatewayClass, GrpcRoute, HttpRoute, TcpRoute, UdpRoute};

const UNSUPPORTED: &str = "ExternalNameServiceUnsupported";

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

fn config() -> BuildConfig {
    let mut cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..Default::default()
    };
    for (name, port, protocol, transport) in [
        ("tcp", 9300, ExposedProtocol::Tcp, "TCP"),
        ("udp", 5300, ExposedProtocol::Udp, "UDP"),
    ] {
        cfg.exposure.push(ExposedPort {
            name: name.to_string(),
            port,
            bind: port,
            protocol,
            transport: Some(transport.to_string()),
            owner: None,
        });
    }
    cfg
}

fn external(name: &str, ports: Value) -> Service {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": { "type": "ExternalName", "externalName": "db.example.net", "ports": ports }
    }))
}

/// A ready pod behind port 80/TCP and 53/UDP of Service `name`.
fn slice(name: &str) -> EndpointSlice {
    from_json(json!({
        "metadata": { "name": format!("{name}-1"), "namespace": "demo",
            "labels": { "kubernetes.io/service-name": name } },
        "addressType": "IPv4",
        "ports": [
            { "name": "web", "port": 8080 },
            { "name": "dns", "port": 5353, "protocol": "UDP" }
        ],
        "endpoints": [{ "addresses": ["10.0.0.1"], "conditions": { "ready": true } }]
    }))
}

/// The Services `ext`, which declares ports 80/TCP and 53/UDP, `bare`, which
/// declares none (an ExternalName Service need not), both ExternalName, and
/// `web`, a plain one with a ready pod.
fn world() -> Inputs {
    let ports = json!([
        { "name": "web", "port": 80, "protocol": "TCP" },
        { "name": "dns", "port": 53, "protocol": "UDP" }
    ]);
    let class: GatewayClass = from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }));
    let gateway: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 },
            { "name": "tcp", "protocol": "TCP", "port": 9300 },
            { "name": "udp", "protocol": "UDP", "port": 5300 }
        ]}
    }));
    Inputs {
        gateway_classes: arcs(vec![class]),
        gateways: arcs(vec![gateway]),
        services: arcs(vec![
            external("ext", ports.clone()),
            external("bare", Value::Null),
            from_json(json!({
                "metadata": { "name": "web", "namespace": "demo" },
                "spec": { "type": "ClusterIP", "ports": ports }
            })),
        ]),
        endpointslices: arcs(vec![slice("web")]),
        ..Default::default()
    }
}

/// A route of any kind attached to listener `section`, with these rules.
fn route<T: serde::de::DeserializeOwned>(section: &str, rules: Value) -> T {
    from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw", "sectionName": section }], "rules": rules }
    }))
}

fn parent(out: &BuildOutput) -> &RouteParentResult {
    &out.routes[0].parents[0]
}

fn reasons(problems: &[Problem]) -> Vec<&'static str> {
    problems.iter().map(Problem::reason).collect()
}

fn assert_refused(out: &BuildOutput, expected: &[&str], case: &str) {
    let p = parent(out);
    assert!(p.accepted, "{case}: {p:?}");
    assert!(!p.resolved_refs, "{case}: {p:?}");
    assert_eq!(p.resolved_refs_reason, "InvalidKind", "{case}");
    assert_eq!(reasons(&p.problems), expected, "{case}: {:?}", p.problems);
}

/// Several paths to one Service make one report. The path whose port the
/// Service declares keeps its route, which Sōzu answers `503`; one whose port
/// it does not declare is left out, as on any other Service.
#[test]
fn an_ingress_is_told_the_type_is_not_supported() {
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "ing", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "rules": [{
            "host": "app.example.com",
            "http": { "paths": [
                { "path": "/a", "pathType": "Prefix",
                  "backend": { "service": { "name": "ext", "port": { "number": 80 } } } },
                { "path": "/b", "pathType": "Prefix",
                  "backend": { "service": { "name": "ext", "port": { "name": "web" } } } },
                { "path": "/c", "pathType": "Prefix",
                  "backend": { "service": { "name": "ext", "port": { "number": 81 } } } },
                { "path": "/d", "pathType": "Prefix",
                  "backend": { "service": { "name": "bare", "port": { "number": 80 } } } }
            ]}
        }]}
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        ..world()
    };
    let out = build(&config(), &inputs);

    let problems = &out.results[0].problems;
    assert_eq!(reasons(problems), [UNSUPPORTED, UNSUPPORTED]);
    assert_eq!(
        problems[0].to_string(),
        "Service \"ext\" is of type ExternalName, which is not supported: its external name is \
         never resolved, only pod IPs from EndpointSlices are used as backends"
    );
    assert!(problems[1].to_string().starts_with("Service \"bare\""));
    let clusters: Vec<_> = out
        .ir
        .frontends
        .iter()
        .map(|f| f.cluster_id.as_deref())
        .collect();
    assert_eq!(clusters, [Some("demo.ext.80"), Some("demo.ext.80")]);
    assert!(out.ir.backends.is_empty());
}

#[test]
fn an_httproute_is_told_the_type_is_not_supported() {
    for (service, frontends) in [("ext", 1), ("bare", 0)] {
        let http: HttpRoute = route(
            "http",
            json!([{ "backendRefs": [{ "name": service, "port": 80 }] }]),
        );
        let inputs = Inputs {
            http_routes: arcs(vec![http]),
            ..world()
        };
        let out = build(&config(), &inputs);
        assert_refused(&out, &[UNSUPPORTED], service);
        assert_eq!(out.ir.frontends.len(), frontends, "{service}");
        assert!(out.ir.backends.is_empty(), "{service}");
    }
}

/// `ResolvedRefs` tells what a reference resolves to even on a rule dropped
/// for its filters, whose Service gets no cluster.
#[test]
fn a_rule_dropped_for_its_filters_is_told_too() {
    for service in ["ext", "bare"] {
        let http: HttpRoute = route(
            "http",
            json!([
                { "filters": [{ "type": "RequestHeaderModifier",
                      "requestHeaderModifier": { "remove": ["Content-Length"] } }],
                  "backendRefs": [{ "name": service, "port": 80 }] },
                { "matches": [{ "path": { "type": "PathPrefix", "value": "/ok" } }],
                  "backendRefs": [{ "name": "web", "port": 80 }] }
            ]),
        );
        let inputs = Inputs {
            http_routes: arcs(vec![http]),
            ..world()
        };
        let out = build(&config(), &inputs);
        assert_refused(&out, &["FilterUnsupported", UNSUPPORTED], service);
        assert_eq!(out.ir.clusters.len(), 1, "{service}");
    }
}

/// The same on a GRPCRoute, whose dropped rule is answered `UNAVAILABLE` only
/// when its reference resolves to no Service port.
#[test]
fn a_grpc_rule_dropped_for_its_filters_is_told_too() {
    for (service, expected) in [
        ("ext", &["FilterUnsupported", UNSUPPORTED][..]),
        (
            "bare",
            &["FilterUnsupported", UNSUPPORTED, "AnsweredUnavailable"],
        ),
    ] {
        let grpc: GrpcRoute = route(
            "http",
            json!([
                { "matches": [{ "method": { "service": "demo.Dropped" } }],
                  "filters": [{ "type": "RequestHeaderModifier",
                      "requestHeaderModifier": { "remove": ["Content-Length"] } }],
                  "backendRefs": [{ "name": service, "port": 80 }] },
                { "matches": [{ "method": { "service": "demo.Served" } }],
                  "backendRefs": [{ "name": "web", "port": 80 }] }
            ]),
        );
        let inputs = Inputs {
            grpc_routes: arcs(vec![grpc]),
            ..world()
        };
        let out = build(&config(), &inputs);
        assert_refused(&out, expected, service);
        assert!(
            !out.ir.clusters.iter().any(|c| c.id.contains("demo.ext")),
            "{service}: {:?}",
            out.ir.clusters
        );
    }
}

/// Both spellings are answered `503`, which a gRPC client reads as
/// `UNAVAILABLE`: from the port's own cluster, without a backend, or from the
/// one that answers every reference that does not resolve.
#[test]
fn a_grpcroute_is_told_the_type_is_not_supported() {
    for (service, cluster, expected) in [
        ("ext", "demo.ext.80.h2c", &[UNSUPPORTED][..]),
        (
            "bare",
            "sozu-gateway.unavailable",
            &[UNSUPPORTED, "AnsweredUnavailable"],
        ),
    ] {
        let grpc: GrpcRoute = route(
            "http",
            json!([{ "backendRefs": [{ "name": service, "port": 80 }] }]),
        );
        let inputs = Inputs {
            grpc_routes: arcs(vec![grpc]),
            ..world()
        };
        let out = build(&config(), &inputs);
        assert_refused(&out, expected, service);
        assert_eq!(out.ir.frontends[0].cluster_id.as_deref(), Some(cluster));
        assert!(out.ir.backends.is_empty(), "{service}");
    }
}

#[test]
fn a_layer_4_route_is_told_the_type_is_not_supported() {
    for (service, frontends) in [("ext", 1), ("bare", 0)] {
        let tcp: TcpRoute = route(
            "tcp",
            json!([{ "backendRefs": [{ "name": service, "port": 80 }] }]),
        );
        let udp: UdpRoute = route(
            "udp",
            json!([{ "backendRefs": [{ "name": service, "port": 53 }] }]),
        );
        for inputs in [
            Inputs {
                tcp_routes: arcs(vec![tcp]),
                ..world()
            },
            Inputs {
                udp_routes: arcs(vec![udp]),
                ..world()
            },
        ] {
            let out = build(&config(), &inputs);
            assert_refused(&out, &[UNSUPPORTED], service);
            assert_eq!(out.ir.l4_frontends.len(), frontends, "{service}");
            assert!(out.ir.backends.is_empty(), "{service}");
        }
    }
}

/// With a positive weight the rule stays closed, and is not told to wait for
/// an endpoint. Drained, the reference is still named, and the others serve.
#[test]
fn a_weighted_rule_is_told_the_type_is_not_supported() {
    let split = |service: &str, weight: i32| {
        let tcp: TcpRoute = route(
            "tcp",
            json!([{ "backendRefs": [
                { "name": service, "port": 80, "weight": weight },
                { "name": "web", "port": 80, "weight": 1 }
            ]}]),
        );
        let inputs = Inputs {
            tcp_routes: arcs(vec![tcp]),
            ..world()
        };
        build(&config(), &inputs)
    };

    for (service, frontends) in [("ext", 1), ("bare", 0)] {
        let out = split(service, 1);
        assert_refused(&out, &[UNSUPPORTED, "WeightedRuleNotServed"], service);
        assert_eq!(out.ir.l4_frontends.len(), frontends, "{service}");
        assert!(out.ir.backends.is_empty(), "{service}");

        let out = split(service, 0);
        assert_refused(&out, &[UNSUPPORTED], service);
        assert_eq!(out.ir.backends.len(), 1, "{service}");
    }
    let message = parent(&split("ext", 1)).problems[1].to_string();
    assert!(!message.contains("ready endpoint"), "{message}");
    assert!(message.contains("ExternalName"), "{message}");
}

/// EndpointSlices carrying the Service's name (written by hand, or left from
/// before it changed type) keep serving as they did; the name the Service
/// points to is still not followed, which its routes are told.
#[test]
fn endpoint_slices_of_the_service_keep_serving() {
    let http: HttpRoute = route(
        "http",
        json!([{ "backendRefs": [{ "name": "ext", "port": 80 }] }]),
    );
    let inputs = Inputs {
        http_routes: arcs(vec![http]),
        endpointslices: arcs(vec![slice("ext")]),
        ..world()
    };
    let out = build(&config(), &inputs);
    assert_refused(&out, &[UNSUPPORTED], "ext");
    assert_eq!(out.ir.backends.len(), 1);
    assert_eq!(out.ir.backends[0].address.to_string(), "10.0.0.1:8080");
}
