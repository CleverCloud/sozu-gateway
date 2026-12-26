//! Weighted TCPRoute and UDPRoute rules: one cluster of the route's own, its
//! backends the ready endpoints of every backendRef with a positive weight,
//! each weighted by its reference's share; a rule left unserved, rather than
//! its share handed to the others, when one of those cannot take it; what the
//! cluster takes from the Services and what it reports; and that Sōzu's own
//! state accepts it.

use std::collections::BTreeMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use serde_json::{json, Value};
use sozu_command_lib::proto::command::request::RequestType;
use sozu_command_lib::proto::command::{LoadBalancingAlgorithms, LoadBalancingParams};
use sozu_command_lib::state::ConfigState;

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol, HealthCheckDefault, Inputs,
    Problem, RouteParentResult,
};
use sozu_gw_gateway_api::{Gateway, GatewayClass, TcpRoute, UdpRoute};
use sozu_gw_ir as ir;
use sozu_gw_translator as tr;

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

/// The Service port every TCPRoute here names, and every UDPRoute's.
const TCP: i32 = 3000;
const UDP: i32 = 8080;
const OLD: &str = "2026-01-01T00:00:00Z";
const NEW: &str = "2026-02-01T00:00:00Z";

fn config() -> BuildConfig {
    let mut cfg = BuildConfig::default();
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
            proxy_protocol: false,
        });
    }
    cfg
}

fn with_default_check() -> BuildConfig {
    BuildConfig {
        health_check: HealthCheckDefault {
            enabled: true,
            ..Default::default()
        },
        ..config()
    }
}

/// A Service in `demo` serving `TCP` over TCP and `UDP` over UDP.
fn service(name: &str, annotations: &[(&str, &str)]) -> Service {
    let annotations: BTreeMap<&str, &str> = annotations.iter().copied().collect();
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "annotations": annotations },
        "spec": { "ports": [
            { "name": "tcp", "port": TCP, "protocol": "TCP", "targetPort": TCP },
            { "name": "udp", "port": UDP, "protocol": "UDP", "targetPort": UDP }
        ] }
    }))
}

/// The ready pods of Service `name`.
fn slice(name: &str, ips: &[&str]) -> EndpointSlice {
    let endpoints: Vec<Value> = ips
        .iter()
        .map(|ip| json!({ "addresses": [ip], "conditions": { "ready": true } }))
        .collect();
    from_json(json!({
        "metadata": { "name": format!("{name}-1"), "namespace": "demo",
            "labels": { "kubernetes.io/service-name": name } },
        "addressType": "IPv4",
        "ports": [
            { "name": "tcp", "port": TCP, "protocol": "TCP" },
            { "name": "udp", "port": UDP, "protocol": "UDP" }
        ],
        "endpoints": endpoints
    }))
}

/// `(service, weight)` pairs as backendRefs to `port`.
fn refs(port: i32, list: &[(&str, i32)]) -> Value {
    Value::Array(
        list.iter()
            .map(|(name, weight)| json!({ "name": name, "port": port, "weight": weight }))
            .collect(),
    )
}

/// `(service, weight)` pairs as backendRefs to the TCP port.
fn refs_of(list: &[(&str, i32)]) -> Value {
    refs(TCP, list)
}

fn route<T: serde::de::DeserializeOwned>(name: &str, created: &str, refs: Value) -> T {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": refs }]
        }
    }))
}

fn tcp(name: &str, list: &[(&str, i32)]) -> TcpRoute {
    route(name, OLD, refs(TCP, list))
}

fn udp(name: &str, list: &[(&str, i32)]) -> UdpRoute {
    route(name, OLD, refs(UDP, list))
}

/// One Gateway with a TCP and a UDP listener, and the Services `v1`, `v2`,
/// `v3` with one pod each (`10.0.0.1` … `10.0.0.3`), as in the conformance
/// suite's weighted tests.
fn world(tcp_routes: Vec<TcpRoute>, udp_routes: Vec<UdpRoute>) -> Inputs {
    let class: GatewayClass = from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }));
    let gateway: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "tcp", "protocol": "TCP", "port": 9300 },
            { "name": "udp", "protocol": "UDP", "port": 5300 }
        ]}
    }));
    Inputs {
        gateway_classes: arcs(vec![class]),
        gateways: arcs(vec![gateway]),
        tcp_routes: arcs(tcp_routes),
        udp_routes: arcs(udp_routes),
        services: arcs(vec![
            service("v1", &[]),
            service("v2", &[]),
            service("v3", &[]),
        ]),
        endpointslices: arcs(vec![
            slice("v1", &["10.0.0.1"]),
            slice("v2", &["10.0.0.2"]),
            slice("v3", &["10.0.0.3"]),
        ]),
        ..Default::default()
    }
}

/// The backends of `cluster_id`, by address, with their weights.
fn backends_of(out: &BuildOutput, cluster_id: &str) -> BTreeMap<String, Option<i32>> {
    out.ir
        .backends
        .iter()
        .filter(|b| b.cluster_id == cluster_id)
        .map(|b| (b.address.to_string(), b.weight))
        .collect()
}

fn cluster<'a>(out: &'a BuildOutput, id: &str) -> &'a ir::Cluster {
    out.ir
        .clusters
        .iter()
        .find(|c| c.id == id)
        .unwrap_or_else(|| panic!("no cluster {id}: {:?}", out.ir.clusters))
}

fn parent<'a>(out: &'a BuildOutput, name: &str) -> &'a RouteParentResult {
    let route = out
        .routes
        .iter()
        .find(|r| r.name == name)
        .unwrap_or_else(|| panic!("no route {name}"));
    assert_eq!(route.parents.len(), 1);
    &route.parents[0]
}

fn weighted(list: &[(&str, i32)]) -> BTreeMap<String, Option<i32>> {
    list.iter()
        .map(|(address, weight)| (address.to_string(), Some(*weight)))
        .collect()
}

#[test]
fn a_weighted_tcp_route_splits_through_a_cluster_of_its_own() {
    let inputs = world(
        vec![tcp("split", &[("v1", 70), ("v2", 30), ("v3", 0)])],
        vec![],
    );
    let out = build(&config(), &inputs);

    assert_eq!(out.ir.l4_frontends.len(), 1);
    let frontend = &out.ir.l4_frontends[0];
    assert_eq!(frontend.protocol, ir::L4Protocol::Tcp);
    assert_eq!(frontend.listener.port(), 9300);
    assert_eq!(frontend.cluster_id, "tcproute/demo/split");
    // The weight-0 Service has no backend at all: Sōzu's random draw never
    // picks a 0 beside a positive weight, but draws uniformly over zeros once
    // they are all it has left to draw over (health checks, retries).
    assert_eq!(
        backends_of(&out, "tcproute/demo/split"),
        weighted(&[("10.0.0.1:3000", 7), ("10.0.0.2:3000", 3)])
    );
    // A weighted draw: every pick lands on a Service with its share's
    // probability, whatever the endpoint counts and the picks before it.
    let c = cluster(&out, "tcproute/demo/split");
    assert_eq!(c.load_balancing, ir::LbAlgorithm::Random);
    assert!(!c.sticky_session && c.max_connections_per_ip.is_none());
    assert_eq!(c.health_check, None);
    // The Services' own clusters are not created: nothing routes to them.
    assert_eq!(out.ir.clusters.len(), 1, "{:?}", out.ir.clusters);

    let p = parent(&out, "split");
    assert!(p.accepted && p.resolved_refs, "{p:?}");
    assert!(p.problems.is_empty(), "{:?}", p.problems);
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 1);
    for service in ["demo/v1", "demo/v2", "demo/v3"] {
        assert!(out.referenced_services.contains(service), "{service}");
    }
}

#[test]
fn a_weighted_udp_route_splits_the_same_way() {
    let inputs = world(
        vec![],
        vec![udp("split", &[("v1", 70), ("v2", 30), ("v3", 0)])],
    );
    let out = build(&config(), &inputs);

    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].protocol, ir::L4Protocol::Udp);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "udproute/demo/split");
    assert_eq!(
        backends_of(&out, "udproute/demo/split"),
        weighted(&[("10.0.0.1:8080", 7), ("10.0.0.2:8080", 3)])
    );
    let p = parent(&out, "split");
    assert!(p.accepted && p.resolved_refs && p.problems.is_empty());
}

#[test]
fn a_tcp_and_a_udp_route_of_one_name_get_a_cluster_each() {
    let inputs = world(
        vec![tcp("split", &[("v1", 1), ("v2", 1)])],
        vec![udp("split", &[("v1", 1), ("v2", 1)])],
    );
    let out = build(&config(), &inputs);
    let ids: Vec<&str> = out
        .ir
        .l4_frontends
        .iter()
        .map(|f| f.cluster_id.as_str())
        .collect();
    assert_eq!(ids, ["tcproute/demo/split", "udproute/demo/split"]);
}

/// Replaces every Service's ports with `ports`, in that order.
fn with_ports(inputs: &mut Inputs, ports: Value) {
    for service in &mut inputs.services {
        let svc = Arc::make_mut(service);
        svc.spec.as_mut().unwrap().ports = Some(from_json(ports.clone()));
    }
}

/// A Service may expose one number over TCP and over UDP, each entry with its
/// own `targetPort`. A weighted UDPRoute resolves the UDP entry wherever the
/// Service lists it, as a single reference does, never the TCP twin listed
/// first: the datagrams would reach that entry's pod port, `:3000` here, and
/// the route would still read `ResolvedRefs: True`.
#[test]
fn a_weighted_udp_route_resolves_the_udp_entry_when_a_tcp_twin_comes_first() {
    let mut inputs = world(vec![], vec![udp("split", &[("v1", 70), ("v2", 30)])]);
    for service in &mut inputs.services {
        let svc = Arc::make_mut(service);
        svc.spec.as_mut().unwrap().ports = Some(vec![
            from_json(json!({"name":"tcp", "port":UDP, "protocol":"TCP", "targetPort":TCP})),
            from_json(json!({"name":"udp", "port":UDP, "protocol":"UDP", "targetPort":UDP})),
        ]);
    }
    let out = build(&config(), &inputs);
    assert!(parent(&out, "split").resolved_refs);
    assert_eq!(
        backends_of(&out, "udproute/demo/split"),
        weighted(&[("10.0.0.1:8080", 7), ("10.0.0.2:8080", 3)])
    );
}

/// The mirror: a weighted TCPRoute resolves the TCP entry when a UDP twin is
/// listed first.
#[test]
fn a_weighted_tcp_route_resolves_the_tcp_entry_when_a_udp_twin_comes_first() {
    let mut inputs = world(vec![tcp("split", &[("v1", 70), ("v2", 30)])], vec![]);
    with_ports(
        &mut inputs,
        json!([
            { "name": "udp", "port": TCP, "protocol": "UDP", "targetPort": UDP },
            { "name": "tcp", "port": TCP, "protocol": "TCP", "targetPort": TCP }
        ]),
    );
    let out = build(&config(), &inputs);
    let p = parent(&out, "split");
    assert!(p.resolved_refs && p.problems.is_empty(), "{p:?}");
    assert_eq!(
        backends_of(&out, "tcproute/demo/split"),
        weighted(&[("10.0.0.1:3000", 7), ("10.0.0.2:3000", 3)])
    );
}

/// Whether a share has a ready pod is read from the entry its backends are
/// built from, the one of the route's protocol: a UDP entry with no ready
/// pod leaves the rule turning flows away even when its TCP twin, listed
/// first, has one, rather than serving the share on the twin's pod port.
#[test]
fn a_share_is_ready_only_when_the_entry_of_the_routes_protocol_is() {
    let mut inputs = world(vec![], vec![udp("split", &[("v1", 70), ("v2", 30)])]);
    with_ports(
        &mut inputs,
        json!([
            { "name": "tcp", "port": UDP, "protocol": "TCP", "targetPort": TCP },
            { "name": "udp", "port": UDP, "protocol": "UDP", "targetPort": UDP }
        ]),
    );
    // v2's pods serve the TCP entry only.
    let mut tcp_only = slice("v2", &["10.0.0.2"]);
    tcp_only
        .ports
        .as_mut()
        .unwrap()
        .retain(|p| p.name.as_deref() == Some("tcp"));
    inputs.endpointslices = arcs(vec![slice("v1", &["10.0.0.1"]), tcp_only]);
    let out = build(&config(), &inputs);

    assert_eq!(out.ir.l4_frontends[0].cluster_id, "udproute/demo/split");
    assert!(backends_of(&out, "udproute/demo/split").is_empty());
    let p = parent(&out, "split");
    assert!(p.resolved_refs);
    assert_eq!(p.problems.len(), 2, "{:?}", p.problems);
    assert_eq!(
        p.problems[0],
        Problem::NoReadyEndpoints {
            service: "v2".into()
        }
    );
    assert!(not_served(
        &p.problems[1],
        "Service demo/v2:8080",
        30,
        "has no ready endpoint"
    ));
}

#[test]
fn a_single_backend_ref_keeps_its_service_port_cluster() {
    let inputs = world(vec![tcp("one", &[("v1", 5)])], vec![]);
    let out = build(&config(), &inputs);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.v1.3000");
    assert_eq!(
        backends_of(&out, "demo.v1.3000"),
        BTreeMap::from([("10.0.0.1:3000".to_string(), None)])
    );
}

/// Each reference's share is spread over its pods, not multiplied by them:
/// three pods at 70 against one at 30 is still 70/30.
#[test]
fn a_share_is_spread_over_its_ready_pods() {
    let mut inputs = world(vec![tcp("split", &[("v1", 70), ("v2", 30)])], vec![]);
    inputs.endpointslices = arcs(vec![
        slice("v1", &["10.0.0.1", "10.0.0.11", "10.0.0.21"]),
        slice("v2", &["10.0.0.2"]),
    ]);
    let out = build(&config(), &inputs);
    assert_eq!(
        backends_of(&out, "tcproute/demo/split"),
        weighted(&[
            ("10.0.0.1:3000", 7),
            ("10.0.0.11:3000", 7),
            ("10.0.0.21:3000", 7),
            ("10.0.0.2:3000", 9),
        ])
    );
}

/// Sōzu counts one address once, at its heaviest backend id: a pod both
/// Services select must be one backend carrying both shares.
#[test]
fn a_pod_two_services_select_is_one_backend_carrying_both_shares() {
    let mut inputs = world(vec![tcp("split", &[("v1", 70), ("v2", 30)])], vec![]);
    inputs.endpointslices = arcs(vec![
        slice("v1", &["10.0.0.1"]),
        slice("v2", &["10.0.0.1", "10.0.0.9"]),
    ]);
    let out = build(&config(), &inputs);
    // v1's 70 all on .1, v2's 30 halved: .1 carries 85, .9 carries 15.
    assert_eq!(
        backends_of(&out, "tcproute/demo/split"),
        weighted(&[("10.0.0.1:3000", 17), ("10.0.0.9:3000", 3)])
    );
}

#[test]
fn references_to_one_service_port_add_up() {
    let inputs = world(
        vec![tcp("split", &[("v1", 1), ("v1", 2), ("v2", 3)])],
        vec![],
    );
    let out = build(&config(), &inputs);
    assert_eq!(
        backends_of(&out, "tcproute/demo/split"),
        weighted(&[("10.0.0.1:3000", 1), ("10.0.0.2:3000", 1)])
    );
    assert!(parent(&out, "split").problems.is_empty());
}

/// The weights live on the backends, so moving them re-weights backends in
/// place and leaves the listener, its frontend and the cluster alone.
#[test]
fn moving_the_weights_only_reweights_backends() {
    let before = build(
        &config(),
        &world(vec![tcp("split", &[("v1", 90), ("v2", 10)])], vec![]),
    );
    let after = build(
        &config(),
        &world(vec![tcp("split", &[("v1", 10), ("v2", 90)])], vec![]),
    );
    assert_eq!(before.ir.l4_frontends, after.ir.l4_frontends);
    let requests = tr::reconcile(&before.ir, &after.ir).expect("reconcile");
    assert_eq!(requests.len(), 2, "{requests:#?}");
    for request in &requests {
        assert!(
            matches!(request.request_type, Some(RequestType::AddBackend(_))),
            "{request:?}"
        );
    }

    // A Service scaling up re-weights every backend of the rule, the same
    // way, and adds its new pod.
    let mut inputs = world(vec![tcp("split", &[("v1", 90), ("v2", 10)])], vec![]);
    inputs.endpointslices = arcs(vec![
        slice("v1", &["10.0.0.1", "10.0.0.11"]),
        slice("v2", &["10.0.0.2"]),
    ]);
    let scaled = build(&config(), &inputs);
    assert_eq!(before.ir.l4_frontends, scaled.ir.l4_frontends);
    let requests = tr::reconcile(&before.ir, &scaled.ir).expect("reconcile");
    assert!(requests
        .iter()
        .all(|r| matches!(r.request_type, Some(RequestType::AddBackend(_)))));
}

/// A request's verb and the cluster it names, to pin a batch's shape.
fn verb(request: &sozu_command_lib::proto::command::Request) -> String {
    let (verb, cluster) = match &request.request_type {
        Some(RequestType::AddCluster(c)) => ("AddCluster", c.cluster_id.as_str()),
        Some(RequestType::RemoveCluster(id)) => ("RemoveCluster", id.as_str()),
        Some(RequestType::AddBackend(b)) => ("AddBackend", b.cluster_id.as_str()),
        Some(RequestType::RemoveBackend(b)) => ("RemoveBackend", b.cluster_id.as_str()),
        Some(RequestType::AddTcpFrontend(f)) => ("AddTcpFrontend", f.cluster_id.as_str()),
        Some(RequestType::RemoveTcpFrontend(f)) => ("RemoveTcpFrontend", f.cluster_id.as_str()),
        Some(RequestType::AddUdpFrontend(f)) => ("AddUdpFrontend", f.cluster_id.as_str()),
        Some(RequestType::RemoveUdpFrontend(f)) => ("RemoveUdpFrontend", f.cluster_id.as_str()),
        other => panic!("unexpected request {other:?}"),
    };
    format!("{verb} {cluster}")
}

/// What Sōzu routes, as its state model holds it: the clusters, every
/// backend with its weight, and every layer-4 frontend.
fn routing(state: &ConfigState) -> Vec<String> {
    let mut out: Vec<String> = state
        .clusters
        .keys()
        .map(|c| format!("cluster {c}"))
        .collect();
    for (cluster, list) in &state.backends {
        for b in list {
            let weight = b.load_balancing_parameters.map(|p| p.weight);
            out.push(format!("backend {cluster} {} {weight:?}", b.address));
        }
    }
    for (cluster, list) in &state.tcp_fronts {
        out.extend(
            list.iter()
                .map(|f| format!("tcp {} -> {cluster}", f.address)),
        );
    }
    for (cluster, list) in &state.udp_fronts {
        out.extend(
            list.iter()
                .map(|f| format!("udp {} -> {cluster}", f.address)),
        );
    }
    out.sort();
    out
}

/// A canary that starts with one backendRef and ends with one moves the
/// route onto a cluster of its own and back: the listener's frontend is
/// re-pointed both times, a removal then an add of the same socket in one
/// batch, which leaves the port without a cluster until the add lands. Only
/// the steps between, from two backendRefs to two, are weight moves. Each
/// batch lands on Sōzu's state model where the previous one left it, and
/// leaves what a fresh batch for the same routes would.
#[test]
fn one_backend_ref_to_two_and_back_re_points_the_frontend() {
    for (proto, port, own) in [
        ("tcp", TCP, "tcproute/demo/split"),
        ("udp", UDP, "udproute/demo/split"),
    ] {
        let step = |list: &[(&str, i32)]| {
            let backend_refs = refs(port, list);
            let inputs = match proto {
                "tcp" => world(vec![route("split", OLD, backend_refs)], vec![]),
                _ => world(vec![], vec![route("split", OLD, backend_refs)]),
            };
            build(&config(), &inputs).ir
        };
        let steps = [
            step(&[("v1", 1)]),
            step(&[("v1", 100), ("v2", 0)]),
            step(&[("v1", 0), ("v2", 100)]),
            step(&[("v2", 1)]),
        ];
        let (v1, v2) = (format!("demo.v1.{port}"), format!("demo.v2.{port}"));
        let front = match proto {
            "tcp" => "Tcp",
            _ => "Udp",
        };
        let expected: [Vec<String>; 3] = [
            vec![
                format!("AddCluster {own}"),
                format!("AddBackend {own}"),
                format!("Remove{front}Frontend {v1}"),
                format!("Add{front}Frontend {own}"),
                format!("RemoveBackend {v1}"),
                format!("RemoveCluster {v1}"),
            ],
            vec![format!("AddBackend {own}"), format!("RemoveBackend {own}")],
            vec![
                format!("AddCluster {v2}"),
                format!("AddBackend {v2}"),
                format!("Remove{front}Frontend {own}"),
                format!("Add{front}Frontend {v2}"),
                format!("RemoveBackend {own}"),
                format!("RemoveCluster {own}"),
            ],
        ];

        let mut state = ConfigState::new();
        let apply = |state: &mut ConfigState, from: &ir::Ir, to: &ir::Ir| {
            let requests = tr::reconcile(from, to).expect("reconcile");
            for request in &requests {
                state
                    .dispatch(request)
                    .unwrap_or_else(|e| panic!("{proto}: {request:?}: {e}"));
            }
            requests
        };
        apply(&mut state, &ir::Ir::default(), &steps[0]);
        for (i, pair) in steps.windows(2).enumerate() {
            let requests = apply(&mut state, &pair[0], &pair[1]);
            let verbs: Vec<String> = requests.iter().map(verb).collect();
            assert_eq!(verbs, expected[i], "{proto} step {}", i + 1);
            let mut fresh = ConfigState::new();
            apply(&mut fresh, &ir::Ir::default(), &pair[1]);
            assert_eq!(routing(&state), routing(&fresh), "{proto} step {}", i + 1);
        }
    }
}

/// The emitted requests, dispatched onto Sōzu's own state model from empty,
/// land as they are: the cluster, the weighted backends, the listener and
/// its frontend, the UDP one with its UDP settings.
#[test]
fn sozu_accepts_the_weighted_clusters_as_emitted() {
    let inputs = world(
        vec![tcp("split", &[("v1", 70), ("v2", 30), ("v3", 0)])],
        vec![udp("split", &[("v1", 70), ("v2", 30), ("v3", 0)])],
    );
    let out = build(&config(), &inputs);
    let requests = tr::reconcile(&ir::Ir::default(), &out.ir).expect("reconcile");
    let mut state = ConfigState::new();
    for request in &requests {
        state
            .dispatch(request)
            .unwrap_or_else(|e| panic!("{request:?}: {e}"));
    }
    for (id, port) in [("tcproute/demo/split", 3000), ("udproute/demo/split", 8080)] {
        let mut weights: Vec<(String, Option<LoadBalancingParams>)> = state
            .backends
            .get(id)
            .unwrap_or_else(|| panic!("{id} holds no backend"))
            .iter()
            .map(|b| (b.address.to_string(), b.load_balancing_parameters))
            .collect();
        weights.sort();
        assert_eq!(
            weights,
            [
                (
                    format!("10.0.0.1:{port}"),
                    Some(LoadBalancingParams { weight: 7 })
                ),
                (
                    format!("10.0.0.2:{port}"),
                    Some(LoadBalancingParams { weight: 3 })
                ),
            ]
        );
    }
    let udp_cluster = state.clusters.get("udproute/demo/split").expect("cluster");
    assert!(udp_cluster.udp.is_some());
    for id in ["tcproute/demo/split", "udproute/demo/split"] {
        assert_eq!(
            state.clusters[id].load_balancing,
            LoadBalancingAlgorithms::Random as i32,
            "{id}"
        );
    }
    assert!(udp_cluster.health_check.is_none());
    assert!(state
        .clusters
        .get("tcproute/demo/split")
        .is_some_and(|c| c.udp.is_none()));
    assert_eq!(state.tcp_fronts.len(), 1);
    assert_eq!(state.udp_fronts.len(), 1);
}

/// Whether `problem` says the rule is not served because of `reference`, at
/// `weight`, for the cause that starts with `cause`.
fn not_served(problem: &Problem, reference: &str, weight: i32, cause: &str) -> bool {
    matches!(
        problem,
        Problem::WeightedRuleNotServed { reference: r, weight: w, cause: c }
            if r == reference && *w == weight && c.starts_with(cause)
    )
}

/// An invalid reference with a positive weight downgrades ResolvedRefs as a
/// single one does, and its share — which the Gateway API would have
/// rejected — is not handed to the others: the rule is not programmed at all
/// and claims no socket, so a younger route may take it, as when a single
/// reference is invalid. What the Services' annotations say is still
/// reported.
#[test]
fn an_invalid_reference_leaves_the_rule_unserved_and_says_why() {
    let refs = json!([
        { "name": "missing", "port": TCP, "weight": 70 },
        { "name": "v2", "port": TCP, "weight": 30 }
    ]);
    let younger: TcpRoute = route("younger", NEW, refs_of(&[("v3", 1)]));
    let mut inputs = world(vec![route("split", OLD, refs), younger], vec![]);
    inputs.services = arcs(vec![
        service("v2", &[("sozu.io/max-connections-per-ip", "10")]),
        service("v3", &[]),
    ]);
    let out = build(&with_default_check(), &inputs);

    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.v3.3000");
    assert!(out
        .ir
        .clusters
        .iter()
        .all(|c| c.id != "tcproute/demo/split"));
    assert!(backends_of(&out, "tcproute/demo/split").is_empty());
    let p = parent(&out, "split");
    assert!(p.accepted);
    assert!(!p.resolved_refs);
    assert_eq!(p.resolved_refs_reason, "BackendNotFound");
    assert_eq!(p.problems.len(), 3, "{:?}", p.problems);
    assert_eq!(
        p.problems[0],
        Problem::ServiceNotFound {
            service: "missing".into()
        }
    );
    assert!(matches!(
        &p.problems[1],
        Problem::WeightedClusterIgnoresAnnotation { service, .. } if service == "demo/v2"
    ));
    assert!(not_served(
        &p.problems[2],
        "Service demo/missing:3000",
        70,
        "is invalid"
    ));
    assert_eq!(
        p.problems[2].to_string(),
        "backendRef Service demo/missing:3000 with weight 70 is invalid, and Sōzu cannot reject \
         only its share of the traffic: the rule is not programmed, and claims no port, until it \
         resolves"
    );
    assert!(out.referenced_services.contains("demo/missing"));

    // Once the reference resolves, the rule is served and takes its port back.
    inputs.services = arcs(vec![
        service("missing", &[]),
        service("v2", &[]),
        service("v3", &[]),
    ]);
    inputs.endpointslices = arcs(vec![
        slice("missing", &["10.0.0.9"]),
        slice("v2", &["10.0.0.2"]),
    ]);
    let out = build(&config(), &inputs);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "tcproute/demo/split");
    assert_eq!(
        backends_of(&out, "tcproute/demo/split"),
        weighted(&[("10.0.0.9:3000", 7), ("10.0.0.2:3000", 3)])
    );
    assert!(parent(&out, "split").problems.is_empty());
}

#[test]
fn every_kind_of_invalid_reference_is_checked_and_reported() {
    let refs = json!([
        { "group": "example.com", "kind": "Bucket", "name": "b", "weight": 1 },
        { "name": "v1", "namespace": "other", "port": TCP, "weight": 2 },
        { "name": "v1", "weight": 3 },
        { "name": "v1", "port": 9999, "weight": 4 },
        { "name": "v2", "port": TCP, "weight": 5 }
    ]);
    let inputs = world(vec![route("split", OLD, refs)], vec![]);
    let out = build(&config(), &inputs);

    assert!(out.ir.l4_frontends.is_empty());
    assert!(out.ir.clusters.is_empty() && out.ir.backends.is_empty());
    let p = parent(&out, "split");
    assert!(!p.resolved_refs);
    // The first failure names the reason, as for several refs on one route.
    assert_eq!(p.resolved_refs_reason, "InvalidKind");
    let not_served: Vec<(&str, i32)> = p
        .problems
        .iter()
        .filter_map(|problem| match problem {
            Problem::WeightedRuleNotServed {
                reference, weight, ..
            } => Some((reference.as_str(), *weight)),
            _ => None,
        })
        .collect();
    assert_eq!(
        not_served,
        [
            ("Bucket.example.com demo/b", 1),
            ("Service other/v1:3000", 2),
            ("Service demo/v1", 3),
            ("Service demo/v1:9999", 4),
        ]
    );
    for expected in [
        Problem::NonServiceBackend,
        Problem::BackendRefNotPermitted {
            reference: "Service other/v1".into(),
        },
        Problem::ServicePortNotFound {
            service: "v1".into(),
            port: "<unspecified>".into(),
        },
        Problem::ServicePortNotFound {
            service: "v1".into(),
            port: "9999".into(),
        },
    ] {
        assert!(p.problems.contains(&expected), "{expected:?} in {p:?}");
    }
}

/// A drained reference has no share to give away, but is still a reference:
/// an invalid one still reads `ResolvedRefs: False`.
#[test]
fn a_drained_invalid_reference_is_reported_but_gives_nothing_away() {
    let refs = json!([
        { "name": "missing", "port": TCP, "weight": 0 },
        { "name": "v1", "port": TCP, "weight": 1 }
    ]);
    let out = build(&config(), &world(vec![route("split", OLD, refs)], vec![]));
    let p = parent(&out, "split");
    assert!(!p.resolved_refs);
    assert_eq!(
        p.problems,
        [Problem::ServiceNotFound {
            service: "missing".into()
        }]
    );
    assert_eq!(
        backends_of(&out, "tcproute/demo/split"),
        weighted(&[("10.0.0.1:3000", 1)])
    );
}

/// A reference with a positive weight and no ready pod cannot take its share
/// either, and the others are not handed it: the rule keeps its socket, as a
/// single reference to such a Service does, but its cluster has no backend,
/// so Sōzu turns every new connection away until a pod is ready. Draining
/// the reference to weight 0 serves the others, in place.
#[test]
fn a_reference_without_ready_pods_turns_the_rule_away_and_says_why() {
    let mut inputs = world(vec![tcp("split", &[("v1", 70), ("v2", 30)])], vec![]);
    inputs.endpointslices = arcs(vec![slice("v2", &["10.0.0.2"])]);
    let out = build(&config(), &inputs);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "tcproute/demo/split");
    assert_eq!(
        cluster(&out, "tcproute/demo/split").load_balancing,
        ir::LbAlgorithm::Random
    );
    assert!(backends_of(&out, "tcproute/demo/split").is_empty());
    let p = parent(&out, "split");
    // A Service without endpoints resolves, as for a single reference.
    assert!(p.resolved_refs);
    assert_eq!(p.problems.len(), 2, "{:?}", p.problems);
    assert_eq!(
        p.problems[0],
        Problem::NoReadyEndpoints {
            service: "v1".into()
        }
    );
    assert!(not_served(
        &p.problems[1],
        "Service demo/v1:3000",
        70,
        "has no ready endpoint"
    ));

    // The way out: drain it. Only backends move.
    inputs.tcp_routes = arcs(vec![tcp("split", &[("v1", 0), ("v2", 30)])]);
    let drained = build(&config(), &inputs);
    assert_eq!(
        backends_of(&drained, "tcproute/demo/split"),
        weighted(&[("10.0.0.2:3000", 1)])
    );
    assert!(parent(&drained, "split").problems.is_empty());
    let requests = tr::reconcile(&out.ir, &drained.ir).expect("reconcile");
    let verbs: Vec<String> = requests.iter().map(verb).collect();
    assert_eq!(verbs, ["AddBackend tcproute/demo/split"]);
}

/// Unlike an invalid reference, one whose Service has no ready pod keeps the
/// rule contending for its socket, as a single reference to such a Service
/// does: an older rule waiting for its pods takes the port from a younger
/// route that was serving it, and turns new connections away there. On TCP
/// and UDP alike, whether its other reference has pods or not.
#[test]
fn an_older_rule_waiting_for_pods_takes_the_port_from_a_younger_route() {
    for (protocol, port, socket) in [("TCP", TCP, 9300), ("UDP", UDP, 5300)] {
        for others in [vec![slice("v2", &["10.0.0.2"])], vec![]] {
            let older = json!({
                "metadata": { "name": "split", "namespace": "demo", "creationTimestamp": OLD },
                "spec": {
                    "parentRefs": [{ "name": "gw" }],
                    "rules": [{ "backendRefs": refs(port, &[("v1", 70), ("v2", 30)]) }]
                }
            });
            let younger = json!({
                "metadata": { "name": "younger", "namespace": "demo", "creationTimestamp": NEW },
                "spec": {
                    "parentRefs": [{ "name": "gw" }],
                    "rules": [{ "backendRefs": refs(port, &[("v3", 1)]) }]
                }
            });
            let mut inputs = if protocol == "TCP" {
                world(vec![from_json(older), from_json(younger)], vec![])
            } else {
                world(vec![], vec![from_json(older), from_json(younger)])
            };
            let mut slices = others.clone();
            slices.push(slice("v3", &["10.0.0.3"]));
            inputs.endpointslices = arcs(slices);
            let out = build(&config(), &inputs);

            let own = format!("{}route/demo/split", protocol.to_ascii_lowercase());
            assert_eq!(out.ir.l4_frontends.len(), 1, "{protocol}");
            assert_eq!(out.ir.l4_frontends[0].cluster_id, own, "{protocol}");
            assert!(backends_of(&out, &own).is_empty(), "{protocol}");
            assert_eq!(
                parent(&out, "younger").problems,
                [Problem::L4RouteConflict {
                    port: socket,
                    protocol,
                    winner: "demo/split".into()
                }]
            );
            let p = parent(&out, "split");
            assert!(p.resolved_refs);
            assert!(p.problems.contains(&Problem::NoReadyEndpoints {
                service: "v1".into()
            }));
            // Reported as unserved only while another share could be served.
            assert_eq!(
                p.problems.iter().any(|problem| not_served(
                    problem,
                    &format!("Service demo/v1:{port}"),
                    70,
                    "has no ready endpoint"
                )),
                !others.is_empty(),
                "{protocol}: {:?}",
                p.problems
            );
        }
    }
}

/// With nothing to forward to, the rule still holds its socket, through an
/// empty cluster Sōzu turns every connection away on: every share is
/// rejected, as the weights ask, so the rule is not reported as unserved.
#[test]
fn a_rule_that_can_forward_nothing_holds_its_socket_and_closes_connections() {
    for (list, slices) in [
        // Every weight is zero.
        (vec![("v1", 0), ("v2", 0)], vec![slice("v1", &["10.0.0.1"])]),
        // No pod is ready.
        (vec![("v1", 70), ("v2", 30)], vec![]),
    ] {
        let mut inputs = world(vec![tcp("split", &list)], vec![]);
        inputs.endpointslices = arcs(slices);
        let out = build(&config(), &inputs);
        assert_eq!(out.ir.l4_frontends.len(), 1, "{list:?}");
        assert_eq!(out.ir.l4_frontends[0].cluster_id, "tcproute/demo/split");
        assert!(backends_of(&out, "tcproute/demo/split").is_empty());
        assert!(!parent(&out, "split")
            .problems
            .iter()
            .any(|p| matches!(p, Problem::WeightedRuleNotServed { .. })));
    }
}

/// When not one reference resolves, the rule routes nothing and claims no
/// socket, as a single invalid reference does.
#[test]
fn a_rule_whose_every_reference_is_invalid_claims_no_socket() {
    let invalid = json!([
        { "name": "missing", "port": TCP, "weight": 1 },
        { "name": "gone", "port": TCP, "weight": 1 }
    ]);
    let younger: TcpRoute = route("younger", NEW, refs(TCP, &[("v3", 1)]));
    let inputs = world(vec![route("split", OLD, invalid), younger], vec![]);
    let out = build(&config(), &inputs);
    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.v3.3000");
    assert!(!parent(&out, "split").resolved_refs);
    assert!(out
        .ir
        .clusters
        .iter()
        .all(|c| c.id != "tcproute/demo/split"));
}

/// A reference whose number its Service exposes only over the other
/// protocol (a port without `protocol` is TCP) resolves nothing, as a single
/// one does, and is reported the same way: `ResolvedRefs: False` /
/// `BackendNotFound` and a `ServicePortProtocolMismatch` Warning Event. Its
/// share cannot be served, so the rule fails closed like any invalid
/// reference's (`WeightedRuleNotServed`): no cluster, and no socket claimed,
/// where a single such reference holds its socket — a weighted rule never
/// held one before layer-4 routes resolved by protocol, so there is no port
/// to keep where it was. Drained, the reference gives nothing away; given an
/// entry of the route's protocol, it is served.
#[test]
fn a_reference_to_a_port_of_the_other_protocol_fails_the_rule_closed() {
    let younger: UdpRoute = route("younger", NEW, refs(UDP, &[("v3", 1)]));
    let mut inputs = world(
        vec![],
        vec![udp("split", &[("v1", 70), ("v2", 30)]), younger],
    );
    // v2 exposes 8080 over TCP only, its pods ready on that entry.
    let tcp_only: Service = from_json(json!({
        "metadata": { "name": "v2", "namespace": "demo" },
        "spec": { "ports": [{ "name": "tcp", "port": UDP, "targetPort": TCP }] }
    }));
    inputs.services = arcs(vec![service("v1", &[]), tcp_only, service("v3", &[])]);
    let out = build(&config(), &inputs);

    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.v3.8080");
    assert!(out
        .ir
        .clusters
        .iter()
        .all(|c| c.id != "udproute/demo/split"));
    assert!(backends_of(&out, "udproute/demo/split").is_empty());
    assert!(out.referenced_services.contains("demo/v2"));
    assert!(parent(&out, "younger").problems.is_empty());
    let p = parent(&out, "split");
    assert!(p.accepted);
    assert!(!p.resolved_refs);
    assert_eq!(p.resolved_refs_reason, "BackendNotFound");
    let mismatch = Problem::ServicePortProtocolMismatch {
        service: "v2".into(),
        port: UDP,
        protocol: "UDP",
        exposed: vec!["TCP".into()],
    };
    assert_eq!(p.problems.len(), 2, "{:?}", p.problems);
    assert_eq!(p.problems[0], mismatch);
    assert_eq!(p.problems[0].reason(), "ServicePortProtocolMismatch");
    assert!(not_served(
        &p.problems[1],
        "Service demo/v2:8080",
        30,
        "is invalid"
    ));
    assert_eq!(p.problems[1].reason(), "WeightedRuleNotServed");

    // Drained, it carries no share: the rule is served by v1 alone and takes
    // its port back, and the reference still reads as unresolved.
    inputs.udp_routes = arcs(vec![
        udp("split", &[("v1", 70), ("v2", 0)]),
        route("younger", NEW, refs(UDP, &[("v3", 1)])),
    ]);
    let drained = build(&config(), &inputs);
    assert_eq!(drained.ir.l4_frontends.len(), 1);
    assert_eq!(drained.ir.l4_frontends[0].cluster_id, "udproute/demo/split");
    assert_eq!(
        backends_of(&drained, "udproute/demo/split"),
        weighted(&[("10.0.0.1:8080", 1)])
    );
    let p = parent(&drained, "split");
    assert!(!p.resolved_refs);
    assert_eq!(p.problems, [mismatch]);

    // Given a UDP entry for the number, it resolves that one.
    inputs.udp_routes = arcs(vec![udp("split", &[("v1", 70), ("v2", 30)])]);
    inputs.services = arcs(vec![service("v1", &[]), service("v2", &[])]);
    with_ports(
        &mut inputs,
        json!([
            { "name": "tcp", "port": UDP, "targetPort": TCP },
            { "name": "udp", "port": UDP, "protocol": "UDP", "targetPort": UDP }
        ]),
    );
    let fixed = build(&config(), &inputs);
    assert!(parent(&fixed, "split").problems.is_empty());
    assert_eq!(
        backends_of(&fixed, "udproute/demo/split"),
        weighted(&[("10.0.0.1:8080", 7), ("10.0.0.2:8080", 3)])
    );
}

#[test]
fn two_weighted_routes_contest_a_socket_like_any_two() {
    let older: TcpRoute = route("older", OLD, refs(TCP, &[("v1", 1), ("v2", 1)]));
    let younger: TcpRoute = route("younger", NEW, refs(TCP, &[("v2", 1), ("v3", 1)]));
    let out = build(&config(), &world(vec![younger, older], vec![]));
    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "tcproute/demo/older");
    assert_eq!(
        parent(&out, "younger").problems,
        [Problem::L4RouteConflict {
            port: 9300,
            protocol: "TCP",
            winner: "demo/older".into()
        }]
    );
}

/// A weighted route that wins no socket carries nothing: its cluster, the
/// route's own, is not programmed at all, and a check it would report as not
/// run is not reported either. What it says about its references and
/// Services stays, and all of it is back once the route holds the port.
#[test]
fn a_weighted_route_without_a_socket_programs_no_cluster() {
    let mut inputs = world(
        vec![
            route(
                "younger",
                NEW,
                refs_of(&[("missing", 0), ("v1", 20), ("v2", 10)]),
            ),
            route("older", OLD, refs_of(&[("v3", 1)])),
        ],
        vec![],
    );
    inputs.services = arcs(vec![
        service("v1", &[]),
        service(
            "v2",
            &[
                ("sozu.io/health-check", "off"),
                ("sozu.io/max-connections-per-ip", "10"),
            ],
        ),
        service("v3", &[]),
    ]);
    let ignored_cap = Problem::WeightedClusterIgnoresAnnotation {
        service: "demo/v2".into(),
        annotation: "sozu.io/max-connections-per-ip",
        reason: "Sōzu counts the cap per cluster, and the rule's cluster serves all of its \
                 Services together",
    };
    let out = build(&with_default_check(), &inputs);
    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.v3.3000");
    assert!(out
        .ir
        .clusters
        .iter()
        .all(|c| c.id != "tcproute/demo/younger"));
    assert!(backends_of(&out, "tcproute/demo/younger").is_empty());
    let p = parent(&out, "younger");
    assert!(!p.resolved_refs);
    assert_eq!(
        p.problems,
        [
            Problem::ServiceNotFound {
                service: "missing".into()
            },
            ignored_cap.clone(),
            Problem::L4RouteConflict {
                port: 9300,
                protocol: "TCP",
                winner: "demo/older".into()
            },
        ]
    );

    // Alone, it holds the port, and every report is back.
    inputs
        .tcp_routes
        .retain(|r| r.metadata.name.as_deref() == Some("younger"));
    let alone = build(&with_default_check(), &inputs);
    assert_eq!(alone.ir.l4_frontends[0].cluster_id, "tcproute/demo/younger");
    assert_eq!(
        backends_of(&alone, "tcproute/demo/younger"),
        weighted(&[("10.0.0.1:3000", 2), ("10.0.0.2:3000", 1)])
    );
    let p = parent(&alone, "younger");
    assert!(p.problems.contains(&ignored_cap));
    assert!(p.problems.iter().any(|p| matches!(
        p,
        Problem::HealthCheckNotApplied { service, .. } if service == "demo/v1"
    )));
}

/// A rule left out for an invalid reference reports no check as not run
/// either: nothing flows unchecked.
#[test]
fn a_rule_left_out_reports_no_check_as_not_run() {
    let mut inputs = world(
        vec![tcp("split", &[("missing", 1), ("v1", 1), ("v2", 1)])],
        vec![],
    );
    inputs.services = arcs(vec![
        service("v1", &[]),
        service("v2", &[("sozu.io/health-check", "off")]),
    ]);
    let out = build(&with_default_check(), &inputs);
    assert!(out.ir.l4_frontends.is_empty() && out.ir.clusters.is_empty());
    let p = parent(&out, "split");
    assert!(!p
        .problems
        .iter()
        .any(|p| matches!(p, Problem::HealthCheckNotApplied { .. })));
    assert!(p
        .problems
        .iter()
        .any(|p| not_served(p, "Service demo/missing:3000", 1, "is invalid")));
}

// ---------------------------------------------------------------------------
// What the route's cluster takes from its Services
// ---------------------------------------------------------------------------

/// Sōzu probes each backend on its own, so a check every Service agrees on —
/// here the controller-wide default — probes each pod as its own Service's
/// cluster would.
#[test]
fn the_cluster_runs_the_check_every_service_agrees_on() {
    let inputs = world(vec![tcp("split", &[("v1", 1), ("v2", 1)])], vec![]);
    let out = build(&with_default_check(), &inputs);
    assert_eq!(
        cluster(&out, "tcproute/demo/split").health_check,
        Some(HealthCheckDefault::DEFAULT_CHECK)
    );
    assert!(parent(&out, "split").problems.is_empty());
}

#[test]
fn services_that_disagree_on_a_check_leave_the_cluster_unchecked_and_are_told() {
    let mut inputs = world(vec![tcp("split", &[("v1", 1), ("v2", 1)])], vec![]);
    inputs.services = arcs(vec![
        service("v1", &[]),
        service("v2", &[("sozu.io/health-check", "off")]),
    ]);
    let out = build(&with_default_check(), &inputs);
    assert_eq!(cluster(&out, "tcproute/demo/split").health_check, None);
    let p = parent(&out, "split");
    assert_eq!(p.problems.len(), 1, "{:?}", p.problems);
    assert!(matches!(
        &p.problems[0],
        Problem::HealthCheckNotApplied { service, .. } if service == "demo/v1"
    ));
}

/// A drained canary serves nothing, so its settings do not decide the stable
/// Service's check — until it is given a share.
#[test]
fn a_drained_service_does_not_decide_the_check() {
    let mut inputs = world(vec![tcp("split", &[("v1", 100), ("v2", 0)])], vec![]);
    inputs.services = arcs(vec![
        service("v1", &[("sozu.io/health-check", "tcp")]),
        service("v2", &[("sozu.io/load-balancing", "least-loaded")]),
    ]);
    let out = build(&config(), &inputs);
    assert_eq!(
        cluster(&out, "tcproute/demo/split").health_check,
        Some(HealthCheckDefault::DEFAULT_CHECK)
    );
    assert!(parent(&out, "split").problems.is_empty());

    inputs.tcp_routes = arcs(vec![tcp("split", &[("v1", 90), ("v2", 10)])]);
    let out = build(&config(), &inputs);
    assert_eq!(cluster(&out, "tcproute/demo/split").health_check, None);
    let problems = &parent(&out, "split").problems;
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems.iter().any(|p| matches!(
        p,
        Problem::HealthCheckNotApplied { service, .. } if service == "demo/v1"
    )));
    assert!(problems.iter().any(|p| matches!(
        p,
        Problem::WeightedClusterIgnoresAnnotation { service, .. } if service == "demo/v2"
    )));
}

#[test]
fn a_udp_cluster_runs_no_check_and_a_service_asking_for_one_is_told() {
    let mut inputs = world(vec![], vec![udp("split", &[("v1", 1), ("v2", 1)])]);
    inputs.services = arcs(vec![
        service("v1", &[("sozu.io/health-check", "tcp")]),
        service("v2", &[]),
    ]);
    let out = build(&with_default_check(), &inputs);
    assert_eq!(cluster(&out, "udproute/demo/split").health_check, None);
    // v2 is under the default, which leaves datagrams out by design.
    assert_eq!(
        parent(&out, "split").problems,
        [Problem::HealthCheckNotApplied {
            service: "demo/v1".into(),
            reason: "Sōzu's TCP health check does not run on UDP traffic".into()
        }]
    );
}

#[test]
fn an_unusable_check_is_reported_as_for_a_single_reference() {
    let mut inputs = world(vec![tcp("split", &[("v1", 1), ("v2", 1)])], vec![]);
    inputs.services = arcs(vec![
        service("v1", &[("sozu.io/health-check", "http")]),
        service("v2", &[]),
    ]);
    let out = build(&config(), &inputs);
    // v1 programs no check, v2 none either under the default: they agree.
    assert_eq!(cluster(&out, "tcproute/demo/split").health_check, None);
    assert!(matches!(
        parent(&out, "split").problems.as_slice(),
        [Problem::InvalidHealthCheck { service, .. }] if service == "demo/v1"
    ));
}

/// A per-IP cap counts per cluster, so on the route's cluster it would bound a
/// client's connections to every Service together; a policy other than a
/// weighted random draw would not keep the declared proportions. Neither is
/// applied, and the Service that sets one is told — not one that asks for
/// `random`, which the cluster runs anyway.
#[test]
fn service_settings_the_cluster_cannot_take_are_reported() {
    let annotated = [
        ("sozu.io/load-balancing", "least-loaded"),
        ("sozu.io/max-connections-per-ip", "10"),
        ("sozu.io/sticky-sessions", "true"),
    ];
    let mut inputs = world(
        vec![tcp("split", &[("v1", 1), ("v2", 1)])],
        vec![udp("split", &[("v1", 1), ("v2", 1)])],
    );
    inputs.services = arcs(vec![
        service("v1", &annotated),
        service("v2", &[("sozu.io/load-balancing", "random")]),
    ]);
    let out = build(&config(), &inputs);

    for id in ["tcproute/demo/split", "udproute/demo/split"] {
        let c = cluster(&out, id);
        assert_eq!(c.load_balancing, ir::LbAlgorithm::Random);
        assert_eq!(c.max_connections_per_ip, None);
        assert!(!c.sticky_session);
    }
    let reported = |kind: &str| -> Vec<&'static str> {
        let route = out
            .routes
            .iter()
            .find(|r| r.kind.as_str() == kind)
            .expect("route");
        route.parents[0]
            .problems
            .iter()
            .map(|p| match p {
                Problem::WeightedClusterIgnoresAnnotation {
                    service,
                    annotation,
                    ..
                } if service == "demo/v1" => *annotation,
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    };
    assert_eq!(
        reported("TCPRoute"),
        ["sozu.io/load-balancing", "sozu.io/max-connections-per-ip"]
    );
    // A UDP cluster takes no cap whatever the Service says, weighted or not.
    assert_eq!(reported("UDPRoute"), ["sozu.io/load-balancing"]);
}

// ---------------------------------------------------------------------------
// Work bounded by the input
// ---------------------------------------------------------------------------

/// `f`'s result, and how long it kept this thread on a CPU (see the same
/// helper in `header_matches.rs`): the tests the harness runs beside this one
/// do not inflate it as they inflate the wall clock.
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

/// `routes` TCPRoutes contesting the one TCP socket, each naming `list` of
/// the Services `v1` and `v2`, which have `pods` ready pods each.
fn contenders(routes: usize, pods: u8, list: &[(&str, i32)]) -> Inputs {
    let ips = |net: u8| -> Vec<String> { (0..pods).map(|i| format!("10.{net}.0.{i}")).collect() };
    let (one, two) = (ips(1), ips(2));
    let mut inputs = world(
        (0..routes)
            .map(|i| route(&format!("r{i:04}"), OLD, refs_of(list)))
            .collect(),
        vec![],
    );
    inputs.endpointslices = arcs(vec![
        slice("v1", &one.iter().map(String::as_str).collect::<Vec<_>>()),
        slice("v2", &two.iter().map(String::as_str).collect::<Vec<_>>()),
    ]);
    inputs
}

/// Every weighted route contesting a socket is resolved before the socket is
/// settled: that must stay linear in them, since it runs inside the reconcile
/// every other route waits on. A first version built every contender's
/// backends and then made a pass over all of them per loser, 5.5 s of CPU on
/// this input in a debug build against 0.05 s for the same contest between
/// single-reference routes; the backends are now built for the winner alone
/// (what they would hold is `l4_weights_memory.rs`), about as fast as the
/// single references.
#[test]
fn a_thousand_weighted_routes_contesting_a_socket_stay_linear() {
    const ROUTES: usize = 1000;
    const PODS: u8 = 100;
    let weighted_inputs = contenders(ROUTES, PODS, &[("v1", 1), ("v2", 1)]);
    let single_inputs = contenders(ROUTES, PODS, &[("v1", 1)]);
    let (out, weighted) = on_cpu(|| build(&config(), &weighted_inputs));
    let (_, single) = on_cpu(|| build(&config(), &single_inputs));
    eprintln!("{ROUTES} contenders: {weighted:?} weighted, {single:?} with one reference");
    assert!(
        weighted <= single * 30 + std::time::Duration::from_millis(500),
        "{ROUTES} contenders: {weighted:?} weighted, {single:?} with one reference"
    );

    // Only the winner is programmed, with both Services' pods.
    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "tcproute/demo/r0000");
    let ids: Vec<&str> = out.ir.clusters.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, ["tcproute/demo/r0000"]);
    assert_eq!(out.ir.backends.len(), 2 * usize::from(PODS));
    assert!(out
        .ir
        .backends
        .iter()
        .all(|b| b.cluster_id == "tcproute/demo/r0000" && b.weight == Some(1)));
    assert_eq!(
        parent(&out, "r0999").problems,
        [Problem::L4RouteConflict {
            port: 9300,
            protocol: "TCP",
            winner: "demo/r0000".into()
        }]
    );
}

/// [`config`] with a second TCP port, 9400, behind a load balancer that sends
/// the PROXY protocol.
fn proxied_config() -> BuildConfig {
    let mut cfg = config();
    cfg.exposure.push(ExposedPort {
        name: "proxied".to_string(),
        port: 9400,
        bind: 9400,
        protocol: ExposedProtocol::Tcp,
        transport: Some("TCP".to_string()),
        owner: None,
        proxy_protocol: true,
    });
    cfg
}

/// A TCP frontend: its port, its cluster, whether that expects the header, and
/// the addresses and weights of its backends.
type ProxiedFront = (u16, String, bool, Vec<(String, Option<i32>)>);

/// The TCP frontends of one TCPRoute attached to `ports`, checking that no
/// other cluster is left and that Sōzu's own state takes the whole.
fn proxied_fronts(ports: &[u16], refs: Value) -> Vec<ProxiedFront> {
    let listeners: Vec<Value> = ports
        .iter()
        .map(|p| json!({ "name": format!("p{p}"), "protocol": "TCP", "port": p }))
        .collect();
    let mut inputs = world(vec![], vec![]);
    inputs.gateways = arcs(vec![from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": listeners }
    }))]);
    inputs.tcp_routes = arcs(vec![from_json(json!({
        "metadata": { "name": "db", "namespace": "demo", "creationTimestamp": OLD },
        "spec": { "parentRefs": [{ "name": "gw" }], "rules": [{ "backendRefs": refs }] }
    }))]);
    let out = build(&proxied_config(), &inputs);
    let mut state = ConfigState::new();
    for request in tr::ir_to_requests(&out.ir) {
        state.dispatch(&request).expect("Sōzu takes it");
    }
    let fronts: Vec<_> = out
        .ir
        .l4_frontends
        .iter()
        .map(|f| {
            let cluster = out.ir.clusters.iter().find(|c| c.id == f.cluster_id);
            let backends = out
                .ir
                .backends
                .iter()
                .filter(|b| b.cluster_id == f.cluster_id)
                .inspect(|b| assert_eq!(b.backend_id, format!("{}#{}", f.cluster_id, b.address)))
                .map(|b| (b.address.to_string(), b.weight))
                .collect();
            (
                f.listener.port(),
                f.cluster_id.clone(),
                cluster.expect("declared").expect_proxy,
                backends,
            )
        })
        .collect();
    assert_eq!(out.ir.clusters.len(), fronts.len());
    fronts
}

/// Sōzu takes "expect the header" from the cluster, so one Service port or one
/// weighted rule reached with and without the header is two clusters over the
/// same pods; reached with it alone, only the expecting one is left.
#[test]
fn a_port_expecting_the_proxy_protocol_gets_a_cluster_of_its_own() {
    let single = json!([{ "name": "v1", "port": TCP }]);
    let split = json!([
        { "name": "v1", "port": TCP, "weight": 7 }, { "name": "v2", "port": TCP, "weight": 3 }
    ]);
    for (refs, id) in [
        (single, format!("demo.v1.{TCP}")),
        (split, "tcproute/demo/db".to_string()),
    ] {
        let both = proxied_fronts(&[9300, 9400], refs.clone());
        assert_eq!(both.len(), 2);
        assert_eq!((both[0].0, &both[0].1, both[0].2), (9300, &id, false));
        let proxied = format!("{id}/proxy");
        assert_eq!((both[1].0, &both[1].1, both[1].2), (9400, &proxied, true));
        assert!(!both[0].3.is_empty());
        assert_eq!(both[0].3, both[1].3, "same pods, same weights");

        assert_eq!(proxied_fronts(&[9400], refs), both[1..]);
    }
}

/// The table the chart renders: absent reads false, and the flag is refused
/// on a listener Sōzu would forward the header through.
#[test]
fn the_proxy_protocol_flag_is_read_from_the_exposure_and_refused_on_udp() {
    let entry = |extra: &str, protocol: &str| -> ExposedPort {
        serde_json::from_str(&format!(
            r#"{{"name":"a","port":1,"bind":2000,"protocol":"{protocol}"{extra}}}"#
        ))
        .expect("an exposure entry")
    };
    assert!(!entry("", "TCP").proxy_protocol);
    let on = r#","proxyProtocol":true"#;
    for (protocol, refused) in [
        ("HTTP", false),
        ("HTTPS", false),
        ("TCP", false),
        ("UDP", true),
        ("TLS", true),
    ] {
        let mut cfg = BuildConfig {
            exposure: vec![entry("", protocol)],
            ..Default::default()
        };
        assert!(cfg.unsupported_proxy_protocol().is_none());
        cfg.exposure = vec![entry(on, protocol)];
        assert_eq!(cfg.unsupported_proxy_protocol().is_some(), refused);
    }
}
