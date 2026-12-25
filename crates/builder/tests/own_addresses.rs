//! The gateway is never programmed as its own backend, for every route kind:
//! its Pod's IPs and the endpoints of the Service it is published behind on the
//! ports Sōzu binds, that Service's addresses on the ports it advertises. The
//! same addresses on any other port, and the other endpoints of a Service
//! listing one, keep serving, and the route's owner is told.

use std::collections::BTreeSet;
use std::net::IpAddr;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use serde_json::{json, Value};

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol, Inputs, Problem,
};
use sozu_gw_gateway_api::{Gateway, GatewayClass, GrpcRoute, HttpRoute, TcpRoute, UdpRoute};

const POD: &str = "10.0.0.5";
const POD_V6: &str = "fd00::5";
const REPLICA: &str = "10.0.0.6";
const CLUSTER_IP: &str = "10.96.0.10";
const CLUSTER_IP_V6: &str = "fd00:96::10";
const EXTERNAL_IP: &str = "192.0.2.7";
const LB_IP: &str = "203.0.113.7";
const LB_IP_V6: &str = "2001:db8::7";
const DRAINING_REPLICA_V6: &str = "fd00::6";
/// An application's pod.
const APP: &str = "10.0.1.1";

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn one<T: serde::de::DeserializeOwned>(v: Value) -> Vec<Arc<T>> {
    vec![Arc::new(from_json(v))]
}

fn config() -> BuildConfig {
    let mut cfg = BuildConfig {
        h2c_prior_knowledge: true,
        publish_service: Some(("sozu-system".to_string(), "gw".to_string())),
        pod_ips: vec![POD.parse().unwrap(), POD_V6.parse().unwrap()],
        ..Default::default()
    };
    // As the chart binds them.
    cfg.exposure[0].bind = 8080;
    cfg.exposure[1].bind = 8443;
    for (name, port, bind, protocol) in [
        ("tcp", 9300, 9300, ExposedProtocol::Tcp),
        ("udp", 53, 5300, ExposedProtocol::Udp),
    ] {
        cfg.exposure.push(ExposedPort {
            name: name.to_string(),
            port,
            bind,
            protocol,
            transport: None,
            owner: None,
        });
    }
    cfg
}

/// The Service the gateway is published behind.
fn published() -> Service {
    from_json(json!({
        "metadata": { "name": "gw", "namespace": "sozu-system" },
        "spec": {
            "type": "LoadBalancer",
            "clusterIP": CLUSTER_IP,
            "clusterIPs": [CLUSTER_IP, CLUSTER_IP_V6],
            "externalIPs": [EXTERNAL_IP],
            "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }]
        },
        "status": { "loadBalancer": { "ingress": [
            { "ip": LB_IP }, { "ip": LB_IP_V6 }, { "hostname": "lb.example.com" }
        ] } }
    }))
}

/// The `(TCP, UDP)` ports the gateway serves at `ip`: the advertised ones at an
/// address of its Service, the bound ones at a Pod's. An application's pod
/// listens on the latter too.
fn served_ports(ip: &str) -> (u16, u16) {
    if [CLUSTER_IP, CLUSTER_IP_V6, EXTERNAL_IP, LB_IP, LB_IP_V6].contains(&ip) {
        (80, 53)
    } else {
        (8080, 5300)
    }
}

/// One slice of `service` holding `ip`, `ready` as its condition, its `tcp`
/// and `udp` ports as given.
fn slice_on(
    namespace: &str,
    service: &str,
    ip: &str,
    (tcp, udp): (u16, u16),
    ready: bool,
) -> EndpointSlice {
    from_json(json!({
        "metadata": { "name": format!("{service}-{ip}"), "namespace": namespace,
            "labels": { "kubernetes.io/service-name": service } },
        "addressType": if ip.contains(':') { "IPv6" } else { "IPv4" },
        "ports": [{ "name": "tcp", "port": tcp, "protocol": "TCP" },
            { "name": "udp", "port": udp, "protocol": "UDP" }],
        "endpoints": [{ "addresses": [ip], "conditions": { "ready": ready } }]
    }))
}

/// [`slice_on`] the ports the gateway serves at `ip`.
fn slice(namespace: &str, service: &str, ip: &str, ready: bool) -> EndpointSlice {
    slice_on(namespace, service, ip, served_ports(ip), ready)
}

/// Service `demo/<name>`, without a selector.
fn service(name: &str) -> Service {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": { "ports": [
            { "name": "tcp", "port": 80, "protocol": "TCP" },
            { "name": "udp", "port": 53, "protocol": "UDP" }
        ] }
    }))
}

/// The gateway's own objects, one Gateway, and Service `demo/app` whose ready
/// endpoints are `ips`, each on the ports [`served_ports`] gives, which no
/// route names yet.
fn world(ips: &[&str]) -> Inputs {
    let mut slices = vec![
        slice("sozu-system", "gw", REPLICA, true),
        slice("sozu-system", "gw", DRAINING_REPLICA_V6, false),
    ];
    slices.extend(ips.iter().map(|ip| slice("demo", "app", ip, true)));
    Inputs {
        services: vec![Arc::new(published()), Arc::new(service("app"))],
        endpointslices: slices.into_iter().map(Arc::new).collect(),
        gateway_classes: one::<GatewayClass>(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        })),
        gateways: one::<Gateway>(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "port": 80, "protocol": "HTTP" },
                { "name": "tcp", "port": 9300, "protocol": "TCP" },
                { "name": "udp", "port": 53, "protocol": "UDP" }
            ] }
        })),
        ..Default::default()
    }
}

/// [`world`], with `demo/app` at `ip` on `ports` instead.
fn world_on(ip: &str, ports: (u16, u16)) -> Inputs {
    let mut inputs = world(&[]);
    inputs
        .endpointslices
        .push(Arc::new(slice_on("demo", "app", ip, ports, true)));
    inputs
}

fn route<T: serde::de::DeserializeOwned>(rule: Value) -> Vec<Arc<T>> {
    one(json!({
        "metadata": { "name": "r", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw" }], "rules": [rule] }
    }))
}

fn ingress() -> Vec<Arc<Ingress>> {
    one(json!({
        "metadata": { "name": "r", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "rules": [{
            "host": "app.example.com",
            "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "app", "port": { "number": 80 } } } }] }
        }] }
    }))
}

/// `world(ips)` with a route of each kind to `demo/app`, by name.
fn route_kinds(ips: &[&str]) -> Vec<(&'static str, Inputs)> {
    let to = |port: i32| json!({ "backendRefs": [{ "name": "app", "port": port }] });
    let weighted = |port: i32| {
        json!({ "backendRefs": [
            { "name": "app", "port": port, "weight": 1 },
            { "name": "app", "port": port, "weight": 3 }
        ] })
    };
    vec![
        (
            "Ingress",
            Inputs {
                ingresses: ingress(),
                ..world(ips)
            },
        ),
        (
            "HTTPRoute",
            Inputs {
                http_routes: route::<HttpRoute>(to(80)),
                ..world(ips)
            },
        ),
        (
            "GRPCRoute",
            Inputs {
                grpc_routes: route::<GrpcRoute>(to(80)),
                ..world(ips)
            },
        ),
        (
            "TCPRoute",
            Inputs {
                tcp_routes: route::<TcpRoute>(to(80)),
                ..world(ips)
            },
        ),
        (
            "UDPRoute",
            Inputs {
                udp_routes: route::<UdpRoute>(to(53)),
                ..world(ips)
            },
        ),
        (
            "weighted TCPRoute",
            Inputs {
                tcp_routes: route::<TcpRoute>(weighted(80)),
                ..world(ips)
            },
        ),
        (
            "weighted UDPRoute",
            Inputs {
                udp_routes: route::<UdpRoute>(weighted(53)),
                ..world(ips)
            },
        ),
    ]
}

fn backend_ips(out: &BuildOutput) -> BTreeSet<IpAddr> {
    out.ir.backends.iter().map(|b| b.address.ip()).collect()
}

fn ips(list: &[&str]) -> BTreeSet<IpAddr> {
    list.iter().map(|ip| ip.parse().unwrap()).collect()
}

/// What the one route of `out` is told.
fn problems(out: &BuildOutput) -> &[Problem] {
    match out.results.first() {
        Some(ingress) => &ingress.problems,
        None => &out.routes[0].parents[0].problems,
    }
}

fn refusal(addresses: &[&str]) -> Problem {
    Problem::GatewayAsBackend {
        service: "demo/app".to_string(),
        addresses: ips(addresses).into_iter().collect(),
    }
}

#[test]
fn no_route_kind_forwards_to_the_gateway_and_the_other_endpoints_stay() {
    for (kind, inputs) in route_kinds(&[POD, REPLICA, APP]) {
        let out = build(&config(), &inputs);
        assert_eq!(backend_ips(&out), ips(&[APP]), "{kind}");
        assert_eq!(problems(&out), [refusal(&[POD, REPLICA])], "{kind}");
    }
}

#[test]
fn a_service_that_is_only_the_gateway_has_no_ready_endpoint() {
    for (kind, inputs) in route_kinds(&[LB_IP]) {
        let out = build(&config(), &inputs);
        assert!(out.ir.backends.is_empty(), "{kind}");
        assert_eq!(
            problems(&out),
            [
                refusal(&[LB_IP]),
                Problem::NoReadyEndpoints {
                    service: "app".to_string()
                }
            ],
            "{kind}"
        );
        // The match stays, on a cluster without backends: Sōzu's own 503,
        // never another rule's answer.
        assert_eq!(
            out.ir.frontends.len() + out.ir.l4_frontends.len(),
            1,
            "{kind}"
        );
    }
}

/// A weighted rule cannot hand the share of the gateway to its other Service.
#[test]
fn a_weighted_rule_naming_the_gateway_beside_another_service_fails_closed() {
    let mut inputs = world(&[POD]);
    inputs.services.push(Arc::new(service("other")));
    inputs
        .endpointslices
        .push(Arc::new(slice("demo", "other", APP, true)));
    inputs.tcp_routes = route(json!({ "backendRefs": [
        { "name": "app", "port": 80, "weight": 1 },
        { "name": "other", "port": 80, "weight": 9 }
    ] }));
    let out = build(&config(), &inputs);
    assert!(out.ir.backends.is_empty());
    let reasons: Vec<&str> = problems(&out).iter().map(Problem::reason).collect();
    assert_eq!(
        reasons,
        [
            "GatewayAsBackend",
            "NoReadyEndpoints",
            "WeightedRuleNotServed"
        ]
    );
}

#[test]
fn every_address_of_the_gateway_is_refused_in_both_families() {
    for own in [
        POD,
        POD_V6,
        REPLICA,
        DRAINING_REPLICA_V6,
        CLUSTER_IP,
        CLUSTER_IP_V6,
        EXTERNAL_IP,
        LB_IP,
        LB_IP_V6,
    ] {
        let inputs = Inputs {
            ingresses: ingress(),
            ..world(&[own, APP])
        };
        let out = build(&config(), &inputs);
        assert_eq!(backend_ips(&out), ips(&[APP]), "{own}");
        assert_eq!(problems(&out), [refusal(&[own])], "{own}");
    }
}

/// The loop exists only on a port the gateway serves at that address: the
/// ports Sōzu binds at a Pod's, the ports its Service advertises at the
/// Service's. Anything else there is an application.
#[test]
fn an_own_address_is_refused_only_on_a_port_the_gateway_serves_there() {
    let pods = [POD, POD_V6, REPLICA, DRAINING_REPLICA_V6];
    let service = [CLUSTER_IP, CLUSTER_IP_V6, EXTERNAL_IP, LB_IP, LB_IP_V6];
    // Neither 9090, the metrics endpoint, nor a port on the other side of the
    // exposure table, nor one served over UDP only.
    let cases = [
        (&pods[..], [8080, 8443, 9300], [9090, 80, 443, 5300]),
        (&service[..], [80, 443, 9300], [9090, 8080, 8443, 53]),
    ];
    for (addresses, served, others) in cases {
        for ip in addresses {
            for port in served.into_iter().chain(others) {
                let inputs = Inputs {
                    ingresses: ingress(),
                    ..world_on(ip, (port, 1))
                };
                let out = build(&config(), &inputs);
                if served.contains(&port) {
                    assert!(out.ir.backends.is_empty(), "{ip} {port}");
                    assert_eq!(problems(&out)[0], refusal(&[ip]), "{ip} {port}");
                } else {
                    assert_eq!(backend_ips(&out), ips(&[ip]), "{ip} {port}");
                    assert!(problems(&out).is_empty(), "{ip} {port}");
                }
            }
        }
    }
}

/// A node's address can be both the Pod's (host network) and the Service's
/// (a load balancer publishing node IPs): both sets of ports are served there.
#[test]
fn an_address_of_both_kinds_is_refused_on_the_ports_of_both() {
    let mut cfg = config();
    cfg.pod_ips.push(LB_IP.parse().unwrap());
    for (port, programmed) in [(80, false), (8080, false), (9090, true)] {
        let inputs = Inputs {
            ingresses: ingress(),
            ..world_on(LB_IP, (port, 1))
        };
        let out = build(&cfg, &inputs);
        assert_eq!(!out.ir.backends.is_empty(), programmed, "{port}");
    }
}

/// The chart's `-metrics` Service selects the gateway Pods, on a port the
/// controller serves, not Sōzu.
#[test]
fn the_gateways_own_metrics_service_can_be_routed_to() {
    let mut inputs = world(&[]);
    inputs.services.push(Arc::new(from_json(json!({
        "metadata": { "name": "gw-metrics", "namespace": "sozu-system" },
        "spec": { "ports": [{ "name": "metrics", "port": 9090, "targetPort": 9090 }] }
    }))));
    inputs.endpointslices.push(Arc::new(from_json(json!({
        "metadata": { "name": "gw-metrics", "namespace": "sozu-system",
            "labels": { "kubernetes.io/service-name": "gw-metrics" } },
        "addressType": "IPv4",
        "ports": [{ "name": "metrics", "port": 9090, "protocol": "TCP" }],
        "endpoints": [{ "addresses": [POD] }, { "addresses": [REPLICA] }]
    }))));
    inputs.ingresses = one(json!({
        "metadata": { "name": "metrics", "namespace": "sozu-system" },
        "spec": { "ingressClassName": "sozu", "rules": [{
            "host": "metrics.example.com",
            "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "gw-metrics",
                    "port": { "name": "metrics" } } } }] }
        }] }
    }));
    let out = build(&config(), &inputs);
    assert_eq!(backend_ips(&out), ips(&[POD, REPLICA]));
    assert!(problems(&out).is_empty());
}

/// 443 is served over TCP and 5300 bound over UDP: the other transport of
/// either is somebody else's.
#[test]
fn a_port_served_over_the_other_transport_is_not_the_gateway() {
    let to = |port: i32| json!({ "backendRefs": [{ "name": "app", "port": port }] });
    let udp = |ip, port| Inputs {
        udp_routes: route::<UdpRoute>(to(53)),
        ..world_on(ip, (1, port))
    };
    let tcp = |ip, port| Inputs {
        tcp_routes: route::<TcpRoute>(to(80)),
        ..world_on(ip, (port, 1))
    };
    for (inputs, programmed) in [
        (udp(LB_IP, 443), true),
        (udp(LB_IP, 53), false),
        (udp(POD, 8080), true),
        (udp(POD, 5300), false),
        (tcp(POD, 5300), true),
        (tcp(POD, 9300), false),
    ] {
        let out = build(&config(), &inputs);
        assert_eq!(
            !out.ir.backends.is_empty(),
            programmed,
            "{:?}",
            inputs.endpointslices.last()
        );
    }
}

/// An Ingress may name a port its Service exposes over UDP only. It then
/// shares the UDPRoute's cluster, which Sōzu dials over both transports.
#[test]
fn a_cluster_dialled_over_both_transports_holds_neither_kind_of_loop() {
    for port in [8080, 5300] {
        let mut inputs = world(&[]);
        inputs.services[1] = Arc::new(from_json(json!({
            "metadata": { "name": "app", "namespace": "demo" },
            "spec": { "ports": [{ "name": "udp", "port": 80, "protocol": "UDP" }] }
        })));
        for ip in [POD, APP] {
            inputs
                .endpointslices
                .push(Arc::new(slice_on("demo", "app", ip, (1, port), true)));
        }
        inputs.ingresses = ingress();
        inputs.udp_routes = route(json!({ "backendRefs": [{ "name": "app", "port": 80 }] }));
        let out = build(&config(), &inputs);
        assert_eq!(out.ir.clusters.len(), 1, "one shared cluster");
        assert_eq!(backend_ips(&out), ips(&[APP]), "{port}");
        assert!(problems(&out).contains(&refusal(&[POD])), "{port}");
        assert!(
            out.routes[0].parents[0].problems.contains(&refusal(&[POD])),
            "{port}"
        );
    }
}

/// Emptied that way, the shared cluster leaves the UDPRoute a Service without
/// ready endpoints, which it is told beside the refusal.
#[test]
fn a_shared_cluster_emptied_of_the_gateway_reports_no_ready_endpoint() {
    let mut inputs = world(&[]);
    inputs.services[1] = Arc::new(from_json(json!({
        "metadata": { "name": "app", "namespace": "demo" },
        "spec": { "ports": [{ "name": "udp", "port": 80, "protocol": "UDP" }] }
    })));
    inputs
        .endpointslices
        .push(Arc::new(slice_on("demo", "app", POD, (1, 8080), true)));
    inputs.ingresses = ingress();
    inputs.udp_routes = route(json!({ "backendRefs": [{ "name": "app", "port": 80 }] }));
    let out = build(&config(), &inputs);
    assert!(backend_ips(&out).is_empty());
    let told = &out.routes[0].parents[0].problems;
    assert!(told.contains(&refusal(&[POD])), "{told:?}");
    let empty = Problem::NoReadyEndpoints {
        service: "app".to_string(),
    };
    assert!(told.contains(&empty), "{told:?}");
}

/// Dialling an IPv4-mapped IPv6 address reaches the IPv4 one.
#[test]
fn an_ipv4_mapped_spelling_is_the_same_address() {
    let inputs = Inputs {
        ingresses: ingress(),
        ..world(&["::ffff:10.0.0.5", APP])
    };
    let out = build(&config(), &inputs);
    assert_eq!(backend_ips(&out), ips(&[APP]));
    assert_eq!(problems(&out), [refusal(&[POD])]);
}

#[test]
fn without_a_publish_service_only_the_pod_ips_are_known() {
    let cfg = BuildConfig {
        publish_service: None,
        ..config()
    };
    let inputs = Inputs {
        ingresses: ingress(),
        ..world(&[POD, REPLICA])
    };
    assert_eq!(backend_ips(&build(&cfg, &inputs)), ips(&[REPLICA]));
}

/// The refused set follows the caches: a replica that leaves the Service gives
/// its address back, and the controller hears of it although no route names
/// the Service.
#[test]
fn the_set_follows_the_service_and_its_slices_wake_the_controller() {
    let mut inputs = Inputs {
        ingresses: ingress(),
        ..world(&[REPLICA])
    };
    let out = build(&config(), &inputs);
    assert!(out.ir.backends.is_empty());
    assert_eq!(
        out.referenced_services.iter().collect::<Vec<_>>(),
        ["demo/app", "sozu-system/gw"]
    );
    inputs
        .endpointslices
        .retain(|s| s.metadata.namespace.as_deref() == Some("demo"));
    let out = build(&config(), &inputs);
    assert_eq!(backend_ips(&out), ips(&[REPLICA]));
    assert!(problems(&out).is_empty());
}

#[test]
fn the_message_names_the_service_and_a_few_addresses_within_the_event_budget() {
    assert_eq!(
        refusal(&[POD]).to_string(),
        "Service \"demo/app\" has this gateway itself among its endpoints (10.0.0.5): the \
         gateway does not forward to a port it serves itself, so they are not programmed as \
         backends"
    );
    let many = Problem::GatewayAsBackend {
        service: format!("{}/{}", "n".repeat(63), "s".repeat(63)),
        addresses: (1..=200).map(|i| IpAddr::from([10, 0, 0, i])).collect(),
    };
    let message = many.to_string();
    assert!(message.contains("10.0.0.1, 10.0.0.2, 10.0.0.3 and 197 more"));
    assert!(message.len() <= 900 && !message.ends_with('…'), "{message}");
}
