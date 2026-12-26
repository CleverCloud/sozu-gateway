//! `BackendTLSPolicy`: Sōzu cannot open TLS to a backend, so every Service
//! port a policy targets that an HTTP route proxies to is programmed with no
//! backends (Sōzu answers `503`), rather than sent cleartext; and the policy's
//! status says why, per Gateway.

use std::sync::Arc;

use k8s_openapi::api::core::v1::{ConfigMap, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::ByteString;
use serde_json::json;
use sozu_command_lib::proto::command::request::RequestType;

use sozu_gw_builder::{
    build, policy_names_config_map, BackendTlsPolicyResult, BuildConfig, BuildOutput, ExposedPort,
    ExposedProtocol, Inputs, PolicyAncestorResult, Problem, RouteParentResult,
};
use sozu_gw_gateway_api::{BackendTlsPolicy, Gateway, GatewayClass, HttpRoute, TcpRoute, UdpRoute};

const CA: &str = include_str!("fixtures/cert_a.pem");

fn from_json<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

/// The chart defaults plus one TCP and one UDP port for layer-4 routes.
fn config() -> BuildConfig {
    let mut cfg = BuildConfig::default();
    cfg.exposure.push(ExposedPort {
        name: "tls".to_string(),
        port: 5443,
        bind: 5443,
        protocol: ExposedProtocol::Tcp,
        transport: Some("TCP".to_string()),
        owner: None,
        proxy_protocol: false,
    });
    cfg.exposure.push(ExposedPort {
        name: "dns".to_string(),
        port: 5353,
        bind: 5353,
        protocol: ExposedProtocol::Udp,
        transport: Some("UDP".to_string()),
        owner: None,
        proxy_protocol: false,
    });
    cfg
}

fn gateway_class() -> GatewayClass {
    from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }))
}

fn gateway(name: &str) -> Gateway {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 },
            { "name": "tls", "protocol": "TCP", "port": 5443 },
            { "name": "dns", "protocol": "UDP", "port": 5353 }
        ]}
    }))
}

/// `tls-backend` serves HTTPS on `https` (443) and `alt` (8443), plain
/// metrics on `metrics` (9090) and DNS on `dns` (53/UDP); `plain` serves HTTP.
fn services() -> Vec<Service> {
    vec![
        from_json(json!({
            "metadata": { "name": "tls-backend", "namespace": "demo" },
            "spec": { "ports": [
                { "name": "https", "port": 443, "targetPort": 8443, "appProtocol": "HTTPS" },
                { "name": "alt", "port": 8443, "targetPort": 8443 },
                { "name": "metrics", "port": 9090, "targetPort": 9090 },
                { "name": "dns", "port": 53, "targetPort": 53, "protocol": "UDP" }
            ]}
        })),
        from_json(json!({
            "metadata": { "name": "plain", "namespace": "demo" },
            "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
        })),
    ]
}

fn slices() -> Vec<EndpointSlice> {
    vec![
        from_json(json!({
            "metadata": { "name": "tls-backend-1", "namespace": "demo",
                "labels": { "kubernetes.io/service-name": "tls-backend" } },
            "addressType": "IPv4",
            "ports": [
                { "name": "https", "port": 8443 },
                { "name": "alt", "port": 8443 },
                { "name": "metrics", "port": 9090 },
                { "name": "dns", "port": 53, "protocol": "UDP" }
            ],
            "endpoints": [{ "addresses": ["10.244.0.20"], "conditions": { "ready": true } }]
        })),
        from_json(json!({
            "metadata": { "name": "plain-1", "namespace": "demo",
                "labels": { "kubernetes.io/service-name": "plain" } },
            "addressType": "IPv4",
            "ports": [{ "name": "http", "port": 8080 }],
            "endpoints": [{ "addresses": ["10.244.0.30"], "conditions": { "ready": true } }]
        })),
    ]
}

/// An HTTPRoute on `gateway` for `<name>.example.com`, sending each
/// `(path, service, port)` its way.
fn route(name: &str, gateway: &str, rules: &[(&str, &str, i32)]) -> HttpRoute {
    let rules: Vec<_> = rules
        .iter()
        .map(|(path, service, port)| {
            json!({
                "matches": [{ "path": { "type": "PathPrefix", "value": path } }],
                "backendRefs": [{ "name": service, "port": port }]
            })
        })
        .collect();
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": gateway }],
            "hostnames": [format!("{name}.example.com")],
            "rules": rules
        }
    }))
}

fn config_map(name: &str, ca: Option<&str>) -> ConfigMap {
    let data = ca.map(|ca| json!({ "ca.crt": ca })).unwrap_or(json!({}));
    from_json(json!({ "metadata": { "name": name, "namespace": "demo" }, "data": data }))
}

/// A ConfigMap holding its `ca.crt` as `binaryData`, the bytes already
/// decoded, as the controller caches it.
fn binary_config_map(name: &str, ca: &[u8]) -> ConfigMap {
    ConfigMap {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some("demo".to_string()),
            ..Default::default()
        },
        binary_data: Some([("ca.crt".to_string(), ByteString(ca.to_vec()))].into()),
        ..Default::default()
    }
}

/// A policy on `targets` (`[service, sectionName]`), validated by
/// `validation`'s CA fields; `created` orders it among its peers.
fn policy(
    name: &str,
    created: &str,
    targets: &[(&str, Option<&str>)],
    validation: serde_json::Value,
) -> BackendTlsPolicy {
    let target_refs: Vec<_> = targets
        .iter()
        .map(|(service, section)| {
            let mut target = json!({ "group": "", "kind": "Service", "name": service });
            if let Some(section) = section {
                target["sectionName"] = json!(section);
            }
            target
        })
        .collect();
    let mut validation = validation;
    validation["hostname"] = json!("tls-backend.example.com");
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created,
            "uid": format!("55555555-5555-5555-5555-{name:0>12}") },
        "spec": { "targetRefs": target_refs, "validation": validation }
    }))
}

fn valid_ca() -> serde_json::Value {
    json!({ "caCertificateRefs": [{ "group": "", "kind": "ConfigMap", "name": "ca" }] })
}

fn inputs(routes: Vec<HttpRoute>, policies: Vec<BackendTlsPolicy>) -> Inputs {
    Inputs {
        gateway_classes: arcs(vec![gateway_class()]),
        gateways: arcs(vec![gateway("gw")]),
        http_routes: arcs(routes),
        services: arcs(services()),
        endpointslices: arcs(slices()),
        backend_tls_policies: arcs(policies),
        config_maps: arcs(vec![
            config_map("ca", Some(CA)),
            config_map("empty", None),
            config_map("garbage", Some("not a certificate")),
            binary_config_map("binary-ca", CA.as_bytes()),
            binary_config_map("binary-garbage", b"\xff\xfe\x00 not a certificate"),
        ]),
        ..Default::default()
    }
}

fn web_route() -> HttpRoute {
    route(
        "web",
        "gw",
        &[
            ("/secure", "tls-backend", 443),
            ("/metrics", "tls-backend", 9090),
            ("/", "plain", 80),
        ],
    )
}

fn backends_of(out: &BuildOutput, cluster_id: &str) -> usize {
    out.ir
        .backends
        .iter()
        .filter(|b| b.cluster_id == cluster_id)
        .count()
}

fn frontend_to(out: &BuildOutput, cluster_id: &str) -> bool {
    out.ir
        .frontends
        .iter()
        .any(|f| f.cluster_id.as_deref() == Some(cluster_id))
}

fn parent<'a>(out: &'a BuildOutput, route: &str) -> &'a RouteParentResult {
    &out.routes
        .iter()
        .find(|r| r.name == route)
        .expect("route result")
        .parents[0]
}

fn result<'a>(out: &'a BuildOutput, policy: &str) -> &'a BackendTlsPolicyResult {
    out.backend_tls_policies
        .iter()
        .find(|p| p.name == policy)
        .expect("policy result")
}

/// The policy's one ancestor, which must be `demo/gw`.
fn ancestor<'a>(out: &'a BuildOutput, policy: &str) -> &'a PolicyAncestorResult {
    let result = result(out, policy);
    assert_eq!(result.ancestors.len(), 1, "{:?}", result.ancestors);
    let ancestor = &result.ancestors[0];
    assert_eq!(
        (
            ancestor.gateway_namespace.as_str(),
            ancestor.gateway_name.as_str()
        ),
        ("demo", "gw")
    );
    ancestor
}

fn unsupported(policy: &str, port: i32, layer4: bool) -> Problem {
    Problem::BackendTlsPolicyUnsupported {
        policy: format!("demo/{policy}"),
        service: "demo/tls-backend".to_string(),
        port,
        layer4,
    }
}

#[test]
fn a_targeted_port_keeps_its_route_and_loses_its_backends() {
    let out = build(
        &config(),
        &inputs(
            vec![web_route()],
            vec![policy(
                "btls",
                "2026-01-01T00:00:00Z",
                &[("tls-backend", Some("https"))],
                valid_ca(),
            )],
        ),
    );

    // The route stays, so Sōzu answers its requests 503 from an empty cluster
    // rather than letting `/` serve them, and nothing is dialled cleartext.
    assert!(frontend_to(&out, "demo.tls-backend.443"));
    assert!(out
        .ir
        .clusters
        .iter()
        .any(|c| c.id == "demo.tls-backend.443"));
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    // `sectionName` limits the policy to its port; other Services are untouched.
    assert_eq!(backends_of(&out, "demo.tls-backend.9090"), 1);
    assert_eq!(backends_of(&out, "demo.plain.80"), 1);

    let parent = parent(&out, "web");
    assert!(parent.accepted, "the route itself is fine");
    assert!(!parent.resolved_refs);
    assert_eq!(parent.resolved_refs_reason, "UnsupportedProtocol");
    assert_eq!(parent.problems, vec![unsupported("btls", 443, false)]);

    let ancestor = ancestor(&out, "btls");
    assert_eq!(ancestor.accepted_reason, "Invalid");
    assert!(ancestor
        .accepted_message
        .contains("Sōzu cannot open TLS to a backend"));
    assert!(ancestor.resolved_refs);
    assert_eq!(ancestor.resolved_refs_reason, "ResolvedRefs");
}

#[test]
fn without_a_section_every_tcp_port_of_the_service_is_closed() {
    let mut inputs = inputs(
        vec![web_route()],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", None)],
            valid_ca(),
        )],
    );
    // A UDPRoute to the Service's UDP port: a policy applies to TCP only.
    inputs.udp_routes = arcs(vec![from_json::<UdpRoute>(json!({
        "metadata": { "name": "dns", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "tls-backend", "port": 53 }] }] }
    }))]);
    let out = build(&config(), &inputs);

    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    assert_eq!(backends_of(&out, "demo.tls-backend.9090"), 0);
    assert_eq!(backends_of(&out, "demo.tls-backend.53"), 1);
    assert_eq!(backends_of(&out, "demo.plain.80"), 1);
    // One report per port the route reaches.
    assert_eq!(
        parent(&out, "web").problems,
        vec![
            unsupported("btls", 443, false),
            unsupported("btls", 9090, false)
        ]
    );
    let dns = parent(&out, "dns");
    assert!(dns.resolved_refs && dns.problems.is_empty());
}

#[test]
fn ca_references_read_the_reasons_the_specification_gives_them() {
    let cases = [
        (
            json!({ "caCertificateRefs": [{ "group": "invalid.io", "kind": "InvalidKind", "name": "x" }] }),
            "NoValidCACertificate",
            "InvalidKind",
        ),
        (
            json!({ "caCertificateRefs": [{ "group": "", "kind": "ConfigMap", "name": "missing" }] }),
            "NoValidCACertificate",
            "InvalidCACertificateRef",
        ),
        // A ConfigMap without a `ca.crt` key, as the conformance suite's.
        (
            json!({ "caCertificateRefs": [{ "group": "", "kind": "ConfigMap", "name": "empty" }] }),
            "NoValidCACertificate",
            "InvalidCACertificateRef",
        ),
        (
            json!({ "caCertificateRefs": [{ "group": "", "kind": "ConfigMap", "name": "garbage" }] }),
            "NoValidCACertificate",
            "InvalidCACertificateRef",
        ),
        // One usable reference keeps the policy from NoValidCACertificate;
        // it still cannot be honoured.
        (
            json!({ "caCertificateRefs": [
                { "group": "", "kind": "ConfigMap", "name": "ca" },
                { "group": "", "kind": "Secret", "name": "ca" }
            ] }),
            "Invalid",
            "InvalidKind",
        ),
        (
            json!({ "wellKnownCACertificates": "System" }),
            "Invalid",
            "ResolvedRefs",
        ),
    ];
    for (validation, accepted, resolved) in cases {
        let out = build(
            &config(),
            &inputs(
                vec![web_route()],
                vec![policy(
                    "btls",
                    "2026-01-01T00:00:00Z",
                    &[("tls-backend", Some("https"))],
                    validation.clone(),
                )],
            ),
        );
        let ancestor = ancestor(&out, "btls");
        assert_eq!(ancestor.accepted_reason, accepted, "{validation}");
        assert_eq!(ancestor.resolved_refs_reason, resolved, "{validation}");
        assert_eq!(ancestor.resolved_refs, resolved == "ResolvedRefs");
        // Invalid or not, the port is closed all the same.
        assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0, "{validation}");
    }
}

#[test]
fn a_ca_held_as_binary_data_reads_like_one_held_as_data() {
    // GEP-1897 names the key, not the field: a `ca.crt` under `binaryData`
    // is the policy's CA as much as one under `data`, and its bytes are
    // judged the same way, never reported missing.
    let cases = [
        (
            "binary-ca",
            "Invalid",
            "ResolvedRefs",
            "All caCertificateRefs resolved",
        ),
        (
            "binary-garbage",
            "NoValidCACertificate",
            "InvalidCACertificateRef",
            "ConfigMap demo/binary-garbage ca.crt holds no PEM certificate",
        ),
    ];
    for (name, accepted, resolved, message) in cases {
        let out = build(
            &config(),
            &inputs(
                vec![web_route()],
                vec![policy(
                    "btls",
                    "2026-01-01T00:00:00Z",
                    &[("tls-backend", Some("https"))],
                    json!({ "caCertificateRefs": [{ "group": "", "kind": "ConfigMap", "name": name }] }),
                )],
            ),
        );
        let ancestor = ancestor(&out, "btls");
        assert_eq!(ancestor.accepted_reason, accepted, "{name}");
        assert_eq!(ancestor.resolved_refs_reason, resolved, "{name}");
        assert_eq!(ancestor.resolved_refs, resolved == "ResolvedRefs", "{name}");
        assert_eq!(ancestor.resolved_refs_message, message, "{name}");
        assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0, "{name}");
    }
}

#[test]
fn a_ca_refusal_fits_a_condition_message_whatever_the_bundle() {
    // A `ca.crt` that is one long `-----BEGIN ` line used to come back in
    // the refusal whole, about four bytes per byte: past the 32768 bytes a
    // condition message may take, so the apiserver refused the policy's
    // status patch, and the controller retried it on every pass. Eight
    // references (the CRD's most), the longest names, under `data` and
    // `binaryData` alike.
    let bundle = format!("-----BEGIN {}", "A".repeat(1_000_000));
    let names: Vec<String> = (0..8).map(|i| format!("{i}{}", "c".repeat(252))).collect();
    let refs: Vec<_> = names
        .iter()
        .map(|name| json!({ "group": "", "kind": "ConfigMap", "name": name }))
        .collect();
    let mut inputs = inputs(
        vec![web_route()],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            json!({ "caCertificateRefs": refs }),
        )],
    );
    for (i, name) in names.iter().enumerate() {
        inputs.config_maps.push(Arc::new(if i % 2 == 0 {
            config_map(name, Some(&bundle))
        } else {
            binary_config_map(name, bundle.as_bytes())
        }));
    }
    let out = build(&config(), &inputs);
    let ancestor = ancestor(&out, "btls");
    assert_eq!(ancestor.accepted_reason, "NoValidCACertificate");
    assert_eq!(ancestor.resolved_refs_reason, "InvalidCACertificateRef");
    let message = &ancestor.resolved_refs_message;
    assert!(message.len() <= 32768, "{} bytes", message.len());
    for name in &names {
        assert!(
            message.contains(&format!("ConfigMap demo/{name} ca.crt is not valid PEM")),
            "{name}"
        );
    }
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
}

#[test]
fn the_older_policy_holds_a_target_and_the_newer_reads_conflicted() {
    let out = build(
        &config(),
        &inputs(
            vec![web_route()],
            vec![
                policy(
                    "newer",
                    "2026-01-02T00:00:00Z",
                    &[("tls-backend", None)],
                    valid_ca(),
                ),
                policy(
                    "older",
                    "2026-01-01T00:00:00Z",
                    &[("tls-backend", None)],
                    valid_ca(),
                ),
                // A target with a sectionName is another target: no conflict.
                policy(
                    "section",
                    "2026-01-03T00:00:00Z",
                    &[("tls-backend", Some("https"))],
                    valid_ca(),
                ),
            ],
        ),
    );
    assert_eq!(ancestor(&out, "older").accepted_reason, "Invalid");
    let newer = ancestor(&out, "newer");
    assert_eq!(newer.accepted_reason, "Conflicted");
    assert!(newer.accepted_message.contains("demo/older"));
    assert_eq!(ancestor(&out, "section").accepted_reason, "Invalid");
    // The report names the oldest policy on the port.
    assert_eq!(
        parent(&out, "web").problems,
        vec![
            unsupported("older", 443, false),
            unsupported("older", 9090, false)
        ]
    );
}

#[test]
fn one_entry_per_gateway_whose_routes_reach_the_port() {
    let mut inputs = inputs(
        vec![
            web_route(),
            route("other", "gw2", &[("/", "tls-backend", 443)]),
            route("unrelated", "gw3", &[("/", "plain", 80)]),
        ],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    inputs.gateways = arcs(vec![gateway("gw"), gateway("gw2"), gateway("gw3")]);
    let out = build(&config(), &inputs);
    let gateways: Vec<_> = result(&out, "btls")
        .ancestors
        .iter()
        .map(|a| a.gateway_name.as_str())
        .collect();
    assert_eq!(gateways, vec!["gw", "gw2"]);
}

#[test]
fn an_ingress_to_a_targeted_port_is_closed_and_told() {
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "legacy", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "rules": [{ "host": "legacy.example.com",
            "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "tls-backend", "port": { "name": "https" } } } }] } }] }
    }));
    let mut inputs = inputs(
        vec![],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    inputs.ingresses = arcs(vec![ingress]);
    let out = build(&config(), &inputs);

    assert!(frontend_to(&out, "demo.tls-backend.443"));
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    assert_eq!(
        out.results[0].problems,
        vec![unsupported("btls", 443, false)]
    );
    // An Ingress has no Gateway to name.
    assert!(result(&out, "btls").ancestors.is_empty());
}

#[test]
fn an_ingress_is_closed_without_the_rest_of_the_gateway_api() {
    // What a cluster serving BackendTLSPolicy but not the core kinds feeds
    // the builder: Ingresses, Services, slices and policies, no Gateway, no
    // ConfigMap (only a policy's status towards a Gateway reads them).
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "legacy", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "rules": [{ "host": "legacy.example.com",
            "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "tls-backend", "port": { "number": 443 } } } }] } }] }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        services: arcs(services()),
        endpointslices: arcs(slices()),
        backend_tls_policies: arcs(vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", None)],
            valid_ca(),
        )]),
        ..Default::default()
    };
    let out = build(&config(), &inputs);
    assert!(frontend_to(&out, "demo.tls-backend.443"));
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    assert_eq!(
        out.results[0].problems,
        vec![unsupported("btls", 443, false)]
    );
    assert!(result(&out, "btls").ancestors.is_empty());
}

fn tcp_route() -> TcpRoute {
    from_json(json!({
        "metadata": { "name": "passthrough", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "tls-backend", "port": 443 }] }] }
    }))
}

#[test]
fn a_port_only_layer4_routes_reach_is_left_alone() {
    // A TCPRoute forwards the client's own TLS: the Gateway opens none.
    let mut inputs = inputs(
        vec![],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", None)],
            valid_ca(),
        )],
    );
    inputs.tcp_routes = arcs(vec![tcp_route()]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 1);
    let tcp = parent(&out, "passthrough");
    assert!(tcp.resolved_refs && tcp.problems.is_empty());
    assert!(result(&out, "btls").ancestors.is_empty());
}

#[test]
fn a_tcp_route_sharing_a_closed_port_is_told() {
    let mut inputs = inputs(
        vec![web_route()],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    inputs.tcp_routes = arcs(vec![tcp_route()]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    let tcp = parent(&out, "passthrough");
    assert!(!tcp.resolved_refs);
    assert_eq!(tcp.resolved_refs_reason, "UnsupportedProtocol");
    assert_eq!(tcp.problems, vec![unsupported("btls", 443, true)]);
}

/// On a port expecting the PROXY protocol the TCPRoute has a cluster of its
/// own, which no HTTP route shares: the port it reaches is closed to HTTP and
/// keeps forwarding the client's own TLS.
#[test]
fn a_tcp_route_behind_the_proxy_protocol_keeps_forwarding_beside_a_closed_port() {
    let mut inputs = inputs(
        vec![web_route()],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    inputs.tcp_routes = arcs(vec![tcp_route()]);
    let mut cfg = config();
    for entry in &mut cfg.exposure {
        entry.proxy_protocol = entry.protocol == ExposedProtocol::Tcp;
    }
    let out = build(&cfg, &inputs);
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    assert_eq!(backends_of(&out, "demo.tls-backend.443/proxy"), 1);
    let shared = |id: &str| out.ir.clusters.iter().find(|c| c.id == id);
    assert!(!shared("demo.tls-backend.443").expect("HTTP's").expect_proxy);
    let tcp = parent(&out, "passthrough");
    assert!(tcp.resolved_refs && tcp.problems.is_empty());
}

#[test]
fn a_policy_no_route_reaches_concerns_no_gateway_and_changes_nothing() {
    let routes = vec![route("web", "gw", &[("/", "plain", 80)])];
    let without = build(&config(), &inputs(routes.clone(), vec![]));
    let with = build(
        &config(),
        &inputs(
            routes,
            vec![policy(
                "btls",
                "2026-01-01T00:00:00Z",
                &[("tls-backend", None)],
                valid_ca(),
            )],
        ),
    );
    assert_eq!(with.ir, without.ir);
    assert_eq!(with.routes, without.routes);
    assert!(without.backend_tls_policies.is_empty());
    assert!(result(&with, "btls").ancestors.is_empty());
}

#[test]
fn closing_a_port_sends_backend_removals_only() {
    let open = build(&config(), &inputs(vec![web_route()], vec![]));
    let closed = build(
        &config(),
        &inputs(
            vec![web_route()],
            vec![policy(
                "btls",
                "2026-01-01T00:00:00Z",
                &[("tls-backend", Some("https"))],
                valid_ca(),
            )],
        ),
    );
    let requests = sozu_gw_translator::reconcile(&open.ir, &closed.ir).expect("translates");
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(matches!(
        &requests[0].request_type,
        Some(RequestType::RemoveBackend(b)) if b.cluster_id == "demo.tls-backend.443"
    ));
    // And deleting the policy brings the backend back.
    let reopened = sozu_gw_translator::reconcile(&closed.ir, &open.ir).expect("translates");
    assert!(matches!(
        &reopened[..],
        [request] if matches!(request.request_type, Some(RequestType::AddBackend(_)))
    ));
}

#[test]
fn a_closed_wss_port_is_no_longer_said_to_be_sent_cleartext() {
    let mut inputs = inputs(
        vec![route("web", "gw", &[("/ws", "tls-backend", 443)])],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    let mut service = services().remove(0);
    service.spec.as_mut().unwrap().ports.as_mut().unwrap()[0].app_protocol =
        Some("kubernetes.io/wss".to_string());
    inputs.services = arcs(vec![service]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    let parent = parent(&out, "web");
    assert_eq!(parent.resolved_refs_reason, "UnsupportedProtocol");
    assert_eq!(parent.problems, vec![unsupported("btls", 443, false)]);
}

#[test]
fn a_config_map_matters_to_the_policies_naming_it_in_their_namespace() {
    let p = policy(
        "btls",
        "2026-01-01T00:00:00Z",
        &[("tls-backend", None)],
        valid_ca(),
    );
    assert!(policy_names_config_map(&p, "demo", "ca"));
    assert!(!policy_names_config_map(&p, "demo", "other"));
    assert!(!policy_names_config_map(&p, "elsewhere", "ca"));
    let secret = policy(
        "btls",
        "2026-01-01T00:00:00Z",
        &[("tls-backend", None)],
        json!({ "caCertificateRefs": [{ "group": "", "kind": "Secret", "name": "ca" }] }),
    );
    assert!(!policy_names_config_map(&secret, "demo", "ca"));
}

/// The Gateways a policy has an entry for.
fn ancestors_of(out: &BuildOutput, policy: &str) -> Vec<(String, String)> {
    result(out, policy)
        .ancestors
        .iter()
        .map(|a| (a.gateway_namespace.clone(), a.gateway_name.clone()))
        .collect()
}

fn dns_route(gateway: &str) -> UdpRoute {
    from_json(json!({
        "metadata": { "name": "dns", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": gateway }],
            "rules": [{ "backendRefs": [{ "name": "tls-backend", "port": 53 }] }] }
    }))
}

#[test]
fn a_target_covering_only_udp_attaches_to_nothing_and_says_so() {
    let mut inputs = inputs(
        vec![web_route()],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("dns"))],
            valid_ca(),
        )],
    );
    inputs.gateways = arcs(vec![gateway("gw"), gateway("gw2")]);
    inputs.udp_routes = arcs(vec![dns_route("gw2")]);
    let out = build(&config(), &inputs);

    // Nothing is closed: the policy applies to TCP traffic only.
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 1);
    assert_eq!(backends_of(&out, "demo.tls-backend.53"), 1);
    let web = parent(&out, "web");
    assert!(web.resolved_refs && web.problems.is_empty(), "{web:?}");
    // Every Gateway whose routes reach the Service hears why: GEP-1897 makes
    // a policy on a UDP port `Accepted: False` / `Invalid`.
    assert_eq!(
        ancestors_of(&out, "btls"),
        vec![
            ("demo".to_string(), "gw".to_string()),
            ("demo".to_string(), "gw2".to_string())
        ]
    );
    for ancestor in &result(&out, "btls").ancestors {
        assert_eq!(ancestor.accepted_reason, "Invalid");
        assert!(
            ancestor.accepted_message.contains("TCP traffic only")
                && ancestor.accepted_message.contains("sectionName \"dns\"")
                && !ancestor.accepted_message.contains("503"),
            "{}",
            ancestor.accepted_message
        );
    }
}

#[test]
fn a_target_on_a_udp_only_service_attaches_to_nothing_and_says_so() {
    // One UDP port, no sectionName: the whole target is UDP.
    let mut inputs = inputs(
        vec![],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("resolver", None)],
            valid_ca(),
        )],
    );
    inputs.services.push(Arc::new(from_json(json!({
        "metadata": { "name": "resolver", "namespace": "demo" },
        "spec": { "ports": [{ "port": 53, "targetPort": 53, "protocol": "UDP" }] }
    }))));
    inputs.endpointslices.push(Arc::new(from_json(json!({
        "metadata": { "name": "resolver-1", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "resolver" } },
        "addressType": "IPv4",
        "ports": [{ "name": "", "port": 53, "protocol": "UDP" }],
        "endpoints": [{ "addresses": ["10.244.0.60"], "conditions": { "ready": true } }]
    }))));
    inputs.udp_routes = arcs(vec![from_json(json!({
        "metadata": { "name": "dns", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "resolver", "port": 53 }] }] }
    }))]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "demo.resolver.53"), 1);
    assert!(parent(&out, "dns").problems.is_empty());
    let invalid = ancestor(&out, "btls");
    assert_eq!(invalid.accepted_reason, "Invalid");
    assert!(
        invalid.accepted_message.contains("TCP traffic only")
            && invalid.accepted_message.contains("Service \"resolver\"")
            && !invalid.accepted_message.contains("503"),
        "{}",
        invalid.accepted_message
    );
}

#[test]
fn a_section_naming_no_port_attaches_to_nothing_and_says_so() {
    let out = build(
        &config(),
        &inputs(
            vec![web_route()],
            vec![policy(
                "btls",
                "2026-01-01T00:00:00Z",
                &[("tls-backend", Some("nope"))],
                valid_ca(),
            )],
        ),
    );
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 1);
    assert!(parent(&out, "web").problems.is_empty());
    let found = ancestor(&out, "btls");
    assert_eq!(found.accepted_reason, "TargetNotFound");
    assert!(found.accepted_message.contains("sectionName \"nope\""));
    // An intrinsic invalidity still comes first.
    let out = build(
        &config(),
        &inputs(
            vec![web_route()],
            vec![policy(
                "btls",
                "2026-01-01T00:00:00Z",
                &[("tls-backend", Some("nope"))],
                json!({ "caCertificateRefs": [{ "group": "", "kind": "ConfigMap", "name": "missing" }] }),
            )],
        ),
    );
    assert_eq!(
        ancestor(&out, "btls").accepted_reason,
        "NoValidCACertificate"
    );
}

#[test]
fn a_target_covering_tcp_and_udp_warns_of_the_udp_ports() {
    let out = build(
        &config(),
        &inputs(
            vec![web_route()],
            vec![policy(
                "btls",
                "2026-01-01T00:00:00Z",
                &[("tls-backend", None)],
                valid_ca(),
            )],
        ),
    );
    let mixed = ancestor(&out, "btls");
    assert_eq!(mixed.accepted_reason, "Invalid");
    assert!(
        mixed.accepted_message.contains("also covers UDP ports")
            && mixed.accepted_message.contains("503"),
        "{}",
        mixed.accepted_message
    );
    // A sectionName on a TCP port of the same Service covers no UDP port.
    let out = build(
        &config(),
        &inputs(
            vec![web_route()],
            vec![policy(
                "btls",
                "2026-01-01T00:00:00Z",
                &[("tls-backend", Some("https"))],
                valid_ca(),
            )],
        ),
    );
    assert!(!ancestor(&out, "btls").accepted_message.contains("UDP"));
}

#[test]
fn the_gateway_of_a_tcp_route_sharing_a_closed_port_is_an_ancestor() {
    let mut inputs = inputs(
        vec![web_route()],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    inputs.gateways = arcs(vec![gateway("gw"), gateway("gw2")]);
    let mut tcp = tcp_route();
    tcp.spec.parent_refs.as_mut().unwrap()[0].name = "gw2".to_string();
    inputs.tcp_routes = arcs(vec![tcp]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    assert_eq!(
        parent(&out, "passthrough").problems,
        vec![unsupported("btls", 443, true)]
    );
    assert_eq!(
        ancestors_of(&out, "btls"),
        vec![
            ("demo".to_string(), "gw".to_string()),
            ("demo".to_string(), "gw2".to_string())
        ]
    );
}

/// `svc/back` exposes 53 over UDP first, then TCP: two clusters, the TCP
/// twin `svc.back.53.tcp`. `demo` may send HTTPRoutes and UDPRoutes to it.
fn twin_inputs() -> Inputs {
    let mut inputs = inputs(vec![], vec![]);
    inputs.services.push(Arc::new(from_json(json!({
        "metadata": { "name": "back", "namespace": "svc" },
        "spec": { "ports": [
            { "name": "dns", "port": 53, "targetPort": 53, "protocol": "UDP" },
            { "name": "dns-tcp", "port": 53, "targetPort": 53, "protocol": "TCP" }
        ]}
    }))));
    inputs.endpointslices.push(Arc::new(from_json(json!({
        "metadata": { "name": "back-1", "namespace": "svc",
            "labels": { "kubernetes.io/service-name": "back" } },
        "addressType": "IPv4",
        "ports": [
            { "name": "dns", "port": 53, "protocol": "UDP" },
            { "name": "dns-tcp", "port": 53, "protocol": "TCP" }
        ],
        "endpoints": [{ "addresses": ["10.244.0.40"], "conditions": { "ready": true } }]
    }))));
    inputs.reference_grants = arcs(vec![from_json(json!({
        "metadata": { "name": "from-demo", "namespace": "svc" },
        "spec": {
            "from": [
                { "group": "gateway.networking.k8s.io", "kind": "HTTPRoute", "namespace": "demo" },
                { "group": "gateway.networking.k8s.io", "kind": "UDPRoute", "namespace": "demo" }
            ],
            "to": [{ "group": "", "kind": "Service" }]
        }
    }))]);
    inputs.http_routes = arcs(vec![from_json(json!({
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw" }], "hostnames": ["web.example.com"],
            "rules": [{ "backendRefs": [{ "name": "back", "namespace": "svc", "port": 53 }] }] }
    }))]);
    inputs.udp_routes = arcs(vec![from_json(json!({
        "metadata": { "name": "dns", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "back", "namespace": "svc", "port": 53 }] }] }
    }))]);
    inputs.backend_tls_policies = arcs(vec![from_json(json!({
        "metadata": { "name": "btls", "namespace": "svc", "creationTimestamp": "2026-01-01T00:00:00Z" },
        "spec": { "targetRefs": [{ "group": "", "kind": "Service", "name": "back" }],
            "validation": { "hostname": "back.example.com",
                "wellKnownCACertificates": "System" } }
    }))]);
    inputs
}

#[test]
fn a_tcp_twin_is_closed_and_its_udp_twin_left_alone_across_namespaces() {
    let out = build(&config(), &twin_inputs());
    // The HTTPRoute resolves port 53 to the TCP entry, its own cluster.
    assert!(frontend_to(&out, "svc.back.53.tcp"));
    assert_eq!(backends_of(&out, "svc.back.53.tcp"), 0);
    assert_eq!(
        backends_of(&out, "svc.back.53"),
        1,
        "the UDP twin keeps its"
    );
    let web = parent(&out, "web");
    assert_eq!(web.resolved_refs_reason, "UnsupportedProtocol");
    assert_eq!(
        web.problems,
        vec![Problem::BackendTlsPolicyUnsupported {
            policy: "svc/btls".to_string(),
            service: "svc/back".to_string(),
            port: 53,
            layer4: false,
        }]
    );
    assert!(parent(&out, "dns").problems.is_empty());
    // The ancestor is the route's Gateway, in the route's namespace.
    let result = result(&out, "btls");
    assert_eq!(result.namespace, "svc");
    assert_eq!(result.ancestors.len(), 1);
    assert_eq!(
        (
            result.ancestors[0].gateway_namespace.as_str(),
            result.ancestors[0].gateway_name.as_str()
        ),
        ("demo", "gw")
    );
    assert!(result.ancestors[0]
        .accepted_message
        .contains("also covers UDP ports"));
}

#[test]
fn every_owner_of_a_folded_route_to_a_closed_port_is_told() {
    let same = |name: &str, gateway: &str| -> HttpRoute {
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo",
                "creationTimestamp": format!("2026-01-0{}T00:00:00Z", if name == "a" { 1 } else { 2 }) },
            "spec": { "parentRefs": [{ "name": gateway }], "hostnames": ["shared.example.com"],
                "rules": [{ "backendRefs": [{ "name": "tls-backend", "port": 443 }] }] }
        }))
    };
    let mut inputs = inputs(
        vec![same("a", "gw"), same("b", "gw2")],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    inputs.gateways = arcs(vec![gateway("gw"), gateway("gw2")]);
    let out = build(&config(), &inputs);
    // Sōzu holds one route for both.
    assert_eq!(
        out.ir
            .frontends
            .iter()
            .filter(|f| f.cluster_id.as_deref() == Some("demo.tls-backend.443"))
            .count(),
        1
    );
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    for route in ["a", "b"] {
        let parent = parent(&out, route);
        assert_eq!(parent.problems, vec![unsupported("btls", 443, false)]);
        assert!(!parent.resolved_refs);
    }
    assert_eq!(
        ancestors_of(&out, "btls"),
        vec![
            ("demo".to_string(), "gw".to_string()),
            ("demo".to_string(), "gw2".to_string())
        ]
    );
}

#[test]
fn a_wss_report_stays_for_a_namesake_port_left_open() {
    // `web` in `demo` and in `other` both serve wss on 443; the policy closes
    // the first only, and the route reaches both.
    let wss_service = |namespace: &str| -> Service {
        from_json(json!({
            "metadata": { "name": "web", "namespace": namespace },
            "spec": { "ports": [{ "name": "wss", "port": 443, "targetPort": 8443,
                "appProtocol": "kubernetes.io/wss" }] }
        }))
    };
    let slice = |namespace: &str| -> EndpointSlice {
        from_json(json!({
            "metadata": { "name": "web-1", "namespace": namespace,
                "labels": { "kubernetes.io/service-name": "web" } },
            "addressType": "IPv4",
            "ports": [{ "name": "wss", "port": 8443 }],
            "endpoints": [{ "addresses": ["10.244.0.50"], "conditions": { "ready": true } }]
        }))
    };
    let route = |backend_namespace: Option<&str>| -> HttpRoute {
        let mut backend = json!({ "name": "web", "port": 443 });
        if let Some(namespace) = backend_namespace {
            backend["namespace"] = json!(namespace);
        }
        let path = if backend_namespace.is_some() {
            "/other"
        } else {
            "/ws"
        };
        from_json(json!({
            "metadata": { "name": "web", "namespace": "demo" },
            "spec": { "parentRefs": [{ "name": "gw" }], "hostnames": ["web.example.com"],
                "rules": [{ "matches": [{ "path": { "type": "PathPrefix", "value": path } }],
                    "backendRefs": [backend] }] }
        }))
    };
    let mut inputs = inputs(
        vec![],
        vec![from_json(json!({
            "metadata": { "name": "btls", "namespace": "demo", "creationTimestamp": "2026-01-01T00:00:00Z" },
            "spec": { "targetRefs": [{ "group": "", "kind": "Service", "name": "web" }],
                "validation": { "hostname": "web.example.com", "wellKnownCACertificates": "System" } }
        }))],
    );
    inputs.services = arcs(vec![wss_service("demo"), wss_service("other")]);
    inputs.endpointslices = arcs(vec![slice("demo"), slice("other")]);
    inputs.reference_grants = arcs(vec![from_json(json!({
        "metadata": { "name": "from-demo", "namespace": "other" },
        "spec": {
            "from": [{ "group": "gateway.networking.k8s.io", "kind": "HTTPRoute", "namespace": "demo" }],
            "to": [{ "group": "", "kind": "Service" }]
        }
    }))]);
    let wss = Problem::UnsupportedAppProtocol {
        service: "web".to_string(),
        port: 443,
        app_protocol: "kubernetes.io/wss".to_string(),
    };
    let closed = Problem::BackendTlsPolicyUnsupported {
        policy: "demo/btls".to_string(),
        service: "demo/web".to_string(),
        port: 443,
        layer4: false,
    };

    // Both namespaces: `other/web` is still sent cleartext, and said to be.
    let mut both: HttpRoute = route(None);
    let other: HttpRoute = route(Some("other"));
    both.spec
        .rules
        .as_mut()
        .unwrap()
        .extend(other.spec.rules.unwrap());
    inputs.http_routes = arcs(vec![both]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "demo.web.443"), 0);
    assert_eq!(backends_of(&out, "other.web.443"), 1);
    let problems = &parent(&out, "web").problems;
    assert!(
        problems.contains(&wss) && problems.contains(&closed),
        "{problems:?}"
    );

    // The closed one alone: the wss report no longer holds.
    inputs.http_routes = arcs(vec![route(None)]);
    let out = build(&config(), &inputs);
    assert_eq!(parent(&out, "web").problems, vec![closed]);
}

/// A weighted rule's `backendRefs` on `gateway`, `(service, port, weight)`
/// each: one cluster of the route's own (`<kind>/demo/<name>`).
fn weighted<T: serde::de::DeserializeOwned>(
    name: &str,
    gateway: &str,
    refs: &[(&str, i32, i32)],
) -> T {
    let refs: Vec<_> = refs
        .iter()
        .map(|(service, port, weight)| json!({ "name": service, "port": port, "weight": weight }))
        .collect();
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": gateway }], "rules": [{ "backendRefs": refs }] }
    }))
}

/// A policy closes the cluster of a Service port an HTTP(S) frontend proxies
/// to. A single-backendRef TCPRoute to that port shares the cluster, so it
/// loses its backends and is told; a weighted rule pooling the same port
/// forwards through a cluster of its own, which nothing HTTP shares: it keeps
/// forwarding the client's own TLS, untold, as on a port only layer-4 routes
/// reach, and its Gateway is no ancestor for it.
#[test]
fn a_weighted_layer4_rule_pooling_a_closed_port_keeps_forwarding() {
    let mut inputs = inputs(
        vec![web_route()],
        vec![policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("https"))],
            valid_ca(),
        )],
    );
    inputs.gateways = arcs(vec![gateway("gw"), gateway("gw2")]);
    inputs.tcp_routes = arcs(vec![weighted::<TcpRoute>(
        "split",
        "gw2",
        &[("tls-backend", 443, 90), ("plain", 80, 10)],
    )]);
    let out = build(&config(), &inputs);

    // The HTTP route's port is closed, the weighted rule's cluster is not.
    assert!(frontend_to(&out, "demo.tls-backend.443"));
    assert_eq!(backends_of(&out, "demo.tls-backend.443"), 0);
    assert!(out
        .ir
        .l4_frontends
        .iter()
        .any(|f| f.cluster_id == "tcproute/demo/split"));
    assert_eq!(backends_of(&out, "tcproute/demo/split"), 2);
    let share = |port: u16| {
        out.ir
            .backends
            .iter()
            .find(|b| b.cluster_id == "tcproute/demo/split" && b.address.port() == port)
            .and_then(|b| b.weight)
            .expect("both references' endpoints are in the weighted cluster")
    };
    // The closed port's endpoint keeps its share: 90 to 10.
    assert_eq!(share(8443), 9 * share(8080));

    let split = parent(&out, "split");
    assert!(split.resolved_refs, "{split:?}");
    assert!(split.problems.is_empty(), "{:?}", split.problems);
    assert_eq!(
        parent(&out, "web").problems,
        vec![unsupported("btls", 443, false)]
    );
    // Only the HTTP route's Gateway: the policy closes nothing on `gw2`.
    assert_eq!(
        ancestors_of(&out, "btls"),
        vec![("demo".to_string(), "gw".to_string())]
    );

    // Without the HTTP route, the weighted rule alone concerns no Gateway, as
    // a port only layer-4 routes reach.
    inputs.http_routes = arcs(vec![]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "tcproute/demo/split"), 2);
    assert!(parent(&out, "split").problems.is_empty());
    assert!(result(&out, "btls").ancestors.is_empty());
}

/// A target that attaches to nothing is told to every Gateway whose routes
/// reach its Service, a weighted rule's through any reference with a weight:
/// the same as a single-backendRef UDPRoute to that port, whose cluster is the
/// port's own.
#[test]
fn a_weighted_layer4_rule_reaching_a_stray_target_makes_its_gateway_an_ancestor() {
    let resolver = |inputs: &mut Inputs| {
        inputs.services.push(Arc::new(from_json(json!({
            "metadata": { "name": "resolver", "namespace": "demo" },
            "spec": { "ports": [{ "name": "dns", "port": 53, "targetPort": 53, "protocol": "UDP" }] }
        }))));
        inputs.endpointslices.push(Arc::new(from_json(json!({
            "metadata": { "name": "resolver-1", "namespace": "demo",
                "labels": { "kubernetes.io/service-name": "resolver" } },
            "addressType": "IPv4",
            "ports": [{ "name": "dns", "port": 53, "protocol": "UDP" }],
            "endpoints": [{ "addresses": ["10.244.0.60"], "conditions": { "ready": true } }]
        }))));
    };
    let stray = || {
        policy(
            "btls",
            "2026-01-01T00:00:00Z",
            &[("tls-backend", Some("dns"))],
            valid_ca(),
        )
    };
    for (tls_backend_weight, reached) in [(1, true), (0, false)] {
        let mut inputs = inputs(vec![], vec![stray()]);
        resolver(&mut inputs);
        inputs.udp_routes = arcs(vec![weighted::<UdpRoute>(
            "dns",
            "gw",
            &[("tls-backend", 53, tls_backend_weight), ("resolver", 53, 1)],
        )]);
        let out = build(&config(), &inputs);
        // Nothing is closed, and the rule is not told: UDP is never closed.
        assert_eq!(
            backends_of(&out, "udproute/demo/dns"),
            if reached { 2 } else { 1 }
        );
        assert!(parent(&out, "dns").problems.is_empty());
        if !reached {
            // A drained reference sends nothing to the Service.
            assert!(result(&out, "btls").ancestors.is_empty());
            continue;
        }
        let invalid = ancestor(&out, "btls");
        assert_eq!(invalid.accepted_reason, "Invalid");
        assert!(
            invalid.accepted_message.contains("TCP traffic only")
                && invalid.accepted_message.contains("sectionName \"dns\"")
                && !invalid.accepted_message.contains("503"),
            "{}",
            invalid.accepted_message
        );
    }

    // The single-backendRef UDPRoute reads the same.
    let mut inputs = inputs(vec![], vec![stray()]);
    inputs.udp_routes = arcs(vec![dns_route("gw")]);
    let out = build(&config(), &inputs);
    assert_eq!(backends_of(&out, "demo.tls-backend.53"), 1);
    assert_eq!(ancestor(&out, "btls").accepted_reason, "Invalid");
}
