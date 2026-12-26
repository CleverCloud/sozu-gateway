//! Gateway `spec.tls`: client-certificate validation (`frontend`) and the
//! client certificate presented to backends (`backend`).
//!
//! Neither is enforced: Sōzu validates client certificates per HTTPS listener,
//! and the HTTPS listeners Gateways attach to are static and shared. An HTTPS
//! listener asked to validate client certificates is therefore refused, in
//! either mode, never served without the handshake asked for. Its CA
//! references never read `ResolvedRefs: True`: ConfigMaps are not read. HTTP
//! listeners, other Gateways and Ingresses are untouched.

use std::collections::BTreeMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use k8s_openapi::ByteString;
use serde_json::{json, Value};

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol, Inputs, Problem,
};
use sozu_gw_gateway_api::{Gateway, GatewayClass, HttpRoute, ReferenceGrant};

const CERT_A: &str = include_str!("fixtures/cert_a.pem");
const KEY_A: &str = include_str!("fixtures/key_a.pem");

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

fn gateway_class() -> GatewayClass {
    from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }))
}

fn tls_secret() -> Secret {
    let mut data = BTreeMap::new();
    data.insert(
        "tls.crt".to_string(),
        ByteString(CERT_A.as_bytes().to_vec()),
    );
    data.insert("tls.key".to_string(), ByteString(KEY_A.as_bytes().to_vec()));
    from_json(json!({
        "metadata": { "name": "app-tls", "namespace": "demo" },
        "type": "kubernetes.io/tls",
        "data": serde_json::to_value(data).unwrap()
    }))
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
        "endpoints": [{ "addresses": ["10.244.0.5"], "conditions": { "ready": true } }]
    }))
}

/// An HTTPS listener on `port` for `hostname`, serving `app-tls`.
fn https_listener(name: &str, port: u16, hostname: &str) -> Value {
    json!({
        "name": name, "protocol": "HTTPS", "port": port, "hostname": hostname,
        "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] }
    })
}

fn http_listener() -> Value {
    json!({ "name": "http", "protocol": "HTTP", "port": 80 })
}

/// Gateway `gw` in `demo` with these listeners and `spec.tls`.
fn gateway(listeners: Vec<Value>, tls: Value) -> Gateway {
    let mut spec = json!({ "gatewayClassName": "sozu", "listeners": listeners });
    if !tls.is_null() {
        spec["tls"] = tls;
    }
    from_json(json!({ "metadata": { "name": "gw", "namespace": "demo" }, "spec": spec }))
}

/// A `validation` block against `refs`, in `mode` when given.
fn validation(refs: Value, mode: Option<&str>) -> Value {
    let mut v = json!({ "caCertificateRefs": refs });
    if let Some(mode) = mode {
        v["mode"] = json!(mode);
    }
    v
}

/// The CA ConfigMap a valid configuration names, in the Gateway's namespace.
fn ca_config_map() -> Value {
    json!([{ "group": "", "kind": "ConfigMap", "name": "client-ca" }])
}

/// An HTTPRoute to `web:80` attached to every listener of `gw`, on `hostnames`.
fn route(hostnames: &[&str]) -> HttpRoute {
    from_json(json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "hostnames": hostnames,
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }))
}

/// HTTP on 80 and HTTPS on each of `https_ports`, as the chart's `exposure`
/// table would advertise them.
fn config(https_ports: &[u16]) -> BuildConfig {
    let mut exposure = vec![ExposedPort {
        name: "http".into(),
        port: 80,
        bind: 8080,
        protocol: ExposedProtocol::Http,
        transport: None,
        owner: None,
    }];
    for port in https_ports {
        exposure.push(ExposedPort {
            name: format!("https-{port}"),
            port: *port,
            bind: 10000 + port,
            protocol: ExposedProtocol::Https,
            transport: None,
            owner: None,
        });
    }
    BuildConfig {
        exposure,
        ..Default::default()
    }
}

fn build_one(cfg: &BuildConfig, gw: Gateway, hostnames: &[&str]) -> BuildOutput {
    build_with(cfg, gw, hostnames, vec![], vec![])
}

fn build_with(
    cfg: &BuildConfig,
    gw: Gateway,
    hostnames: &[&str],
    grants: Vec<ReferenceGrant>,
    ingresses: Vec<Ingress>,
) -> BuildOutput {
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class()]),
        gateways: arcs(vec![gw]),
        http_routes: arcs(vec![route(hostnames)]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret()]),
        reference_grants: arcs(grants),
        ingresses: arcs(ingresses),
        ..Default::default()
    };
    build(cfg, &inputs)
}

/// `(accepted, accepted_reason, programmed, resolved_refs, resolved_refs_reason)`
/// of the listener `name`.
fn listener(out: &BuildOutput, name: &str) -> (bool, &'static str, bool, bool, &'static str) {
    let l = out.gateways[0]
        .listeners
        .iter()
        .find(|l| l.name == name)
        .expect("listener status");
    (
        l.accepted,
        l.accepted_reason,
        l.programmed,
        l.resolved_refs,
        l.resolved_refs_reason,
    )
}

/// Hostnames with an HTTPS frontend in the IR.
fn tls_hosts(out: &BuildOutput) -> Vec<&str> {
    let mut hosts: Vec<&str> = out
        .ir
        .frontends
        .iter()
        .filter(|f| f.tls)
        .map(|f| f.hostname.as_str())
        .collect();
    hosts.sort();
    hosts.dedup();
    hosts
}

const SERVED: (bool, &str, bool, bool, &str) = (true, "Accepted", true, true, "ResolvedRefs");

/// Refused for the validation, its CA ConfigMap never read.
const REFUSED: (bool, &str, bool, bool, &str) = (
    false,
    "UnsupportedValue",
    false,
    false,
    "CACertificateRefNotResolved",
);

#[test]
fn required_client_validation_refuses_the_https_listener_and_nothing_else() {
    let gw = gateway(
        vec![
            http_listener(),
            https_listener("https", 443, "app.example.com"),
        ],
        json!({ "frontend": { "default": { "validation": validation(ca_config_map(), None) } } }),
    );
    let out = build_one(&config(&[443]), gw, &["app.example.com"]);

    // Served without the check, every client would reach what its owner shut
    // them out of: the listener is refused, its certificate never loaded, and
    // the ConfigMap it names, never read, is not taken for a resolved one.
    assert_eq!(listener(&out, "https"), REFUSED);
    assert!(tls_hosts(&out).is_empty(), "no HTTPS frontend");
    assert!(out.ir.certificates.is_empty(), "no certificate loaded");
    // The HTTP listener is no business of client-certificate validation.
    assert_eq!(listener(&out, "http"), SERVED);
    assert!(out
        .ir
        .frontends
        .iter()
        .any(|f| !f.tls && f.hostname == "app.example.com"));

    let gateway = &out.gateways[0];
    assert!(gateway.accepted);
    assert_eq!(gateway.accepted_reason, "ListenersNotValid");
    assert!(gateway.programmed);
    assert!(!gateway.insecure_frontend_validation);
    assert_eq!(
        gateway.problems,
        [
            Problem::CACertificateRefNotResolved {
                listener: "https".into(),
                reference: "core/ConfigMap demo/client-ca".into(),
            },
            Problem::ClientCertificateValidationUnsupported {
                listener: "https".into(),
                port: 443,
                insecure_fallback: false,
            }
        ]
    );
    // The route binds to the HTTP listener only.
    let attached: BTreeMap<&str, i32> = gateway
        .listeners
        .iter()
        .map(|l| (l.name.as_str(), l.attached_routes))
        .collect();
    assert_eq!(attached, BTreeMap::from([("http", 1), ("https", 0)]));
    assert!(out.routes[0].parents[0].accepted);
}

#[test]
fn a_gateway_whose_only_listener_is_refused_is_not_accepted() {
    let gw = gateway(
        vec![https_listener("https", 443, "app.example.com")],
        json!({ "frontend": { "default": { "validation":
            validation(ca_config_map(), Some("AllowValidOnly")) } } }),
    );
    let out = build_one(&config(&[443]), gw, &["app.example.com"]);
    let gateway = &out.gateways[0];
    assert!(!gateway.accepted);
    assert_eq!(gateway.accepted_reason, "ListenersNotValid");
    assert!(!gateway.programmed);
    assert!(out.ir.frontends.is_empty());
    assert!(out.ir.certificates.is_empty());
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "NotAllowedByListeners");
}

#[test]
fn a_mode_this_build_does_not_know_is_read_as_the_one_that_refuses() {
    let gw = gateway(
        vec![https_listener("https", 443, "app.example.com")],
        json!({ "frontend": { "default": { "validation":
            validation(ca_config_map(), Some("AllowSomethingNewer")) } } }),
    );
    let out = build_one(&config(&[443]), gw, &["app.example.com"]);
    assert_eq!(listener(&out, "https"), REFUSED);
    assert!(!out.gateways[0].insecure_frontend_validation);
    assert!(tls_hosts(&out).is_empty());
}

#[test]
fn a_per_port_entry_replaces_the_default_for_its_port_only() {
    let cfg = config(&[443, 8443]);
    let listeners = || {
        vec![
            http_listener(),
            https_listener("https", 443, "a.example.com"),
            https_listener("https-alt", 8443, "b.example.com"),
        ]
    };
    let hostnames = ["a.example.com", "b.example.com"];

    // No default validation; one for 8443, and one for 80, which no HTTPS
    // listener uses.
    let out = build_one(
        &cfg,
        gateway(
            listeners(),
            json!({ "frontend": {
                "default": {},
                "perPort": [
                    { "port": 8443, "tls": { "validation": validation(ca_config_map(), None) } },
                    { "port": 80, "tls": { "validation": validation(ca_config_map(), None) } }
                ]
            } }),
        ),
        &hostnames,
    );
    assert_eq!(listener(&out, "https"), SERVED);
    assert_eq!(listener(&out, "https-alt"), REFUSED);
    assert_eq!(listener(&out, "http"), SERVED);
    assert_eq!(tls_hosts(&out), ["a.example.com"]);

    // A default for every HTTPS port, and an entry for 443 without one: that
    // port asks for no validation.
    let out = build_one(
        &cfg,
        gateway(
            listeners(),
            json!({ "frontend": {
                "default": { "validation": validation(ca_config_map(), None) },
                "perPort": [{ "port": 443, "tls": {} }]
            } }),
        ),
        &hostnames,
    );
    assert_eq!(listener(&out, "https"), SERVED);
    assert_eq!(listener(&out, "https-alt"), REFUSED);
    assert_eq!(tls_hosts(&out), ["a.example.com"]);
}

#[test]
fn ca_references_invalid_on_their_face_get_the_reasons_the_gateway_api_names() {
    // The shape of the Gateway API's own GatewayInvalidFrontendClientCertificateValidation.
    let cfg = config(&[443, 6443, 7443, 8443]);
    let gw = gateway(
        vec![
            https_listener("https", 443, "a.example.com"),
            https_listener("https-grant-missing", 6443, "b.example.com"),
            https_listener("https-granted", 7443, "c.example.com"),
            https_listener("https-invalid-kind", 8443, "d.example.com"),
        ],
        json!({ "frontend": {
            "default": { "validation": validation(json!([
                { "group": "", "kind": "ConfigMap", "name": "client-ca" },
                { "group": "", "kind": "Service", "name": "client-ca" }
            ]), None) },
            "perPort": [
                { "port": 6443, "tls": { "validation": validation(json!([
                    { "group": "", "kind": "ConfigMap", "name": "ca", "namespace": "other" }
                ]), None) } },
                { "port": 7443, "tls": { "validation": validation(json!([
                    { "group": "", "kind": "ConfigMap", "name": "ca", "namespace": "granted" }
                ]), None) } },
                { "port": 8443, "tls": { "validation": validation(json!([
                    { "group": "", "kind": "Service", "name": "web" },
                    { "group": "certificates.k8s.io", "kind": "ClusterTrustBundle", "name": "ca" }
                ]), Some("AllowInsecureFallback")) } }
            ]
        } }),
    );
    let grant: ReferenceGrant = from_json(json!({
        "metadata": { "name": "ca", "namespace": "granted" },
        "spec": {
            "from": [{ "group": "gateway.networking.k8s.io", "kind": "Gateway", "namespace": "demo" }],
            "to": [{ "group": "", "kind": "ConfigMap" }]
        }
    }));
    let out = build_with(
        &cfg,
        gw,
        &[
            "a.example.com",
            "b.example.com",
            "c.example.com",
            "d.example.com",
        ],
        vec![grant],
        vec![],
    );

    // One invalid reference beside one that may resolve: the Gateway API's
    // reason for the invalid one, whatever the order, and the validation,
    // which cannot be enforced, refuses the listener.
    assert_eq!(
        listener(&out, "https"),
        (
            false,
            "UnsupportedValue",
            false,
            false,
            "InvalidCACertificateKind"
        )
    );
    // Every reference invalid: refused whatever the mode, fallback included.
    assert_eq!(
        listener(&out, "https-grant-missing"),
        (
            false,
            "NoValidCACertificate",
            false,
            false,
            "RefNotPermitted"
        )
    );
    assert_eq!(
        listener(&out, "https-invalid-kind"),
        (
            false,
            "NoValidCACertificate",
            false,
            false,
            "InvalidCACertificateKind"
        )
    );
    // A ReferenceGrant opens the other namespace, but the ConfigMap is not
    // read, and the validation itself is still not enforced.
    assert_eq!(listener(&out, "https-granted"), REFUSED);
    assert!(tls_hosts(&out).is_empty());
    assert!(out.ir.certificates.is_empty());

    let problems = &out.gateways[0].problems;
    assert!(problems.contains(&Problem::CACertificateRefInvalid {
        listener: "https-grant-missing".into(),
        reference: "core/ConfigMap other/ca".into(),
        reason: "RefNotPermitted",
    }));
    assert!(problems.contains(&Problem::CACertificateRefInvalid {
        listener: "https-invalid-kind".into(),
        reference: "certificates.k8s.io/ClusterTrustBundle demo/ca".into(),
        reason: "InvalidCACertificateKind",
    }));
    assert!(problems.contains(&Problem::NoValidCACertificate {
        listener: "https-invalid-kind".into(),
    }));
    assert!(problems.contains(&Problem::CACertificateRefNotResolved {
        listener: "https-granted".into(),
        reference: "core/ConfigMap granted/ca".into(),
    }));
    // Every refused listener is told that validation is not supported, so
    // fixing its references is not mistaken for a way to serve it.
    for name in [
        "https",
        "https-grant-missing",
        "https-granted",
        "https-invalid-kind",
    ] {
        assert!(problems.iter().any(|p| matches!(p,
            Problem::ClientCertificateValidationUnsupported { listener, .. } if listener == name)));
    }
    // Every problem names its listener, so it reaches that listener's status.
    assert!(problems.iter().all(|p| p.listener().is_some()));
    // The 8443 entry selects the fallback, whatever became of its listener.
    assert!(out.gateways[0].insecure_frontend_validation);
}

#[test]
fn a_listener_refused_for_its_port_or_hostname_still_reports_its_ca_references() {
    // 8443 and 9443 are not advertised, and `xn--a.example.com` fails IDNA:
    // each listener is refused before its validation is looked at. Its CA
    // references must still never read resolved, and when every one is
    // invalid, the listener reads `NoValidCACertificate`, as the Gateway API
    // requires; otherwise the earlier refusal keeps its reason.
    let cfg = config(&[443, 6443]);
    let invalid_kind = || json!([{ "group": "", "kind": "Service", "name": "web" }]);
    let gw = gateway(
        vec![
            https_listener("port-unread", 8443, "a.example.com"),
            https_listener("port-invalid", 9443, "b.example.com"),
            https_listener("host-unread", 443, "xn--a.example.com"),
            https_listener("host-invalid", 6443, "xn--a.example.com"),
        ],
        json!({ "frontend": {
            "default": { "validation": validation(ca_config_map(), None) },
            "perPort": [
                { "port": 9443, "tls": { "validation": validation(invalid_kind(), None) } },
                { "port": 6443, "tls": { "validation":
                    validation(invalid_kind(), Some("AllowInsecureFallback")) } }
            ]
        } }),
    );
    let out = build_one(&cfg, gw, &["a.example.com", "b.example.com"]);

    assert_eq!(
        listener(&out, "port-unread"),
        (
            false,
            "PortUnavailable",
            false,
            false,
            "CACertificateRefNotResolved"
        )
    );
    assert_eq!(
        listener(&out, "port-invalid"),
        (
            false,
            "NoValidCACertificate",
            false,
            false,
            "InvalidCACertificateKind"
        )
    );
    assert_eq!(listener(&out, "host-unread"), REFUSED);
    assert_eq!(
        listener(&out, "host-invalid"),
        (
            false,
            "NoValidCACertificate",
            false,
            false,
            "InvalidCACertificateKind"
        )
    );
    assert!(tls_hosts(&out).is_empty());
    assert!(out.ir.certificates.is_empty());

    // Each listener is told every reason it is not served, its own refusal
    // first, so fixing the port or the hostname is not mistaken for a way to
    // serve it.
    let problems = &out.gateways[0].problems;
    let of = |name: &str| -> Vec<&'static str> {
        problems
            .iter()
            .filter(|p| p.listener() == Some(name))
            .map(Problem::reason)
            .collect()
    };
    assert_eq!(
        of("port-unread"),
        [
            "PortNotExposed",
            "CACertificateRefNotResolved",
            "ClientCertificateValidationUnsupported"
        ]
    );
    assert_eq!(
        of("port-invalid"),
        [
            "PortNotExposed",
            "CACertificateRefInvalid",
            "ClientCertificateValidationUnsupported",
            "NoValidCACertificate"
        ]
    );
    assert_eq!(
        of("host-unread"),
        [
            "InvalidHostname",
            "CACertificateRefNotResolved",
            "ClientCertificateValidationUnsupported"
        ]
    );
    assert_eq!(
        of("host-invalid"),
        [
            "InvalidHostname",
            "CACertificateRefInvalid",
            "ClientCertificateValidationUnsupported",
            "NoValidCACertificate"
        ]
    );
    assert!(
        problems.contains(&Problem::ClientCertificateValidationUnsupported {
            listener: "host-invalid".into(),
            port: 6443,
            insecure_fallback: true,
        })
    );
}

#[test]
fn insecure_fallback_is_refused_too() {
    let gw = gateway(
        vec![
            http_listener(),
            https_listener("https", 443, "app.example.com"),
        ],
        json!({ "frontend": { "default": { "validation":
            validation(ca_config_map(), Some("AllowInsecureFallback")) } } }),
    );
    let out = build_one(&config(&[443]), gw, &["app.example.com"]);

    // The mode asks for a client certificate and admits a client whatever it
    // presents. Sōzu cannot request one without refusing one it cannot
    // verify, and serving the listener without the request is not that
    // handshake: refused, like `AllowValidOnly`.
    assert_eq!(listener(&out, "https"), REFUSED);
    assert!(tls_hosts(&out).is_empty());
    assert!(out.ir.certificates.is_empty());
    assert_eq!(listener(&out, "http"), SERVED);
    let gateway = &out.gateways[0];
    // The configuration selects the fallback, which the Gateway API's own
    // condition says, whatever became of the listener.
    assert!(gateway.insecure_frontend_validation);
    assert_eq!(gateway.accepted_reason, "ListenersNotValid");
    assert_eq!(
        gateway.problems,
        [
            Problem::CACertificateRefNotResolved {
                listener: "https".into(),
                reference: "core/ConfigMap demo/client-ca".into(),
            },
            Problem::ClientCertificateValidationUnsupported {
                listener: "https".into(),
                port: 443,
                insecure_fallback: true,
            }
        ]
    );
}

#[test]
fn a_backend_client_certificate_is_reported_and_changes_nothing_served() {
    // Only a BackendTLSPolicy would make the Gateway open TLS to a backend
    // and present this certificate; Sōzu never does. The Gateway API keeps
    // such a Gateway accepted, even on an invalid reference.
    let gw = gateway(
        vec![
            http_listener(),
            https_listener("https", 443, "app.example.com"),
        ],
        json!({ "backend": { "clientCertificateRef": { "name": "client-cert" } } }),
    );
    let out = build_one(&config(&[443]), gw, &["app.example.com"]);
    let gateway = &out.gateways[0];
    assert!(gateway.accepted);
    assert_eq!(gateway.accepted_reason, "Accepted");
    assert_eq!(listener(&out, "https"), SERVED);
    assert_eq!(listener(&out, "http"), SERVED);
    assert_eq!(
        gateway.problems,
        [Problem::GatewaySpecUnsupported {
            field: "spec.tls.backend"
        }]
    );
    assert!(!gateway.insecure_frontend_validation);
    assert_eq!(tls_hosts(&out), ["app.example.com"]);
}

#[test]
fn an_ingress_on_the_same_https_listener_is_untouched() {
    let ingress: Ingress = from_json(json!({
        "metadata": { "name": "ing", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "tls": [{ "hosts": ["ing.example.com"], "secretName": "app-tls" }],
            "rules": [{ "host": "ing.example.com", "http": { "paths": [{
                "path": "/", "pathType": "Prefix",
                "backend": { "service": { "name": "web", "port": { "number": 80 } } }
            }] } }]
        }
    }));
    let gw = gateway(
        vec![https_listener("https", 443, "app.example.com")],
        json!({ "frontend": { "default": { "validation": validation(ca_config_map(), None) } } }),
    );
    let out = build_with(
        &config(&[443]),
        gw,
        &["app.example.com"],
        vec![],
        vec![ingress],
    );
    assert_eq!(listener(&out, "https"), REFUSED);
    assert_eq!(tls_hosts(&out), ["ing.example.com"]);
    assert_eq!(out.ir.certificates.len(), 1);
    assert_eq!(out.ir.certificates[0].names, ["ing.example.com"]);
    // The fixture certificate names app.example.com; nothing else is told.
    assert_eq!(
        out.results[0].problems,
        [Problem::CertificateHostMismatch {
            secret: "app-tls".into(),
            hosts: vec!["ing.example.com".into()],
        }]
    );
}

#[test]
fn messages_stay_within_an_event_note_whatever_the_names() {
    // Event notes over 1 kB are refused, and a refused one is never retried.
    let long = |c: char, n: usize| std::iter::repeat_n(c, n).collect::<String>();
    let listener = long('l', 253);
    let problems = [
        Problem::ClientCertificateValidationUnsupported {
            listener: listener.clone(),
            port: 65535,
            insecure_fallback: false,
        },
        Problem::ClientCertificateValidationUnsupported {
            listener: listener.clone(),
            port: 65535,
            insecure_fallback: true,
        },
        Problem::CACertificateRefInvalid {
            listener: listener.clone(),
            reference: format!(
                "{}/{} {}/{}",
                long('g', 253),
                long('K', 63),
                long('n', 63),
                long('c', 253)
            ),
            reason: "InvalidCACertificateKind",
        },
        Problem::CACertificateRefNotResolved {
            listener: listener.clone(),
            reference: format!("core/ConfigMap {}/{}", long('n', 63), long('c', 253)),
        },
        Problem::NoValidCACertificate { listener },
    ];
    for problem in problems {
        let message = problem.to_string();
        assert!(message.len() <= 900, "{} bytes", message.len());
    }
}

/// The objects one tenant needs to serve `hostname` over HTTPS from its own
/// Service, in `ns`, created at `created`.
fn tenant(
    ns: &str,
    created: &str,
    hostname: &str,
    tls: Value,
) -> (Gateway, HttpRoute, Service, EndpointSlice, Secret) {
    let mut spec = json!({
        "gatewayClassName": "sozu",
        "listeners": [https_listener("https", 443, hostname)]
    });
    if !tls.is_null() {
        spec["tls"] = tls;
    }
    let gw: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": ns, "creationTimestamp": created },
        "spec": spec
    }));
    let mut route = serde_json::to_value(route(&[hostname])).unwrap();
    route["metadata"]["namespace"] = json!(ns);
    route["metadata"]["creationTimestamp"] = json!(created);
    let in_ns = |object: Value| {
        let mut object = object;
        object["metadata"]["namespace"] = json!(ns);
        object
    };
    (
        gw,
        from_json(route),
        from_json(in_ns(serde_json::to_value(web_service()).unwrap())),
        from_json(in_ns(serde_json::to_value(web_slice()).unwrap())),
        from_json(in_ns(serde_json::to_value(tls_secret()).unwrap())),
    )
}

/// `app.example.com` from Gateway `a/gw` (2020), beside `b/gw` (2021) serving
/// `b_hostname`, `a` under `a_tls`: the HTTPS frontends as (hostname,
/// cluster), and the SNI names of the certificates loaded.
fn shared_listener(a_tls: Value, b_hostname: &str) -> (Vec<(String, String)>, Vec<String>) {
    let (gw_a, route_a, svc_a, slice_a, secret_a) =
        tenant("a", "2020-01-01T00:00:00Z", "app.example.com", a_tls);
    let (gw_b, route_b, svc_b, slice_b, secret_b) =
        tenant("b", "2021-01-01T00:00:00Z", b_hostname, Value::Null);
    let inputs = Inputs {
        gateway_classes: arcs(vec![gateway_class()]),
        gateways: arcs(vec![gw_a, gw_b]),
        http_routes: arcs(vec![route_a, route_b]),
        services: arcs(vec![svc_a, svc_b]),
        endpointslices: arcs(vec![slice_a, slice_b]),
        secrets: arcs(vec![secret_a, secret_b]),
        ..Default::default()
    };
    let out = build(&config(&[443]), &inputs);
    let mut served: Vec<(String, String)> = out
        .ir
        .frontends
        .iter()
        .filter(|f| f.tls)
        .map(|f| (f.hostname.clone(), f.cluster_id.clone().unwrap_or_default()))
        .collect();
    served.sort();
    let mut names: Vec<String> = out
        .ir
        .certificates
        .iter()
        .flat_map(|c| c.names.iter().cloned())
        .collect();
    names.sort();
    (served, names)
}

fn required_validation() -> Value {
    json!({ "frontend": { "default": { "validation": validation(ca_config_map(), None) } } })
}

fn pair(hostname: &str, cluster: &str) -> (String, String) {
    (hostname.to_string(), cluster.to_string())
}

#[test]
fn a_refused_listener_leaves_its_hostname_to_another_claimant_on_the_shared_listener() {
    // Gateway `a/gw` is older than `b/gw`, and both serve app.example.com on
    // the shared HTTPS listener. Route keys and SNI names go to the oldest
    // claimant still programmed: once `a`'s listener is refused, it holds
    // neither, and `b`'s backend answers the name — as it would if `a` were
    // deleted, or refused for any other reason. Documented in UPGRADING.md.
    assert_eq!(
        shared_listener(Value::Null, "app.example.com"),
        (
            vec![pair("app.example.com", "a.web.80")],
            vec!["app.example.com".to_string()]
        )
    );
    assert_eq!(
        shared_listener(required_validation(), "app.example.com"),
        (
            vec![pair("app.example.com", "b.web.80")],
            vec!["app.example.com".to_string()]
        )
    );
}

#[test]
fn a_refused_listener_leaves_its_hostname_to_a_covering_wildcard() {
    // `b` serves `*.example.com`. Once `a`'s listener is refused, no route
    // and no SNI name remain for app.example.com itself, and Sōzu passes a
    // request for it to the covering wildcard host, under `b`'s certificate:
    // the refusal reserves nothing. Documented in UPGRADING.md.
    assert_eq!(
        shared_listener(Value::Null, "*.example.com"),
        (
            vec![
                pair("*.example.com", "b.web.80"),
                pair("app.example.com", "a.web.80")
            ],
            vec!["*.example.com".to_string(), "app.example.com".to_string()]
        )
    );
    assert_eq!(
        shared_listener(required_validation(), "*.example.com"),
        (
            vec![pair("*.example.com", "b.web.80")],
            vec!["*.example.com".to_string()]
        )
    );
}

/// An HTTPRoute to `web:80` attached to every listener of `gw`: without a
/// `hostnames` field when `hostnames` is `None`.
fn route_with(hostnames: Option<&[&str]>) -> HttpRoute {
    let mut route = serde_json::to_value(route(&[])).unwrap();
    match hostnames {
        Some(hostnames) => route["spec"]["hostnames"] = json!(hostnames),
        None => {
            route["spec"].as_object_mut().unwrap().remove("hostnames");
        }
    }
    from_json(route)
}

#[test]
fn a_refused_listener_stays_refused_whatever_hostnames_its_routes_name() {
    // A wildcard HTTPS listener and a hostname-less one, both refused for the
    // validation, beside a hostname-less HTTP listener. No hostname a route
    // names — none, an empty list (which attaches like none), the listener's
    // own wildcard, a name under it, or a name several labels under it, which
    // the listener's certificate could not cover — binds the route to either
    // HTTPS listener or programs an HTTPS frontend: a refused listener is no
    // binding target, so the hostname intersection and the certificate check
    // are never asked of it, and the route serves over HTTP alone.
    let cfg = config(&[443, 8443]);
    let listeners = || {
        vec![
            http_listener(),
            https_listener("wild", 443, "*.example.com"),
            json!({
                "name": "bare", "protocol": "HTTPS", "port": 8443,
                "tls": { "mode": "Terminate", "certificateRefs": [{ "name": "app-tls" }] }
            }),
        ]
    };
    let cases: [Option<&[&str]>; 5] = [
        None,
        Some(&[]),
        Some(&["*.example.com"]),
        Some(&["app.example.com"]),
        Some(&["deep.app.example.com"]),
    ];
    let build_case = |hostnames: Option<&[&str]>, tls: Value| {
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class()]),
            gateways: arcs(vec![gateway(listeners(), tls)]),
            http_routes: arcs(vec![route_with(hostnames)]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            secrets: arcs(vec![tls_secret()]),
            ..Default::default()
        };
        build(&cfg, &inputs)
    };
    for hostnames in cases {
        // Without the validation, every one of these reaches an HTTPS
        // listener: served there, or withheld there for want of a certificate.
        let out = build_case(hostnames, Value::Null);
        assert_eq!(listener(&out, "wild"), SERVED, "{hostnames:?}");
        assert_eq!(listener(&out, "bare"), SERVED, "{hostnames:?}");
        assert!(
            !tls_hosts(&out).is_empty()
                || out.routes[0].parents[0].problems.iter().any(|p| matches!(p,
                    Problem::HostnameWithoutCertificate { listener, .. } if listener == "wild")),
            "{hostnames:?}"
        );

        let out = build_case(hostnames, required_validation());
        assert_eq!(listener(&out, "wild"), REFUSED, "{hostnames:?}");
        assert_eq!(listener(&out, "bare"), REFUSED, "{hostnames:?}");
        assert_eq!(listener(&out, "http"), SERVED, "{hostnames:?}");
        assert!(tls_hosts(&out).is_empty(), "{hostnames:?}");
        assert!(out.ir.certificates.is_empty(), "{hostnames:?}");
        assert!(out.ir.frontends.iter().any(|f| !f.tls), "{hostnames:?}");
        let attached: BTreeMap<&str, i32> = out.gateways[0]
            .listeners
            .iter()
            .map(|l| (l.name.as_str(), l.attached_routes))
            .collect();
        assert_eq!(
            attached,
            BTreeMap::from([("bare", 0), ("http", 1), ("wild", 0)]),
            "{hostnames:?}"
        );
        let parent = &out.routes[0].parents[0];
        assert!(parent.accepted, "{hostnames:?}");
        assert!(
            parent.problems.is_empty(),
            "{hostnames:?}: {:?}",
            parent.problems
        );
    }
}

#[test]
fn a_refused_listener_lends_no_certificate_to_another_listeners_deep_names() {
    // `b`'s HTTPS listener is `*.example.com`, and its route names
    // `x.app.example.com`, two labels under it: beyond `b`'s certificate, the
    // name is served only when another certificate at the same bind is
    // registered for it. `a`'s listener `*.app.example.com` would be that
    // certificate. Once `a`'s listener is refused for the validation, its
    // certificate is not loaded, so Sōzu would answer the name with its
    // default certificate: `b`'s name is withheld and reported, as if `a`
    // were gone, rather than served on a certificate Sōzu does not hold.
    let build_pair = |a_tls: Value| {
        let (gw_a, route_a, svc_a, slice_a, secret_a) =
            tenant("a", "2020-01-01T00:00:00Z", "*.app.example.com", a_tls);
        let (gw_b, route_b, svc_b, slice_b, secret_b) =
            tenant("b", "2021-01-01T00:00:00Z", "*.example.com", Value::Null);
        let mut route_b = serde_json::to_value(route_b).unwrap();
        route_b["spec"]["hostnames"] = json!(["x.app.example.com"]);
        let inputs = Inputs {
            gateway_classes: arcs(vec![gateway_class()]),
            gateways: arcs(vec![gw_a, gw_b]),
            http_routes: arcs(vec![route_a, from_json(route_b)]),
            services: arcs(vec![svc_a, svc_b]),
            endpointslices: arcs(vec![slice_a, slice_b]),
            secrets: arcs(vec![secret_a, secret_b]),
            ..Default::default()
        };
        build(&config(&[443]), &inputs)
    };
    let served = |out: &BuildOutput| {
        let mut served: Vec<(String, String)> = out
            .ir
            .frontends
            .iter()
            .filter(|f| f.tls)
            .map(|f| (f.hostname.clone(), f.cluster_id.clone().unwrap_or_default()))
            .collect();
        served.sort();
        served
    };
    let route_b = |out: &BuildOutput| {
        out.routes
            .iter()
            .find(|r| r.namespace == "b")
            .expect("b's route")
            .parents[0]
            .clone()
    };

    let out = build_pair(Value::Null);
    assert_eq!(
        served(&out),
        [
            pair("*.app.example.com", "a.web.80"),
            pair("x.app.example.com", "b.web.80")
        ]
    );
    assert!(route_b(&out).accepted);

    let out = build_pair(required_validation());
    assert!(served(&out).is_empty(), "{:?}", served(&out));
    let parent = route_b(&out);
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "HostnameWithoutCertificate");
    assert_eq!(
        parent.problems,
        [Problem::HostnameWithoutCertificate {
            hostname: "x.app.example.com".into(),
            listener: "https".into(),
        }]
    );
    let names: Vec<&str> = out
        .ir
        .certificates
        .iter()
        .flat_map(|c| c.names.iter().map(String::as_str))
        .collect();
    assert_eq!(names, ["*.example.com"]);
}
