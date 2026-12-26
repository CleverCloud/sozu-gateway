//! Golden + behavioural tests for the Builder (K8s objects -> IR).

use std::collections::BTreeMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::ByteString;
use serde_json::json;

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol, Inputs, Problem, RouteHolder,
};
use sozu_gw_ir as ir;

const CERT_A: &str = include_str!("fixtures/cert_a.pem");
const KEY_A: &str = include_str!("fixtures/key_a.pem");
// An RSA pair for `other.example.com` (key_a is ECDSA P-256), so the key
// loader is exercised on both algorithms and the pairing check has a key that
// parses but belongs to another certificate.
const CERT_B: &str = include_str!("fixtures/cert_b.pem");
const KEY_B: &str = include_str!("fixtures/key_b.pem");
/// SANs `*`, `*.org` and `*.wildcard.org`, and no SAN at all (CN
/// `cn-only.example.org`), both on `key_a`.
const CERT_WILDCARDS: &str = include_str!("fixtures/cert_gateway.pem");
const CERT_CN_ONLY: &str = include_str!("fixtures/cert_cn_only.pem");
/// An X509**v1** self-signed certificate (no extensions), its key and,
/// separately, a key that does not match it. webpki refuses to parse a v1
/// leaf, and Sōzu 2.3.2 pairs through webpki, so it refuses both pairs.
const CERT_V1: &str = include_str!("fixtures/cert_v1.pem");
const KEY_V1_MATCH: &str = include_str!("fixtures/key_v1_match.pem");
const KEY_V1_OTHER: &str = include_str!("fixtures/key_v1_other.pem");
/// `cert_a`'s key again, but the certificate carries the public point in
/// **compressed** form (`03` prefix; `openssl ec -conv_form compressed`).
/// ring derives only the uncompressed `04` form from the key, so Sōzu 2.3.2's
/// byte comparison of the two SubjectPublicKeyInfos refuses this leaf.
const CERT_A_COMPRESSED: &str = include_str!("fixtures/cert_a_compressed.pem");
/// Three leaves Sōzu 2.3.2 refuses with their own key, each for another reason
/// `CertifiedKey::keys_match` gives: `cert_b` re-encoded with RSA parameters
/// absent instead of `NULL` (the SubjectPublicKeyInfo ring derives from the key
/// differs byte-wise), `cert_b` with the outer signatureAlgorithm no longer
/// equal to the signed one (webpki: `SignatureAlgorithmMismatch`), and a
/// `cert_a`-keyed leaf carrying an unknown critical extension (webpki refuses
/// to parse it). Sōzu 2.2.1 served all three.
const CERT_B_RSA_SPKI_WITHOUT_NULL: &str =
    include_str!("fixtures/cert_b_rsa_spki_without_null.pem");
const CERT_B_SIGALG_MISMATCH: &str = include_str!("fixtures/cert_b_sigalg_mismatch.pem");
const CERT_A_UNKNOWN_CRITICAL_EXTENSION: &str =
    include_str!("fixtures/cert_a_unknown_critical_extension.pem");

fn from_json<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

/// Wrap plain objects in the `Arc`s `Inputs` borrows (the controller passes
/// its reflector-cache `Arc`s straight through).
fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

fn tls_secret(ns: &str, name: &str, crt: &str, key: &str) -> Secret {
    let mut data = BTreeMap::new();
    data.insert("tls.crt".to_string(), ByteString(crt.as_bytes().to_vec()));
    data.insert("tls.key".to_string(), ByteString(key.as_bytes().to_vec()));
    Secret {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(ns.to_string()),
            ..Default::default()
        },
        data: Some(data),
        type_: Some("kubernetes.io/tls".to_string()),
        ..Default::default()
    }
}

/// Service `web` in `demo`: port 80 (name "http") -> targetPort 8080.
fn web_service() -> Service {
    from_json(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }))
}

/// EndpointSlice for `web` with two ready endpoints + one not-ready (excluded).
fn web_slice() -> EndpointSlice {
    from_json(json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": {
            "name": "web-abc", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "web" }
        },
        "addressType": "IPv4",
        "ports": [{ "name": "http", "port": 8080 }],
        "endpoints": [
            { "addresses": ["10.244.0.5"], "conditions": { "ready": true } },
            { "addresses": ["10.244.0.6"], "conditions": { "ready": true } },
            { "addresses": ["10.244.0.7"], "conditions": { "ready": false } }
        ]
    }))
}

fn ingress_tls() -> Ingress {
    from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        // The uid is carried into the Event reference, so pin a real one here
        // rather than let the snapshot record `null` and assert nothing.
        "metadata": { "name": "web", "namespace": "demo",
            "uid": "11111111-1111-1111-1111-111111111111" },
        "spec": {
            "ingressClassName": "sozu",
            "tls": [{ "hosts": ["app.example.com"], "secretName": "app-tls" }],
            "rules": [{
                "host": "app.example.com",
                "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }))
}

/// Two Secrets carry the same leaf, one with an intermediate and one without,
/// for two Ingresses. Sōzu serves one chain per certificate: the fuller one,
/// whatever order the objects are read in — a read order that decided it
/// would replace the certificate whenever the order changed.
#[test]
fn secrets_sharing_a_leaf_serve_the_fuller_chain_whatever_the_read_order() {
    let ingress = |name: &str, host: &str, secret: &str| -> Ingress {
        from_json(json!({
            "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
            "metadata": { "name": name, "namespace": "demo" },
            "spec": {
                "ingressClassName": "sozu",
                "tls": [{ "hosts": [host], "secretName": secret }],
                "rules": [{
                    "host": host,
                    "http": { "paths": [
                        { "path": "/", "pathType": "Prefix",
                          "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                    ]}
                }]
            }
        }))
    };
    let chained = format!("{CERT_A}{CERT_B}");
    let secrets = vec![
        tls_secret("demo", "chained", &chained, KEY_A),
        tls_secret("demo", "bare", CERT_A, KEY_A),
    ];
    let ingresses = vec![
        ingress("one", "app.example.com", "chained"),
        ingress("two", "www.example.com", "bare"),
    ];
    let build_from = |ingresses: Vec<Ingress>, secrets: Vec<Secret>| {
        build(
            &BuildConfig::default(),
            &Inputs {
                ingresses: arcs(ingresses),
                services: arcs(vec![web_service()]),
                endpointslices: arcs(vec![web_slice()]),
                secrets: arcs(secrets),
                ..Default::default()
            },
        )
    };
    let forward = build_from(ingresses.clone(), secrets.clone());
    let reversed = build_from(
        ingresses.into_iter().rev().collect(),
        secrets.into_iter().rev().collect(),
    );

    assert_eq!(
        forward.ir.certificates.len(),
        1,
        "one leaf, one certificate"
    );
    assert_eq!(forward.ir.certificates, reversed.ir.certificates);
    assert_eq!(
        forward.ir.certificates[0].chain.len(),
        1,
        "the intermediate is served"
    );
    assert_eq!(
        forward.ir.certificates[0].names,
        ["app.example.com", "www.example.com"]
    );
    assert!(sozu_gw_translator::reconcile(&forward.ir, &reversed.ir)
        .expect("reconcile")
        .is_empty());
}

#[test]
fn happy_path_http_and_tls() {
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    // The source object's uid reaches the result, which is what lets an Event
    // reference its owner the way `kubectl describe` looks it up.
    assert_eq!(
        out.results[0].uid.as_deref(),
        Some("11111111-1111-1111-1111-111111111111")
    );

    // 1 cluster, 2 ready backends, http + https frontends, 1 cert, accepted clean.
    assert_eq!(out.ir.clusters.len(), 1);
    assert_eq!(out.ir.backends.len(), 2);
    assert_eq!(out.ir.frontends.len(), 2);
    assert_eq!(out.ir.certificates.len(), 1);
    assert_eq!(out.results.len(), 1);
    assert!(out.results[0].problems.is_empty(), "{:?}", out.results[0]);

    insta::assert_json_snapshot!(out);
}

#[test]
fn ignores_other_ingress_class() {
    let mut ing: Ingress = ingress_tls();
    ing.spec.as_mut().unwrap().ingress_class_name = Some("nginx".to_string());
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(out.ir.clusters.is_empty());
    assert!(
        out.results.is_empty(),
        "non-ours ingress must not appear in results"
    );
}

/// An IngressClass with our name that names another controller takes every
/// Ingress away, however it selects the class: the field, the legacy
/// annotation, or no class at all under the default-class annotation. Each is
/// served otherwise, a class without an object included.
#[test]
fn an_ingress_class_of_another_controller_serves_no_ingress() {
    let by_field = ingress_tls();
    let mut classless = ingress_tls();
    classless.spec.as_mut().unwrap().ingress_class_name = None;
    let mut by_annotation = classless.clone();
    by_annotation.metadata.annotations = Some(BTreeMap::from([(
        "kubernetes.io/ingress.class".to_string(),
        "sozu".to_string(),
    )]));

    // Only the class-less Ingress leans on the default class: the two that
    // name the class must be selected, and refused, without it.
    for (selected_by, ingress, class_is_default) in [
        ("ingressClassName", by_field, false),
        ("annotation", by_annotation, false),
        ("default class", classless, true),
    ] {
        let inputs = Inputs {
            ingresses: arcs(vec![ingress]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
            ..Default::default()
        };
        let build_when = |class_is_foreign| {
            let cfg = BuildConfig {
                class_is_default,
                class_is_foreign,
                ..Default::default()
            };
            build(&cfg, &inputs)
        };

        let ours = build_when(false);
        assert_eq!(ours.ir.frontends.len(), 2, "{selected_by}");
        assert_eq!(ours.results.len(), 1, "{selected_by}");

        let foreign = build_when(true);
        assert_eq!(foreign.ir, ir::Ir::default(), "{selected_by}");
        // No result means no Event and no address in the Ingress status.
        assert!(foreign.results.is_empty(), "{selected_by}");
    }
}

#[test]
fn missing_secret_reports_problem_and_skips_tls() {
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![]), // secret absent
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.certificates.len(), 0, "no cert without the secret");
    assert_eq!(out.ir.frontends.len(), 1, "only the HTTP frontend remains");
    assert_eq!(
        out.results[0].problems,
        vec![Problem::SecretNotFound {
            secret: "app-tls".to_string()
        }]
    );
}

#[test]
fn service_not_found_reports_problem() {
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![]), // service absent
        endpointslices: arcs(vec![]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(out.ir.clusters.is_empty());
    assert!(out.ir.frontends.is_empty());
    assert_eq!(
        out.results[0].problems,
        vec![Problem::ServiceNotFound {
            service: "web".to_string()
        }]
    );
}

#[test]
fn no_ready_endpoints_keeps_cluster_reports_problem() {
    let slice: EndpointSlice = from_json(json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": { "name": "web-x", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "web" } },
        "addressType": "IPv4",
        "ports": [{ "name": "http", "port": 8080 }],
        "endpoints": [{ "addresses": ["10.244.0.9"], "conditions": { "ready": false } }]
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![slice]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.clusters.len(), 1, "cluster is still declared");
    assert_eq!(out.ir.backends.len(), 0);
    assert!(out.results[0]
        .problems
        .contains(&Problem::NoReadyEndpoints {
            service: "web".to_string()
        }));
}

/// `web`'s backends and its Ingress's problems, from one EndpointSlice per
/// entry of `slices`, each a list of `(ip, conditions)`.
fn web_backends(slices: &[&[(&str, serde_json::Value)]]) -> (Vec<String>, Vec<Problem>) {
    let slices = slices
        .iter()
        .enumerate()
        .map(|(i, endpoints)| {
            let endpoints: Vec<serde_json::Value> = endpoints
                .iter()
                .map(|(ip, conditions)| json!({ "addresses": [ip], "conditions": conditions }))
                .collect();
            from_json(json!({
                "metadata": { "name": format!("web-{i}"), "namespace": "demo",
                    "labels": { "kubernetes.io/service-name": "web" } },
                "addressType": "IPv4",
                "ports": [{ "name": "http", "port": 8080 }],
                "endpoints": endpoints
            }))
        })
        .collect();
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(slices),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let mut out = build(&BuildConfig::default(), &inputs);
    let backends = out.ir.backends.iter().map(|b| b.address.to_string());
    (backends.collect(), out.results.remove(0).problems)
}

/// A Service whose last pods are draining keeps its traffic on them, as
/// through kube-proxy, for as long as they pass their readiness probe.
#[test]
fn a_service_without_ready_endpoints_falls_back_to_the_terminating_ones_that_serve() {
    let draining = json!({ "ready": false, "serving": true, "terminating": true });
    let failed = json!({ "ready": false, "serving": false, "terminating": true });
    let starting = json!({ "ready": false, "serving": false, "terminating": false });
    // Not terminating, so not a fallback whatever it says of serving.
    let withheld = json!({ "ready": false, "serving": true, "terminating": false });

    let (backends, problems) = web_backends(&[
        &[
            ("10.244.0.1", failed.clone()),
            ("10.244.0.2", draining.clone()),
        ],
        &[("10.244.0.3", starting.clone()), ("10.244.0.4", draining)],
        &[("10.244.0.5", withheld.clone())],
    ]);
    assert_eq!(backends, ["10.244.0.2:8080", "10.244.0.4:8080"]);
    assert_eq!(problems, []);

    // An unset `serving` reads "true" and an unset `terminating` "false".
    let (backends, problems) = web_backends(&[&[
        ("10.244.0.1", json!({ "ready": false, "terminating": true })),
        ("10.244.0.2", json!({ "ready": false, "serving": true })),
    ]]);
    assert_eq!(backends, ["10.244.0.1:8080"]);
    assert_eq!(problems, []);

    // Nothing serves: no backend, and the Service is reported.
    let (backends, problems) = web_backends(&[&[
        ("10.244.0.1", failed),
        ("10.244.0.2", starting),
        ("10.244.0.3", withheld),
    ]]);
    assert!(backends.is_empty(), "{backends:?}");
    assert_eq!(
        problems,
        [Problem::NoReadyEndpoints {
            service: "web".to_string()
        }]
    );
}

/// The fallback is decided over all of the Service's slices: one ready
/// endpoint anywhere keeps every terminating one out, whichever slice is read
/// first.
#[test]
fn a_ready_endpoint_in_any_slice_keeps_the_terminating_ones_out() {
    let draining: &[_] = &[(
        "10.244.0.1",
        json!({ "ready": false, "serving": true, "terminating": true }),
    )];
    let ready: &[_] = &[("10.244.0.2", json!({ "ready": true }))];
    for slices in [[draining, ready], [ready, draining]] {
        let (backends, problems) = web_backends(&slices);
        assert_eq!(backends, ["10.244.0.2:8080"]);
        assert_eq!(problems, []);
    }
}

#[test]
fn fqdn_endpointslice_is_reported_and_ip_slices_keep_resolving() {
    // An FQDN-type slice carries hostnames, not IPs: it must be reported as
    // its own problem (not silently vanish into a misleading NoReadyEndpoints)
    // while IPv4/IPv6 slices for the same Service keep resolving.
    let fqdn_slice: EndpointSlice = from_json(json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": { "name": "web-fqdn", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "web" } },
        "addressType": "FQDN",
        "ports": [{ "name": "http", "port": 8080 }],
        "endpoints": [{ "addresses": ["pod.example.internal"], "conditions": { "ready": true } }]
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![fqdn_slice, web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.backends.len(), 2, "the IPv4 slice still resolves");
    assert_eq!(
        out.results[0].problems,
        vec![Problem::FqdnEndpointsUnsupported {
            service: "web".to_string()
        }]
    );
}

#[test]
fn fqdn_only_service_reports_fqdn_problem_not_just_no_endpoints() {
    let fqdn_slice: EndpointSlice = from_json(json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": { "name": "web-fqdn", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "web" } },
        "addressType": "FQDN",
        "ports": [{ "name": "http", "port": 8080 }],
        "endpoints": [{ "addresses": ["pod.example.internal"], "conditions": { "ready": true } }]
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![fqdn_slice]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(out.ir.backends.is_empty());
    assert!(
        out.results[0]
            .problems
            .contains(&Problem::FqdnEndpointsUnsupported {
                service: "web".to_string()
            }),
        "the FQDN slice must be named as the cause, got {:?}",
        out.results[0].problems
    );
}

#[test]
fn out_of_range_endpoint_port_is_skipped_not_truncated() {
    // The EndpointPort wire type is i32; a value outside u16 cannot be a real
    // port, but an `as u16` cast would silently rewrite 65616 into 80 and
    // route traffic to a port nobody declared. The entry must be skipped.
    let slice: EndpointSlice = from_json(json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": { "name": "web-bad", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "web" } },
        "addressType": "IPv4",
        "ports": [{ "name": "http", "port": 65616 }],
        "endpoints": [{ "addresses": ["10.244.0.5"], "conditions": { "ready": true } }]
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![slice]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(
        out.ir.backends.is_empty(),
        "an out-of-range port must not truncate into a bogus backend: {:?}",
        out.ir.backends
    );
}

#[test]
fn tls_entry_without_hosts_reports_problem_and_skips_cert() {
    // secretName without hosts: SNI names come from tls.hosts, so there is
    // nothing to bind the cert to and no rule host turns HTTPS. Loading the
    // cert anyway would be half-applied material — it must be skipped and the
    // gap reported.
    let ing: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "tls": [{ "secretName": "app-tls" }],
            "rules": [{
                "host": "app.example.com",
                "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(
        out.ir.certificates.is_empty(),
        "a hostless TLS entry must not load a cert with empty SNI names"
    );
    assert_eq!(
        out.ir.frontends.len(),
        1,
        "only the plain-HTTP frontend remains"
    );
    assert!(!out.ir.frontends[0].tls);
    assert_eq!(
        out.results[0].problems,
        vec![Problem::TlsEntryWithoutHosts {
            secret: "app-tls".to_string()
        }]
    );
}

#[test]
fn path_types_map_correctly() {
    let ing: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "paths", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": "app.example.com",
                "http": { "paths": [
                    { "path": "/exact", "pathType": "Exact",
                      "backend": { "service": { "name": "web", "port": { "name": "http" } } } },
                    { "path": "/regex.*", "pathType": "ImplementationSpecific",
                      "backend": { "service": { "name": "web", "port": { "name": "http" } } } }
                ]}
            }]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    // Two HTTP frontends (Exact + Regex), resolved via the named service port.
    assert_eq!(out.ir.frontends.len(), 2);
    insta::assert_json_snapshot!(out.ir.frontends);
}

/// An Ingress `Prefix`/`Exact` path compiled to a regex is matched against
/// the request path alone (`REGEX_PATH`), which accepts the same requests
/// with the same pattern; the root prefix is Sōzu's own `Prefix "/"`, an
/// `ImplementationSpecific` regex keeps reading the target with its query,
/// and so does a literal `?`, which a path alone never holds. Every frontend
/// of a path says the same, the HTTPS one and the HTTP redirect to it
/// included.
#[test]
fn ingress_paths_are_read_without_the_query_but_regexes_and_literal_queries() {
    use sozu_command_lib::proto::command::{request::RequestType, PathRuleKind};
    let path = |path: &str, path_type: &str| {
        json!({ "path": path, "pathType": path_type,
                "backend": { "service": { "name": "web", "port": { "number": 80 } } } })
    };
    let ing: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "paths", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "tls": [{ "hosts": ["app.example.com"], "secretName": "app-tls" }],
            "rules": [{
                "host": "app.example.com",
                "http": { "paths": [
                    path("/", "Prefix"),
                    path("/api", "Prefix"),
                    path("/", "Exact"),
                    path("/v1", "Exact"),
                    path("/a?b", "Exact"),
                    path("/p?x", "Prefix"),
                    path("/re.*", "ImplementationSpecific"),
                ]}
            }]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(out.results[0].problems.is_empty(), "{:?}", out.results[0]);
    let expected = |path: &ir::PathMatch| match path {
        ir::PathMatch::Prefix(p) if p == "/" => false,
        ir::PathMatch::Prefix(p) | ir::PathMatch::Exact(p) => !p.contains('?'),
        ir::PathMatch::Regex(_) => false,
    };
    assert_eq!(out.ir.frontends.len(), 14, "{:?}", out.ir.frontends);
    for f in &out.ir.frontends {
        assert_eq!(f.path_only, expected(&f.path), "{f:?}");
    }
    let requests = sozu_gw_translator::reconcile(&ir::Ir::default(), &out.ir).expect("translate");
    let kinds: std::collections::BTreeSet<(String, i32)> = requests
        .iter()
        .filter_map(|r| match &r.request_type {
            Some(RequestType::AddHttpFrontend(p) | RequestType::AddHttpsFrontend(p)) => {
                Some((p.path.value.clone(), p.path.kind))
            }
            _ => None,
        })
        .collect();
    let q = PathRuleKind::RegexPath as i32;
    let r = PathRuleKind::Regex as i32;
    assert_eq!(
        kinds,
        std::collections::BTreeSet::from([
            ("/".to_string(), PathRuleKind::Prefix as i32),
            ("^/api(?:[/?](?-u:.*))?$".to_string(), q),
            ("^/(?:\\?(?-u:.*))?$".to_string(), q),
            ("^/v1(?:\\?(?-u:.*))?$".to_string(), q),
            ("^/a\\?b(?:\\?(?-u:.*))?$".to_string(), r),
            ("^/p\\?x(?:[/?](?-u:.*))?$".to_string(), r),
            ("/re.*".to_string(), r),
        ])
    );
}

/// Ingress with two `ImplementationSpecific` (regex) paths on one host.
fn regex_paths_ingress(first: &str, second: &str) -> Ingress {
    from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "paths", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": "app.example.com",
                "http": { "paths": [
                    { "path": first, "pathType": "ImplementationSpecific",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } },
                    { "path": second, "pathType": "ImplementationSpecific",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }))
}

#[test]
fn a_regex_path_sozu_cannot_compile_is_skipped_and_reported() {
    // Measured live (2026-09-21): the pattern reaches Sōzu verbatim, which
    // answers "Could not parse rule from frontend path" — and because
    // translation is all-or-nothing, every reconcile of the shared instance
    // failed until the Ingress was removed (a new route stayed 404 meanwhile).
    // The bad path programs nothing; its valid sibling still does.
    let inputs = Inputs {
        ingresses: arcs(vec![regex_paths_ingress("/foo([", "^/api/v[0-9]+")]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert_eq!(
        out.ir.frontends[0].path,
        ir::PathMatch::Regex("^/api/v[0-9]+".to_string())
    );
    match &out.results[0].problems[..] {
        [Problem::InvalidPathRegex { path, reason }] => {
            assert_eq!(path, "/foo([");
            assert!(
                reason.contains("unclosed character class"),
                "the reason carries the regex diagnostic: {reason}"
            );
            assert!(!reason.contains('\n'), "one line: {reason:?}");
        }
        other => panic!("expected InvalidPathRegex, got {other:?}"),
    }
}

#[test]
fn a_regex_path_that_compiles_only_unanchored_is_refused() {
    // Sōzu 2.3.2 compiles the rule as written and again wrapped in
    // `\A(?:…)\z`; an `(?x)` comment then swallows the wrapper's closing
    // group, so Sōzu refuses a pattern that compiles on its own (measured).
    let inputs = Inputs {
        ingresses: arcs(vec![regex_paths_ingress("/a(?x)#comment", "^/api/v[0-9]+")]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert!(
        matches!(
            &out.results[0].problems[..],
            [Problem::InvalidPathRegex { path, .. }] if path == "/a(?x)#comment"
        ),
        "{:?}",
        out.results[0].problems
    );
}

#[test]
fn a_regex_path_nested_one_level_short_of_the_limit_is_refused() {
    // The `\A(?:…)\z` wrapper adds one group, so a pattern nested right at
    // regex-syntax's limit compiles on its own and fails once wrapped.
    let deep = format!("/{}a{}", "(".repeat(249), ")".repeat(249));
    let inputs = Inputs {
        ingresses: arcs(vec![regex_paths_ingress(&deep, "^/api/v[0-9]+")]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert!(
        matches!(
            &out.results[0].problems[..],
            [Problem::InvalidPathRegex { .. }]
        ),
        "{:?}",
        out.results[0].problems
    );
}

#[test]
fn a_literal_path_too_long_for_the_compiled_rule_is_refused_not_forwarded() {
    // A path Kubernetes accepts without a length bound compiles, as an Exact
    // or a non-root Prefix, to an anchored regex — and the `regex` crate Sōzu
    // uses refuses a compiled program past its 10 MiB limit, which a literal
    // of a few hundred kilobytes reaches (measured: 100 000 bytes compile,
    // 500 001 do not). Forwarded, that one path would fail every reconcile of
    // the shared instance. It must be refused here, per path, with its
    // siblings untouched — and the report must not carry the whole path, or
    // the Event itself would exceed what the apiserver stores.
    let huge = format!("/{}", "a".repeat(500_000));
    for path_type in ["Exact", "Prefix"] {
        let ing: Ingress = from_json(json!({
            "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
            "metadata": { "name": "paths", "namespace": "demo" },
            "spec": {
                "ingressClassName": "sozu",
                "rules": [{
                    "host": "app.example.com",
                    "http": { "paths": [
                        { "path": huge, "pathType": path_type,
                          "backend": { "service": { "name": "web", "port": { "number": 80 } } } },
                        { "path": "/ok", "pathType": path_type,
                          "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                    ]}
                }]
            }
        }));
        let inputs = Inputs {
            ingresses: arcs(vec![ing]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            ..Default::default()
        };
        let out = build(&BuildConfig::default(), &inputs);
        let paths: Vec<&str> = out
            .ir
            .frontends
            .iter()
            .map(|f| match &f.path {
                ir::PathMatch::Prefix(v) | ir::PathMatch::Exact(v) | ir::PathMatch::Regex(v) => {
                    v.as_str()
                }
            })
            .collect();
        assert_eq!(paths, vec!["/ok"], "{path_type}: only the sibling programs");
        match &out.results[0].problems[..] {
            [Problem::InvalidPathRegex { path, reason }] => {
                assert!(
                    path.len() < 200 && path.ends_with("(500001 bytes)"),
                    "{path_type}: the report names the length, not the whole path: {path:?}"
                );
                assert!(reason.contains("size limit"), "{path_type}: {reason}");
            }
            other => panic!("{path_type}: expected InvalidPathRegex, got {other:?}"),
        }
    }
}

#[test]
fn a_valid_regex_path_reaches_the_ir_unchanged() {
    // Regression guard for the compile check: validation must not rewrite,
    // anchor or escape a pattern Sōzu accepts.
    let inputs = Inputs {
        ingresses: arcs(vec![regex_paths_ingress("^/api/v[0-9]+", "/(a|b)/c$")]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(out.results[0].problems.is_empty(), "{:?}", out.results[0]);
    let paths: Vec<&ir::PathMatch> = out.ir.frontends.iter().map(|f| &f.path).collect();
    assert_eq!(
        paths,
        vec![
            &ir::PathMatch::Regex("^/api/v[0-9]+".to_string()),
            &ir::PathMatch::Regex("/(a|b)/c$".to_string()),
        ]
    );
}

/// `web` Service carrying the load-balancing + sticky-session annotations.
fn annotated_service(lb: &str, sticky: &str) -> Service {
    annotated_service_with_uid(lb, sticky, "22222222-2222-2222-2222-222222222222")
}

fn annotated_service_with_uid(lb: &str, sticky: &str, uid: &str) -> Service {
    from_json(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": { "name": "web", "namespace": "demo", "uid": uid,
            "annotations": {
                "sozu.io/load-balancing": lb,
                "sozu.io/sticky-sessions": sticky,
            } },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }))
}

#[test]
fn service_annotations_set_cluster_lb_and_sticky() {
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![annotated_service("least-loaded", "true")]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.clusters.len(), 1);
    assert!(matches!(
        out.ir.clusters[0].load_balancing,
        ir::LbAlgorithm::LeastLoaded
    ));
    assert!(out.ir.clusters[0].sticky_session);
}

fn sticky_inputs(service: Service, slice: EndpointSlice) -> Inputs {
    Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![service]),
        endpointslices: arcs(vec![slice]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    }
}

/// Backend id → sticky id.
fn sticky_ids_of(out: &sozu_gw_builder::BuildOutput) -> BTreeMap<String, Option<String>> {
    out.ir
        .backends
        .iter()
        .map(|b| (b.backend_id.clone(), b.sticky_id.clone()))
        .collect()
}

#[test]
fn sticky_cluster_backends_carry_distinct_opaque_sticky_ids() {
    // Sōzu finds a sticky backend only by `sticky_id`; without one the cookie
    // it hands out never selects anything. The value reaches every client, so
    // it must not spell the namespace, Service or pod address.
    let out = build(
        &BuildConfig::default(),
        &sticky_inputs(annotated_service("round-robin", "true"), web_slice()),
    );
    assert_eq!(out.ir.backends.len(), 2);
    let ids: Vec<String> = out
        .ir
        .backends
        .iter()
        .map(|b| b.sticky_id.clone().expect("a sticky cluster's backend"))
        .collect();
    for (id, backend) in ids.iter().zip(&out.ir.backends) {
        assert_eq!(id.len(), 16, "{id:?}");
        assert!(id.bytes().all(|c| c.is_ascii_hexdigit()), "{id:?}");
        let ip = backend.address.ip().to_string();
        for leak in ["demo", "web", ip.as_str()] {
            assert!(!id.contains(leak), "{id:?} leaks {leak:?}");
        }
    }
    assert_ne!(ids[0], ids[1], "sticky ids must be unique in a cluster");
}

#[test]
fn sticky_ids_are_stable_across_builds_and_endpoint_changes() {
    // A client's cookie must keep naming its backend across reconciles,
    // controller restarts and replicas (all rebuild from the same objects),
    // and when another pod joins or leaves.
    let service = || annotated_service("round-robin", "true");
    let first = sticky_ids_of(&build(
        &BuildConfig::default(),
        &sticky_inputs(service(), web_slice()),
    ));
    let again = sticky_ids_of(&build(
        &BuildConfig::default(),
        &sticky_inputs(service(), web_slice()),
    ));
    assert_eq!(first, again);

    let mut scaled = web_slice();
    scaled
        .endpoints
        .get_or_insert_with(Vec::new)
        .push(from_json(
            json!({ "addresses": ["10.244.0.9"], "conditions": { "ready": true } }),
        ));
    let scaled = sticky_ids_of(&build(
        &BuildConfig::default(),
        &sticky_inputs(service(), scaled),
    ));
    assert_eq!(scaled.len(), 3);
    for (backend, id) in &first {
        assert_eq!(scaled.get(backend), Some(id), "{backend} was re-pinned");
    }
}

#[test]
fn sticky_ids_survive_earlier_addresses_joining_leaving_and_reordering() {
    // The builder hands backends to the id derivation sorted by address, so
    // the cases that could shift ids are the ones at the front of that order:
    // a pod sorting first joins, the first pod leaves, the slice is reordered.
    let service = || annotated_service("round-robin", "true");
    let ids = |slice: EndpointSlice| {
        sticky_ids_of(&build(
            &BuildConfig::default(),
            &sticky_inputs(service(), slice),
        ))
    };
    let base = ids(web_slice());
    let endpoints =
        |slice: &mut EndpointSlice| slice.endpoints.get_or_insert_with(Vec::new).clone();

    let mut joined = web_slice();
    let mut list = endpoints(&mut joined);
    list.insert(
        0,
        from_json(json!({ "addresses": ["10.244.0.1"], "conditions": { "ready": true } })),
    );
    joined.endpoints = Some(list);

    let mut left = web_slice();
    let mut list = endpoints(&mut left);
    list.remove(0);
    left.endpoints = Some(list);

    let mut reordered = web_slice();
    let mut list = endpoints(&mut reordered);
    list.reverse();
    reordered.endpoints = Some(list);

    let joined = ids(joined);
    let left = ids(left);
    assert_eq!(joined.len(), 3);
    assert_eq!(left.len(), 1);
    assert_eq!(ids(reordered), base);
    for variant in [&joined, &left] {
        for (backend, id) in variant {
            if let Some(before) = base.get(backend) {
                assert_eq!(id, before, "{backend} was re-pinned");
            }
        }
    }
}

#[test]
fn sticky_ids_are_keyed_by_the_service_uid() {
    // Unkeyed, a hash of `<ns>.<svc>.<port>#<ip>:<port>` is reversible by
    // enumerating the pod CIDR. The Service UID never reaches a client.
    let a = sticky_ids_of(&build(
        &BuildConfig::default(),
        &sticky_inputs(
            annotated_service_with_uid(
                "round-robin",
                "true",
                "aaaaaaaa-0000-0000-0000-000000000000",
            ),
            web_slice(),
        ),
    ));
    let b = sticky_ids_of(&build(
        &BuildConfig::default(),
        &sticky_inputs(
            annotated_service_with_uid(
                "round-robin",
                "true",
                "bbbbbbbb-0000-0000-0000-000000000000",
            ),
            web_slice(),
        ),
    ));
    assert_eq!(a.keys().collect::<Vec<_>>(), b.keys().collect::<Vec<_>>());
    for (backend, id) in &a {
        assert_ne!(b.get(backend), Some(id), "{backend}");
    }
}

#[test]
fn non_sticky_cluster_backends_have_no_sticky_id() {
    // Anything else would re-send every backend of every installation on
    // upgrade for no behaviour change.
    for service in [annotated_service("round-robin", "false"), web_service()] {
        let out = build(
            &BuildConfig::default(),
            &sticky_inputs(service, web_slice()),
        );
        assert!(!out.ir.backends.is_empty());
        assert!(out.ir.backends.iter().all(|b| b.sticky_id.is_none()));
    }
}

#[test]
fn lb_annotation_is_normalised_and_unknown_defaults_to_round_robin() {
    // Spacing/underscores/case are normalised; an unknown value is not an error,
    // it just keeps the round-robin default.
    let cases = [
        ("Power_Of Two", true), // -> PowerOfTwo
        ("bogus", false),       // -> RoundRobin (unknown)
    ];
    for (value, is_p2c) in cases {
        let inputs = Inputs {
            ingresses: arcs(vec![ingress_tls()]),
            services: arcs(vec![annotated_service(value, "false")]),
            endpointslices: arcs(vec![web_slice()]),
            secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
            ..Default::default()
        };
        let out = build(&BuildConfig::default(), &inputs);
        let lb = &out.ir.clusters[0].load_balancing;
        if is_p2c {
            assert!(matches!(lb, ir::LbAlgorithm::PowerOfTwo), "value={value:?}");
        } else {
            assert!(matches!(lb, ir::LbAlgorithm::RoundRobin), "value={value:?}");
        }
        assert!(!out.ir.clusters[0].sticky_session);
    }
}

#[test]
fn no_annotations_keep_round_robin_no_sticky() {
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(matches!(
        out.ir.clusters[0].load_balancing,
        ir::LbAlgorithm::RoundRobin
    ));
    assert!(!out.ir.clusters[0].sticky_session);
}

#[test]
fn service_annotations_set_connection_limit_per_ip() {
    let svc: Service = from_json(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": { "name": "web", "namespace": "demo",
            "annotations": {
                "sozu.io/max-connections-per-ip": "100",
                "sozu.io/retry-after": "30",
            } },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![svc]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.clusters[0].max_connections_per_ip, Some(100));
    assert_eq!(out.ir.clusters[0].retry_after, Some(30));
}

#[test]
fn non_numeric_connection_limit_is_ignored() {
    // A typo'd value falls back to the global default rather than failing.
    let svc: Service = from_json(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": { "name": "web", "namespace": "demo",
            "annotations": { "sozu.io/max-connections-per-ip": "lots" } },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![svc]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.clusters[0].max_connections_per_ip, None);
    assert_eq!(out.ir.clusters[0].retry_after, None);
}

#[test]
fn tls_ingress_redirects_http_to_https_by_default() {
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    // Sorted (tls, host, cluster): [0] = HTTP frontend, [1] = HTTPS frontend.
    let http = &out.ir.frontends[0];
    let https = &out.ir.frontends[1];
    assert!(!http.tls);
    assert!(https.tls);
    let r = http
        .filters
        .redirect
        .as_ref()
        .expect("HTTP frontend redirects");
    assert!(matches!(r.scheme, Some(ir::Scheme::Https)));
    assert!(matches!(r.status, ir::RedirectStatus::MovedPermanently));
    assert!(
        https.filters.redirect.is_none(),
        "the HTTPS frontend must serve, not redirect"
    );
}

/// The automatic redirect names the port clients dial for HTTPS, the
/// advertised one of the entry the Ingress is served on (the first HTTPS
/// entry), never the bind; at 443 it names none, so the frontend stays the one
/// an earlier build programmed.
#[test]
fn tls_ingress_redirect_names_the_advertised_https_port_off_443() {
    let entry = |name: &str, port, bind, protocol| ExposedPort {
        name: name.to_string(),
        port,
        bind,
        protocol,
        transport: Some("TCP".to_string()),
        owner: None,
    };
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };

    // The HTTPS entries as (advertised, bind), then the redirect's port.
    type Case = (&'static [(u16, u16)], Option<u16>);
    let cases: [Case; 4] = [
        (&[(8443, 18443)], Some(8443)),
        (&[(443, 8443)], None),
        (&[(8443, 18443), (443, 10443)], Some(8443)),
        (&[(443, 10443), (8443, 18443)], None),
    ];
    for (https_entries, expected) in cases {
        let mut exposure = vec![entry("http", 8080, 18080, ExposedProtocol::Http)];
        exposure.extend(https_entries.iter().map(|&(port, bind)| {
            entry(&format!("https-{port}"), port, bind, ExposedProtocol::Https)
        }));
        let cfg = BuildConfig {
            exposure,
            ..Default::default()
        };
        let out = build(&cfg, &inputs);

        // Sorted (tls, host, cluster): [0] = HTTP frontend, [1] = HTTPS frontend.
        let [http, https] = &out.ir.frontends[..] else {
            panic!("{https_entries:?}: {:?}", out.ir.frontends);
        };
        assert_eq!(
            http.filters.redirect,
            Some(ir::Redirect {
                scheme: Some(ir::Scheme::Https),
                status: ir::RedirectStatus::MovedPermanently,
                hostname: None,
                path: None,
                port: expected,
            }),
            "{https_entries:?}"
        );
        // The port named is that of the entry the HTTPS frontend is on.
        assert_eq!(https.listener.port(), https_entries[0].1);
        assert_eq!(https.filters.redirect, None, "{https_entries:?}");
    }
}

/// One Ingress in `demo` with these `(hosts, secret)` TLS entries and one `/`
/// rule per host, built with `secrets`.
fn build_tls_entries(entries: &[(&[&str], &str)], secrets: Vec<Secret>) -> BuildOutput {
    let tls: Vec<_> = entries
        .iter()
        .map(|(hosts, secret)| json!({ "hosts": hosts, "secretName": secret }))
        .collect();
    let rules: Vec<_> = entries
        .iter()
        .flat_map(|(hosts, _)| hosts.iter())
        .map(|host| {
            json!({ "host": host, "http": { "paths": [
                { "path": "/", "pathType": "Prefix",
                  "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
            ] } })
        })
        .collect();
    let ingress: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": { "ingressClassName": "sozu", "tls": tls, "rules": rules }
    }));
    build(
        &BuildConfig::default(),
        &Inputs {
            ingresses: arcs(vec![ingress]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            secrets: arcs(secrets),
            ..Default::default()
        },
    )
}

fn host_mismatch(secret: &str, hosts: &[&str]) -> Problem {
    Problem::CertificateHostMismatch {
        secret: secret.to_string(),
        hosts: hosts.iter().map(|h| h.to_string()).collect(),
    }
}

/// The wrong Secret behind a host: served as declared, HTTPS and redirect
/// included, since self-signed and proxied setups rely on it, and told.
#[test]
fn a_certificate_for_another_host_is_served_and_reported() {
    // `cert_b` names only other.example.com.
    let out = build_tls_entries(
        &[(&["app.example.com", "other.example.com"], "app-tls")],
        vec![tls_secret("demo", "app-tls", CERT_B, KEY_B)],
    );
    assert_eq!(
        out.results[0].problems,
        [host_mismatch("app-tls", &["app.example.com"])]
    );
    assert_eq!(
        out.results[0].problems[0].reason(),
        "CertificateHostMismatch"
    );
    assert_eq!(
        out.results[0].problems[0].to_string(),
        "the certificate in Secret \"app-tls\" does not cover every TLS host it is declared for: \
         clients that check the name refuse it for \"app.example.com\""
    );

    assert_eq!(out.ir.certificates.len(), 1);
    assert_eq!(
        out.ir.certificates[0].names,
        ["app.example.com", "other.example.com"]
    );
    for host in ["app.example.com", "other.example.com"] {
        let of_host = |tls: bool| {
            out.ir
                .frontends
                .iter()
                .find(|f| f.hostname == host && f.tls == tls)
                .expect("a frontend on both listeners")
        };
        assert!(of_host(true).filters.redirect.is_none());
        assert!(of_host(false).filters.redirect.is_some());
    }
}

/// `cert_gateway` names `*`, `*.org` and `*.wildcard.org`, and carries a CN
/// that its SANs make irrelevant.
#[test]
fn a_wildcard_certificate_covers_one_label_of_the_declared_hosts() {
    let out = build_tls_entries(
        &[(
            &[
                "example.org",
                "*.org",
                "a.wildcard.org",
                "a.b.wildcard.org",
                "ignored-cn.example.net",
            ],
            "app-tls",
        )],
        vec![tls_secret("demo", "app-tls", CERT_WILDCARDS, KEY_A)],
    );
    assert_eq!(
        out.results[0].problems,
        [host_mismatch(
            "app-tls",
            &["a.b.wildcard.org", "ignored-cn.example.net"]
        )]
    );
}

/// Without a DNS SAN the certificate is known by its CN, as Sōzu reads it.
#[test]
fn a_certificate_without_sans_covers_its_common_name() {
    let out = build_tls_entries(
        &[(&["cn-only.example.org", "app.example.com"], "app-tls")],
        vec![tls_secret("demo", "app-tls", CERT_CN_ONLY, KEY_A)],
    );
    assert_eq!(
        out.results[0].problems,
        [host_mismatch("app-tls", &["app.example.com"])]
    );
}

#[test]
fn a_mismatched_certificate_is_reported_once_per_secret() {
    let out = build_tls_entries(
        &[
            (&["two.example.com"], "b-tls"),
            (&["other.example.com"], "b-tls"),
            (&["one.example.com", "two.example.com"], "b-tls"),
            (&["app.example.com"], "a-tls"),
            (&["three.example.com"], "a-tls"),
        ],
        vec![
            tls_secret("demo", "a-tls", CERT_A, KEY_A),
            tls_secret("demo", "b-tls", CERT_B, KEY_B),
        ],
    );
    assert_eq!(
        out.results[0].problems,
        [
            host_mismatch("a-tls", &["three.example.com"]),
            host_mismatch("b-tls", &["one.example.com", "two.example.com"]),
        ]
    );
}

#[test]
fn a_host_mismatch_report_fits_an_event_note_however_many_hosts() {
    // The longest hostname and Secret name Kubernetes admits.
    let label = "h".repeat(61);
    let host = |i: usize| format!("{i:04}{}.{label}.{label}.{label}", "h".repeat(57));
    for count in [1, 3, 4, 9_999] {
        let hosts: Vec<String> = (0..count).map(host).collect();
        let message = Problem::CertificateHostMismatch {
            secret: "s".repeat(253),
            hosts,
        }
        .to_string();
        // An Event note is refused past 1 kB, and a refused one is never
        // retried; the builder keeps to 900 bytes, and the count survives.
        assert!(message.len() <= 900, "{} bytes: {message}", message.len());
        assert_eq!(message.matches("\"0").count(), count.min(3));
        if count > 3 {
            assert!(
                message.ends_with(&format!(" and {} more", count - 3)),
                "{message}"
            );
        }
    }
}

#[test]
fn ssl_redirect_can_be_opted_out() {
    let mut ing = ingress_tls();
    ing.metadata.annotations = Some(
        [("sozu.io/ssl-redirect".to_string(), "false".to_string())]
            .into_iter()
            .collect(),
    );
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(
        out.ir
            .frontends
            .iter()
            .all(|f| f.filters.redirect.is_none()),
        "opt-out disables the auto HTTP→HTTPS redirect"
    );
}

#[test]
fn http_only_ingress_is_not_redirected() {
    // No TLS on this Ingress -> nothing to redirect to, so it keeps serving HTTP.
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]), // reuse, but omit the secret below
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![]), // cert never loads -> host is not TLS-ready
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.ir.frontends.len(), 1, "only the HTTP frontend");
    assert!(out.ir.frontends[0].filters.redirect.is_none());
}

/// A build with the given Secret material must report `InvalidCertificate`,
/// load no cert, and keep the host's frontend plain HTTP (no HTTPS, no
/// redirect) — the "TLS-ready only with a successfully loaded cert" rule.
/// Returns the problem's reason, for tests that pin the diagnosis.
fn assert_invalid_certificate(crt: &str, key: &str) -> String {
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", crt, key)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.certificates.len(), 0, "invalid cert must not load");
    assert_eq!(out.ir.frontends.len(), 1, "only the HTTP frontend remains");
    assert!(!out.ir.frontends[0].tls);
    assert!(
        out.ir.frontends[0].filters.redirect.is_none(),
        "no HTTPS to redirect to"
    );
    assert_eq!(out.results.len(), 1, "build still succeeds");
    match &out.results[0].problems[..] {
        [Problem::InvalidCertificate { secret, reason }] if secret == "app-tls" => reason.clone(),
        other => panic!("expected InvalidCertificate, got {other:?}"),
    }
}

#[test]
fn cert_with_valid_markers_but_garbage_base64_is_rejected() {
    // split_certificate_chain is purely textual: this passes the marker scan
    // but the body is not base64. It must be reported per-Secret, not crash
    // the translator's diff downstream.
    let garbage = "-----BEGIN CERTIFICATE-----\nnot!!base64@@data\n-----END CERTIFICATE-----\n";
    assert_invalid_certificate(garbage, KEY_A);
}

#[test]
fn cert_with_valid_base64_but_non_der_body_is_rejected() {
    // The body IS valid base64 (so a decode-and-hash check alone would pass)
    // but the decoded bytes are not DER. Sōzu parses the X509 when the
    // AddCertificate is applied and rejects it, aborting the whole apply
    // batch every cycle — so the builder must reject it up front.
    let garbage = "-----BEGIN CERTIFICATE-----\n\
                   bm90IGEgY2VydGlmaWNhdGUsIGp1c3QgYmFzZTY0IGdhcmJhZ2U=\n\
                   -----END CERTIFICATE-----\n";
    assert_invalid_certificate(garbage, KEY_A);
}

#[test]
fn chain_cert_with_non_der_body_is_rejected() {
    // A valid leaf followed by a valid-base64/non-DER intermediate: the chain
    // rides in the same AddCertificate, so it must be validated too.
    let garbage_chain = format!(
        "{CERT_A}-----BEGIN CERTIFICATE-----\n\
         bm90IGEgY2VydGlmaWNhdGUsIGp1c3QgYmFzZTY0IGdhcmJhZ2U=\n\
         -----END CERTIFICATE-----\n"
    );
    assert_invalid_certificate(&garbage_chain, KEY_A);
}

#[test]
fn cert_with_garbage_key_is_rejected() {
    // A parseable cert with a corrupt key would be rejected by Sōzu at
    // AddCertificate time, blocking every frontend add (certs tier first).
    let garbage = "-----BEGIN PRIVATE KEY-----\nnot!!base64@@data\n-----END PRIVATE KEY-----\n";
    assert_invalid_certificate(CERT_A, garbage);
}

#[test]
fn key_with_non_key_pem_label_is_rejected() {
    // A well-formed PEM block that is not a private key (here: a certificate)
    // is not plausible tls.key material.
    assert_invalid_certificate(CERT_A, CERT_A);
}

/// PKCS#8 framing around a body that is valid base64 but not a key.
const GARBAGE_BODY_KEY: &str = "-----BEGIN PRIVATE KEY-----\n\
                                bm90IGEgcHJpdmF0ZSBrZXksIGp1c3QgYmFzZTY0IGdhcmJhZ2U=\n\
                                -----END PRIVATE KEY-----\n";

#[test]
fn key_with_valid_base64_but_non_key_body_is_rejected() {
    // Passes a PEM framing + label check, which is all that used to be done.
    // Measured live (2026-09-21): Sōzu rejects the AddCertificate with
    // "invalid private key: failed to parse private key as RSA, ECDSA, or
    // EdDSA", and since translation is all-or-nothing every reconcile of the
    // shared instance failed until the Secret was removed.
    let reason = assert_invalid_certificate(CERT_A, GARBAGE_BODY_KEY);
    assert!(
        reason.starts_with("invalid private key in tls.key: "),
        "{reason}"
    );
}

#[test]
fn key_belonging_to_another_certificate_is_rejected() {
    // Both halves are valid on their own. Sōzu loads the pair without checking
    // that they belong together, so this would program and then fail every
    // handshake for the host; the builder refuses it with a reason that names
    // the mismatch, in both algorithm directions.
    assert_eq!(
        assert_invalid_certificate(CERT_A, KEY_B),
        "tls.key does not match tls.crt"
    );
    assert_eq!(
        assert_invalid_certificate(CERT_B, KEY_A),
        "tls.key does not match tls.crt"
    );
}

#[test]
fn an_x509v1_leaf_is_refused_whatever_the_key() {
    // Sōzu 2.3.2 pairs with `CertifiedKey::keys_match`, which parses the leaf
    // with webpki first; webpki refuses a v1 certificate, so Sōzu refuses the
    // `AddCertificate` (measured) even when the key matches.
    for key in [KEY_V1_MATCH, KEY_V1_OTHER] {
        assert_eq!(
            assert_invalid_certificate(CERT_V1, key),
            "tls.crt cannot be paired with tls.key: invalid peer certificate: \
             Other(OtherError(UnsupportedCertVersion))"
        );
    }
}

#[test]
fn a_leaf_sozu_cannot_pair_with_its_own_key_is_refused() {
    for (crt, key, reason) in [
        (
            CERT_B_RSA_SPKI_WITHOUT_NULL,
            KEY_B,
            "tls.key does not match tls.crt",
        ),
        (
            CERT_B_SIGALG_MISMATCH,
            KEY_B,
            "tls.crt cannot be paired with tls.key: invalid peer certificate: \
             Other(OtherError(SignatureAlgorithmMismatch))",
        ),
        (
            CERT_A_UNKNOWN_CRITICAL_EXTENSION,
            KEY_A,
            "tls.crt cannot be paired with tls.key: invalid peer certificate: \
             Other(OtherError(UnsupportedCriticalExtension))",
        ),
    ] {
        assert_eq!(assert_invalid_certificate(crt, key), reason);
    }
}

#[test]
fn a_compressed_ec_point_certificate_is_refused() {
    // ring derives the uncompressed (`04`) SubjectPublicKeyInfo from the key
    // and `keys_match` compares it with the leaf's byte for byte, so Sōzu
    // 2.3.2 refuses a compressed-point leaf even with its own key (measured).
    for key in [KEY_A, KEY_B] {
        assert_eq!(
            assert_invalid_certificate(CERT_A_COMPRESSED, key),
            "tls.key does not match tls.crt"
        );
    }
}

#[test]
fn rsa_and_ecdsa_pairs_both_load() {
    // The loader must accept every key type Sōzu accepts: key_a is ECDSA
    // P-256, key_b is RSA-2048. A pairing check that only knew one of them
    // would refuse working material.
    for (host, crt, key) in [
        ("app.example.com", CERT_A, KEY_A),
        ("other.example.com", CERT_B, KEY_B),
    ] {
        let mut ingress = ingress_tls();
        let tls = ingress.spec.as_mut().and_then(|s| s.tls.as_mut());
        tls.expect("a TLS entry")[0].hosts = Some(vec![host.to_string()]);
        let inputs = Inputs {
            ingresses: arcs(vec![ingress]),
            services: arcs(vec![web_service()]),
            endpointslices: arcs(vec![web_slice()]),
            secrets: arcs(vec![tls_secret("demo", "app-tls", crt, key)]),
            ..Default::default()
        };
        let out = build(&BuildConfig::default(), &inputs);
        assert_eq!(out.ir.certificates.len(), 1);
        assert!(out.results[0].problems.is_empty(), "{:?}", out.results[0]);
    }
}

#[test]
fn a_bad_key_in_one_ingress_leaves_the_others_untouched() {
    // The point of catching it in the builder: the failure is scoped to the
    // owning object. The Ingress with the bad Secret keeps its HTTP frontend,
    // and an unrelated Ingress in the same build programs as if it were alone.
    let (svc, slice) = web_service_in("other");
    let inputs = Inputs {
        ingresses: arcs(vec![
            ingress_tls(),
            plain_ingress("other", "web", "other.example.com"),
        ]),
        services: arcs(vec![web_service(), svc]),
        endpointslices: arcs(vec![web_slice(), slice]),
        secrets: arcs(vec![tls_secret(
            "demo",
            "app-tls",
            CERT_A,
            GARBAGE_BODY_KEY,
        )]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(out.ir.certificates.is_empty());
    let hosts: Vec<(&str, bool)> = out
        .ir
        .frontends
        .iter()
        .map(|f| (f.hostname.as_str(), f.tls))
        .collect();
    assert_eq!(
        hosts,
        vec![("app.example.com", false), ("other.example.com", false)]
    );
    let other = out
        .results
        .iter()
        .find(|r| r.namespace == "other")
        .expect("other result");
    assert!(other.problems.is_empty(), "{other:?}");
    let demo = out
        .results
        .iter()
        .find(|r| r.namespace == "demo")
        .expect("demo result");
    assert!(
        matches!(&demo.problems[..], [Problem::InvalidCertificate { .. }]),
        "{demo:?}"
    );
}

#[test]
fn certs_sharing_a_secret_are_merged_with_unioned_names() {
    // One TLS Secret backing two hosts (here two TLS entries on one Ingress, the
    // same shape as an Ingress + a Gateway listener sharing a Secret) must yield
    // ONE certificate with both names — Sōzu keys a cert by (listener, fp), so a
    // second entry would make the translator ReplaceCertificate forever.
    let ing: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "tls": [
                { "hosts": ["b.example.com"], "secretName": "app-tls" },
                { "hosts": ["a.example.com"], "secretName": "app-tls" }
            ],
            "rules": [
                { "host": "a.example.com", "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } } ] } },
                { "host": "b.example.com", "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } } ] } }
            ]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(
        out.ir.certificates.len(),
        1,
        "one cert per (listener, fingerprint)"
    );
    assert_eq!(
        out.ir.certificates[0].names,
        vec!["a.example.com".to_string(), "b.example.com".to_string()],
        "names unioned and sorted"
    );
}

#[test]
fn same_der_cert_with_different_pem_wrapping_is_merged() {
    // Re-encode CERT_A's base64 body at a different line width: same DER (so
    // the same fingerprint — Sōzu's identity), byte-different PEM text. This
    // is the cert-manager vs hand-made Secret shape. The two entries must
    // merge into ONE certificate with the unioned names, or the translator
    // would churn ReplaceCertificate forever and one hostname would lose TLS.
    let body: String = CERT_A.lines().filter(|l| !l.starts_with("-----")).collect();
    let mut rewrapped = String::from("-----BEGIN CERTIFICATE-----\n");
    for chunk in body.as_bytes().chunks(48) {
        rewrapped.push_str(std::str::from_utf8(chunk).expect("ascii base64"));
        rewrapped.push('\n');
    }
    rewrapped.push_str("-----END CERTIFICATE-----\n");
    assert_ne!(rewrapped, CERT_A, "the PEM texts must differ");

    let ingress = |name: &str, host: &str, secret: &str| -> Ingress {
        from_json(json!({
            "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
            "metadata": { "name": name, "namespace": "demo" },
            "spec": {
                "ingressClassName": "sozu",
                "tls": [{ "hosts": [host], "secretName": secret }],
                "rules": [{
                    "host": host,
                    "http": { "paths": [
                        { "path": "/", "pathType": "Prefix",
                          "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                    ]}
                }]
            }
        }))
    };
    let inputs = Inputs {
        ingresses: arcs(vec![
            ingress("a", "a.example.com", "tls-a"),
            ingress("b", "b.example.com", "tls-b"),
        ]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![
            tls_secret("demo", "tls-a", CERT_A, KEY_A),
            tls_secret("demo", "tls-b", &rewrapped, KEY_A),
        ]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(
        out.ir.certificates.len(),
        1,
        "one cert per (listener, fingerprint), regardless of PEM wrapping"
    );
    assert_eq!(
        out.ir.certificates[0].names,
        vec!["a.example.com".to_string(), "b.example.com".to_string()],
        "names unioned across both Secrets"
    );
}

/// Service `web` + ready EndpointSlice in an arbitrary namespace.
fn web_service_in(ns: &str) -> (Service, EndpointSlice) {
    let svc = from_json(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": { "name": "web", "namespace": ns },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }));
    let slice = from_json(json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
        "metadata": { "name": "web-abc", "namespace": ns,
            "labels": { "kubernetes.io/service-name": "web" } },
        "addressType": "IPv4",
        "ports": [{ "name": "http", "port": 8080 }],
        "endpoints": [{ "addresses": ["10.244.0.5"], "conditions": { "ready": true } }]
    }));
    (svc, slice)
}

/// Plain-HTTP Ingress `<ns>/<name>` routing `host` `/` to `<ns>/web:80`.
fn plain_ingress(ns: &str, name: &str, host: &str) -> Ingress {
    from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": name, "namespace": ns },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": host,
                "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }))
}

fn timed_ingress(ns: &str, name: &str, host: &str, created: &str) -> Ingress {
    from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": name, "namespace": ns, "creationTimestamp": created },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": host,
                "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }))
}

#[test]
fn the_older_ingress_wins_a_host_collision_regardless_of_cluster_id_order() {
    // The fix for cross-namespace host takeover: the winner is the OLDEST
    // claimant, not the smallest backend cluster id. Here the older Ingress is
    // in namespace "zzz" (cluster id "zzz.web.80"), which the previous
    // lexicographic policy would have made lose to the newer "aaa.web.80".
    let (svc_z, slice_z) = web_service_in("zzz");
    let (svc_a, slice_a) = web_service_in("aaa");
    let inputs = Inputs {
        ingresses: arcs(vec![
            timed_ingress("aaa", "web", "clash.example.com", "2024-01-01T00:00:00Z"),
            timed_ingress("zzz", "web", "clash.example.com", "2020-01-01T00:00:00Z"),
        ]),
        services: arcs(vec![svc_a, svc_z]),
        endpointslices: arcs(vec![slice_a, slice_z]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "one frontend per route key");
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("zzz.web.80"),
        "the older Ingress wins even though its cluster id sorts last"
    );
    let loser = out
        .results
        .iter()
        .find(|r| r.namespace == "aaa")
        .expect("aaa result");
    assert!(
        matches!(
            loser.problems.as_slice(),
            [Problem::RouteCollision { winner, .. }] if &*winner.object == "zzz/web"
        ),
        "the newer Ingress is told it lost to the older one: {loser:?}"
    );
    let winner = out
        .results
        .iter()
        .find(|r| r.namespace == "zzz")
        .expect("zzz result");
    assert!(winner.problems.is_empty(), "{winner:?}");
}

#[test]
fn cross_namespace_host_path_collision_is_reported_on_the_loser() {
    // Two Ingresses in different namespaces claim the same host+path with
    // different Services. Sōzu keys the route by host+path (not by cluster),
    // so only one can win — the winner must be the one the translator's dedup
    // already kept (smallest cluster id), and the loser must SEE the theft
    // instead of both owners reading accepted-with-no-problems.
    let (svc_a, slice_a) = web_service_in("aaa");
    let (svc_b, slice_b) = web_service_in("bbb");
    let inputs = Inputs {
        ingresses: arcs(vec![
            plain_ingress("bbb", "web", "clash.example.com"),
            plain_ingress("aaa", "web", "clash.example.com"),
        ]),
        services: arcs(vec![svc_a, svc_b]),
        endpointslices: arcs(vec![slice_a, slice_b]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "one frontend per route key");
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("aaa.web.80"),
        "with no timestamps, the tie-break is namespace/name: aaa before bbb"
    );
    let winner = out
        .results
        .iter()
        .find(|r| r.namespace == "aaa")
        .expect("aaa result");
    assert!(winner.problems.is_empty(), "{winner:?}");
    let loser = out
        .results
        .iter()
        .find(|r| r.namespace == "bbb")
        .expect("bbb result");
    assert_eq!(
        loser.problems,
        vec![Problem::RouteCollision {
            hostname: "clash.example.com".to_string(),
            path: "/".to_string(),
            winner: RouteHolder {
                kind: "Ingress",
                object: "aaa/web".into(),
                foreign: true,
            },
            key_only: false,
            kind_twin: false,
        }]
    );
    assert_eq!(
        loser.problems[0].to_string(),
        "host+path clash.example.com/ is already served by another namespace's Ingress; \
         this route was dropped"
    );
}

#[test]
fn the_documented_ingress_regex_spelling_is_admitted() {
    // An Ingress path must start with `/` (apiserver validation), so the
    // documented way to start-anchor an Ingress regex is a slash matched zero
    // times before the anchor. It has to compile on Sōzu's regex version, or
    // the documentation recommends a path the builder then refuses.
    let ingress: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "re", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": "re.example.com",
                "http": { "paths": [
                    { "path": "/{0}^/api(?:[/?](?-u:.*))?$", "pathType": "ImplementationSpecific",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);
    assert!(out.results[0].problems.is_empty(), "{:?}", out.results[0]);
    assert_eq!(
        out.ir.frontends[0].path,
        ir::PathMatch::Regex("/{0}^/api(?:[/?](?-u:.*))?$".into())
    );
}

#[test]
fn an_exact_path_collides_with_a_user_regex_spelling_the_same_rule() {
    // `Exact("/foo")` compiles to the same pattern as the user regex
    // `^/foo(?:\?(?-u:.*))?$`. The Exact path reads the path alone
    // (`REGEX_PATH`) and the Ingress regex the target with its query
    // (`REGEX`): two Sōzu keys now, which Sōzu would rank by insertion. They
    // still contend for one route, as when both were `REGEX`, so the collision
    // is arbitrated and reported here, on the compiled pattern, as a twin in
    // the other kind (`kind_twin`). This pair cannot come from a cluster: the
    // apiserver requires an Ingress path to start with `/`, and an HTTPRoute
    // `RegularExpression` spelling this pattern is path-only too, one Sōzu key
    // with the Exact path. The twin a cluster can produce is an Ingress regex
    // beside an HTTPRoute `RegularExpression` of the same text (`gateway.rs`);
    // the builder arbitrates both alike.
    let (svc_a, slice_a) = web_service_in("aaa");
    let (svc_b, slice_b) = web_service_in("bbb");
    let exact: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "exact", "namespace": "aaa" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": "clash.example.com",
                "http": { "paths": [
                    { "path": "/foo", "pathType": "Exact",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }));
    let regex: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "regex", "namespace": "bbb" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": "clash.example.com",
                "http": { "paths": [
                    { "path": "^/foo(?:\\?(?-u:.*))?$", "pathType": "ImplementationSpecific",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![regex, exact]),
        services: arcs(vec![svc_a, svc_b]),
        endpointslices: arcs(vec![slice_a, slice_b]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(
        out.ir.frontends.len(),
        1,
        "one frontend per compiled route key"
    );
    let loser = out
        .results
        .iter()
        .find(|r| r.namespace == "bbb")
        .expect("bbb result");
    assert!(
        matches!(
            loser.problems.as_slice(),
            [Problem::RouteCollision { hostname, winner, key_only: true, kind_twin: true, .. }]
                if hostname == "clash.example.com" && &*winner.object == "aaa/exact"
        ),
        "{loser:?}"
    );
}

#[test]
fn identical_duplicate_routes_are_benign_and_unreported() {
    // Two Ingresses claiming the same host+path with the SAME Service and the
    // same filters are a harmless overlap: one frontend, zero problems.
    let inputs = Inputs {
        ingresses: arcs(vec![
            plain_ingress("demo", "ing-a", "app.example.com"),
            plain_ingress("demo", "ing-b", "app.example.com"),
        ]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 1, "deduped to one frontend");
    for r in &out.results {
        assert!(r.problems.is_empty(), "{r:?}");
    }
}

/// Build Ingress `demo/dup` on `app.example.com` with `paths`, each a
/// `(pathType, path, Service, port)`, beside the Services `web` (80 named
/// `http`, and 81) and `api` (80). `tls` gives the host a certificate.
fn build_paths(
    paths: &[(&str, &str, &str, serde_json::Value)],
    tls: bool,
) -> sozu_gw_builder::BuildOutput {
    let paths: Vec<_> = paths
        .iter()
        .map(|(path_type, path, service, port)| {
            json!({ "path": path, "pathType": path_type,
                    "backend": { "service": { "name": service, "port": port } } })
        })
        .collect();
    let mut ingress: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "dup", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{ "host": "app.example.com", "http": { "paths": paths } }]
        }
    }));
    if tls {
        ingress.spec.as_mut().expect("spec").tls = Some(from_json(json!([
            { "hosts": ["app.example.com"], "secretName": "app-tls" }
        ])));
    }
    let service = |name: &str, ports: serde_json::Value| -> Service {
        from_json(json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": { "name": name, "namespace": "demo" },
            "spec": { "ports": ports }
        }))
    };
    let slice = |name: &str, ports: serde_json::Value| -> EndpointSlice {
        from_json(json!({
            "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
            "metadata": { "name": format!("{name}-abc"), "namespace": "demo",
                "labels": { "kubernetes.io/service-name": name } },
            "addressType": "IPv4",
            "ports": ports,
            "endpoints": [{ "addresses": ["10.244.0.5"], "conditions": { "ready": true } }]
        }))
    };
    let inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        services: arcs(vec![
            service(
                "web",
                json!([{ "name": "http", "port": 80 }, { "name": "alt", "port": 81 }]),
            ),
            service("api", json!([{ "name": "http", "port": 80 }])),
        ]),
        endpointslices: arcs(vec![
            slice(
                "web",
                json!([{ "name": "http", "port": 8080 }, { "name": "alt", "port": 8081 }]),
            ),
            slice("api", json!([{ "name": "http", "port": 8080 }])),
        ]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    build(&BuildConfig::default(), &inputs)
}

fn duplicate_match(path: &str, winner: &str, shadowed: &str, slash_folded: bool) -> Problem {
    Problem::DuplicateMatch {
        hostname: "app.example.com".to_string(),
        path: path.to_string(),
        winner: winner.to_string(),
        shadowed: shadowed.to_string(),
        slash_folded,
    }
}

#[test]
fn a_path_shadowed_within_its_ingress_is_reported() {
    // `/foo` and `/foo/` are one `Prefix` match: the first entry serves it,
    // and the backends listed after it get none of its requests. Each is
    // named once, however many entries repeat it.
    let port = || json!({ "number": 80 });
    let out = build_paths(
        &[
            ("Prefix", "/foo", "web", port()),
            ("Prefix", "/foo/", "api", port()),
            ("Prefix", "/foo", "api", port()),
            ("Prefix", "/foo", "web", json!({ "number": 81 })),
        ],
        false,
    );
    assert_eq!(out.ir.frontends.len(), 1, "one frontend per match");
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.web.80"),
        "the first entry keeps the match"
    );
    assert_eq!(
        out.results[0].problems,
        vec![
            duplicate_match("/foo", "demo.web.80", "demo.api.80", true),
            duplicate_match("/foo", "demo.web.80", "demo.web.81", true),
        ]
    );
    assert_eq!(out.results[0].problems[0].reason(), "DuplicateMatch");
    assert_eq!(
        out.results[0].problems[0].to_string(),
        "host+path app.example.com/foo is listed more than once in this Ingress, with different \
         backends: demo.web.80, listed earlier, serves it and demo.api.80 gets none of its \
         requests (a trailing slash does not tell two Prefix paths apart)"
    );
}

#[test]
fn a_shadowed_path_on_a_tls_host_is_reported_once_by_its_backends() {
    // The HTTP frontends both answer the HTTPS redirect and differ in nothing
    // a client sees; the HTTPS ones carry the difference.
    let out = build_paths(
        &[
            ("Exact", "/foo", "web", json!({ "number": 80 })),
            ("Exact", "/foo", "api", json!({ "number": 80 })),
        ],
        true,
    );
    assert_eq!(out.ir.frontends.len(), 2, "the redirect and the HTTPS one");
    assert_eq!(
        out.results[0].problems,
        vec![duplicate_match("/foo", "demo.web.80", "demo.api.80", false)]
    );
}

#[test]
fn a_shadowed_path_is_told_of_the_trailing_slash_only_where_it_is_ignored() {
    let port = || json!({ "number": 80 });
    for (path_type, path, hinted) in [
        ("Prefix", "/foo", true),
        ("Prefix", "/", false),
        ("Exact", "/foo/", false),
        ("ImplementationSpecific", "/r.*", false),
    ] {
        let out = build_paths(
            &[
                (path_type, path, "web", port()),
                (path_type, path, "api", port()),
            ],
            false,
        );
        let [problem @ Problem::DuplicateMatch { .. }] = out.results[0].problems.as_slice() else {
            panic!("{path_type} {path}: {:?}", out.results[0].problems);
        };
        assert_eq!(
            problem.to_string().contains("trailing slash"),
            hinted,
            "{path_type} {path}: {problem}"
        );
    }
}

#[test]
fn a_repeated_path_that_shadows_nothing_is_not_reported() {
    let number = || json!({ "number": 80 });
    for (case, paths, frontends) in [
        (
            "one Service port by number and by name",
            [
                ("Prefix", "/foo", "web", number()),
                ("Prefix", "/foo/", "web", json!({ "name": "http" })),
            ],
            1,
        ),
        (
            "an Exact path keeps its trailing slash",
            [
                ("Exact", "/foo", "web", number()),
                ("Exact", "/foo/", "api", number()),
            ],
            2,
        ),
        (
            "Exact and Prefix are two matches",
            [
                ("Exact", "/foo", "web", number()),
                ("Prefix", "/foo", "api", number()),
            ],
            2,
        ),
    ] {
        let out = build_paths(&paths, false);
        assert_eq!(out.ir.frontends.len(), frontends, "{case}");
        assert!(
            out.results[0].problems.is_empty(),
            "{case}: {:?}",
            out.results[0].problems
        );
    }

    // An earlier entry that programs nothing does not hold the match.
    let out = build_paths(
        &[
            ("Prefix", "/foo", "ghost", number()),
            ("Prefix", "/foo/", "api", number()),
        ],
        false,
    );
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.api.80")
    );
    assert!(
        matches!(
            out.results[0].problems.as_slice(),
            [Problem::ServiceNotFound { .. }]
        ),
        "{:?}",
        out.results[0].problems
    );
}

#[test]
fn a_shadowed_path_report_names_both_backends_whatever_the_path_length() {
    // An Ingress path has no length bound, an Event note has one.
    let service = |c: &str| format!("{}.{}.65535.tcp", "n".repeat(63), c.repeat(63));
    let message = Problem::DuplicateMatch {
        hostname: "h".repeat(253),
        path: format!("/{}", "é".repeat(5000)),
        winner: service("a"),
        shadowed: service("b"),
        slash_folded: true,
    }
    .to_string();
    assert!(message.len() <= 900, "{} bytes", message.len());
    assert!(message.contains(&service("a")), "{message}");
    assert!(message.contains(&service("b")), "{message}");
}

#[test]
fn referenced_services_cover_resolved_and_unresolved_backends() {
    // The EndpointSlice ping filter feeds on this set: a Service must be in it
    // whether it resolved or not — a slice appearing later for a still-broken
    // backend (ServiceNotFound, NoReadyEndpoints) has to wake the loop, or a
    // deploy that fixes the backend would never be routed to.
    let broken: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "ghost", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "host": "ghost.example.com",
                "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "ghost", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ingress_tls(), broken]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    let referenced: Vec<&str> = out.referenced_services.iter().map(|s| s.as_str()).collect();
    assert_eq!(
        referenced,
        vec!["demo/ghost", "demo/web"],
        "resolved and unresolved backends both count"
    );
}

#[test]
fn default_backend_only_ingress_reports_unsupported() {
    // spec.defaultBackend has no verified Sōzu mapping: an Ingress made of
    // only a defaultBackend builds to nothing, so the owner must see WHY
    // instead of accepted-with-no-problems while requests 404.
    let ing: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "defaultBackend": { "service": { "name": "web", "port": { "number": 80 } } }
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert!(out.ir.frontends.is_empty(), "defaultBackend is not routed");
    assert_eq!(
        out.results[0].problems,
        vec![Problem::DefaultBackendUnsupported]
    );
}

#[test]
fn default_backend_next_to_rules_still_builds_the_rules() {
    let mut ing = ingress_tls();
    ing.spec.as_mut().expect("spec").default_backend = Some(from_json(json!({
        "service": { "name": "web", "port": { "number": 80 } }
    })));
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(out.ir.frontends.len(), 2, "the rules translate as usual");
    assert!(out.results[0]
        .problems
        .contains(&Problem::DefaultBackendUnsupported));
}

#[test]
fn ingress_hostless_rule_maps_to_catch_all() {
    // An Ingress rule with no `host` is a catch-all: emit one plain-HTTP `*`
    // frontend (Sōzu DomainRule::Any), no HTTPS frontend, no cert, no problem.
    let ing: Ingress = from_json(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{
                "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
                ]}
            }]
        }
    }));
    let inputs = Inputs {
        ingresses: arcs(vec![ing]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(
        out.ir.frontends.len(),
        1,
        "only the HTTP catch-all frontend"
    );
    assert_eq!(out.ir.frontends[0].hostname, "*");
    assert!(!out.ir.frontends[0].tls);
    assert_eq!(out.ir.certificates.len(), 0);
    assert!(out.results[0].problems.is_empty(), "{:?}", out.results[0]);
}

#[test]
fn problem_display_carries_the_detail_and_reason_stays_machine_readable() {
    let p = Problem::ServicePortNotFound {
        service: "demo/web".into(),
        port: "http".into(),
    };
    assert!(p.to_string().contains("demo/web") && p.to_string().contains("http"));
    assert_eq!(p.reason(), "ServicePortNotFound");

    let p = Problem::PortNotExposed {
        listener: "https".into(),
        declared: 8443,
        protocol: "HTTPS".into(),
        exposed: vec![443],
    };
    // The declared port and the menu both appear: knowing 8443 is wrong is
    // useless without knowing 443 was available.
    assert!(p.to_string().contains("8443") && p.to_string().contains("443"));
    assert_eq!(
        p.listener(),
        Some("https"),
        "listener-scoped variants say so"
    );
    assert_eq!(Problem::TimeoutsUnsupported.listener(), None);

    let p = Problem::InvalidPathRegex {
        path: "/foo([".into(),
        reason: "unclosed character class".into(),
    };
    assert!(p.to_string().contains("/foo([") && p.to_string().contains("unclosed"));
    assert_eq!(p.reason(), "InvalidPathRegex");
}

#[test]
fn colliding_binds_are_detected_on_the_bind_not_the_advertised_key() {
    // The trap the table exists to catch. These two entries collide on nothing
    // a user reads — different name, different advertised port, different
    // protocol — and still resolve to one socket. Sōzu would reject the second
    // listener add, and since the translation is all-or-nothing the whole
    // reconcile fails with it.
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
                name: "postgres".into(),
                port: 5432,
                bind: 8080,
                protocol: ExposedProtocol::Tcp,
                transport: None,
                owner: None,
            },
        ],
        ..Default::default()
    };

    let clashes = cfg.colliding_binds();
    assert_eq!(clashes.len(), 1, "one pair collides: {clashes:?}");
    assert_eq!(clashes[0].0.name, "http");
    assert_eq!(clashes[0].1.name, "postgres");

    // The advertised keys really are distinct, which is the whole point.
    assert_ne!(
        (clashes[0].0.protocol, clashes[0].0.port),
        (clashes[0].1.protocol, clashes[0].1.port)
    );
}

#[test]
fn the_chart_default_shape_is_collision_free() {
    let cfg = BuildConfig {
        exposure: vec![
            ExposedPort {
                name: "http".into(),
                port: 80,
                bind: 8080,
                protocol: ExposedProtocol::Http,
                transport: Some("TCP".into()),
                owner: None,
            },
            ExposedPort {
                name: "https".into(),
                port: 443,
                bind: 8443,
                protocol: ExposedProtocol::Https,
                transport: Some("TCP".into()),
                owner: None,
            },
        ],
        ..Default::default()
    };
    assert!(cfg.colliding_binds().is_empty());
    assert_eq!(cfg.advertised_for(ExposedProtocol::Http), Some(80));
    assert_eq!(
        cfg.bind_for(ExposedProtocol::Https).map(|a| a.port()),
        Some(8443)
    );
    // A layer-4 route may not land on a bind an exposed entry already holds.
    assert_eq!(cfg.reserved_binds(), [8080, 8443].into_iter().collect());
}

#[test]
fn an_l4_port_names_its_owner_and_http_stays_shared() {
    // HTTP and HTTPS multiplex on hostname, so any number of Gateways share
    // them. A layer-4 port carries exactly one route and has no hostname to
    // arbitrate with, so it names the namespace allowed to claim it.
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
                name: "postgres".into(),
                port: 5432,
                bind: 5432,
                protocol: ExposedProtocol::Tcp,
                transport: None,
                owner: Some("data".into()),
            },
        ],
        ..Default::default()
    };
    assert_eq!(
        cfg.exposed(ExposedProtocol::Http, 80)
            .and_then(|e| e.owner.as_deref()),
        None
    );
    assert_eq!(
        cfg.exposed(ExposedProtocol::Tcp, 5432)
            .and_then(|e| e.owner.as_deref()),
        Some("data")
    );
    // A port nobody exposes is simply not on the menu.
    assert!(cfg.exposed(ExposedProtocol::Tcp, 9999).is_none());
    assert_eq!(cfg.advertised_ports(ExposedProtocol::Tcp), vec![5432]);
}

/// The default table without its `missing` entry: the chart refuses to render
/// one, but a controller run without the chart may be given it.
fn cfg_without(missing: ExposedProtocol) -> BuildConfig {
    let mut cfg = BuildConfig::default();
    cfg.exposure.retain(|e| e.protocol != missing);
    cfg
}

fn tls_ingress_inputs() -> Inputs {
    Inputs {
        ingresses: arcs(vec![ingress_tls()]),
        services: arcs(vec![web_service()]),
        endpointslices: arcs(vec![web_slice()]),
        secrets: arcs(vec![tls_secret("demo", "app-tls", CERT_A, KEY_A)]),
        ..Default::default()
    }
}

/// The same Ingress without its `tls`, so it needs HTTP alone.
fn plain_ingress_inputs() -> Inputs {
    let mut ingress = ingress_tls();
    ingress.spec.as_mut().expect("spec").tls = None;
    Inputs {
        ingresses: arcs(vec![ingress]),
        ..tls_ingress_inputs()
    }
}

#[test]
fn a_tls_ingress_without_an_https_exposure_is_reported_and_serves_plain_http() {
    let out = build(&cfg_without(ExposedProtocol::Https), &tls_ingress_inputs());
    assert_eq!(
        out.results[0].problems,
        vec![Problem::ProtocolNotExposed { protocol: "HTTPS" }]
    );
    assert!(out.ir.certificates.is_empty());
    assert_eq!(out.ir.backends.len(), 2);
    let [frontend] = out.ir.frontends.as_slice() else {
        panic!("one plain-HTTP frontend: {:?}", out.ir.frontends);
    };
    assert!(!frontend.tls);
    assert_eq!(frontend.listener.port(), 80);
    // As for a certificate that does not load: the automatic redirect would
    // lead nowhere.
    assert_eq!(frontend.filters.redirect, None);
}

#[test]
fn a_tls_ingress_without_an_http_exposure_is_reported_and_serves_https() {
    // With or without the automatic redirect, port 80 answers nothing.
    for ssl_redirect in ["true", "false"] {
        let mut ingress = ingress_tls();
        ingress.metadata.annotations = Some(BTreeMap::from([(
            "sozu.io/ssl-redirect".to_string(),
            ssl_redirect.to_string(),
        )]));
        let inputs = Inputs {
            ingresses: arcs(vec![ingress]),
            ..tls_ingress_inputs()
        };
        let out = build(&cfg_without(ExposedProtocol::Http), &inputs);
        assert_eq!(
            out.results[0].problems,
            vec![Problem::ProtocolNotExposed { protocol: "HTTP" }]
        );
        assert_eq!(out.ir.certificates.len(), 1);
        assert_eq!(out.ir.backends.len(), 2);
        let [frontend] = out.ir.frontends.as_slice() else {
            panic!("one HTTPS frontend: {:?}", out.ir.frontends);
        };
        assert!(frontend.tls);
        assert_eq!(frontend.listener.port(), 443);
        assert_eq!(frontend.filters.redirect, None);
    }
}

#[test]
fn an_ingress_without_tls_needs_the_http_exposure_only() {
    let inputs = plain_ingress_inputs();
    let served = build(&cfg_without(ExposedProtocol::Https), &inputs);
    assert!(served.results[0].problems.is_empty());
    assert_eq!(served.ir, build(&BuildConfig::default(), &inputs).ir);
    assert_eq!(served.ir.frontends.len(), 1);

    let out = build(&cfg_without(ExposedProtocol::Http), &inputs);
    assert_eq!(
        out.results[0].problems,
        vec![Problem::ProtocolNotExposed { protocol: "HTTP" }]
    );
    // No cluster is left behind unreferenced either.
    assert_eq!(out.ir, ir::Ir::default());
}

#[test]
fn a_host_without_a_certificate_leaves_its_tls_sibling_served_without_http() {
    let mut ingress = ingress_tls();
    let rules = ingress.spec.as_mut().and_then(|s| s.rules.as_mut());
    let rules = rules.expect("rules");
    let mut plain = rules[0].clone();
    plain.host = Some("plain.example.com".to_string());
    rules.insert(0, plain);
    let inputs = Inputs {
        ingresses: arcs(vec![ingress]),
        ..tls_ingress_inputs()
    };
    let out = build(&cfg_without(ExposedProtocol::Http), &inputs);
    assert_eq!(
        out.results[0].problems,
        vec![Problem::ProtocolNotExposed { protocol: "HTTP" }]
    );
    let [frontend] = out.ir.frontends.as_slice() else {
        panic!("one HTTPS frontend: {:?}", out.ir.frontends);
    };
    assert_eq!(
        (frontend.hostname.as_str(), frontend.tls),
        ("app.example.com", true)
    );
}

#[test]
fn an_ingress_no_exposed_port_can_serve_programs_nothing() {
    // Without a certificate the host needs HTTP; without either protocol even
    // a loadable one serves nothing. No cluster is left behind unreferenced.
    let mut without_secret = tls_ingress_inputs();
    without_secret.secrets.clear();
    let neither = BuildConfig {
        exposure: vec![],
        ..Default::default()
    };
    for (cfg, inputs, problems) in [
        (
            cfg_without(ExposedProtocol::Http),
            without_secret,
            vec![
                Problem::SecretNotFound {
                    secret: "app-tls".to_string(),
                },
                Problem::ProtocolNotExposed { protocol: "HTTP" },
            ],
        ),
        (
            neither,
            tls_ingress_inputs(),
            vec![
                Problem::ProtocolNotExposed { protocol: "HTTPS" },
                Problem::ProtocolNotExposed { protocol: "HTTP" },
            ],
        ),
    ] {
        let out = build(&cfg, &inputs);
        assert_eq!(out.results[0].problems, problems);
        assert_eq!(out.ir, ir::Ir::default());
    }
}

#[test]
fn a_missing_protocol_is_reported_once_per_ingress() {
    let mut inputs = tls_ingress_inputs();
    let mut ingress = ingress_tls();
    let spec = ingress.spec.as_mut().expect("spec");
    let tls = spec.tls.as_mut().expect("tls");
    tls.push(tls[0].clone());
    let rules = spec.rules.as_mut().expect("rules");
    let mut other = rules[0].clone();
    other.host = Some("other.example.com".to_string());
    rules.push(other);
    inputs.ingresses = arcs(vec![ingress]);

    let neither = BuildConfig {
        exposure: vec![],
        ..Default::default()
    };
    assert_eq!(
        build(&neither, &inputs).results[0].problems,
        vec![
            Problem::ProtocolNotExposed { protocol: "HTTPS" },
            Problem::ProtocolNotExposed { protocol: "HTTP" },
        ]
    );
}
