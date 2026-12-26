//! `BuildConfig::ingress_hostname_ownership`: an Ingress hostname belongs to
//! the namespace of the oldest Ingress with a rule for it.

use std::collections::BTreeSet;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use k8s_openapi::ByteString;
use serde_json::json;

use sozu_gw_builder::{build, BuildConfig, BuildOutput, Inputs, Problem};

const CERT: &str = include_str!("fixtures/cert_a.pem");
const KEY: &str = include_str!("fixtures/key_a.pem");
const OTHER_CERT: &str = include_str!("fixtures/cert_b.pem");
const OTHER_KEY: &str = include_str!("fixtures/key_b.pem");

const OLD: Option<&str> = Some("2020-01-01T00:00:00Z");
const NEW: Option<&str> = Some("2026-01-01T00:00:00Z");

fn object<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
    serde_json::from_value(value).expect("valid fixture")
}

fn ownership() -> BuildConfig {
    BuildConfig {
        ingress_hostname_ownership: true,
        ..Default::default()
    }
}

/// An Ingress with one rule per `(host, pathType, path)`, a `None` host being
/// a rule without one, all to its namespace's Service `web`.
fn ingress(
    namespace: &str,
    name: &str,
    created: Option<&str>,
    rules: &[(Option<&str>, &str, &str)],
) -> Ingress {
    let rules: Vec<_> = rules
        .iter()
        .map(|(host, path_type, path)| {
            let mut rule = json!({ "http": { "paths": [{
                "path": path, "pathType": path_type,
                "backend": { "service": { "name": "web", "port": { "number": 80 } } }
            }] } });
            if let Some(host) = host {
                rule["host"] = json!(host);
            }
            rule
        })
        .collect();
    let mut value = json!({
        "metadata": { "name": name, "namespace": namespace },
        "spec": { "ingressClassName": "sozu", "rules": rules }
    });
    if let Some(created) = created {
        value["metadata"]["creationTimestamp"] = json!(created);
    }
    object(value)
}

/// `ingress` with a TLS entry for `host`, from its namespace's Secret `tls`.
fn with_tls(mut ingress: Ingress, host: &str) -> Ingress {
    let spec = ingress.spec.as_mut().expect("a spec");
    spec.tls = Some(vec![object(
        json!({ "hosts": [host], "secretName": "tls" }),
    )]);
    ingress
}

/// The given Ingresses, with Service `web`, its pod and Secret `tls` in each
/// of `namespaces`.
fn inputs(namespaces: &[&str], ingresses: Vec<Ingress>) -> Inputs {
    let service = |ns: &&str| -> Arc<Service> {
        Arc::new(object(json!({
            "metadata": { "name": "web", "namespace": ns },
            "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
        })))
    };
    let slice = |ns: &&str| -> Arc<EndpointSlice> {
        Arc::new(object(json!({
            "metadata": { "name": "web-1", "namespace": ns,
                "labels": { "kubernetes.io/service-name": "web" } },
            "addressType": "IPv4",
            "ports": [{ "name": "http", "port": 8080 }],
            "endpoints": [{ "addresses": ["10.0.0.1"], "conditions": { "ready": true } }]
        })))
    };
    let secret = |ns: &&str| -> Arc<Secret> {
        let mut secret: Secret = object(json!({
            "metadata": { "name": "tls", "namespace": ns }, "type": "kubernetes.io/tls"
        }));
        let pem = |s: &str| ByteString(s.as_bytes().to_vec());
        secret.data = Some(
            [
                ("tls.crt".to_string(), pem(CERT)),
                ("tls.key".to_string(), pem(KEY)),
            ]
            .into(),
        );
        Arc::new(secret)
    };
    Inputs {
        ingresses: ingresses.into_iter().map(Arc::new).collect(),
        services: namespaces.iter().map(service).collect(),
        endpointslices: namespaces.iter().map(slice).collect(),
        secrets: namespaces.iter().map(secret).collect(),
        ..Default::default()
    }
}

/// `(hostname, cluster)` of every frontend.
fn served(out: &BuildOutput) -> BTreeSet<(&str, &str)> {
    out.ir
        .frontends
        .iter()
        .map(|f| (f.hostname.as_str(), f.cluster_id.as_deref().unwrap_or("-")))
        .collect()
}

fn problems<'a>(out: &'a BuildOutput, namespace: &str, name: &str) -> &'a [Problem] {
    let result = out
        .results
        .iter()
        .find(|r| r.namespace == namespace && r.name == name);
    &result.expect("a result per Ingress").problems
}

fn owned_elsewhere(hostnames: &[&str]) -> Problem {
    Problem::HostnameOwnedByOtherNamespace {
        hostnames: hostnames.iter().map(|h| h.to_string()).collect(),
    }
}

const SHOP: Option<&str> = Some("shop.example.com");

/// An older site over HTTPS in `first`, and a newer Ingress of `second` with a
/// path on the same host that no route key of the site clashes with.
fn site_and_newcomer() -> Vec<Ingress> {
    vec![
        with_tls(
            ingress(
                "first",
                "site",
                OLD,
                &[(SHOP, "Prefix", "/"), (SHOP, "Prefix", "/api")],
            ),
            "shop.example.com",
        ),
        with_tls(
            ingress(
                "second",
                "newcomer",
                NEW,
                &[
                    (SHOP, "ImplementationSpecific", "/.*"),
                    (Some("own.example.com"), "Prefix", "/"),
                ],
            ),
            "shop.example.com",
        ),
    ]
}

/// The default: hostnames are shared, and only a route key is arbitrated.
#[test]
fn off_by_default_every_namespace_may_add_paths_to_a_hostname() {
    let out = build(
        &BuildConfig::default(),
        &inputs(&["first", "second"], site_and_newcomer()),
    );

    assert!(served(&out).contains(&("shop.example.com", "first.web.80")));
    assert!(served(&out).contains(&("shop.example.com", "second.web.80")));
    assert!(problems(&out, "second", "newcomer").is_empty());
}

/// Neither listener carries the newer namespace's path, whatever order the
/// objects are read in; its rule on a hostname of its own stays.
#[test]
fn a_hostname_belongs_to_the_namespace_of_its_oldest_ingress() {
    let mut reversed = site_and_newcomer();
    reversed.reverse();
    for ingresses in [site_and_newcomer(), reversed] {
        let out = build(&ownership(), &inputs(&["first", "second"], ingresses));

        assert_eq!(
            served(&out),
            [
                ("own.example.com", "second.web.80"),
                ("shop.example.com", "first.web.80"),
            ]
            .into()
        );
        // Two paths, on both listeners.
        let shop = out
            .ir
            .frontends
            .iter()
            .filter(|f| f.hostname == "shop.example.com");
        assert_eq!(shop.count(), 4);
        assert!(problems(&out, "first", "site").is_empty());
        assert_eq!(
            problems(&out, "second", "newcomer"),
            [owned_elsewhere(&["shop.example.com"])]
        );
    }
}

/// The report tells the tenant what happened without naming whose it is.
#[test]
fn the_report_does_not_name_the_other_tenant() {
    let out = build(
        &ownership(),
        &inputs(&["first", "second"], site_and_newcomer()),
    );

    let problem = &problems(&out, "second", "newcomer")[0];
    assert_eq!(problem.reason(), "HostnameOwnedByOtherNamespace");
    let message = problem.to_string();
    assert!(message.contains("\"shop.example.com\""), "{message}");
    assert!(!message.contains("first"), "{message}");
    assert!(!message.contains("site"), "{message}");
}

/// Certificates keep their own arbitration, per name as written: a refused
/// Ingress's is loaded for the exact host beside an owner's wildcard, and
/// loses the name once the owner's older Ingress lists that host too.
#[test]
fn a_refused_ingress_keeps_a_certificate_name_the_owner_does_not_list() {
    for (owner_tls, newcomer_keeps_name) in [("*.example.com", true), ("shop.example.com", false)] {
        let site = ingress("first", "site", OLD, &[(SHOP, "Prefix", "/")]);
        let newcomer = ingress("second", "newcomer", NEW, &[(SHOP, "Prefix", "/x")]);
        let mut inputs = inputs(
            &["first", "second"],
            vec![
                with_tls(site, owner_tls),
                with_tls(newcomer, "shop.example.com"),
            ],
        );
        let secret = Arc::make_mut(&mut inputs.secrets[1]);
        let pem = |s: &str| ByteString(s.as_bytes().to_vec());
        secret.data = Some(
            [
                ("tls.crt".to_string(), pem(OTHER_CERT)),
                ("tls.key".to_string(), pem(OTHER_KEY)),
            ]
            .into(),
        );

        let out = build(&ownership(), &inputs);

        assert_eq!(served(&out), [("shop.example.com", "first.web.80")].into());
        let names: BTreeSet<&str> = out
            .ir
            .certificates
            .iter()
            .flat_map(|c| c.names.iter().map(String::as_str))
            .collect();
        assert_eq!(out.ir.certificates.len(), names.len());
        assert!(names.contains(owner_tls));
        assert_eq!(names.len(), 1 + usize::from(newcomer_keeps_name));
        let reasons: Vec<_> = problems(&out, "second", "newcomer")
            .iter()
            .map(Problem::reason)
            .collect();
        assert!(reasons.contains(&"HostnameOwnedByOtherNamespace"));
        assert_eq!(
            reasons.contains(&"CertificateNameClaimed"),
            !newcomer_keeps_name
        );
    }
}

/// A refused rule programs nothing at all: no cluster, no backend, and its
/// Service is not one whose endpoints matter.
#[test]
fn a_refused_rule_does_not_resolve_its_backend() {
    let out = build(
        &ownership(),
        &inputs(
            &["first", "second"],
            vec![
                ingress("first", "site", OLD, &[(SHOP, "Prefix", "/")]),
                ingress("second", "newcomer", NEW, &[(SHOP, "Prefix", "/x")]),
            ],
        ),
    );

    assert!(out.ir.clusters.iter().all(|c| c.id == "first.web.80"));
    assert!(!out.referenced_services.contains("second/web"));
}

/// Ingresses of the owning namespace share its hostname, even one newer than
/// another namespace's refused claim.
#[test]
fn the_owning_namespace_may_split_its_hostname_over_ingresses() {
    let out = build(
        &ownership(),
        &inputs(
            &["first", "second"],
            vec![
                ingress("first", "site", OLD, &[(SHOP, "Prefix", "/")]),
                ingress(
                    "second",
                    "newcomer",
                    Some("2023-01-01T00:00:00Z"),
                    &[(SHOP, "Prefix", "/api")],
                ),
                ingress("first", "api", NEW, &[(SHOP, "Prefix", "/api")]),
            ],
        ),
    );

    assert_eq!(served(&out), [("shop.example.com", "first.web.80")].into());
    assert_eq!(out.ir.frontends.len(), 2);
    assert!(problems(&out, "first", "api").is_empty());
}

/// The order is the one that settles a route key: the joined `namespace/name`
/// breaks a tie (`-` sorts before `/`), and an object without a timestamp
/// comes last.
#[test]
fn age_ties_are_settled_as_for_a_route_key() {
    for (a, z) in [(OLD, OLD), (None, None), (None, NEW)] {
        let out = build(
            &ownership(),
            &inputs(
                &["a", "a-b"],
                vec![
                    ingress("a", "a", a, &[(SHOP, "Prefix", "/a")]),
                    ingress("a-b", "z", z, &[(SHOP, "Prefix", "/z")]),
                ],
            ),
        );
        assert_eq!(served(&out), [("shop.example.com", "a-b.web.80")].into());
    }
}

/// `*.example.com`, a name it covers and rules without a host are three
/// hostnames, each owned on its own.
#[test]
fn wildcard_exact_and_hostless_rules_are_owned_as_written() {
    let wildcard = Some("*.example.com");
    let out = build(
        &ownership(),
        &inputs(
            &["first", "second", "third"],
            vec![
                ingress("first", "wildcard", OLD, &[(wildcard, "Prefix", "/")]),
                ingress(
                    "second",
                    "exact",
                    Some("2021-01-01T00:00:00Z"),
                    &[(SHOP, "Prefix", "/"), (None, "Prefix", "/")],
                ),
                ingress(
                    "third",
                    "late",
                    NEW,
                    &[
                        (SHOP, "Prefix", "/a"),
                        (wildcard, "Prefix", "/b"),
                        (None, "Prefix", "/c"),
                    ],
                ),
            ],
        ),
    );

    assert_eq!(
        served(&out),
        [
            ("*", "second.web.80"),
            ("*.example.com", "first.web.80"),
            ("shop.example.com", "second.web.80"),
        ]
        .into()
    );
    assert_eq!(
        problems(&out, "third", "late"),
        [owned_elsewhere(&["*", "*.example.com", "shop.example.com"])]
    );
}

/// A hostname is held by the rule that names it, not by what the rule
/// programs: a Service missing for a moment must not hand the hostname over.
#[test]
fn a_rule_that_programs_nothing_still_holds_its_hostname() {
    let out = build(
        &ownership(),
        // No Service in `first`.
        &inputs(
            &["second"],
            vec![
                ingress("first", "site", OLD, &[(SHOP, "Prefix", "/")]),
                ingress("second", "newcomer", NEW, &[(SHOP, "Prefix", "/")]),
            ],
        ),
    );

    assert!(out.ir.frontends.is_empty());
    assert_eq!(
        problems(&out, "second", "newcomer"),
        [owned_elsewhere(&["shop.example.com"])]
    );
}

/// An Ingress of another class is not served here and claims nothing here.
#[test]
fn an_ingress_of_another_class_owns_no_hostname() {
    let mut other = ingress("first", "site", OLD, &[(SHOP, "Prefix", "/")]);
    other.spec.as_mut().expect("a spec").ingress_class_name = Some("nginx".to_string());
    let out = build(
        &ownership(),
        &inputs(
            &["first", "second"],
            vec![
                other,
                ingress("second", "newcomer", NEW, &[(SHOP, "Prefix", "/")]),
            ],
        ),
    );

    assert_eq!(served(&out), [("shop.example.com", "second.web.80")].into());
    assert!(problems(&out, "second", "newcomer").is_empty());
}

/// Gateway API routes follow their Gateway's `allowedRoutes`: an Ingress's
/// hostname does not refuse them, nor theirs an Ingress.
#[test]
fn gateway_api_routes_are_not_concerned() {
    let mut inputs = inputs(
        &["first", "second", "third"],
        vec![ingress("second", "site", NEW, &[(SHOP, "Prefix", "/")])],
    );
    inputs.gateway_classes = vec![Arc::new(object(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    })))];
    inputs.gateways = vec![Arc::new(object(json!({
        "metadata": { "name": "gw", "namespace": "first" },
        "spec": { "gatewayClassName": "sozu", "listeners": [{
            "name": "http", "port": 80, "protocol": "HTTP",
            "allowedRoutes": { "namespaces": { "from": "All" } }
        }] }
    })))];
    let route = |ns: &str, created: &str, path: &str| {
        Arc::new(object(json!({
            "metadata": { "name": "route", "namespace": ns, "creationTimestamp": created },
            "spec": {
                "parentRefs": [{ "name": "gw", "namespace": "first" }],
                "hostnames": ["shop.example.com"],
                "rules": [{
                    "matches": [{ "path": { "type": "PathPrefix", "value": path } }],
                    "backendRefs": [{ "name": "web", "port": 80 }]
                }]
            }
        })))
    };
    inputs.http_routes = vec![
        route("first", "2020-01-01T00:00:00Z", "/old"),
        route("third", "2027-01-01T00:00:00Z", "/new"),
    ];

    let out = build(&ownership(), &inputs);

    assert_eq!(
        served(&out),
        [
            ("shop.example.com", "first.web.80"),
            ("shop.example.com", "second.web.80"),
            ("shop.example.com", "third.web.80"),
        ]
        .into()
    );
    assert!(problems(&out, "second", "site").is_empty());
}

/// A tenant sets how many hostnames its Ingress names: they make one report,
/// which fits an Event note, and cost no scan per hostname.
#[test]
fn any_number_of_refused_hostnames_is_one_bounded_report() {
    let label = "a".repeat(60);
    let hosts: Vec<String> = (0..50_000)
        .map(|i| format!("{label}.{label}.{label}.h{i:05}.example.com"))
        .collect();
    let rules: Vec<_> = hosts
        .iter()
        .map(|h| (Some(h.as_str()), "Prefix", "/"))
        .collect();
    let out = build(
        &ownership(),
        &inputs(
            &["second"],
            vec![
                ingress("first", "site", OLD, &rules),
                ingress("second", "newcomer", NEW, &rules),
            ],
        ),
    );

    let [problem] = problems(&out, "second", "newcomer") else {
        panic!("one report");
    };
    let message = problem.to_string();
    assert!(message.len() <= 900, "{} bytes", message.len());
    assert!(message.ends_with("and 49997 more"), "{message}");
}
