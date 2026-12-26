//! One object's reports: each distinct problem listed once, in the order it
//! was found, at a cost that stays linear in how many there are. `build` runs
//! inline in the global reconcile, so what one object's reports cost, every
//! other tenant's change waits for.

use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use serde_json::{json, Value};

use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol, HealthCheckDefault, Inputs,
    Problem,
};

/// Tens of thousands of distinct problems on one object.
const PROBLEMS: usize = 30_000;

/// How many times fewer problems the build each test weighs its own against
/// reports.
const SCALE: usize = 8;

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

/// The build, and how long it kept this thread on a CPU: the tests the
/// harness runs beside this one inflate the wall clock. As in the
/// bounded-work tests of `header_matches.rs`, from
/// `/proc/thread-self/schedstat`, or the wall clock where Linux does not
/// report it.
fn timed_build(cfg: &BuildConfig, inputs: &Inputs) -> (BuildOutput, Duration) {
    fn ns() -> Option<u64> {
        std::fs::read_to_string("/proc/thread-self/schedstat")
            .ok()?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    }
    let (before, started) = (ns(), std::time::Instant::now());
    let out = build(cfg, inputs);
    let spent = match (before, ns()) {
        (Some(before), Some(after)) => Duration::from_nanos(after - before),
        _ => started.elapsed(),
    };
    (out, spent)
}

/// `full`, the build reporting [`PROBLEMS`] problems, against `part`, the same
/// build reporting [`SCALE`] times fewer on the same machine. Linear work
/// costs `SCALE` times more, a search of the object's list per report `SCALE`
/// squared: twice `SCALE`, plus half a second for noise, is far from both. A
/// bound in seconds is flaky on a slow runner and blind on a fast one
/// (`build_bounded` in `header_matches.rs` has the measurements). For scale,
/// the full builds take 0.3 to 1.1 s in a debug build on a workstation, where
/// the search took 10 to 17 s on the same inputs.
fn assert_linear(full: Duration, part: Duration) {
    let fewer = PROBLEMS / SCALE;
    eprintln!("{full:?} for {PROBLEMS} problems, {part:?} for {fewer}");
    assert!(
        full <= part * (2 * SCALE as u32) + Duration::from_millis(500),
        "{full:?} for {PROBLEMS} problems, {part:?} for {fewer}"
    );
}

/// The Ingress `demo/<name>`, one rule per `(host, service)`, each `/` to the
/// Service port named `web`.
fn ingress(name: &str, created: &str, rules: &[(String, String)]) -> Arc<Ingress> {
    let rules: Vec<Value> = rules
        .iter()
        .map(|(host, service)| {
            json!({ "host": host, "http": { "paths": [
                { "path": "/", "pathType": "Prefix",
                  "backend": { "service": { "name": service, "port": { "name": "web" } } } }
            ]}})
        })
        .collect();
    Arc::new(from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
        "spec": { "ingressClassName": "sozu", "rules": rules }
    })))
}

fn service(name: &str, annotations: Value, port: Value) -> Arc<Service> {
    Arc::new(from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "annotations": annotations },
        "spec": { "ports": [port] }
    })))
}

fn slice(service: &str, suffix: &str, address_type: &str, address: &str) -> Arc<EndpointSlice> {
    Arc::new(from_json(json!({
        "metadata": { "name": format!("{service}-{suffix}"), "namespace": "demo",
            "labels": { "kubernetes.io/service-name": service } },
        "addressType": address_type,
        "ports": [{ "name": "web", "port": 8080 }],
        "endpoints": [{ "addresses": [address], "conditions": { "ready": true } }]
    })))
}

/// `n` hostnames Sōzu refuses, each its own problem.
fn refused_hosts(n: usize) -> impl Iterator<Item = String> {
    (0..n).map(|i| format!("xn--a.h{i}.example.com"))
}

fn problems_of<'a>(out: &'a BuildOutput, name: &str) -> &'a [Problem] {
    &out.results
        .iter()
        .find(|r| r.name == name)
        .expect("a result per Ingress")
        .problems
}

/// Each refused hostname is reported where it is first met, whether or not
/// a later rule repeats it.
#[test]
fn refused_hostnames_are_listed_once_each_in_order() {
    let inputs = |hosts: &[String]| {
        let rules: Vec<(String, String)> = hosts
            .iter()
            .chain(hosts)
            .map(|host| (host.clone(), "web".to_string()))
            .collect();
        Inputs {
            ingresses: vec![ingress("many", "2026-01-01T00:00:00Z", &rules)],
            ..Default::default()
        }
    };
    let hosts: Vec<String> = refused_hosts(PROBLEMS).collect();

    let (out, spent) = timed_build(&BuildConfig::default(), &inputs(&hosts));

    let reported: Vec<&str> = problems_of(&out, "many")
        .iter()
        .map(|p| match p {
            Problem::InvalidHostname { hostname, .. } => hostname.as_str(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(
        reported == hosts,
        "not once each, in order: {:?}",
        &reported[..9]
    );
    let fewer = inputs(&hosts[..PROBLEMS / SCALE]);
    assert_linear(spent, timed_build(&BuildConfig::default(), &fewer).1);
}

/// An Ingress losing every one of its route keys to an older one is told of
/// each, once.
#[test]
fn lost_route_keys_are_listed_once_each() {
    let inputs = |keys: usize| {
        let rules = |service: &str| -> Vec<(String, String)> {
            (0..keys)
                .map(|i| (format!("h{i}.example.com"), service.to_string()))
                .collect()
        };
        let port = json!({ "name": "web", "port": 80, "targetPort": 8080 });
        Inputs {
            ingresses: vec![
                ingress("older", "2026-01-01T00:00:00Z", &rules("one")),
                ingress("newer", "2026-02-01T00:00:00Z", &rules("two")),
            ],
            services: vec![
                service("one", json!({}), port.clone()),
                service("two", json!({}), port),
            ],
            endpointslices: vec![
                slice("one", "1", "IPv4", "10.244.0.1"),
                slice("two", "1", "IPv4", "10.244.0.2"),
            ],
            ..Default::default()
        }
    };

    let (out, spent) = timed_build(&BuildConfig::default(), &inputs(PROBLEMS));

    assert!(problems_of(&out, "older").is_empty());
    let problems = problems_of(&out, "newer");
    assert_eq!(problems.len(), PROBLEMS);
    assert!(problems
        .iter()
        .all(|p| matches!(p, Problem::RouteCollision { .. })));
    let fewer = inputs(PROBLEMS / SCALE);
    assert_linear(spent, timed_build(&BuildConfig::default(), &fewer).1);
}

/// What is reported per Service: a port protocol Sōzu cannot speak, a health
/// check it would refuse, endpoints that are names, and a policy closing the
/// port. Each once however many rules reach the Service, in the order the
/// build finds them.
#[test]
fn reports_about_the_services_are_listed_once_each_in_order() {
    const REPORTS: usize = 3;
    let named = |problems: usize| -> Vec<String> {
        (0..problems / REPORTS).map(|i| format!("s{i}")).collect()
    };
    let inputs = |services: &[String]| {
        let rules: Vec<(String, String)> = ["a", "b"]
            .iter()
            .flat_map(|prefix| {
                services
                    .iter()
                    .map(move |s| (format!("{prefix}-{s}.example.com"), s.clone()))
            })
            .collect();
        let mut inputs = Inputs {
            ingresses: vec![ingress("many", "2026-01-01T00:00:00Z", &rules)],
            ..Default::default()
        };
        for (i, name) in services.iter().enumerate() {
            inputs.services.push(service(
                name,
                json!({ "sozu.io/health-check": "nonsense" }),
                json!({ "name": "web", "port": 80, "targetPort": 8080,
                        "appProtocol": "kubernetes.io/wss" }),
            ));
            inputs
                .endpointslices
                .push(slice(name, "names", "FQDN", "db.example.net"));
            inputs.endpointslices.push(slice(
                name,
                "1",
                "IPv4",
                &format!("10.1.{}.{}", i / 256, i % 256),
            ));
        }
        inputs
    };
    let (services, fewer) = (named(PROBLEMS), named(PROBLEMS / SCALE));

    let (out, spent) = timed_build(&BuildConfig::default(), &inputs(&services));
    let found: Vec<(&str, String)> = problems_of(&out, "many")
        .iter()
        .map(|p| match p {
            Problem::UnsupportedAppProtocol { service, .. } => ("protocol", service.clone()),
            Problem::FqdnEndpointsUnsupported { service } => ("names", service.clone()),
            Problem::InvalidHealthCheck { service, .. } => ("check", service.clone()),
            other => panic!("{other:?}"),
        })
        .collect();
    let expected: Vec<(&str, String)> = services
        .iter()
        .flat_map(|s| {
            [
                ("protocol", s.clone()),
                ("names", s.clone()),
                ("check", format!("demo/{s}")),
            ]
        })
        .collect();
    assert!(
        found == expected,
        "not once each, in order: {:?}",
        &found[..9]
    );
    assert_linear(
        spent,
        timed_build(&BuildConfig::default(), &inputs(&fewer)).1,
    );

    // Closed by a policy: that report replaces the protocol's and comes last,
    // since only a settled route tells whether a port is reached.
    let closed_by_policy = |services: &[String]| {
        let mut inputs = inputs(services);
        inputs.backend_tls_policies = services
            .iter()
            .map(|name| {
                Arc::new(from_json(json!({
                    "metadata": { "name": name, "namespace": "demo" },
                    "spec": {
                        "targetRefs": [{ "group": "", "kind": "Service", "name": name }],
                        "validation": { "hostname": "db.example.net",
                                        "wellKnownCACertificates": "System" }
                    }
                })))
            })
            .collect();
        inputs
    };
    let (out, spent) = timed_build(&BuildConfig::default(), &closed_by_policy(&services));
    let problems = problems_of(&out, "many");
    assert_eq!(problems.len(), PROBLEMS);
    let (kept, closed) = problems.split_at(2 * services.len());
    assert!(kept.iter().all(|p| matches!(
        p,
        Problem::FqdnEndpointsUnsupported { .. } | Problem::InvalidHealthCheck { .. }
    )));
    let mut closed: Vec<&str> = closed
        .iter()
        .map(|p| match p {
            Problem::BackendTlsPolicyUnsupported { policy, .. } => policy.as_str(),
            other => panic!("{other:?}"),
        })
        .collect();
    closed.sort_unstable();
    let mut policies: Vec<String> = services.iter().map(|s| format!("demo/{s}")).collect();
    policies.sort_unstable();
    assert!(closed == policies, "not once each: {:?}", &closed[..9]);
    assert_linear(
        spent,
        timed_build(&BuildConfig::default(), &closed_by_policy(&fewer)).1,
    );
}

/// A health check lost to a UDPRoute is one report for the whole Ingress,
/// found again for each of its frontends without a walk of the others.
#[test]
fn a_health_check_lost_to_udp_is_reported_once_after_many_problems() {
    let inputs = |problems: usize| Inputs {
        ingresses: vec![ingress(
            "many",
            "2026-01-01T00:00:00Z",
            &refused_hosts(problems)
                .chain((0..problems).map(|i| format!("h{i}.example.com")))
                .map(|host| (host, "web".to_string()))
                .collect::<Vec<_>>(),
        )],
        services: vec![service(
            "web",
            json!({}),
            json!({ "name": "web", "port": 53, "targetPort": 8080, "protocol": "UDP" }),
        )],
        endpointslices: vec![slice("web", "1", "IPv4", "10.244.0.1")],
        gateway_classes: vec![Arc::new(from_json(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        })))],
        gateways: vec![Arc::new(from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu",
                "listeners": [{ "name": "dns", "protocol": "UDP", "port": 5353 }] }
        })))],
        udp_routes: vec![Arc::new(from_json(json!({
            "metadata": { "name": "dns", "namespace": "demo" },
            "spec": { "parentRefs": [{ "name": "gw" }],
                "rules": [{ "backendRefs": [{ "name": "web", "port": 53 }] }] }
        })))],
        ..Default::default()
    };
    let mut cfg = BuildConfig {
        health_check: HealthCheckDefault {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.exposure.push(ExposedPort {
        name: "dns".into(),
        port: 5353,
        bind: 5353,
        protocol: ExposedProtocol::Udp,
        transport: None,
        owner: None,
    });

    let (out, spent) = timed_build(&cfg, &inputs(PROBLEMS));

    let problems = problems_of(&out, "many");
    assert_eq!(problems.len(), PROBLEMS + 1);
    assert!(matches!(
        problems.last(),
        Some(Problem::HealthCheckNotApplied { .. })
    ));
    assert_linear(spent, timed_build(&cfg, &inputs(PROBLEMS / SCALE)).1);
}
