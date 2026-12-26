//! What a Service with many endpoints costs a build: its endpoints are read
//! once, however many routes name it.

use std::sync::Arc;

use serde_json::{json, Value};
use sozu_gw_builder::{build, BuildConfig, BuildOutput, Inputs, Problem};

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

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

/// Service `big` in `demo`, with these annotations and `pods` ready endpoints
/// spread over slices of 100, as the EndpointSlice controller writes them.
fn big_service(annotations: Value, pods: usize) -> Inputs {
    let service = from_json(json!({
        "metadata": { "name": "big", "namespace": "demo", "uid": "big-uid",
            "annotations": annotations },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }));
    let addresses: Vec<String> = (0..pods)
        .map(|i| format!("10.{}.{}.{}", i / 65536, i / 256 % 256, i % 256))
        .collect();
    let slices = addresses.chunks(100).enumerate().map(|(n, chunk)| {
        let endpoints: Vec<Value> = chunk
            .iter()
            .map(|a| json!({ "addresses": [a], "conditions": { "ready": true } }))
            .collect();
        Arc::new(from_json(json!({
            "metadata": { "name": format!("big-{n}"), "namespace": "demo",
                "labels": { "kubernetes.io/service-name": "big" } },
            "addressType": "IPv4",
            "ports": [{ "name": "http", "port": 8080, "protocol": "TCP" }],
            "endpoints": endpoints
        })))
    });
    Inputs {
        services: vec![Arc::new(service)],
        endpointslices: slices.collect(),
        ..Default::default()
    }
}

/// An Ingress with `paths` paths, `/{name}-0` and on, all to `big`.
fn ingress(name: &str, paths: usize) -> Value {
    let paths: Vec<Value> = (0..paths)
        .map(|i| {
            json!({ "path": format!("/{name}-{i}"), "pathType": "Prefix",
                "backend": { "service": { "name": "big", "port": { "number": 80 } } } })
        })
        .collect();
    json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": { "ingressClassName": "sozu",
            "rules": [{ "host": "app.example.com", "http": { "paths": paths } }] }
    })
}

fn build_ingresses(
    mut inputs: Inputs,
    ingresses: Vec<Value>,
) -> (BuildOutput, std::time::Duration) {
    inputs.ingresses = ingresses
        .into_iter()
        .map(|i| Arc::new(from_json(i)))
        .collect();
    on_cpu(|| build(&BuildConfig::default(), &inputs))
}

/// The routes to a Service share its cluster, so its endpoints are resolved,
/// named and given their sticky ids once per build and not once per path:
/// the product of the two, both set by one tenant, runs inside the reconcile
/// every other route waits on. Resolved per path, this input took 112 s of CPU
/// in a debug build; the bound is loose on purpose, for slow runners.
#[test]
fn many_paths_to_a_large_service_read_its_endpoints_once() {
    const PATHS: usize = 2_000;
    const PODS: usize = 10_000;
    let sticky = json!({ "sozu.io/sticky-sessions": "true" });
    let (one, _) = build_ingresses(big_service(sticky.clone(), PODS), vec![ingress("a", 1)]);
    let (out, spent) = build_ingresses(big_service(sticky, PODS), vec![ingress("a", PATHS)]);
    eprintln!("{PATHS} paths to a Service of {PODS} pods: {spent:?}");
    assert_eq!(out.ir.frontends.len(), PATHS);
    assert_eq!(out.ir.backends.len(), PODS);
    assert!(out.ir.backends.iter().all(|b| b.sticky_id.is_some()));
    // The other paths change nothing to the cluster or its backends.
    assert_eq!(out.ir.clusters, one.ir.clusters);
    assert_eq!(out.ir.backends, one.ir.backends);
    assert!(
        spent < std::time::Duration::from_secs(10),
        "{PATHS} paths to a Service of {PODS} pods: {spent:?}"
    );
}

/// Reading the endpoints once does not report them once: each object routing
/// to the Service is told what was left out of them.
#[test]
fn every_ingress_is_told_of_an_ignored_fqdn_slice() {
    let mut inputs = big_service(json!({}), 0);
    inputs.endpointslices.push(Arc::new(from_json(json!({
        "metadata": { "name": "big-fqdn", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "big" } },
        "addressType": "FQDN",
        "ports": [{ "name": "http", "port": 8080, "protocol": "TCP" }],
        "endpoints": [{ "addresses": ["big.example.com"] }]
    }))));
    let (out, _) = build_ingresses(inputs, vec![ingress("a", 1), ingress("b", 1)]);
    assert_eq!(out.results.len(), 2);
    let service = || "big".to_string();
    for result in &out.results {
        assert_eq!(
            result.problems,
            [
                Problem::FqdnEndpointsUnsupported { service: service() },
                Problem::NoReadyEndpoints { service: service() },
            ],
            "{}",
            result.name
        );
    }
}
