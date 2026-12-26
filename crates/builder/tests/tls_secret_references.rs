//! What many references to one TLS Secret cost.
//!
//! A binary of its own, like `l4_weights_memory.rs`: it swaps the global
//! allocator for one that counts the bytes each thread holds.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::ByteString;
use serde_json::{json, Value};
use sozu_gw_builder::{build, BuildConfig, BuildOutput, Inputs};

/// The system allocator, counting what the calling thread holds. `realloc`
/// and `alloc_zeroed` are left to their defaults, which come back here.
struct Counting;

thread_local! {
    /// Bytes this thread allocated and has not freed, and the most it held
    /// since [`measured`] last started.
    static HELD: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn count(delta: isize) {
    let _ = HELD.try_with(|held| {
        let now = held.get() + delta;
        held.set(now);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            count(layout.size() as isize);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        count(-(layout.size() as isize));
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The CPU time this thread has used, where the kernel tells: other tests and
/// builds on the machine must not count.
fn cpu_time() -> Option<Duration> {
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
        .map(Duration::from_nanos)
}

/// `f`'s result, the most this thread held while it ran beyond what it held
/// when `f` started, and the time it took.
fn measured<T>(f: impl FnOnce() -> T) -> (T, usize, Duration) {
    let start = HELD.with(Cell::get);
    PEAK.with(|peak| peak.set(start));
    let (cpu, started) = (cpu_time(), std::time::Instant::now());
    let out = f();
    let spent = match (cpu, cpu_time()) {
        (Some(before), Some(after)) => after - before,
        _ => started.elapsed(),
    };
    let peak = PEAK.with(Cell::get) - start;
    (out, usize::try_from(peak).unwrap_or_default(), spent)
}

fn object<T: serde::de::DeserializeOwned>(v: Value) -> Arc<T> {
    Arc::new(serde_json::from_value(v).expect("valid k8s object json"))
}

/// One Secret of about 1 MB, the most the apiserver stores, named by
/// `entries` `tls[]` entries of one Ingress and by `refs` `certificateRefs`
/// of one Gateway listener, whose names are the certificate's own.
fn references(entries: usize, refs: usize) -> Inputs {
    let leaf = include_str!("fixtures/cert_gateway.pem");
    let link = include_str!("fixtures/cert_b.pem");
    let crt = format!("{leaf}{}", link.repeat(1_000_000 / link.len()));
    let tls: Vec<Value> = (0..entries)
        .map(|i| json!({ "hosts": [format!("h{i:04}.example.com")], "secretName": "tls" }))
        .collect();
    let certificate_refs = vec![json!({ "name": "tls" }); refs];
    Inputs {
        ingresses: vec![object(json!({
            "metadata": { "name": "web", "namespace": "demo" },
            "spec": { "ingressClassName": "sozu", "tls": tls }
        }))],
        gateway_classes: vec![object(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))],
        gateways: vec![object(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [{
                "name": "https", "port": 443, "protocol": "HTTPS",
                "tls": { "certificateRefs": certificate_refs }
            }] }
        }))],
        secrets: vec![object(json!({
            "metadata": { "name": "tls", "namespace": "demo" },
            "type": "kubernetes.io/tls",
            "data": {
                "tls.crt": ByteString(crt.into_bytes()),
                "tls.key": ByteString(include_bytes!("fixtures/key_a.pem").to_vec())
            }
        }))],
        ..Default::default()
    }
}

/// How many `tls[]` entries and `certificateRefs` name a Secret is bounded by
/// the size of the objects alone, so what each costs must not depend on the
/// Secret's: reading it and copying its chain once per reference took a
/// reconcile to seconds and the controller past its memory limit.
#[test]
fn many_references_to_a_large_secret_cost_about_what_one_does() {
    const ENTRIES: usize = 400;
    const REFS: usize = 64;
    let one = references(1, 1);
    let many = references(ENTRIES, REFS);
    let build = |inputs| -> BuildOutput { build(&BuildConfig::default(), inputs) };
    let (single, single_peak, single_spent) = measured(|| build(&one));
    let (out, peak, spent) = measured(|| build(&many));
    let held = format!(
        "{ENTRIES} entries and {REFS} refs: {peak} bytes in {spent:?}; one of each: \
         {single_peak} bytes in {single_spent:?}"
    );
    eprintln!("{held}");
    assert!(peak < single_peak * 2, "{held}");
    assert!(spent < single_spent * 5, "{held}");

    // The names of every reference, on the one certificate they share.
    let (certificate, alone) = (&out.ir.certificates[0], &single.ir.certificates[0]);
    assert_eq!(out.ir.certificates.len(), 1);
    assert_eq!(certificate.certificate, alone.certificate);
    assert_eq!(certificate.chain, alone.chain);
    assert_eq!(certificate.key, alone.key);
    let mut names: Vec<String> = (0..ENTRIES)
        .map(|i| format!("h{i:04}.example.com"))
        .collect();
    names.extend(["*", "*.org", "*.wildcard.org"].map(String::from));
    names.sort();
    assert_eq!(certificate.names, names);
    assert!(out.results[0].problems.is_empty());
    assert!(out.gateways[0].listeners[0].programmed);
}

/// How many names `cert_many_names.pem` carries: `h0000.ex` and on.
const NAMES: usize = 2_000;

/// `gateways` Gateways, each with one HTTPS listener without a hostname and
/// `refs` `certificateRefs` to one Secret of [`NAMES`] names, and an older
/// Ingress that claims the first of them with another certificate.
fn inferred(gateways: usize, refs: usize) -> Inputs {
    let secret = |name: &str, crt: &[u8]| {
        object(json!({
            "metadata": { "name": name, "namespace": "demo" },
            "type": "kubernetes.io/tls",
            "data": {
                "tls.crt": ByteString(crt.to_vec()),
                "tls.key": ByteString(include_bytes!("fixtures/key_a.pem").to_vec())
            }
        }))
    };
    let certificate_refs = vec![json!({ "name": "many" }); refs];
    Inputs {
        ingresses: vec![object(json!({
            "metadata": {
                "name": "web", "namespace": "demo",
                "creationTimestamp": "2020-01-01T00:00:00Z"
            },
            "spec": { "ingressClassName": "sozu", "tls": [
                { "hosts": ["h0000.ex"], "secretName": "other" }
            ] }
        }))],
        gateway_classes: vec![object(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))],
        gateways: (0..gateways)
            .map(|i| {
                object(json!({
                    "metadata": {
                        "name": format!("gw-{i}"), "namespace": "demo",
                        "creationTimestamp": "2021-01-01T00:00:00Z"
                    },
                    "spec": { "gatewayClassName": "sozu", "listeners": [{
                        "name": "https", "port": 443, "protocol": "HTTPS",
                        "tls": { "certificateRefs": certificate_refs }
                    }] }
                }))
            })
            .collect(),
        secrets: vec![
            secret("many", include_bytes!("fixtures/cert_many_names.pem")),
            secret("other", include_bytes!("fixtures/cert_a.pem")),
        ],
        ..Default::default()
    }
}

/// A listener without a hostname takes the certificate's own names, which are
/// part of what the Secret holds: a list copied, or settled name by name, for
/// each reference would cost their product again.
#[test]
fn many_listeners_taking_a_certificates_own_names_cost_about_what_one_does() {
    const GATEWAYS: usize = 16;
    const REFS: usize = 64;
    let one = inferred(1, 1);
    let many = inferred(GATEWAYS, REFS);
    let build = |inputs| -> BuildOutput { build(&BuildConfig::default(), inputs) };
    let (single, single_peak, single_spent) = measured(|| build(&one));
    let (out, peak, spent) = measured(|| build(&many));
    let held = format!(
        "{GATEWAYS} Gateways of {REFS} refs: {peak} bytes in {spent:?}; one ref: \
         {single_peak} bytes in {single_spent:?}"
    );
    eprintln!("{held}");
    assert!(peak < single_peak * 3, "{held}");
    assert!(spent < single_spent * 5, "{held}");

    // The same certificates, without the name the older Ingress holds.
    assert_eq!(out.ir.certificates, single.ir.certificates);
    let names: Vec<String> = (1..NAMES).map(|i| format!("h{i:04}.ex")).collect();
    assert!(out.ir.certificates.iter().any(|c| c.names == names));
    // Which every Gateway is told, once.
    assert_eq!(single.gateways[0].problems.len(), 1);
    assert_eq!(out.gateways.len(), GATEWAYS);
    for gateway in &out.gateways {
        assert_eq!(gateway.problems, single.gateways[0].problems);
        assert!(gateway.listeners[0].programmed);
    }
}
