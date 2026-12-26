//! What a contest between weighted layer-4 routes holds in memory.
//!
//! A binary of its own: it swaps the global allocator for one that counts the
//! bytes each thread holds, which the other tests have no use for.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use serde_json::{json, Value};
use sozu_gw_builder::{build, BuildConfig, ExposedPort, ExposedProtocol, Inputs, Problem};

/// The system allocator, counting what the calling thread holds. Per thread,
/// so that a test running beside the one measuring does not count.
struct Counting;

thread_local! {
    /// Bytes this thread allocated and has not freed (a block freed on another
    /// thread than its own stays counted on its own), and the most it held
    /// since [`peak_of`] last started.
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

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            count(layout.size() as isize);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        count(-(layout.size() as isize));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            count(new_size as isize - layout.size() as isize);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// `f`'s result, and the most this thread held while it ran beyond what it
/// held when `f` started, the result included.
fn peak_of<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let start = HELD.with(Cell::get);
    PEAK.with(|peak| peak.set(start));
    let out = f();
    let peak = PEAK.with(Cell::get);
    (out, usize::try_from(peak - start).unwrap_or_default())
}

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

/// `routes` TCPRoutes of one age contesting the Gateway's one TCP socket,
/// each naming `services` at weight 1; every Service has `pods` ready pods.
fn contenders(routes: usize, pods: usize, services: &[&str]) -> (BuildConfig, Inputs) {
    let mut cfg = BuildConfig::default();
    cfg.exposure.push(ExposedPort {
        name: "tcp".to_string(),
        port: 9300,
        bind: 9300,
        protocol: ExposedProtocol::Tcp,
        transport: Some("TCP".to_string()),
        owner: None,
        proxy_protocol: false,
    });
    let refs: Vec<Value> = services
        .iter()
        .map(|name| json!({ "name": name, "port": 3000, "weight": 1 }))
        .collect();
    let all = ["v1", "v2"];
    let inputs = Inputs {
        gateway_classes: arcs(vec![from_json(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))]),
        gateways: arcs(vec![from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "tcp", "protocol": "TCP", "port": 9300 }
            ]}
        }))]),
        tcp_routes: arcs(
            (0..routes)
                .map(|i| {
                    from_json(json!({
                        "metadata": { "name": format!("r{i:04}"), "namespace": "demo",
                            "creationTimestamp": "2026-01-01T00:00:00Z" },
                        "spec": {
                            "parentRefs": [{ "name": "gw" }],
                            "rules": [{ "backendRefs": refs }]
                        }
                    }))
                })
                .collect(),
        ),
        services: arcs(
            all.iter()
                .map(|name| {
                    from_json(json!({
                        "metadata": { "name": name, "namespace": "demo" },
                        "spec": { "ports": [
                            { "name": "tcp", "port": 3000, "protocol": "TCP", "targetPort": 3000 }
                        ] }
                    }))
                })
                .collect(),
        ),
        endpointslices: arcs(
            all.iter()
                .zip(1..)
                .map(|(name, net)| {
                    let endpoints: Vec<Value> = (0..pods)
                        .map(|i| {
                            json!({
                                "addresses": [format!("10.{net}.{}.{}", i / 256, i % 256)],
                                "conditions": { "ready": true }
                            })
                        })
                        .collect();
                    from_json(json!({
                        "metadata": { "name": format!("{name}-1"), "namespace": "demo",
                            "labels": { "kubernetes.io/service-name": name } },
                        "addressType": "IPv4",
                        "ports": [{ "name": "tcp", "port": 3000, "protocol": "TCP" }],
                        "endpoints": endpoints
                    }))
                })
                .collect(),
        ),
        ..Default::default()
    };
    (cfg, inputs)
}

/// A weighted rule's cluster is the route's own, so every route contesting a
/// socket would hold a backend per pod of each of its Services: routes times
/// pods, a product one tenant sets with cheap objects, inside the reconcile
/// every other route waits on, and again on every resync. Single-reference
/// routes share their Service port's cluster and hold the pods once. The
/// backends are built for the routes that won a socket only, so a contest
/// between weighted routes holds about what one between single references
/// does. With every contender's backends built first, this input held 322 MB
/// at its peak in a debug build, against 1.5 MB for its single-reference twin.
#[test]
fn weighted_routes_losing_a_socket_hold_no_backends() {
    const ROUTES: usize = 200;
    const PODS: usize = 2500;
    let (cfg, weighted_inputs) = contenders(ROUTES, PODS, &["v1", "v2"]);
    let (_, single_inputs) = contenders(ROUTES, PODS, &["v1"]);
    let (out, weighted) = peak_of(|| build(&cfg, &weighted_inputs));
    let (_, single) = peak_of(|| build(&cfg, &single_inputs));
    let held = format!(
        "{ROUTES} contenders over {PODS} pods: {weighted} bytes weighted, {single} with one \
         reference"
    );
    eprintln!("{held}");
    // The winner holds twice the backends a single reference does, both
    // Services' pods, each with a weight.
    assert!(weighted <= single * 4, "{held}");

    assert_eq!(out.ir.l4_frontends.len(), 1);
    let ids: Vec<&str> = out.ir.clusters.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, ["tcproute/demo/r0000"]);
    assert_eq!(out.ir.backends.len(), 2 * PODS);
    let last = format!("r{:04}", ROUTES - 1);
    let last = out
        .routes
        .iter()
        .find(|r| r.name == last)
        .unwrap_or_else(|| panic!("no route {last}"));
    assert_eq!(
        last.parents[0].problems,
        [Problem::L4RouteConflict {
            port: 9300,
            protocol: "TCP",
            winner: "demo/r0000".into()
        }]
    );
}
