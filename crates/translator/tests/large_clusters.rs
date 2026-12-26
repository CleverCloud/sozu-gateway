//! What a cluster with many backends costs a reconcile: only what changed is
//! diffed.

use sozu_command_lib::proto::command::request::RequestType;
use sozu_gw_ir as ir;
use sozu_gw_translator as tr;

/// `f`'s result, and how long it kept this thread on a CPU: the tests the
/// harness runs beside this one inflate the wall clock, which is what this
/// falls back to where Linux does not report it.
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

fn cluster(id: &str) -> ir::Cluster {
    ir::Cluster {
        id: id.to_string(),
        load_balancing: ir::LbAlgorithm::RoundRobin,
        sticky_session: false,
        https_redirect: false,
        max_connections_per_ip: None,
        retry_after: None,
        http2: false,
        health_check: None,
    }
}

fn backend(cluster: &str, i: usize) -> ir::Backend {
    let address = std::net::SocketAddr::from((
        [
            10,
            (i / 65536) as u8,
            (i / 256 % 256) as u8,
            (i % 256) as u8,
        ],
        8080,
    ));
    ir::Backend {
        cluster_id: cluster.to_string(),
        backend_id: format!("{cluster}#{address}"),
        address,
        weight: None,
        sticky_id: None,
    }
}

/// One cluster holding `backends` backends.
fn large(backends: usize) -> ir::Ir {
    ir::Ir {
        clusters: vec![cluster("demo.big.80")],
        backends: (0..backends).map(|i| backend("demo.big.80", i)).collect(),
        ..Default::default()
    }
}

/// Every pass diffs the whole desired state, a resync that finds nothing new
/// included. Sōzu's `ConfigState` sorts a cluster's backends again on every
/// add, so folding all of them into both sides on each pass cost the square
/// of the largest Service, for every tenant.
#[test]
fn a_large_cluster_costs_a_pass_only_what_changed_in_it() {
    const BACKENDS: usize = 10_000;
    let bound = std::time::Duration::from_secs(5);
    let previous = large(BACKENDS);

    let (requests, spent) = on_cpu(|| tr::reconcile(&previous, &previous).expect("reconcile"));
    eprintln!("nothing changed among {BACKENDS} backends: {spent:?}");
    assert!(requests.is_empty());
    assert!(spent < bound, "nothing changed: {spent:?}");

    // A pod replaced, and another tenant's Service added.
    let mut desired = previous.clone();
    desired.backends.remove(4_000);
    desired.backends.push(backend("demo.big.80", BACKENDS));
    desired.clusters.push(cluster("other.web.80"));
    desired.backends.push(backend("other.web.80", 0));
    let (requests, spent) = on_cpu(|| tr::reconcile(&previous, &desired).expect("reconcile"));
    eprintln!("one pod replaced among {BACKENDS} backends: {spent:?}");
    let sent: Vec<String> = requests
        .iter()
        .map(|r| match &r.request_type {
            Some(RequestType::AddCluster(c)) => format!("+ {}", c.cluster_id),
            Some(RequestType::AddBackend(b)) => format!("+ {}", b.backend_id),
            Some(RequestType::RemoveBackend(b)) => format!("- {}", b.backend_id),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        sent,
        [
            "+ other.web.80",
            "+ demo.big.80#10.0.39.16:8080",
            "+ other.web.80#10.0.0.0:8080",
            "- demo.big.80#10.0.15.160:8080",
        ]
    );
    assert!(spent < bound, "one pod replaced: {spent:?}");

    // The batch failed after its first two requests: what they did is
    // recorded, at the same cost.
    let (replayed, spent) =
        on_cpu(|| tr::replay_if_exact(&previous, &desired, &requests[..2]).expect("adopted"));
    eprintln!("two requests replayed over {BACKENDS} backends: {spent:?}");
    assert_eq!(replayed.clusters.len(), 2);
    assert_eq!(replayed.backends.len(), BACKENDS + 1);
    assert!(spent < bound, "two requests replayed: {spent:?}");
}
