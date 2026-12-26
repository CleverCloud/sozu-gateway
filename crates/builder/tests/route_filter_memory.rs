//! What one route's header filters hold in memory, in the controller and on
//! their way to Sōzu.
//!
//! A binary of its own: it swaps the global allocator for one that counts the
//! bytes each thread holds, which the other tests have no use for.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use serde_json::{json, Value};
use sozu_gw_builder::{
    build, BuildConfig, BuildOutput, Inputs, Problem, RouteParentResult,
    DEFAULT_MAX_ROUTE_HEADER_EDIT_BYTES,
};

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

/// `edits` response headers set to `value_len` bytes each.
fn header_filter(edits: usize, value_len: usize) -> Value {
    let set: Vec<Value> = (0..edits)
        .map(|i| json!({ "name": format!("X-Edit-{i:02}"), "value": "v".repeat(value_len) }))
        .collect();
    json!({ "type": "ResponseHeaderModifier", "responseHeaderModifier": { "set": set } })
}

/// `count` prefix matches of the rule named `rule`.
fn prefixes(rule: &str, count: usize) -> Value {
    (0..count)
        .map(|i| json!({ "path": { "type": "PathPrefix", "value": format!("/{rule}/{i}") } }))
        .collect()
}

fn names(count: usize) -> Vec<String> {
    (0..count).map(|i| format!("h{i:02}.example.com")).collect()
}

/// The `web` Service with a pod behind it, and `gateways` Gateways with one
/// HTTP listener each, all on the one HTTP port the gateway exposes.
fn world(gateways: usize) -> Inputs {
    Inputs {
        gateway_classes: arcs(vec![from_json(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))]),
        gateways: arcs(
            (0..gateways)
                .map(|i| {
                    from_json(json!({
                        "metadata": { "name": format!("gw{i}"), "namespace": "demo" },
                        "spec": { "gatewayClassName": "sozu", "listeners": [
                            { "name": "http", "protocol": "HTTP", "port": 80 }
                        ]}
                    }))
                })
                .collect(),
        ),
        services: arcs(vec![from_json(json!({
            "metadata": { "name": "web", "namespace": "demo" },
            "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
        }))]),
        endpointslices: arcs(vec![from_json(json!({
            "metadata": { "name": "web-1", "namespace": "demo",
                "labels": { "kubernetes.io/service-name": "web" } },
            "addressType": "IPv4",
            "ports": [{ "name": "http", "port": 8080 }],
            "endpoints": [{ "addresses": ["10.244.0.5"], "conditions": { "ready": true } }]
        }))]),
        ..Default::default()
    }
}

/// A rule to `web`: `count` prefixes under `/{name}`, and `filters`.
fn rule(name: &str, count: usize, filters: Value) -> Value {
    json!({
        "name": name,
        "matches": prefixes(name, count),
        "filters": filters,
        "backendRefs": [{ "name": "web", "port": 80 }]
    })
}

/// A route of the demo namespace on the first `gateways` Gateways of
/// [`world`].
fn route(gateways: usize, hostnames: &[String], rules: Value) -> Value {
    let parents: Vec<Value> = (0..gateways)
        .map(|i| json!({ "name": format!("gw{i}") }))
        .collect();
    json!({
        "metadata": { "name": "route", "namespace": "demo" },
        "spec": { "parentRefs": parents, "hostnames": hostnames, "rules": rules }
    })
}

/// The bytes of header names and values the frontends carry, each one
/// counted on every frontend: what Sōzu is sent.
fn carried(out: &BuildOutput) -> usize {
    out.ir
        .frontends
        .iter()
        .flat_map(|f| f.filters.header_mods.iter())
        .map(|m| m.key.len() + m.value.as_ref().map_or(0, String::len))
        .sum()
}

/// [`carried`], as the budget charges it: 64 bytes more per edit.
fn charged(out: &BuildOutput) -> usize {
    let edits: usize = out
        .ir
        .frontends
        .iter()
        .map(|f| f.filters.header_mods.len())
        .sum();
    carried(out) + 64 * edits
}

fn build_routes(cfg: &BuildConfig, gateways: usize, routes: Vec<Value>) -> BuildOutput {
    let mut inputs = world(gateways);
    inputs.http_routes = arcs(routes.into_iter().map(from_json).collect());
    build(cfg, &inputs)
}

fn budget(max_route_header_edit_bytes: usize) -> BuildConfig {
    BuildConfig {
        max_route_header_edit_bytes,
        ..Default::default()
    }
}

/// The names of the rules dropped whole on `parent`.
fn dropped(parent: &RouteParentResult) -> Vec<&str> {
    parent
        .dropped_rules
        .iter()
        .filter(|rule| rule.matches.is_none())
        .filter_map(|rule| rule.name.as_deref())
        .collect()
}

fn served<'a>(out: &'a BuildOutput, rule: &str) -> Vec<&'a sozu_gw_ir::Frontend> {
    let under = format!("/{rule}/");
    out.ir
        .frontends
        .iter()
        .filter(|f| matches!(&f.path, sozu_gw_ir::PathMatch::Prefix(p) if p.starts_with(&under)))
        .collect()
}

/// A rule's edits are held once however many frontends carry them, through
/// arbitration included: the CRD admits 64 matches a rule and 16 hostnames,
/// and each parent emits its own frontends before those reaching one address
/// are folded. Copied into every frontend, this input held 297 MB at its peak
/// for a 70 kB object. Without a budget here: sharing alone bounds this.
#[test]
fn the_edits_of_a_rule_are_held_once_whatever_it_is_multiplied_by() {
    const PARENTS: usize = 16;
    const HOSTS: usize = 4;
    let mut inputs = world(PARENTS);
    let of = |value_len: usize| {
        let rules = json!([rule("r", 64, json!([header_filter(16, value_len)]))]);
        arcs(vec![from_json(route(PARENTS, &names(HOSTS), rules))])
    };
    let cfg = budget(0);
    inputs.http_routes = of(1);
    let (_, small) = peak_of(|| build(&cfg, &inputs));
    inputs.http_routes = of(4096);
    let (out, large) = peak_of(|| build(&cfg, &inputs));
    assert_eq!(out.ir.frontends.len(), 64 * HOSTS);
    assert!(carried(&out) > 16 * 1024 * 1024, "{}", carried(&out));
    let text = 16 * 4096;
    let held = format!("{large} bytes at the peak, {small} with one-byte values");
    // The peak grows with the text of the filters, held a few times over per
    // parent (parsed for each), not with the frontends they end up on.
    assert!(large <= small + 4 * PARENTS * text, "{held}");
}

/// What a route puts on its frontends in all stays within the budget, however
/// its object multiplies it: 128 matches, 16 hostnames, and the largest header
/// filters the CRD admits on a rule, the build itself staying cheap.
#[test]
fn a_route_at_every_limit_of_its_crd_stays_within_the_default_budget() {
    let modifiers = |on: &str, key: &str| {
        let edits = |prefix: &str| -> Vec<Value> {
            (0..16)
                .map(|i| json!({ "name": format!("{prefix}-{on}-{i}"), "value": "v".repeat(4096) }))
                .collect()
        };
        json!({ "type": on, key: { "set": edits("Set"), "add": edits("Add") } })
    };
    let filters = json!([
        modifiers("RequestHeaderModifier", "requestHeaderModifier"),
        modifiers("ResponseHeaderModifier", "responseHeaderModifier"),
    ]);
    let rules = json!([
        rule("heavy", 64, filters.clone()),
        rule("heavier", 64, filters),
        rule("plain", 1, json!([header_filter(16, 128)])),
    ]);
    let mut inputs = world(1);
    inputs.http_routes = arcs(vec![from_json(route(1, &names(16), rules))]);
    let started = std::time::Instant::now();
    let (out, peak) = peak_of(|| build(&BuildConfig::default(), &inputs));
    let elapsed = started.elapsed();

    let parent = &out.routes[0].parents[0];
    assert_eq!(dropped(parent), ["heavy", "heavier"]);
    assert!(parent.accepted, "the last rule is served");
    assert_eq!(served(&out, "plain").len(), 16);
    assert!(charged(&out) <= DEFAULT_MAX_ROUTE_HEADER_EDIT_BYTES);
    // The two refused rules carry 262 kB of values each, parsed one after the
    // other: the build holds about one of them at a time.
    assert!(peak < 1024 * 1024, "{peak} bytes at the peak");
    // A tenth of a second in a debug build.
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "took {elapsed:?}"
    );
    eprintln!("{peak} bytes at the peak, {elapsed:?}");
}

/// No route anyone writes meets the default: 128 matches on 16 hostnames,
/// every match and hostname the CRD admits, each with 7 KiB of security
/// headers.
#[test]
fn the_default_budget_admits_large_security_headers_on_every_frontend() {
    let headers = json!([header_filter(7, 1024)]);
    let out = build_routes(
        &BuildConfig::default(),
        1,
        vec![route(
            1,
            &names(16),
            json!([rule("a", 64, headers.clone()), rule("b", 64, headers)]),
        )],
    );
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted && parent.dropped_rules.is_empty());
    assert!(parent.problems.is_empty(), "{:?}", parent.problems);
    assert_eq!(out.ir.frontends.len(), 2048);
}

/// The rule that does not fit is dropped whole, in rule order, and says what
/// it asked for; what comes after it is weighed against what is left.
#[test]
fn the_rule_past_the_budget_is_dropped_and_the_others_served() {
    // One `set` is a deletion and an append: 2 x (64 + 9) + 1000 bytes.
    const EDIT: usize = 1146;
    let edit = || json!([header_filter(1, 1000)]);
    let rules = json!([
        rule("first", 2, edit()),
        rule("second", 3, edit()),
        rule("third", 1, edit()),
        rule("bare", 4, json!([])),
    ]);
    // Two hostnames: 4, 6 and 2 frontends with edits, room for 6 in all.
    let out = build_routes(&budget(6 * EDIT), 1, vec![route(1, &names(2), rules)]);
    let parent = &out.routes[0].parents[0];
    let problem = Problem::HeaderEditBudgetExceeded {
        bytes: EDIT,
        frontends: 6,
        used: 4 * EDIT,
        limit: 6 * EDIT,
    };
    assert!(parent.accepted, "the other rules are served");
    assert!(parent.resolved_refs, "its backendRef is still looked up");
    assert_eq!(parent.problems, std::slice::from_ref(&problem));
    assert_eq!(dropped(parent), ["second"]);
    assert_eq!(parent.dropped_rules[0].index, 1);
    assert_eq!(
        parent.dropped_rules[0].problems,
        std::slice::from_ref(&problem)
    );
    assert_eq!(
        problem.to_string(),
        "the rule's header filters add 1146 bytes to each of the 6 Sōzu frontends it needs here \
         (matches x hostnames x listeners), and with the 4584 bytes already counted for the \
         route that is more than the 6876 bytes of header edits one route may put on its \
         frontends; the rule was skipped"
    );
    let count = |rule: &str| served(&out, rule).len();
    assert_eq!(
        ["first", "second", "third", "bare"].map(count),
        [4, 0, 2, 8]
    );
    // Never a part of its edits: what is served carries all of them.
    assert!(served(&out, "third")
        .iter()
        .all(|f| f.filters.header_mods.len() == 2));
    assert_eq!(charged(&out), 6 * EDIT);
}

#[test]
fn a_route_with_every_rule_past_the_budget_is_not_accepted_and_zero_lifts_it() {
    let routes = || {
        vec![route(
            1,
            &names(1),
            json!([rule("only", 1, json!([header_filter(1, 1000)]))]),
        )]
    };
    let out = build_routes(&budget(1000), 1, routes());
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted);
    assert_eq!(parent.accepted_reason, "UnsupportedValue");
    assert!(out.ir.frontends.is_empty() && out.ir.clusters.is_empty());

    let out = build_routes(&budget(0), 1, routes());
    assert!(out.routes[0].parents[0].accepted);
    assert!(out.routes[0].parents[0].problems.is_empty());
    assert_eq!(out.ir.frontends.len(), 1);
}

/// Parents reaching one address with the same hostnames emit frontends Sōzu
/// holds once: they are charged once.
#[test]
fn parents_sharing_an_address_are_charged_once() {
    let rules = json!([rule("r", 2, json!([header_filter(1, 1000)]))]);
    let out = build_routes(&budget(2 * 1146), 3, vec![route(3, &names(1), rules)]);
    assert_eq!(out.routes[0].parents.len(), 3);
    for parent in &out.routes[0].parents {
        assert!(parent.accepted && parent.dropped_rules.is_empty());
    }
    assert_eq!(charged(&out), 2 * 1146);
}

/// The filters of a rule's only backendRef are the rule's, budget included.
#[test]
fn backend_ref_filters_count_toward_the_budget() {
    let mut heavy = rule("r", 1, json!([]));
    heavy["backendRefs"][0]["filters"] = json!([header_filter(1, 1000)]);
    let out = build_routes(&budget(1145), 1, vec![route(1, &names(1), json!([heavy]))]);
    assert_eq!(dropped(&out.routes[0].parents[0]), ["r"]);
}

/// A rule already refused programs nothing, and takes nothing from the rules
/// after it.
#[test]
fn a_rule_dropped_for_its_filters_is_not_charged() {
    let mut retried = rule("retried", 1, json!([header_filter(1, 1000)]));
    retried["retry"] = json!({ "attempts": 0 });
    let empty = json!({ "type": "ResponseHeaderModifier",
        "responseHeaderModifier": { "set": [{ "name": "X-Empty", "value": "" }] } });
    let rules = json!([
        rule("refused", 1, json!([header_filter(1, 1000), empty])),
        retried,
        rule("served", 1, json!([header_filter(1, 1000)])),
    ]);
    let out = build_routes(&budget(1146), 1, vec![route(1, &names(1), rules)]);
    assert_eq!(dropped(&out.routes[0].parents[0]), ["refused", "retried"]);
    assert_eq!(served(&out, "served").len(), 1);
}

/// A rule whose Service is missing is counted all the same: the Service
/// appearing must not take a rule that was served out of the route.
#[test]
fn a_rule_without_a_servable_backend_is_charged() {
    let build = |service: &str| {
        let mut first = rule("first", 1, json!([header_filter(1, 1000)]));
        first["backendRefs"][0]["name"] = json!(service);
        let second = rule("second", 1, json!([header_filter(1, 1000)]));
        build_routes(
            &budget(1146),
            1,
            vec![route(1, &names(1), json!([first, second]))],
        )
    };
    for (service, frontends) in [("missing", 0), ("web", 1)] {
        let out = build(service);
        assert_eq!(dropped(&out.routes[0].parents[0]), ["second"], "{service}");
        assert_eq!(out.ir.frontends.len(), frontends, "{service}");
    }
}

/// The copies that keep a plain route above a header match carry its filters
/// too. They are held to the route's share of as much again, so no number of
/// header matches multiplies a route's edits, and the header match that would
/// need more is skipped as it is past the number of copies.
#[test]
fn copies_above_header_matches_stay_within_the_budget() {
    let header_matches: Value = (0..8)
        .map(|i| {
            json!({ "path": { "type": "PathPrefix", "value": "/" },
                "headers": [{ "name": "X-Tenant", "value": format!("t{i}") }] })
        })
        .collect();
    let canary = json!({
        "metadata": { "name": "canary", "namespace": "demo" },
        "spec": { "parentRefs": [{ "name": "gw0" }], "hostnames": names(2), "rules": [
            { "matches": header_matches, "backendRefs": [{ "name": "web", "port": 80 }] }
        ]}
    });
    let heavy = route(
        1,
        &names(2),
        json!([rule("r", 1, json!([header_filter(1, 1000)]))]),
    );
    // Three copies a hostname fit in half of the budget each.
    const LIMIT: usize = 2 * 3 * 1146;
    let out = build_routes(&budget(LIMIT), 1, vec![heavy.clone(), canary.clone()]);
    let parent = |name: &str| {
        let route = out.routes.iter().find(|r| r.name == name).unwrap();
        &route.parents[0]
    };
    assert!(parent("route").problems.is_empty());
    let skips: Vec<String> = parent("canary")
        .problems
        .iter()
        .map(|p| {
            assert!(
                matches!(p, Problem::HeaderMatchCopyEditsLimit { limit, .. } if *limit == LIMIT / 2),
                "{p:?}"
            );
            p.to_string()
        })
        .collect();
    assert_eq!(
        skips,
        names(2)
            .iter()
            .map(|hostname| format!(
                "keeping Gateway API precedence for a header match on {hostname} would copy \
                 HTTPRoute demo/route (prefix /r/0) there past the {} bytes of header edits the \
                 copies of its route may carry on one hostname; the match was skipped on that \
                 hostname",
                LIMIT / 2
            ))
            .collect::<Vec<_>>()
    );
    // The route itself and three copies of it on each hostname.
    assert_eq!(served(&out, "r").len(), 2 * 4);
    assert_eq!(charged(&out), 2 * 4 * 1146);

    let out = build_routes(&budget(0), 1, vec![heavy, canary]);
    assert_eq!(served(&out, "r").len(), 2 * 9);
}

/// A GRPCRoute's filters go through the same code and the same budget.
#[test]
fn a_grpc_rule_past_the_budget_is_dropped_too() {
    let cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..budget(3 * 1146)
    };
    let rule = |name: &str, methods: usize, service: &str| {
        let matches: Vec<Value> = (0..methods)
            .map(|i| json!({ "method": { "service": format!("pkg.{name}"), "method": format!("M{i}") } }))
            .collect();
        json!({ "name": name, "matches": matches, "filters": [header_filter(1, 1000)],
            "backendRefs": [{ "name": service, "port": 80 }] })
    };
    let route = |rules: Value| {
        let mut inputs = world(1);
        inputs.grpc_routes = arcs(vec![from_json(route(1, &names(1), rules))]);
        build(&cfg, &inputs)
    };
    let out = route(json!([
        rule("A", 2, "web"),
        rule("B", 2, "web"),
        rule("C", 1, "web")
    ]));
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted);
    assert_eq!(dropped(parent), ["B"]);
    assert_eq!(
        parent.problems,
        [Problem::HeaderEditBudgetExceeded {
            bytes: 1146,
            frontends: 2,
            used: 2 * 1146,
            limit: 3 * 1146,
        }]
    );
    assert_eq!(out.ir.frontends.len(), 3);
    assert_eq!(charged(&out), 3 * 1146);

    // One nothing can serve keeps its matches, answered `UNAVAILABLE` and
    // without its filters, as any other rule its filters take out.
    let out = route(json!([rule("A", 4, "missing")]));
    let parent = &out.routes[0].parents[0];
    assert!(!parent.accepted && !parent.resolved_refs);
    assert_eq!(dropped(parent), ["A"]);
    assert_eq!(out.ir.frontends.len(), 4);
    assert_eq!(charged(&out), 0);
}
