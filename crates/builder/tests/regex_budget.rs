//! What the regexes of the route table may cost: the bound on one pattern, the
//! budget of a namespace, and compiling each pattern once.

use std::sync::Arc;

use k8s_openapi::api::core::v1::{Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use serde_json::{json, Value};

use sozu_gw_builder::{
    build, build_with, BuildConfig, BuildOutput, Inputs, Problem, RegexCache, RouteParentResult,
    DEFAULT_MAX_REGEX_SIZE,
};
use sozu_gw_gateway_api::{Gateway, GatewayClass, GrpcRoute, HttpRoute};
use sozu_gw_ir as ir;

const CERT_A: &str = include_str!("fixtures/cert_a.pem");
const KEY_A: &str = include_str!("fixtures/key_a.pem");
const KIB: usize = 1024;

fn arc<T: serde::de::DeserializeOwned>(v: Value) -> Arc<T> {
    Arc::new(serde_json::from_value(v).expect("valid k8s object json"))
}

/// `2026-01-<day>`, so that a smaller `day` is an older object.
fn meta(namespace: &str, name: &str, day: u8) -> Value {
    json!({ "namespace": namespace, "name": name,
        "creationTimestamp": format!("2026-01-{day:02}T00:00:00Z") })
}

/// Services `web` (HTTP) in `demo` and `other`, one ready pod each, and the
/// Gateway `gw` of `demo`, one HTTP listener open to every namespace.
fn base() -> Inputs {
    let mut inputs = Inputs {
        gateway_classes: vec![arc::<GatewayClass>(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))],
        gateways: vec![arc::<Gateway>(json!({
            "metadata": { "namespace": "demo", "name": "gw" },
            "spec": { "gatewayClassName": "sozu", "listeners": [{
                "name": "http", "protocol": "HTTP", "port": 80,
                "allowedRoutes": { "namespaces": { "from": "All" } }
            }]}
        }))],
        ..Default::default()
    };
    for namespace in ["demo", "other"] {
        inputs.services.push(arc::<Service>(json!({
            "metadata": { "namespace": namespace, "name": "web" },
            "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
        })));
        inputs.endpointslices.push(arc::<EndpointSlice>(json!({
            "metadata": { "namespace": namespace, "name": "web-1",
                "labels": { "kubernetes.io/service-name": "web" } },
            "addressType": "IPv4",
            "ports": [{ "name": "http", "port": 8080 }],
            "endpoints": [{ "addresses": ["10.0.0.1"], "conditions": { "ready": true } }]
        })));
    }
    inputs
}

fn ingress(namespace: &str, name: &str, day: u8, host: &str, paths: &[(&str, &str)]) -> Ingress {
    let paths: Vec<Value> = paths
        .iter()
        .map(|(path_type, path)| {
            json!({ "path": path, "pathType": path_type,
                "backend": { "service": { "name": "web", "port": { "number": 80 } } } })
        })
        .collect();
    serde_json::from_value(json!({
        "metadata": meta(namespace, name, day),
        "spec": { "ingressClassName": "sozu",
            "rules": [{ "host": host, "http": { "paths": paths } }] }
    }))
    .unwrap()
}

/// An HTTPRoute of `gw`, one rule to `web` per entry of `rules` (its
/// `matches`).
fn http_route(namespace: &str, name: &str, day: u8, hosts: &[&str], rules: &[Value]) -> HttpRoute {
    route_of("HTTPRoute", namespace, name, day, hosts, rules)
}

fn route_of<T: serde::de::DeserializeOwned>(
    kind: &str,
    namespace: &str,
    name: &str,
    day: u8,
    hosts: &[&str],
    rules: &[Value],
) -> T {
    let rules: Vec<Value> = rules
        .iter()
        .map(
            |matches| json!({ "matches": matches, "backendRefs": [{ "name": "web", "port": 80 }] }),
        )
        .collect();
    serde_json::from_value(json!({
        "kind": kind,
        "metadata": meta(namespace, name, day),
        "spec": { "parentRefs": [{ "namespace": "demo", "name": "gw" }],
            "hostnames": hosts, "rules": rules }
    }))
    .unwrap()
}

fn regex_path(value: &str) -> Value {
    json!({ "path": { "type": "RegularExpression", "value": value } })
}

fn paths(out: &BuildOutput) -> Vec<&str> {
    let mut paths: Vec<&str> = out
        .ir
        .frontends
        .iter()
        .map(|f| match &f.path {
            ir::PathMatch::Prefix(p) | ir::PathMatch::Exact(p) | ir::PathMatch::Regex(p) => {
                p.as_str()
            }
        })
        .collect();
    paths.sort_unstable();
    paths
}

fn parent<'a>(out: &'a BuildOutput, name: &str) -> &'a RouteParentResult {
    let route = out.routes.iter().find(|r| r.name == name).expect(name);
    &route.parents[0]
}

fn reasons(problems: &[Problem]) -> Vec<&'static str> {
    problems.iter().map(Problem::reason).collect()
}

fn with_budget(budget: usize) -> BuildConfig {
    BuildConfig {
        namespace_regex_budget: budget,
        ..Default::default()
    }
}

/// The size limit a pattern needs, anchored as Sōzu holds it.
fn size(pattern: &str) -> usize {
    let anchored = format!("\\A(?:{pattern})\\z");
    let fits = |limit: usize| {
        regex::bytes::RegexBuilder::new(&anchored)
            .size_limit(limit)
            .build()
            .is_ok()
    };
    let (mut over, mut fitting) = (0, 10 * KIB * KIB);
    while fitting - over > 64 {
        let limit = (over + fitting) / 2;
        if fits(limit) {
            fitting = limit;
        } else {
            over = limit;
        }
    }
    over
}

/// What every regex of the IR takes, one copy per frontend.
fn held(out: &BuildOutput) -> usize {
    let mut sizes = std::collections::BTreeMap::new();
    let mut size_of = |pattern: String| {
        *sizes
            .entry(pattern)
            .or_insert_with_key(|pattern| size(pattern))
    };
    out.ir
        .frontends
        .iter()
        .map(|f| {
            let path = match f.sozu_rule() {
                ir::SozuPathRule::Prefix(_) => 0,
                ir::SozuPathRule::Regex(p) | ir::SozuPathRule::RegexPath(p) => size_of(p),
            };
            let headers: usize = f
                .header_matches
                .iter()
                .map(|h| match &h.kind {
                    ir::HeaderMatchKind::Exact(_) => 0,
                    ir::HeaderMatchKind::Regex(p) => size_of(p.clone()),
                })
                .sum();
            path + headers
        })
        .sum()
}

#[test]
fn an_ingress_of_costly_regexes_programs_none_of_them() {
    let costly: Vec<String> = (0..5).map(|i| format!("/{i}\\w{{190}}")).collect();
    let mut wanted: Vec<(&str, &str)> = costly
        .iter()
        .map(|path| ("ImplementationSpecific", path.as_str()))
        .collect();
    wanted.push(("Prefix", "/ok"));
    let mut inputs = base();
    inputs.ingresses = vec![Arc::new(ingress(
        "demo",
        "web",
        1,
        "a.example.com",
        &wanted,
    ))];
    let out = build(&BuildConfig::default(), &inputs);

    assert_eq!(paths(&out), ["/ok"]);
    let problems = &out.results[0].problems;
    assert_eq!(reasons(problems), ["RegexTooLarge"; 5]);
    assert_eq!(
        problems[0],
        Problem::RegexTooLarge {
            what: r#"path "/0\\w{190}""#.to_string(),
            limit: DEFAULT_MAX_REGEX_SIZE,
        }
    );
    let message = problems[0].to_string();
    assert!(message.contains("512 KiB"), "{message}");
}

/// A route's oversized regex is a dropped match like one Sōzu cannot compile,
/// wherever it is spelled: a path, a header value, a gRPC method match.
#[test]
fn a_route_match_over_the_pattern_bound_is_a_dropped_match() {
    let mut inputs = base();
    inputs.http_routes = vec![Arc::new(http_route(
        "demo",
        "http",
        1,
        &["a.example.com"],
        &[json!([
            regex_path(r"/\w{190}"),
            { "headers": [{ "name": "x-id", "type": "RegularExpression", "value": r"\w{190}" }] },
            { "path": { "value": "/ok" } }
        ])],
    ))];
    inputs.grpc_routes = vec![Arc::new(route_of::<GrpcRoute>(
        "GRPCRoute",
        "demo",
        "grpc",
        1,
        &["b.example.com"],
        &[json!([{ "method": { "type": "RegularExpression",
            "service": r"s\w{60}", "method": r"m\w{60}" } }])],
    ))];
    let cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..Default::default()
    };
    let out = build(&cfg, &inputs);

    assert_eq!(paths(&out), ["/ok"]);
    let http = parent(&out, "http");
    assert!(http.accepted);
    assert_eq!(http.dropped_rules.len(), 1);
    assert_eq!(http.dropped_rules[0].matches, Some(vec![0, 1]));
    assert_eq!(reasons(&http.problems), ["RegexTooLarge"; 2]);
    assert!(http.problems[1]
        .to_string()
        .starts_with("header match on \"x-id\""));
    let grpc = parent(&out, "grpc");
    assert!(!grpc.accepted);
    assert_eq!(grpc.accepted_reason, "UnsupportedValue");
    assert_eq!(reasons(&grpc.problems), ["RegexTooLarge"]);
    assert!(grpc.problems[0]
        .to_string()
        .starts_with("gRPC method match"));

    // 0 leaves Sōzu's own limit alone, which these are under.
    let unbounded = BuildConfig {
        max_regex_size: 0,
        namespace_regex_budget: 0,
        ..cfg
    };
    let out = build(&unbounded, &inputs);
    // Four matches, and the copy of `/ok` above the header match.
    assert_eq!(out.ir.frontends.len(), 5);
}

/// A few thousand ordinary paths of one namespace, over HTTP and HTTPS, are
/// nothing the default budget notices.
#[test]
fn the_default_budget_admits_a_large_ordinary_route_table() {
    let table: Vec<String> = (0..4000)
        .map(|i| format!("/api/v1/tenants/{i}/orders"))
        .collect();
    let table: Vec<(&str, &str)> = table.iter().map(|p| ("Prefix", p.as_str())).collect();
    let mut table = ingress("demo", "web", 1, "app.example.com", &table);
    table.spec.as_mut().unwrap().tls = Some(vec![serde_json::from_value(
        json!({ "hosts": ["app.example.com"], "secretName": "tls" }),
    )
    .unwrap()]);
    let mut inputs = base();
    inputs.ingresses = vec![Arc::new(table)];
    let secret: Secret = serde_json::from_value(json!({
        "metadata": { "namespace": "demo", "name": "tls" }, "type": "kubernetes.io/tls"
    }))
    .unwrap();
    inputs.secrets = vec![Arc::new(Secret {
        data: Some(
            [("tls.crt", CERT_A), ("tls.key", KEY_A)]
                .map(|(k, v)| (k.to_string(), k8s_openapi::ByteString(v.into())))
                .into(),
        ),
        ..secret
    })];
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.results[0].problems, []);
    assert_eq!(out.ir.frontends.len(), 8000);
}

/// Oldest object first across Ingresses, HTTPRoutes and GRPCRoutes of the
/// namespace, whatever order the caches hand them over in; another namespace
/// has a budget of its own.
#[test]
fn a_namespace_budget_goes_to_its_oldest_objects_whatever_the_input_order() {
    // `/<letter>\w+` is charged 56 KiB: two fit in 120, and what is left still
    // takes a small one.
    let cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..with_budget(120 * KIB)
    };
    let regex = "ImplementationSpecific";
    let ingresses = [
        ingress(
            "demo",
            "newest",
            9,
            "a.example.com",
            &[(regex, r"/n\w+"), ("Exact", "/z")],
        ),
        ingress("demo", "oldest", 1, "a.example.com", &[(regex, r"/o\w+")]),
        ingress(
            "other",
            "late",
            20,
            "a.example.com",
            &[(regex, r"/x\w+"), (regex, r"/y\w+")],
        ),
    ];
    let http = [
        http_route(
            "demo",
            "second",
            2,
            &["b.example.com"],
            &[json!([regex_path(r"/s\w+")])],
        ),
        http_route(
            "demo",
            "third",
            3,
            &["b.example.com"],
            &[json!([regex_path(r"/t\w+")])],
        ),
    ];
    let grpc: GrpcRoute = route_of(
        "GRPCRoute",
        "demo",
        "fourth",
        4,
        &["c.example.com"],
        &[json!([{ "method": { "type": "RegularExpression", "service": r"\w+" } }])],
    );
    let mut first: Option<BuildOutput> = None;
    for rotation in 0..3 {
        for reversed in [false, true] {
            let mut inputs = base();
            inputs.ingresses = ingresses.iter().cloned().map(Arc::new).collect();
            inputs.http_routes = http.iter().cloned().map(Arc::new).collect();
            inputs.grpc_routes = vec![Arc::new(grpc.clone())];
            inputs.ingresses.rotate_left(rotation);
            if reversed {
                inputs.ingresses.reverse();
                inputs.http_routes.reverse();
            }
            let mut out = build(&cfg, &inputs);
            assert_eq!(
                paths(&out),
                [r"/o\w+", r"/s\w+", r"/x\w+", r"/y\w+", "/z"],
                "rotation {rotation}, reversed {reversed}"
            );
            out.results.sort_by(|a, b| a.name.cmp(&b.name));
            out.routes.sort_by(|a, b| a.name.cmp(&b.name));
            for (name, over) in [("late", 0), ("newest", 1), ("oldest", 0)] {
                let result = out.results.iter().find(|r| r.name == name).unwrap();
                assert_eq!(
                    reasons(&result.problems),
                    vec!["RegexBudgetExceeded"; over],
                    "{name}"
                );
            }
            assert!(parent(&out, "second").accepted);
            for name in ["third", "fourth"] {
                let parent = parent(&out, name);
                assert!(!parent.accepted, "{name}");
                assert_eq!(parent.accepted_reason, "UnsupportedValue");
                assert_eq!(parent.dropped_rules[0].matches, None);
                assert_eq!(reasons(&parent.problems), ["RegexBudgetExceeded"]);
            }
            // Only the route still accepted is attached.
            assert_eq!(out.gateways[0].listeners[0].attached_routes, 1);
            match &first {
                None => first = Some(out),
                Some(first) => assert_eq!(first, &out),
            }
        }
    }
}

/// Each hostname is one more compiled copy in Sōzu, so one more charge, and a
/// match is programmed on all of its hostnames or on none.
#[test]
fn a_match_is_charged_for_every_hostname_and_left_out_whole() {
    let mut inputs = base();
    inputs.http_routes = vec![Arc::new(http_route(
        "demo",
        "web",
        1,
        &["a.example.com", "b.example.com", "c.example.com"],
        &[
            json!([regex_path(r"/one\w+")]),
            json!([regex_path(r"/two\w+"), { "path": { "value": "/ok" } }]),
        ],
    ))];
    // Three copies of the first fit, not three more of the second.
    let out = build(&with_budget(5 * 56 * KIB), &inputs);
    assert_eq!(
        paths(&out),
        [r"/ok", "/ok", "/ok", r"/one\w+", r"/one\w+", r"/one\w+"]
    );
    let web = parent(&out, "web");
    assert!(web.accepted, "one rule and a half are served");
    assert_eq!(web.dropped_rules.len(), 1);
    assert_eq!(web.dropped_rules[0].index, 1);
    assert_eq!(web.dropped_rules[0].matches, Some(vec![0]));
    assert_eq!(web.dropped_rules[0].problems, web.problems);
    let message = web.problems[0].to_string();
    assert!(
        message.contains(r"/two\\w+") && message.contains("280 KiB") && message.contains("demo"),
        "{message}"
    );
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 1);
}

/// A key a frontend already holds is one Sōzu frontend whoever repeats it: it
/// is not charged twice.
#[test]
fn a_repeated_route_key_is_charged_once() {
    let mut inputs = base();
    inputs.ingresses = (1..=4)
        .map(|day| {
            let paths = [("ImplementationSpecific", r"/a\w+")];
            Arc::new(ingress(
                "demo",
                &format!("i{day}"),
                day,
                "a.example.com",
                &paths,
            ))
        })
        .collect();
    let out = build(&with_budget(60 * KIB), &inputs);
    assert!(
        out.results.iter().all(|r| r.problems.is_empty()),
        "{:?}",
        out.results
    );
    assert_eq!(out.ir.frontends.len(), 1);
}

/// One header match on `x-id` with a regex value.
fn header_regex(value: &str) -> Value {
    json!({ "headers": [{ "name": "x-id", "type": "RegularExpression", "value": value }] })
}

/// A plain route outranking a header match is copied above it with the header
/// match's regex values, up to 64 times per hostname: those copies are part of
/// what the header match's namespace holds, and it is the header match that
/// gives way, whichever object is older, on the hostname that needs them.
#[test]
fn the_copies_a_header_match_needs_are_charged_to_it() {
    let budget = 1024 * KIB;
    let plain: Vec<String> = (0..40).map(|i| format!("/p{i}")).collect();
    let plain: Vec<(&str, &str)> = plain.iter().map(|p| ("Exact", p.as_str())).collect();
    for header_day in [1, 9] {
        let mut inputs = base();
        inputs.ingresses = vec![Arc::new(ingress("demo", "web", 5, "a.example.com", &plain))];
        inputs.http_routes = vec![Arc::new(http_route(
            "demo",
            "header",
            header_day,
            &["a.example.com", "b.example.com"],
            &[json!([header_regex(r"\w{2}")])],
        ))];

        // On its own the header match takes some 100 KiB per hostname; its 40
        // copies on the first, 4 MiB.
        let unbounded = build(&with_budget(0), &inputs);
        assert_eq!(unbounded.ir.frontends.len(), 82);
        assert!(held(&unbounded) > 3 * budget);
        assert_eq!(build(&with_budget(6 * budget), &inputs), unbounded);

        let out = build(&with_budget(budget), &inputs);
        assert_eq!(out.results[0].problems, []);
        assert_eq!(out.ir.frontends.len(), 41, "the paths, and b.example.com");
        assert!(held(&out) <= budget);
        let header = parent(&out, "header");
        assert!(header.accepted);
        assert_eq!(header.dropped_rules, []);
        assert_eq!(reasons(&header.problems), ["RegexBudgetExceeded"]);
        let message = header.problems[0].to_string();
        assert!(
            message.contains("a.example.com") && message.contains("1024 KiB"),
            "{message}"
        );
    }
}

/// A namespace answers for its own patterns: the header matches of another,
/// older or newer, never cost it a plain route on a hostname they share.
#[test]
fn a_plain_route_never_pays_for_another_namespace_s_header_matches() {
    for hosts in [&["shop.example.com"][..], &[]] {
        for day in [1, 9] {
            let mut inputs = base();
            let matches: Vec<Value> = (0..20)
                .map(|i| {
                    json!({ "headers": [{ "name": format!("x-{i}"),
                    "type": "RegularExpression", "value": r"\w{8}" }] })
                })
                .collect();
            let plain: Vec<Value> = (0..3)
                .map(|i| json!({ "path": { "value": format!("/v{i}") } }))
                .collect();
            inputs.http_routes = vec![
                Arc::new(http_route(
                    "other",
                    "headers",
                    day,
                    hosts,
                    &[json!(matches)],
                )),
                Arc::new(http_route("demo", "plain", 5, hosts, &[json!(plain)])),
            ];
            let budget = 8 * KIB * KIB;
            let out = build(&with_budget(budget), &inputs);
            assert_eq!(parent(&out, "plain").problems, [], "{hosts:?}, day {day}");
            let headers = parent(&out, "headers");
            assert!(reasons(&headers.problems).contains(&"RegexBudgetExceeded"));
            assert!(held(&out) <= budget);
        }
    }
}

/// A parent left out whole frees nothing for others to take uncharged: neither
/// the header matches the per-hostname cap leaves room for again, nor a match
/// another namespace repeats.
#[test]
fn what_a_refused_parent_leaves_is_still_charged() {
    let cfg = |budget| BuildConfig {
        h2c_prior_knowledge: true,
        ..with_budget(budget)
    };
    let grpc = |namespace: &str, name: &str, day, hosts: &[&str], rules: &[Value]| {
        route_of::<GrpcRoute>("GRPCRoute", namespace, name, day, hosts, rules)
    };
    let unavailable = |mut route: GrpcRoute, rule: usize| {
        let rules = route.spec.rules.as_mut().unwrap();
        rules[rule].backend_refs.as_mut().unwrap()[0].name = "missing".to_string();
        Arc::new(route)
    };

    // As many header matches as a hostname may have, then one that costs more
    // than the budget and refuses the parent.
    let hosts = ["a.example.com", "b.example.com"];
    let cheap: Vec<Value> = (0..64)
        .map(|i| json!({ "headers": [{ "name": format!("x-{i}"), "value": "1" }] }))
        .collect();
    let costly: Vec<Value> = (0..12)
        .map(
            |i| json!({ "name": format!("y-{i}"), "type": "RegularExpression", "value": r"\w{8}" }),
        )
        .collect();
    let plain: Vec<Value> = (0..64)
        .map(|i| json!({ "method": { "service": "a", "method": format!("m{i}") } }))
        .collect();
    let mut inputs = base();
    inputs.grpc_routes = vec![
        unavailable(
            grpc(
                "demo",
                "first",
                1,
                &hosts,
                &[json!(cheap), json!([{ "headers": costly }])],
            ),
            1,
        ),
        Arc::new(grpc(
            "demo",
            "second",
            2,
            &hosts,
            &[
                json!([{ "method": { "service": "a" }, "headers": [
                    { "name": "x-id", "type": "RegularExpression", "value": r"\w{8}" }] }]),
                json!(plain),
            ],
        )),
    ];
    let budget = 8 * KIB * KIB;
    let out = build(&cfg(budget), &inputs);
    assert!(!parent(&out, "first").accepted);
    let second = parent(&out, "second");
    assert_eq!(
        reasons(&second.problems),
        ["RegexBudgetExceeded"; 2],
        "one per hostname"
    );
    assert_eq!(out.ir.frontends.len(), 128);
    assert!(held(&out) <= budget);

    // The same matches in two namespaces, the older route refused.
    let method = |service: &str| {
        json!([{ "method": { "type": "RegularExpression",
        "service": format!(r"{service}\w+") } }])
    };
    let three = ["s", "t", "u"].map(method);
    let mut inputs = base();
    inputs.grpc_routes = vec![
        unavailable(grpc("demo", "first", 1, &hosts[..1], &three), 2),
        Arc::new(grpc("other", "second", 2, &hosts[..1], &three)),
    ];
    let budget = 120 * KIB;
    let out = build(&cfg(budget), &inputs);
    assert!(!parent(&out, "first").accepted);
    assert_eq!(
        reasons(&parent(&out, "second").problems),
        ["RegexBudgetExceeded"]
    );
    assert_eq!(out.ir.frontends.len(), 2);
    assert!(held(&out) <= budget);
}

/// A header match answered `UNAVAILABLE` whose copies do not fit takes its
/// route off that hostname, as one Sōzu could not keep in order does.
#[test]
fn an_unavailable_header_match_without_room_for_its_copies_refuses_the_hostname() {
    let mut route: GrpcRoute = route_of(
        "GRPCRoute",
        "demo",
        "grpc",
        1,
        &["a.example.com", "b.example.com"],
        &[
            json!([{ "method": { "service": "own" } }]),
            json!([header_regex(r"\w{2}")]),
        ],
    );
    let rules = route.spec.rules.as_mut().unwrap();
    rules[1].backend_refs.as_mut().unwrap()[0].name = "missing".to_string();
    let plain: Vec<Value> = (0..20)
        .map(|i| json!({ "method": { "service": format!("s{i}") } }))
        .collect();
    let mut inputs = base();
    inputs.grpc_routes = vec![
        Arc::new(route),
        Arc::new(route_of(
            "GRPCRoute",
            "other",
            "plain",
            2,
            &["a.example.com"],
            &[json!(plain)],
        )),
    ];
    let cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..with_budget(512 * KIB)
    };
    let out = build(&cfg, &inputs);
    assert_eq!(parent(&out, "plain").problems, []);
    let on = |host: &str| {
        let on = out.ir.frontends.iter().filter(|f| f.hostname == host);
        on.count()
    };
    assert_eq!(on("a.example.com"), 20, "the other route's alone");
    assert_eq!(on("b.example.com"), 3, "both rules, and the copy");
    let grpc = parent(&out, "grpc");
    assert!(!grpc.accepted);
    assert_eq!(grpc.accepted_reason, "UnsupportedValue");
    assert!(reasons(&grpc.problems).contains(&"UnavailableMatchUnordered"));
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 1);
}

/// A gRPC match answered `UNAVAILABLE` is never left out alone, which would
/// hand its calls to another rule: nothing of its route is programmed there.
#[test]
fn an_unavailable_grpc_match_over_the_budget_refuses_its_parent() {
    let mut route: GrpcRoute = route_of(
        "GRPCRoute",
        "demo",
        "grpc",
        1,
        &["a.example.com"],
        &[
            json!([{ "method": { "service": "pkg.Echo" } }]),
            json!([{ "method": { "type": "RegularExpression", "service": r"\w+" } }]),
        ],
    );
    let rules = route.spec.rules.as_mut().unwrap();
    rules[1].backend_refs.as_mut().unwrap()[0].name = "missing".to_string();
    let mut inputs = base();
    inputs.grpc_routes = vec![Arc::new(route)];
    let cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..with_budget(20 * KIB)
    };
    let out = build(&cfg, &inputs);
    assert_eq!(out.ir.frontends, []);
    let grpc = parent(&out, "grpc");
    assert!(!grpc.accepted);
    assert_eq!(grpc.accepted_reason, "UnsupportedValue");
    assert_eq!(grpc.dropped_rules.len(), 2);
    assert!(grpc.dropped_rules.iter().all(|d| d.matches.is_none()));
    let reasons = reasons(&grpc.problems);
    assert!(reasons.contains(&"UnavailableMatchRefused"), "{reasons:?}");
    assert!(!reasons.contains(&"AnsweredUnavailable"), "{reasons:?}");
    assert_eq!(out.gateways[0].listeners[0].attached_routes, 0);
}

/// Objects whose patterns are compiled everywhere the builder compiles one:
/// every kind of path rule, header values weighed against each other, gRPC
/// matches, refused patterns.
fn every_compilation() -> Inputs {
    let mut inputs = base();
    let regex = "ImplementationSpecific";
    inputs.ingresses = vec![Arc::new(ingress(
        "demo",
        "web",
        1,
        "a.example.com",
        &[
            ("Prefix", "/p"),
            ("Exact", "/e"),
            (regex, r"/r\w+"),
            (regex, "/bad(["),
            (regex, r"/\w{190}"),
            (regex, r"/\w{400}"),
        ],
    ))];
    let header = |kind: &str, value: &str| json!({ "headers": [{ "name": "x-id", "type": kind, "value": value }] });
    inputs.http_routes = vec![Arc::new(http_route(
        "demo",
        "http",
        2,
        &["b.example.com"],
        &[
            json!([header("RegularExpression", r"\d+")]),
            json!([header("Exact", "word")]),
        ],
    ))];
    inputs.http_routes.push(Arc::new(http_route(
        "other",
        "http",
        3,
        &["b.example.com"],
        &[json!([header("RegularExpression", r"[a-c]+")])],
    )));
    let method =
        |kind: &str, service: &str| json!({ "method": { "type": kind, "service": service } });
    for (namespace, day) in [("demo", 4), ("other", 5)] {
        inputs.grpc_routes.push(Arc::new(route_of::<GrpcRoute>(
            "GRPCRoute",
            namespace,
            "grpc",
            day,
            &["c.example.com"],
            &[json!([
                method("Exact", &format!("pkg.{namespace}")),
                method("RegularExpression", r"pkg\.d.*"),
            ])],
        )));
    }
    inputs
}

#[test]
fn a_second_build_over_the_same_objects_compiles_nothing() {
    let cfg = BuildConfig {
        h2c_prior_knowledge: true,
        ..Default::default()
    };
    let mut regexes = RegexCache::default();
    let inputs = every_compilation();
    let first = build_with(&cfg, &inputs, &mut regexes);
    let compilations = regexes.compilations();
    assert!(compilations > 0);

    let second = build_with(&cfg, &inputs, &mut regexes);
    assert_eq!(regexes.compilations(), compilations);
    assert_eq!(first, second);

    // One more path compiles that one alone, and patterns no longer in use
    // are forgotten.
    let patterns = regexes.len();
    let mut fewer = every_compilation();
    fewer.grpc_routes.clear();
    fewer.http_routes.clear();
    build_with(&cfg, &fewer, &mut regexes);
    assert_eq!(regexes.compilations(), compilations);
    assert!(regexes.len() < patterns);
    build_with(&cfg, &base(), &mut regexes);
    assert!(regexes.is_empty());
}

/// The cache holds facts of the patterns, not verdicts: whatever bounds it was
/// filled under, a build answers as one starting from nothing.
#[test]
fn the_cache_never_changes_what_a_build_answers() {
    let mut inputs = every_compilation();
    // Without the patterns that take tens of milliseconds a compilation, each
    // compiled afresh for every bound below.
    let light = [
        ("ImplementationSpecific", r"/r\w+"),
        ("ImplementationSpecific", "/bad(["),
    ];
    inputs.ingresses = vec![Arc::new(ingress("demo", "web", 1, "a.example.com", &light))];
    let mut regexes = RegexCache::default();
    let bounds = [0, 4 * KIB, 52 * KIB, 100 * KIB, 512 * KIB, 20 * KIB * KIB];
    for max_regex_size in bounds.into_iter().chain(bounds.into_iter().rev()) {
        for namespace_regex_budget in [32 * KIB * KIB, 60 * KIB, 0, 8 * KIB] {
            let cfg = BuildConfig {
                h2c_prior_knowledge: true,
                max_regex_size,
                namespace_regex_budget,
                ..Default::default()
            };
            assert_eq!(
                build_with(&cfg, &inputs, &mut regexes),
                build(&cfg, &inputs),
                "{max_regex_size} / {namespace_regex_budget}"
            );
        }
    }
}

/// A tenant sets how many header matches it has past its budget, on how many
/// hostnames, and how many plain routes each would be weighed against.
#[test]
fn header_matches_past_the_budget_do_not_make_the_weighing_quadratic() {
    let hosts: Vec<String> = (0..16).map(|i| format!("h{i:02}.example.com")).collect();
    let hosts: Vec<&str> = hosts.iter().map(String::as_str).collect();
    let plain: Vec<String> = (0..700).map(|i| format!("/p{i}")).collect();
    let plain: Vec<(&str, &str)> = plain.iter().map(|p| ("Exact", p.as_str())).collect();
    let mut inputs = base();
    inputs.ingresses = hosts
        .iter()
        .enumerate()
        .map(|(i, host)| Arc::new(ingress("demo", &format!("i{i}"), 1, host, &plain)))
        .collect();
    inputs.http_routes = (0..30)
        .map(|r| {
            let matches: Vec<Value> = (0..128)
                .map(|m| json!({ "headers": [
                    { "name": format!("x-{r}-{m}"), "type": "RegularExpression", "value": r"\d" }] }))
                .collect();
            let name = format!("r{r:03}");
            Arc::new(http_route("demo", &name, 2, &hosts, &[json!(matches)]))
        })
        .collect();
    let started = std::time::Instant::now();
    let out = build(&with_budget(26 * KIB * KIB), &inputs);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        out.ir.frontends.len(),
        16 * 700,
        "the plain routes, and them alone"
    );
}
