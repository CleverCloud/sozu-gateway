//! Golden + property tests for the Translator (IR -> Sōzu commands, and diffs).
//!
//! Snapshots are JSON of the emitted `Vec<Request>`; determinism comes from the
//! canonical tier ordering. Cert tests use real PEM fixtures because Sōzu parses
//! certificates (fingerprint + SNI names).

use std::net::SocketAddr;

use sozu_command_lib::proto::command::request::RequestType;
use sozu_command_lib::proto::command::{
    LoadBalancingParams, PathRuleKind, RedirectPolicy, Request, RequestHttpFrontend,
};
use sozu_command_lib::state::ConfigState;
use sozu_gw_ir as ir;
use sozu_gw_translator as tr;

const CERT_A: &str = include_str!("fixtures/cert_a.pem");
const KEY_A: &str = include_str!("fixtures/key_a.pem");
const CERT_B: &str = include_str!("fixtures/cert_b.pem");
const KEY_B: &str = include_str!("fixtures/key_b.pem");

/// Requests as JSON, for assertion messages.
///
/// Since sozu-command-lib 2.2.1 the `Debug` of a request prints a bare variant
/// name for `AddBackend` and friends — deliberate, because that `Debug` also
/// reaches production logs that must not carry certificate or key material. It
/// leaves a failing golden test saying only which *kind* of request it saw, so
/// the value is re-rendered here instead. This is a test binary over fixtures:
/// nothing on the controller's logging path should copy it.
fn dump(reqs: &[Request]) -> String {
    serde_json::to_string_pretty(reqs).unwrap_or_else(|e| format!("<unserialisable: {e}>"))
}

fn addr(s: &str) -> SocketAddr {
    s.parse().expect("valid socket addr in test")
}

/// Re-wrap a PEM's base64 body at a different line width: byte-different text,
/// identical DER — so Sōzu computes the same fingerprint for both encodings.
fn rewrap_pem(pem: &str) -> String {
    let mut header = "";
    let mut footer = "";
    let mut body = String::new();
    for line in pem.lines() {
        if line.starts_with("-----BEGIN") {
            header = line;
        } else if line.starts_with("-----END") {
            footer = line;
        } else {
            body.push_str(line.trim());
        }
    }
    let wrapped: Vec<&str> = body
        .as_bytes()
        .chunks(48)
        .map(|c| std::str::from_utf8(c).expect("base64 is ASCII"))
        .collect();
    format!("{header}\n{}\n{footer}\n", wrapped.join("\n"))
}

fn cluster(id: &str, lb: ir::LbAlgorithm, sticky: bool) -> ir::Cluster {
    ir::Cluster {
        id: id.to_string(),
        load_balancing: lb,
        sticky_session: sticky,
        https_redirect: false,
        max_connections_per_ip: None,
        retry_after: None,
        http2: false,
        health_check: None,
    }
}

fn backend(cluster_id: &str, addr_s: &str, weight: Option<i32>) -> ir::Backend {
    ir::Backend {
        cluster_id: cluster_id.to_string(),
        backend_id: format!("{cluster_id}-{}", addr_s.replace([':', '.'], "-")),
        address: addr(addr_s),
        weight,
        sticky_id: None,
    }
}

/// A backend of a sticky cluster, carrying the id the builder derives.
fn sticky_backend(cluster_id: &str, addr_s: &str, weight: Option<i32>, id: &str) -> ir::Backend {
    ir::Backend {
        sticky_id: Some(id.to_string()),
        ..backend(cluster_id, addr_s, weight)
    }
}

/// A frontend as the builder spells it: a compiled path other than the root
/// prefix is matched against the request path alone (`REGEX_PATH`), and a
/// user regex keeps reading the target with its query, as an Ingress
/// `ImplementationSpecific` path does. [`legacy`] spells it as a build
/// before `path_only` did.
fn frontend(host: &str, path: ir::PathMatch, cluster_id: &str, tls: bool) -> ir::Frontend {
    ir::Frontend {
        hostname: host.to_string(),
        path_only: compiled(&path),
        path,
        method: None,
        cluster_id: Some(cluster_id.to_string()),
        tls,
        listener: addr(if tls { "0.0.0.0:443" } else { "0.0.0.0:80" }),
        filters: ir::FrontendFilters::default(),
        header_matches: vec![],
    }
}

/// Whether `path` is a `Prefix` or `Exact` path compiled to a regex.
fn compiled(path: &ir::PathMatch) -> bool {
    !matches!(path, ir::PathMatch::Regex(_))
        && matches!(path.sozu_rule(), ir::SozuPathRule::Regex(_))
}

/// `frontend` as a shadow written before `path_only` existed describes it:
/// every regex rule sent as `REGEX`.
fn legacy(frontend: ir::Frontend) -> ir::Frontend {
    ir::Frontend {
        path_only: false,
        ..frontend
    }
}

fn exact_header(name: &str, value: &str) -> ir::HeaderMatch {
    ir::HeaderMatch {
        name: name.to_string(),
        kind: ir::HeaderMatchKind::Exact(value.to_string()),
    }
}

fn regex_header(name: &str, value: &str) -> ir::HeaderMatch {
    ir::HeaderMatch {
        name: name.to_string(),
        kind: ir::HeaderMatchKind::Regex(value.to_string()),
    }
}

/// The payload of an HTTP(S) frontend add, on any of its verbs, and whether
/// it targets the HTTPS map.
fn added_frontend(r: &Request) -> Option<(bool, &RequestHttpFrontend)> {
    match &r.request_type {
        Some(RequestType::AddHttpFrontend(p))
        | Some(RequestType::AddHttpFrontendWithHeaderPredicates(p)) => Some((false, p)),
        Some(RequestType::AddHttpsFrontend(p))
        | Some(RequestType::AddHttpsFrontendWithHeaderPredicates(p)) => Some((true, p)),
        _ => None,
    }
}

fn cert(certificate: &str, key: &str) -> ir::Certificate {
    ir::Certificate {
        listener: addr("0.0.0.0:443"),
        certificate: certificate.to_string(),
        chain: vec![],
        key: key.to_string(),
        names: vec!["app.example.com".to_string()],
    }
}

/// A representative multi-host IR: two clusters, weighted/unweighted backends,
/// HTTP + HTTPS frontends, an exact-path route, and one TLS certificate.
fn sample_ir() -> ir::Ir {
    ir::Ir {
        clusters: vec![
            cluster("app", ir::LbAlgorithm::RoundRobin, false),
            cluster("api", ir::LbAlgorithm::LeastLoaded, true),
        ],
        backends: vec![
            backend("app", "10.0.0.1:8080", None),
            backend("app", "10.0.0.2:8080", None),
            sticky_backend("api", "10.0.1.1:9090", Some(5), "5f1c0a93d2e47b68"),
        ],
        frontends: vec![
            frontend(
                "app.example.com",
                ir::PathMatch::Prefix("/".into()),
                "app",
                false,
            ),
            frontend(
                "app.example.com",
                ir::PathMatch::Prefix("/".into()),
                "app",
                true,
            ),
            frontend(
                "api.example.com",
                ir::PathMatch::Exact("/v1".into()),
                "api",
                false,
            ),
        ],
        certificates: vec![cert(CERT_A, KEY_A)],
        l4_frontends: vec![],
    }
}

#[test]
fn ir_to_requests_full() {
    insta::assert_json_snapshot!(tr::ir_to_requests(&sample_ir()));
}

#[test]
fn catch_all_frontend_uses_post_position() {
    // A hostname-less ("*") frontend must use Sōzu's POST rule position (1) so it
    // is a fallback and never shadows specific-host (TREE) frontends.
    let model = ir::Ir {
        clusters: vec![cluster("app", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("app", "10.0.0.1:8080", None)],
        frontends: vec![frontend(
            "*",
            ir::PathMatch::Prefix("/".into()),
            "app",
            false,
        )],
        certificates: vec![],
        l4_frontends: vec![],
    };
    insta::assert_json_snapshot!(tr::ir_to_requests(&model));
}

/// The single path rule emitted for one frontend's IR path match.
fn emitted_path(model: &ir::Ir) -> (i32, String) {
    let reqs = tr::ir_to_requests(model);
    let mut paths: Vec<(i32, String)> = reqs
        .iter()
        .filter_map(|r| match &r.request_type {
            Some(RequestType::AddHttpFrontend(f)) => Some((f.path.kind, f.path.value.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        paths.len(),
        1,
        "one frontend, one rule: {dump}",
        dump = dump(&reqs)
    );
    paths.pop().expect("one rule")
}

fn one_prefix_route(path: &str) -> ir::Ir {
    ir::Ir {
        clusters: vec![cluster("app", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("app", "10.0.0.1:8080", None)],
        frontends: vec![frontend(
            "app.example.com",
            ir::PathMatch::Prefix(path.into()),
            "app",
            false,
        )],
        ..Default::default()
    }
}

#[test]
fn prefix_path_compiles_to_an_anchored_boundary_regex() {
    // Kubernetes `Prefix` matches on path element boundaries: `/foo` covers
    // `/foo`, `/foo?page=2` and `/foo/bar`, never `/foobar`. Sōzu's Prefix rule
    // is a raw string prefix and matches all four, so this needs a regex.
    //
    // Both halves of the pattern are load-bearing and were measured against a
    // live Sōzu: the `\?` branch because Sōzu matches path rules against the
    // request target with the query string still attached, and the `^` because
    // Full-span on purpose: Sōzu 2.2.1 does not anchor regexes itself (an
    // unanchored rule would also match `/xx/foo`) and 2.3.0 and later anchor
    // every one, so the rule carries both anchors and consumes the remainder.
    //
    // Sent as `REGEX_PATH` (kind 3, Sōzu ≥ 2.3.4), which reads the path
    // without its query: the pattern accepts the same requests either way,
    // and Sōzu then keeps the query of a rewritten path or redirect target.
    // A shadow from before keeps describing it as `REGEX`, the same pattern.
    assert_eq!(
        emitted_path(&one_prefix_route("/foo")),
        (
            PathRuleKind::RegexPath as i32,
            r"^/foo(?:[/?](?-u:.*))?$".to_string()
        )
    );
    let mut legacy_route = one_prefix_route("/foo");
    legacy_route.frontends[0] = legacy(legacy_route.frontends[0].clone());
    assert_eq!(
        emitted_path(&legacy_route),
        (
            PathRuleKind::Regex as i32,
            r"^/foo(?:[/?](?-u:.*))?$".to_string()
        )
    );

    // A trailing slash is insignificant in Kubernetes, so `/foo/` compiles to
    // the same rule — otherwise the two spellings would diff forever.
    assert_eq!(
        emitted_path(&one_prefix_route("/foo/")),
        emitted_path(&one_prefix_route("/foo"))
    );

    // Regex metacharacters in a path are literals, not syntax. `/v1.0` must not
    // become a wildcard that also matches `/v1x0`.
    assert_eq!(
        emitted_path(&one_prefix_route("/v1.0")),
        (
            PathRuleKind::RegexPath as i32,
            r"^/v1\.0(?:[/?](?-u:.*))?$".to_string()
        )
    );

    // The root prefix stays a plain rule: every target starts with "/", so the
    // regex would be pure overhead on the most common route in any cluster. It
    // has no path-only kind, so the flag changes nothing there.
    assert_eq!(
        emitted_path(&one_prefix_route("/")),
        (PathRuleKind::Prefix as i32, "/".to_string())
    );
    let mut root = one_prefix_route("/");
    root.frontends[0].path_only = true;
    assert_eq!(
        emitted_path(&root),
        (PathRuleKind::Prefix as i32, "/".to_string())
    );

    // A user regex maps one-to-one: as `REGEX` for an Ingress
    // `ImplementationSpecific` path, as `REGEX_PATH` for an HTTPRoute
    // `RegularExpression` one.
    let mut regex = one_prefix_route("/foo");
    regex.frontends[0].path = ir::PathMatch::Regex("^/foo/[0-9]+$".into());
    regex.frontends[0].path_only = false;
    assert_eq!(
        emitted_path(&regex),
        (PathRuleKind::Regex as i32, "^/foo/[0-9]+$".to_string())
    );
    regex.frontends[0].path_only = true;
    assert_eq!(
        emitted_path(&regex),
        (PathRuleKind::RegexPath as i32, "^/foo/[0-9]+$".to_string())
    );

    // One rule per frontend, so the diff round-trips as it always did.
    let model = one_prefix_route("/foo");
    assert!(tr::reconcile(&model, &model).expect("idem").is_empty());
    assert_eq!(
        tr::reconcile(&model, &ir::Ir::default())
            .expect("teardown")
            .iter()
            .filter(|r| matches!(r.request_type, Some(RequestType::RemoveHttpFrontend(_))))
            .count(),
        1
    );
}

#[test]
fn exact_path_compiles_to_an_anchored_whole_path_regex() {
    // Never `Equals`: measured on Sōzu 2.2.x, `Equals("/get")` does not match
    // `/get?x=1` (the rule is compared against the query-bearing target), and
    // a removed `Equals` rule keeps matching after Sōzu acknowledged the
    // removal (its rule equality has no `Equals` arm), so the route stayed
    // exposed as a zombie. A full-span regex has neither defect, and reads
    // the same under Sōzu's next, anchoring router.
    // Sent as `REGEX_PATH` (kind 3) with the same pattern: on a path
    // without its query the `\?` branch never matches, and the rule accepts
    // the same requests.
    let mut exact = one_prefix_route("/foo");
    exact.frontends[0].path = ir::PathMatch::Exact("/foo".into());
    assert_eq!(
        emitted_path(&exact),
        (
            PathRuleKind::RegexPath as i32,
            "^/foo(?:\\?(?-u:.*))?$".to_string()
        )
    );
    // No `/` alternative: `/foo/bar` is not `/foo`. And the trailing slash is
    // kept literal — Exact means exact, unlike Prefix's canonicalisation.
    exact.frontends[0].path = ir::PathMatch::Exact("/foo/".into());
    assert_eq!(
        emitted_path(&exact),
        (
            PathRuleKind::RegexPath as i32,
            "^/foo/(?:\\?(?-u:.*))?$".to_string()
        )
    );
    // `Exact` `/` compiles to a regex like any other exact path, so it is
    // path-only too: only the root *prefix* is Sōzu's own `Prefix`.
    exact.frontends[0].path = ir::PathMatch::Exact("/".into());
    exact.frontends[0].path_only = true;
    assert_eq!(
        emitted_path(&exact),
        (
            PathRuleKind::RegexPath as i32,
            "^/(?:\\?(?-u:.*))?$".to_string()
        )
    );
    // Regex metacharacters in the literal path are escaped.
    exact.frontends[0].path = ir::PathMatch::Exact("/a.b+c".into());
    assert_eq!(
        emitted_path(&exact),
        (
            PathRuleKind::RegexPath as i32,
            "^/a\\.b\\+c(?:\\?(?-u:.*))?$".to_string()
        )
    );
}

#[test]
fn an_exact_route_and_an_identical_user_regex_are_one_route() {
    // Read the same way, they compile to the same Sōzu rule, so Sōzu holds
    // one route key: the translator must emit one add — and the builder,
    // keying its collision report on the same compiled rule, is what names
    // the loser.
    let mut model = ir::Ir {
        clusters: vec![
            cluster("exact", ir::LbAlgorithm::RoundRobin, false),
            cluster("regex", ir::LbAlgorithm::RoundRobin, false),
        ],
        backends: vec![],
        frontends: vec![
            frontend(
                "h.example.com",
                ir::PathMatch::Exact("/foo".into()),
                "exact",
                false,
            ),
            ir::Frontend {
                path_only: true,
                ..frontend(
                    "h.example.com",
                    ir::PathMatch::Regex("^/foo(?:\\?(?-u:.*))?$".into()),
                    "regex",
                    false,
                )
            },
        ],
        ..Default::default()
    };
    let adds = |model: &ir::Ir| {
        let reqs = tr::reconcile(&ir::Ir::default(), model).expect("must not fail the translation");
        reqs.iter()
            .filter(|r| matches!(r.request_type, Some(RequestType::AddHttpFrontend(_))))
            .count()
    };
    assert_eq!(adds(&model), 1, "one Sōzu route key, one add");

    // A regex reading the target with its query is another Sōzu key (`R`
    // against `Q`), so both go out; the builder folds the two kinds into one
    // key when it arbitrates (`contested_route_key`), so its IR holds one.
    model.frontends[1].path_only = false;
    assert_ne!(
        model.frontends[0].sozu_route_key(),
        model.frontends[1].sozu_route_key()
    );
    assert_eq!(
        model.frontends[0].contested_route_key(),
        model.frontends[1].contested_route_key()
    );
    assert_eq!(adds(&model), 2, "two Sōzu route keys, two adds");
}

#[test]
fn a_prefix_route_never_takes_an_exact_route_key() {
    // The boundary rule must not be expressible as an `Equals`, or a `Prefix`
    // and an `Exact` route on the same path would fight for one Sōzu route key
    // — and since translation is all-or-nothing, that clash would fail every
    // reconcile, not just this route. Distinct kinds keep both programmable.
    let model = ir::Ir {
        clusters: vec![
            cluster("pfx", ir::LbAlgorithm::RoundRobin, false),
            cluster("exact", ir::LbAlgorithm::RoundRobin, false),
        ],
        backends: vec![],
        frontends: vec![
            frontend(
                "h.example.com",
                ir::PathMatch::Prefix("/foo".into()),
                "pfx",
                false,
            ),
            frontend(
                "h.example.com",
                ir::PathMatch::Exact("/foo".into()),
                "exact",
                false,
            ),
        ],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("must not fail the translation");
    assert_eq!(
        reqs.iter()
            .filter(|r| matches!(r.request_type, Some(RequestType::AddHttpFrontend(_))))
            .count(),
        2,
        "both routes are programmed, on distinct keys: {dump}",
        dump = dump(&reqs)
    );
}

/// Every rule kind the IR can compile to (a plain root prefix, the regexes a
/// non-root prefix and an exact path become, a user regex — `;` included),
/// each read against the target (`REGEX`, key letter `R`) and the path alone
/// (`REGEX_PATH`, `Q`), with and without a method, on the HTTP and HTTPS
/// maps, IPv4 and IPv6. The IR never emits Sōzu's `Equals` kind (see
/// `ir::PathMatch::sozu_rule`).
fn route_key_matrix() -> Vec<ir::Frontend> {
    let paths = [
        ir::PathMatch::Prefix("/".into()),
        ir::PathMatch::Prefix("/api".into()),
        ir::PathMatch::Exact("/a;b".into()),
        ir::PathMatch::Regex("/x;GET".into()),
    ];
    let v6_scoped = SocketAddr::V6(std::net::SocketAddrV6::new(
        "fe80::1".parse().expect("valid v6"),
        8443,
        7,
        3,
    ));
    let mut out = Vec::new();
    for path in &paths {
        for path_only in [false, true] {
            for method in [None, Some("GET")] {
                for tls in [false, true] {
                    for listener in [None, Some(addr("[::]:8080")), Some(v6_scoped)] {
                        let mut f = frontend("h.example.com", path.clone(), "c", tls);
                        f.path_only = path_only;
                        f.method = method.map(str::to_string);
                        if let Some(listener) = listener {
                            f.listener = listener;
                        }
                        out.push(f);
                    }
                }
            }
        }
    }
    let mut catch_all = frontend("*", ir::PathMatch::Prefix("/".into()), "c", false);
    catch_all.cluster_id = None;
    out.push(catch_all);
    // Header predicates: Sōzu appends them `Debug`-quoted, lowercased and
    // sorted, so the IR's spelling must survive a quote, a backslash, a tab, a
    // `;`, a non-ASCII value and an out-of-order, mixed-case list.
    let predicate_sets = [
        vec![exact_header("X-Canary", "always")],
        vec![
            regex_header("version", "t(wo|hree)"),
            exact_header("Color", "a\"b\\c\td;e"),
            exact_header("color", "é"),
        ],
        vec![exact_header("x-q", "a;H1:\"y\"=\"z")],
    ];
    for path in &paths {
        for (i, predicates) in predicate_sets.iter().enumerate() {
            for path_only in [false, true] {
                let mut f = frontend("h.example.com", path.clone(), "c", i % 2 == 1);
                f.path_only = path_only;
                f.method = (i == 2).then(|| "POST".to_string());
                f.header_matches = predicates.clone();
                out.push(f);
            }
        }
    }
    out
}

/// The `Q` spelling, pinned: Sōzu files a path-only regex under its own key
/// letter, so it never takes the key of the `REGEX` rule of the same
/// pattern — the two are distinct routes to Sōzu (measured on 2.3.6,
/// `docs/probes/regex-path_sozu-2.3.6_2026-11-23.txt`, section h).
#[test]
fn a_path_only_rule_is_keyed_with_its_own_letter() {
    let mut f = frontend(
        "h.example.com",
        ir::PathMatch::Regex("^/m$".into()),
        "c",
        false,
    );
    f.method = Some("GET".into());
    f.path_only = true;
    let model = ir::Ir {
        clusters: vec![cluster("c", ir::LbAlgorithm::RoundRobin, false)],
        frontends: vec![f.clone(), legacy(f.clone())],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("two keys translate");
    let keys: std::collections::BTreeSet<String> = reqs
        .iter()
        .filter_map(added_frontend)
        .map(|(_, payload)| payload.to_string())
        .collect();
    assert_eq!(
        keys,
        std::collections::BTreeSet::from([
            "0.0.0.0:80;h.example.com;Q^/m$;GET".to_string(),
            "0.0.0.0:80;h.example.com;R^/m$;GET".to_string(),
        ]),
        "{dump}",
        dump = dump(&reqs)
    );
    assert_eq!(f.sozu_route_key().key, "0.0.0.0:80;h.example.com;Q^/m$;GET");
}

#[test]
fn the_ir_route_key_is_the_key_sozu_stores_the_frontend_under() {
    // The builder arbitrates collisions on `sozu_route_key` without calling
    // Sōzu, so it must be byte-for-byte the key Sōzu's own ConfigState uses —
    // `RequestHttpFrontend`'s `Display` — or a clash could slip past it.
    for f in route_key_matrix() {
        let model = ir::Ir {
            clusters: vec![cluster("c", ir::LbAlgorithm::RoundRobin, false)],
            frontends: vec![f.clone()],
            ..Default::default()
        };
        let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("single frontend translates");
        let expected = f.sozu_route_key();
        let (https, payload) = reqs
            .iter()
            .find_map(added_frontend)
            .expect("one frontend add");
        assert_eq!(https, expected.https, "frontend map for {f:?}");
        assert_eq!(payload.to_string(), expected.key, "Display key for {f:?}");

        let mut state = ConfigState::new();
        for r in &reqs {
            state.dispatch(r).expect("request folds into ConfigState");
        }
        let stored = if expected.https {
            &state.https_fronts
        } else {
            &state.http_fronts
        };
        assert_eq!(
            stored.keys().collect::<Vec<_>>(),
            vec![&expected.key],
            "ConfigState key for {f:?}"
        );
    }
}

#[test]
fn a_regex_whose_semicolon_spells_a_method_is_one_route_key() {
    // Sōzu joins rule and method with a bare `;`, so a regex `/x;GET` with no
    // method and a regex `/x` restricted to GET are one key to it: emitting
    // both would fail the whole translation with `StateError::Exists`, for
    // every tenant of the instance. The first is kept, and a `;` regex that
    // spells no clash stays programmable.
    let spelled = frontend(
        "h.example.com",
        ir::PathMatch::Regex("/x;GET".into()),
        "a",
        false,
    );
    let mut method = frontend(
        "h.example.com",
        ir::PathMatch::Regex("/x".into()),
        "b",
        false,
    );
    method.method = Some("GET".into());
    let mut other_method = method.clone();
    other_method.method = Some("POST".into());
    let model = ir::Ir {
        clusters: vec![
            cluster("a", ir::LbAlgorithm::RoundRobin, false),
            cluster("b", ir::LbAlgorithm::RoundRobin, false),
        ],
        frontends: vec![spelled, method, other_method],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("must not fail the translation");
    let adds: Vec<_> = reqs
        .iter()
        .filter_map(|r| match &r.request_type {
            Some(RequestType::AddHttpFrontend(p)) => Some((p.cluster_id.clone(), p.to_string())),
            _ => None,
        })
        .collect();
    assert_eq!(
        adds,
        vec![
            (
                Some("a".to_string()),
                "0.0.0.0:80;h.example.com;R/x;GET".to_string()
            ),
            (
                Some("b".to_string()),
                "0.0.0.0:80;h.example.com;R/x;POST".to_string()
            ),
        ],
        "first claimant of the shared key wins, the distinct key stays: {dump}",
        dump = dump(&reqs)
    );
}

#[test]
fn a_regex_whose_semicolon_spells_a_predicate_is_one_route_key() {
    // Sōzu quotes a predicate's name and value but not the path before it, so
    // a regex path can spell a predicate suffix and take the key of a real
    // predicated frontend (measured on 2.3.2: the second add is `Exists`).
    // Like the method case, the first is kept and the translation never fails.
    let spelled = frontend(
        "h.example.com",
        ir::PathMatch::Regex("/x;H0:\"x-canary\"=\"always\"".into()),
        "a",
        false,
    );
    let mut predicated = frontend(
        "h.example.com",
        ir::PathMatch::Regex("/x".into()),
        "b",
        false,
    );
    predicated.header_matches = vec![exact_header("X-Canary", "always")];
    assert_eq!(spelled.sozu_route_key(), predicated.sozu_route_key());
    let model = ir::Ir {
        clusters: vec![
            cluster("a", ir::LbAlgorithm::RoundRobin, false),
            cluster("b", ir::LbAlgorithm::RoundRobin, false),
        ],
        frontends: vec![spelled, predicated],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("must not fail the translation");
    let adds: Vec<_> = reqs
        .iter()
        .filter_map(added_frontend)
        .map(|(_, p)| (p.cluster_id.clone(), p.to_string()))
        .collect();
    assert_eq!(
        adds,
        vec![(
            Some("a".to_string()),
            "0.0.0.0:80;h.example.com;R/x;H0:\"x-canary\"=\"always\"".to_string()
        )],
        "{dump}",
        dump = dump(&reqs)
    );
}

/// A base route and a canary that differs only by a header match, on HTTP and
/// HTTPS: four frontends on four keys.
fn canary_ir(canary_cluster: &str) -> ir::Ir {
    let mut frontends = Vec::new();
    for tls in [false, true] {
        frontends.push(frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            "base",
            tls,
        ));
        let mut canary = frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            canary_cluster,
            tls,
        );
        canary.header_matches = vec![
            regex_header("X-Env", "pre(prod|view)"),
            exact_header("X-Canary", "always"),
        ];
        frontends.push(canary);
    }
    ir::Ir {
        clusters: vec![
            cluster("base", ir::LbAlgorithm::RoundRobin, false),
            cluster(canary_cluster, ir::LbAlgorithm::RoundRobin, false),
        ],
        frontends,
        ..Default::default()
    }
}

#[test]
fn ir_to_requests_with_header_matches() {
    // A predicated frontend travels on the verb a pre-2.3 worker cannot decode
    // (66/68), so a mixed-version fleet fails the request rather than install
    // the route unguarded; the base route keeps the historical verbs.
    let reqs = tr::ir_to_requests(&canary_ir("canary"));
    let verbs: Vec<_> = reqs
        .iter()
        .filter(|r| added_frontend(r).is_some())
        .map(|r| match &r.request_type {
            Some(RequestType::AddHttpFrontend(_)) => "AddHttpFrontend",
            Some(RequestType::AddHttpsFrontend(_)) => "AddHttpsFrontend",
            Some(RequestType::AddHttpFrontendWithHeaderPredicates(_)) => {
                "AddHttpFrontendWithHeaderPredicates"
            }
            Some(RequestType::AddHttpsFrontendWithHeaderPredicates(_)) => {
                "AddHttpsFrontendWithHeaderPredicates"
            }
            _ => unreachable!("filtered on frontend adds"),
        })
        .collect();
    // In `canonicalize`'s order, which sorts a tier on the JSON encoding.
    assert_eq!(
        verbs,
        vec![
            "AddHttpsFrontend",
            "AddHttpsFrontendWithHeaderPredicates",
            "AddHttpFrontend",
            "AddHttpFrontendWithHeaderPredicates",
        ],
        "{dump}",
        dump = dump(&reqs)
    );
    // Canonical order on the wire: the name lowercased, Exact before Regex.
    let (_, canary) = reqs
        .iter()
        .filter_map(added_frontend)
        .find(|(https, p)| !https && !p.header_predicates.is_empty())
        .expect("a predicated add");
    assert_eq!(
        canary.to_string(),
        "0.0.0.0:80;app.example.com;P/;H0:\"x-canary\"=\"always\";H1:\"x-env\"=\"pre(prod|view)\""
    );
    // The diff from empty sends the same requests: nothing in the snapshot is
    // a verb `reconcile` would not use.
    assert_eq!(
        tr::reconcile(&ir::Ir::default(), &canary_ir("canary")).expect("reconcile"),
        reqs
    );
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn a_header_matched_route_is_removed_on_the_predicate_verb() {
    // An older worker given the historical removal would evict the base route
    // sharing the rest of the key; the predicate verb is refused instead.
    let reqs = tr::reconcile(&canary_ir("canary"), &ir::Ir::default()).expect("reconcile");
    let removals: Vec<_> = reqs
        .iter()
        .filter_map(|r| match &r.request_type {
            Some(RequestType::RemoveHttpFrontend(p)) => Some(("http", p.header_predicates.len())),
            Some(RequestType::RemoveHttpsFrontend(p)) => Some(("https", p.header_predicates.len())),
            Some(RequestType::RemoveHttpFrontendWithHeaderPredicates(p)) => {
                Some(("http+predicates", p.header_predicates.len()))
            }
            Some(RequestType::RemoveHttpsFrontendWithHeaderPredicates(p)) => {
                Some(("https+predicates", p.header_predicates.len()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        removals,
        vec![
            ("https", 0),
            ("https+predicates", 2),
            ("http", 0),
            ("http+predicates", 2)
        ],
        "{dump}",
        dump = dump(&reqs)
    );
}

#[test]
fn reconcile_retarget_header_matched_route_removes_before_adds() {
    // The predicates are part of the key, the cluster is not: re-pointing the
    // canary is a Remove + Add on one key, so the removal has to tier first
    // exactly as for a plain route — the predicate verbs share its tiers.
    let reqs = tr::reconcile(&canary_ir("canary"), &canary_ir("canary-v2")).expect("reconcile");
    let position = |want: fn(&RequestType) -> bool| {
        reqs.iter()
            .position(|r| r.request_type.as_ref().is_some_and(want))
            .expect("request present")
    };
    let remove = position(
        |r| matches!(r, RequestType::RemoveHttpFrontendWithHeaderPredicates(p) if p.cluster_id.as_deref() == Some("canary")),
    );
    let add = position(
        |r| matches!(r, RequestType::AddHttpFrontendWithHeaderPredicates(p) if p.cluster_id.as_deref() == Some("canary-v2")),
    );
    assert!(
        remove < add,
        "remove at {remove}, add at {add}: {dump}",
        dump = dump(&reqs)
    );
    let removed_key = match &reqs[remove].request_type {
        Some(RequestType::RemoveHttpFrontendWithHeaderPredicates(p)) => p.to_string(),
        _ => unreachable!(),
    };
    let added_key = match &reqs[add].request_type {
        Some(RequestType::AddHttpFrontendWithHeaderPredicates(p)) => p.to_string(),
        _ => unreachable!(),
    };
    assert_eq!(removed_key, added_key, "one route key");
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn a_reordered_or_respelled_conjunction_is_no_change() {
    // `HttpFrontend` equality, which `ConfigState::diff` compares, is
    // order-sensitive: the translator must send one spelling of a conjunction
    // or a respelled shadow would remove and re-add a live route.
    let previous = canary_ir("canary");
    let mut desired = previous.clone();
    for f in &mut desired.frontends {
        f.header_matches.reverse();
        for m in &mut f.header_matches {
            m.name = m.name.to_uppercase();
        }
    }
    assert_ne!(previous, desired);
    let reqs = tr::reconcile(&previous, &desired).expect("reconcile");
    assert!(reqs.is_empty(), "{dump}", dump = dump(&reqs));
}

#[test]
fn reconcile_from_empty_equals_full_adds() {
    let reqs = tr::reconcile(&ir::Ir::default(), &sample_ir()).expect("reconcile");
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn reconcile_is_idempotent() {
    let sample = sample_ir();
    assert!(
        tr::reconcile(&sample, &sample)
            .expect("reconcile")
            .is_empty(),
        "re-applying an unchanged IR must emit no commands"
    );
}

#[test]
fn reconcile_scale_up_emits_single_add_backend() {
    let mut after = sample_ir();
    after.backends.push(backend("app", "10.0.0.3:8080", None));
    let reqs = tr::reconcile(&sample_ir(), &after).expect("reconcile");
    assert_eq!(reqs.len(), 1, "scale-up should be exactly one request");
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn reconcile_scale_down_emits_single_remove_backend() {
    let mut after = sample_ir();
    after
        .backends
        .retain(|b| b.address != addr("10.0.0.2:8080"));
    let reqs = tr::reconcile(&sample_ir(), &after).expect("reconcile");
    assert_eq!(reqs.len(), 1, "scale-down should be exactly one request");
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn reconcile_weight_change_keeps_backend_alive() {
    // ConfigState::diff emits a changed backend (same cluster/backend/address,
    // new weight) as Remove-then-Add, and canonicalize reorders adds before
    // backend removes. Sōzu's add_backend is an upsert and remove_backend
    // matches on (backend_id, address), so a surviving Remove would delete the
    // backend the Add just updated — it must be dropped, not just reordered.
    let before = sample_ir();
    let mut after = sample_ir();
    for b in &mut after.backends {
        if b.cluster_id == "api" {
            b.weight = Some(7); // was Some(5)
        }
    }
    let reqs = tr::reconcile(&before, &after).expect("reconcile");

    assert!(
        reqs.iter().any(|r| matches!(
            &r.request_type,
            Some(RequestType::AddBackend(b))
                if b.cluster_id == "api"
                    && b.load_balancing_parameters == Some(LoadBalancingParams { weight: 7 })
        )),
        "the weight change must arrive as an AddBackend upsert: {dump}",
        dump = dump(&reqs)
    );
    assert!(
        !reqs
            .iter()
            .any(|r| matches!(r.request_type, Some(RequestType::RemoveBackend(_)))),
        "no RemoveBackend may accompany the upsert (it would delete the backend): {dump}",
        dump = dump(&reqs)
    );
    assert_eq!(reqs.len(), 1, "a weight change is exactly one request");

    // Replay onto Sōzu's own state model, seeded with the before-state: the
    // backend must survive the batch and carry the new weight.
    let mut state = ConfigState::new();
    for req in tr::ir_to_requests(&before).iter().chain(reqs.iter()) {
        state.dispatch(req).expect("dispatch");
    }
    let api = state.backends.get("api").expect("api cluster backends");
    assert_eq!(api.len(), 1, "the api cluster must keep its backend");
    assert_eq!(
        api[0].load_balancing_parameters,
        Some(LoadBalancingParams { weight: 7 }),
        "the surviving backend must carry the new weight"
    );
}

#[test]
fn sticky_backends_carry_their_sticky_id_and_others_do_not() {
    let reqs = tr::ir_to_requests(&sample_ir());
    let sticky_ids: Vec<(&str, Option<&str>)> = reqs
        .iter()
        .filter_map(|r| match &r.request_type {
            Some(RequestType::AddBackend(b)) => {
                Some((b.cluster_id.as_str(), b.sticky_id.as_deref()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        sticky_ids,
        [
            ("api", Some("5f1c0a93d2e47b68")),
            ("app", None),
            ("app", None)
        ],
        "{dump}",
        dump = dump(&reqs)
    );
}

#[test]
fn reconcile_from_a_shadow_without_sticky_ids_upserts_the_sticky_backends() {
    // A shadow written before backends carried a sticky id reads back with
    // none, which is also what Sōzu holds: the diff must re-send exactly the
    // sticky cluster's backends so an existing install converges in place,
    // with no RemoveBackend (it would delete the backend the upsert updates).
    let mut old: serde_json::Value = serde_json::to_value(sample_ir()).expect("serialise");
    for backend in old["backends"].as_array_mut().expect("backends") {
        backend
            .as_object_mut()
            .expect("backend object")
            .remove("sticky_id");
    }
    let old: ir::Ir = serde_json::from_value(old).expect("a pre-sticky-id shadow still loads");
    assert!(old.backends.iter().all(|b| b.sticky_id.is_none()));

    let reqs = tr::reconcile(&old, &sample_ir()).expect("reconcile");
    assert_eq!(
        reqs.len(),
        1,
        "only the sticky backend changes: {}",
        dump(&reqs)
    );
    assert!(
        matches!(
            &reqs[0].request_type,
            Some(RequestType::AddBackend(b))
                if b.cluster_id == "api" && b.sticky_id.as_deref() == Some("5f1c0a93d2e47b68")
        ),
        "{dump}",
        dump = dump(&reqs)
    );

    // Replayed onto Sōzu's own state model: the backend survives, now sticky.
    let mut state = ConfigState::new();
    for req in tr::ir_to_requests(&old).iter().chain(reqs.iter()) {
        state.dispatch(req).expect("dispatch");
    }
    let api = state.backends.get("api").expect("api cluster backends");
    assert_eq!(api.len(), 1);
    assert_eq!(api[0].sticky_id.as_deref(), Some("5f1c0a93d2e47b68"));

    // Dropping the id again (annotation removed) is the same in-place upsert.
    let reqs = tr::reconcile(&sample_ir(), &old).expect("reconcile");
    assert_eq!(reqs.len(), 1, "{}", dump(&reqs));
    assert!(matches!(
        &reqs[0].request_type,
        Some(RequestType::AddBackend(b)) if b.sticky_id.is_none()
    ));
}

#[test]
fn reconcile_cert_rotation_is_single_replace() {
    let mut after = sample_ir();
    after.certificates = vec![cert(CERT_B, KEY_B)]; // same listener+names, new key/cert
    let reqs = tr::reconcile(&sample_ir(), &after).expect("reconcile");

    assert_eq!(
        reqs.len(),
        1,
        "rotation should be a single ReplaceCertificate"
    );
    assert!(
        matches!(
            reqs[0].request_type,
            Some(RequestType::ReplaceCertificate(_))
        ),
        "rotation with identical (listener, names) must use ReplaceCertificate (no TLS gap)"
    );
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn reconcile_remove_all_includes_remove_certificate() {
    // This is the case that tripped sozu's ConfigState::diff debug-assert; our
    // own certificate diff must handle it without panicking.
    let reqs = tr::reconcile(&sample_ir(), &ir::Ir::default()).expect("reconcile");
    assert!(reqs
        .iter()
        .any(|r| matches!(r.request_type, Some(RequestType::RemoveCertificate(_)))));
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn reconcile_same_cert_on_two_listeners_adds_both() {
    // Identity is (listener, fingerprint): the same PEM on two listeners must
    // produce two AddCertificate, not be deduped to one by fingerprint alone.
    let mut c2 = cert(CERT_A, KEY_A);
    c2.listener = addr("0.0.0.0:8443");
    let desired = ir::Ir {
        certificates: vec![cert(CERT_A, KEY_A), c2],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &desired).expect("reconcile");
    let adds = reqs
        .iter()
        .filter(|r| matches!(r.request_type, Some(RequestType::AddCertificate(_))))
        .count();
    assert_eq!(adds, 2, "same cert on two listeners must be added on each");
}

#[test]
fn reconcile_cert_name_change_replaces_in_place() {
    // Same PEM (same fingerprint), different SNI names -> ReplaceCertificate
    // (a plain AddCertificate would be skipped by Sōzu as the fp already exists).
    let before = ir::Ir {
        certificates: vec![cert(CERT_A, KEY_A)],
        ..Default::default()
    };
    let mut renamed = cert(CERT_A, KEY_A);
    renamed.names = vec!["app.example.com".into(), "www.example.com".into()];
    let after = ir::Ir {
        certificates: vec![renamed],
        ..Default::default()
    };
    let reqs = tr::reconcile(&before, &after).expect("reconcile");
    assert_eq!(reqs.len(), 1);
    // Since Sōzu 2.3.2 (0bc160b7) the worker applies a same-fingerprint
    // Replace whose names changed; 2.2.1 ignored it (#81).
    assert_eq!(
        in_place_replace(&reqs[0]),
        Some(vec!["app.example.com".into(), "www.example.com".into()]),
        "a name-only change must Replace in place"
    );
}

/// The names a ReplaceCertificate installs, when it replaces the certificate
/// with itself (same fingerprint) — the in-place update.
fn in_place_replace(req: &Request) -> Option<Vec<String>> {
    match &req.request_type {
        Some(RequestType::ReplaceCertificate(r)) => {
            let own = sozu_command_lib::certificate::calculate_fingerprint(
                r.new_certificate.certificate.as_bytes(),
            )
            .expect("fingerprint");
            let own: String = own.iter().map(|b| format!("{b:02x}")).collect();
            (r.old_fingerprint == own).then(|| r.new_certificate.names.clone())
        }
        _ => None,
    }
}

#[test]
fn a_chain_change_on_the_same_leaf_replaces_it_in_place() {
    // A Secret that gains (or fixes) an intermediate keeps its leaf, so the
    // fingerprint is unchanged; without a Replace the old chain stays served.
    let before = ir::Ir {
        certificates: vec![cert(CERT_A, KEY_A)],
        ..Default::default()
    };
    let mut chained = cert(CERT_A, KEY_A);
    chained.chain = vec![CERT_B.to_string()];
    let after = ir::Ir {
        certificates: vec![chained],
        ..Default::default()
    };
    let reqs = tr::reconcile(&before, &after).expect("reconcile");
    assert_eq!(reqs.len(), 1, "{reqs:?}");
    assert!(in_place_replace(&reqs[0]).is_some(), "{reqs:?}");
    match &reqs[0].request_type {
        Some(RequestType::ReplaceCertificate(r)) => {
            assert_eq!(
                r.new_certificate.certificate_chain,
                vec![CERT_B.to_string()]
            )
        }
        other => panic!("expected ReplaceCertificate, got {other:?}"),
    }
}

#[test]
fn a_chain_spelled_differently_is_no_change() {
    // What Sōzu serves is the decoded chain without copies of the leaf: a
    // re-wrapped PEM, a fullchain bundle carrying the leaf again, or the same
    // intermediates split across entries differently send nothing.
    let mut chained = cert(CERT_A, KEY_A);
    chained.chain = vec![CERT_B.to_string()];
    let before = ir::Ir {
        certificates: vec![chained.clone()],
        ..Default::default()
    };
    let mut respelled = chained;
    respelled.chain = vec![format!("{CERT_A}\n{}\n\n", CERT_B.trim_end())];
    let after = ir::Ir {
        certificates: vec![respelled],
        ..Default::default()
    };
    assert!(tr::reconcile(&before, &after)
        .expect("reconcile")
        .is_empty());
}

#[test]
fn secrets_sharing_a_leaf_serve_one_chain_whatever_their_order() {
    // Two Secrets carry the same leaf with different chains: one of them is
    // served, and which one must not depend on the order they were read in,
    // or every reconcile would replace the certificate back and forth.
    let mut chained = cert(CERT_A, KEY_A);
    chained.chain = vec![CERT_B.to_string()];
    let bare = cert(CERT_A, KEY_A);
    let one = ir::Ir {
        certificates: vec![chained.clone(), bare.clone()],
        ..Default::default()
    };
    let other = ir::Ir {
        certificates: vec![bare, chained],
        ..Default::default()
    };
    assert!(tr::reconcile(&one, &other).expect("reconcile").is_empty());
    assert!(tr::reconcile(&other, &one).expect("reconcile").is_empty());
}

#[test]
fn reconcile_duplicate_fingerprint_certs_is_idempotent() {
    // Two byte-different PEM encodings of the SAME certificate (fingerprints
    // are computed over the parsed DER) at one listener, each carrying a
    // different SNI name. They are one identity in Sōzu's cert store, so
    // re-applying the unchanged IR must be a no-op — not a ReplaceCertificate
    // every cycle that clamps SNI coverage to one entry's names.
    let a = cert(CERT_A, KEY_A); // names: app.example.com
    let mut b = cert(&rewrap_pem(CERT_A), KEY_A);
    b.names = vec!["www.example.com".to_string()];

    assert_ne!(a.certificate, b.certificate, "PEMs must be byte-different");
    let fp = |pem: &str| {
        sozu_command_lib::certificate::calculate_fingerprint(pem.as_bytes())
            .expect("valid certificate")
    };
    assert_eq!(
        fp(&a.certificate),
        fp(&b.certificate),
        "both encodings must share one fingerprint"
    );

    let model = ir::Ir {
        certificates: vec![a, b],
        ..Default::default()
    };
    assert!(
        tr::reconcile(&model, &model).expect("reconcile").is_empty(),
        "duplicate-fingerprint entries must reconcile to no requests"
    );
}

#[test]
fn reconcile_duplicate_fingerprint_certs_union_names() {
    // The desired side has duplicate entries for one cert whose SNI name UNION
    // differs from the loaded names: exactly one ReplaceCertificate, carrying
    // the union — neither hostname may lose coverage.
    let before = ir::Ir {
        certificates: vec![cert(CERT_A, KEY_A)], // names: app.example.com
        ..Default::default()
    };
    let mut dup = cert(&rewrap_pem(CERT_A), KEY_A);
    dup.names = vec!["www.example.com".to_string()];
    let after = ir::Ir {
        certificates: vec![cert(CERT_A, KEY_A), dup],
        ..Default::default()
    };
    let reqs = tr::reconcile(&before, &after).expect("reconcile");
    assert_eq!(
        reqs.len(),
        1,
        "one ReplaceCertificate expected: {dump}",
        dump = dump(&reqs)
    );
    match &reqs[0].request_type {
        Some(RequestType::ReplaceCertificate(r)) => {
            assert_eq!(
                r.new_certificate.names,
                vec!["app.example.com".to_string(), "www.example.com".to_string()],
                "the replacement must carry the union of the SNI names"
            );
        }
        other => panic!("expected ReplaceCertificate, got {other:?}"),
    }
}

/// A certificate at the HTTPS listener carrying `names`.
fn named(certificate: &str, key: &str, names: &[&str]) -> ir::Certificate {
    ir::Certificate {
        names: names.iter().map(|n| n.to_string()).collect(),
        ..cert(certificate, key)
    }
}

fn certificates(certificates: Vec<ir::Certificate>) -> ir::Ir {
    ir::Ir {
        certificates,
        ..Default::default()
    }
}

/// What each certificate request does, in batch order: the verb, the leaf it
/// installs and the names it installs it with.
fn certificate_steps(reqs: &[Request]) -> Vec<(&'static str, &str, Vec<String>)> {
    reqs.iter()
        .map(|r| match &r.request_type {
            Some(RequestType::AddCertificate(a)) => (
                "add",
                a.certificate.certificate.as_str(),
                a.certificate.names.clone(),
            ),
            Some(RequestType::ReplaceCertificate(r)) => (
                "replace",
                r.new_certificate.certificate.as_str(),
                r.new_certificate.names.clone(),
            ),
            other => panic!("unexpected request {other:?}"),
        })
        .collect()
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

#[test]
fn a_name_taken_by_a_new_certificate_is_added_before_the_loser_drops_it() {
    // The builder hands api.example.com to an older claimant's certificate
    // and strips it from the one that held it. Sōzu 2.3.2 applies both at
    // once, so dropping first would fall back to the default certificate
    // until the add lands.
    let before = certificates(vec![named(
        CERT_B,
        KEY_B,
        &["api.example.com", "x.example.com"],
    )]);
    let after = certificates(vec![
        named(CERT_A, KEY_A, &["api.example.com"]),
        named(CERT_B, KEY_B, &["x.example.com"]),
    ]);
    let reqs = tr::reconcile(&before, &after).expect("reconcile");
    assert_eq!(
        certificate_steps(&reqs),
        vec![
            ("add", CERT_A, names(&["api.example.com"])),
            ("replace", CERT_B, names(&["x.example.com"])),
        ],
        "{}",
        dump(&reqs)
    );
    assert!(in_place_replace(&reqs[1]).is_some());
    insta::assert_json_snapshot!(reqs);
}

#[test]
fn a_name_moving_between_loaded_certificates_is_given_before_it_is_taken() {
    // Both certificates stay loaded, so both requests are replaces, and the
    // JSON encoding would put CERT_B's first (its PEM sorts first).
    let before = certificates(vec![
        named(CERT_A, KEY_A, &["app.example.com"]),
        named(CERT_B, KEY_B, &["api.example.com", "x.example.com"]),
    ]);
    let after = certificates(vec![
        named(CERT_A, KEY_A, &["api.example.com", "app.example.com"]),
        named(CERT_B, KEY_B, &["x.example.com"]),
    ]);
    let reqs = tr::reconcile(&before, &after).expect("reconcile");
    assert_eq!(
        certificate_steps(&reqs),
        vec![
            (
                "replace",
                CERT_A,
                names(&["api.example.com", "app.example.com"])
            ),
            ("replace", CERT_B, names(&["x.example.com"])),
        ],
        "{}",
        dump(&reqs)
    );
}

#[test]
fn a_replace_that_gives_a_name_away_runs_before_one_that_only_drops() {
    // CERT_A drops n but takes m from CERT_B, which only drops it: CERT_A's
    // replace must land first, though both take a name away and CERT_B's
    // PEM sorts first.
    let before = certificates(vec![
        named(CERT_A, KEY_A, &["n.example.com", "x.example.com"]),
        named(CERT_B, KEY_B, &["m.example.com", "y.example.com"]),
    ]);
    let after = certificates(vec![
        named(CERT_A, KEY_A, &["m.example.com", "x.example.com"]),
        named(CERT_B, KEY_B, &["y.example.com"]),
    ]);
    let reqs = tr::reconcile(&before, &after).expect("reconcile");
    assert_eq!(
        certificate_steps(&reqs),
        vec![
            (
                "replace",
                CERT_A,
                names(&["m.example.com", "x.example.com"])
            ),
            ("replace", CERT_B, names(&["y.example.com"])),
        ],
        "{}",
        dump(&reqs)
    );
}

#[test]
fn a_chain_of_name_transfers_runs_every_recipient_before_its_donor() {
    // y.example.com moves from `donor` to `recipient`, while each also drops
    // or gains a name of its own: both replaces trade names, and the chain is
    // acyclic, so `recipient` must go first whichever PEM sorts first.
    for (recipient, recipient_key, donor, donor_key) in [
        (CERT_A, KEY_A, CERT_B, KEY_B),
        (CERT_B, KEY_B, CERT_A, KEY_A),
    ] {
        let before = vec![
            named(recipient, recipient_key, &["x.example.com"]),
            named(donor, donor_key, &["y.example.com"]),
        ];
        let after = vec![
            named(recipient, recipient_key, &["y.example.com"]),
            named(donor, donor_key, &["z.example.com"]),
        ];
        for reversed in [false, true] {
            let (mut before, mut after) = (before.clone(), after.clone());
            if reversed {
                before.reverse();
                after.reverse();
            }
            let reqs =
                tr::reconcile(&certificates(before), &certificates(after)).expect("reconcile");
            assert_eq!(
                certificate_steps(&reqs),
                vec![
                    ("replace", recipient, names(&["y.example.com"])),
                    ("replace", donor, names(&["z.example.com"])),
                ],
                "{}",
                dump(&reqs)
            );
        }
    }
}

#[test]
fn certificates_swapping_names_keep_the_json_order_whatever_the_input_order() {
    // Each gains the name the other drops: a cycle, so neither can go first
    // without one name falling back for a moment. The batch still settles,
    // in the JSON order, whatever order the certificates come in.
    let before = vec![
        named(CERT_A, KEY_A, &["x.example.com"]),
        named(CERT_B, KEY_B, &["y.example.com"]),
    ];
    let after = vec![
        named(CERT_A, KEY_A, &["y.example.com"]),
        named(CERT_B, KEY_B, &["x.example.com"]),
    ];
    let reqs = tr::reconcile(&certificates(before.clone()), &certificates(after.clone()))
        .expect("reconcile");
    let mut json_order = reqs.clone();
    json_order.sort_by_cached_key(|r| serde_json::to_string(r).expect("json"));
    assert_eq!(reqs, json_order, "{}", dump(&reqs));
    assert_eq!(
        certificate_steps(&reqs),
        vec![
            ("replace", CERT_B, names(&["x.example.com"])),
            ("replace", CERT_A, names(&["y.example.com"])),
        ],
        "{}",
        dump(&reqs)
    );
    let (mut before, mut after) = (before, after);
    before.reverse();
    after.reverse();
    assert_eq!(
        tr::reconcile(&certificates(before), &certificates(after)).expect("reconcile"),
        reqs
    );
}

#[test]
fn reconcile_retarget_route_removes_before_adds() {
    // Re-pointing the same host+path at a DIFFERENT cluster. Sōzu keys a route by
    // host+path (not cluster_id), so this is a Remove(old)+Add(new) on the same
    // route key. The old frontend MUST be removed before the new one is added —
    // otherwise the live add_http_frontend rejects the duplicate (StateError::Exists)
    // and the trailing remove deletes the route, so the reconcile never converges.
    let before = ir::Ir {
        clusters: vec![cluster("old", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("old", "10.0.0.1:8080", None)],
        frontends: vec![frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            "old",
            false,
        )],
        certificates: vec![],
        l4_frontends: vec![],
    };
    let after = ir::Ir {
        clusters: vec![cluster("new", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("new", "10.0.0.2:8080", None)],
        frontends: vec![frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            "new",
            false,
        )],
        certificates: vec![],
        l4_frontends: vec![],
    };
    let reqs = tr::reconcile(&before, &after).expect("reconcile");

    let remove_idx = reqs
        .iter()
        .position(|r| matches!(r.request_type, Some(RequestType::RemoveHttpFrontend(_))))
        .expect("a RemoveHttpFrontend for the old route");
    let add_idx = reqs
        .iter()
        .position(|r| matches!(r.request_type, Some(RequestType::AddHttpFrontend(_))))
        .expect("an AddHttpFrontend for the new route");
    assert!(
        remove_idx < add_idx,
        "old frontend must be removed before the new one is added (same Sōzu route key), \
         got remove at {remove_idx}, add at {add_idx}: {dump}",
        dump = dump(&reqs)
    );
    insta::assert_json_snapshot!(reqs);
}

/// Sōzu has no atomic frontend replace, so a route whose cluster or filters
/// change is absent between its removal and its add. The agent waits for each
/// request's answer before it sends the next, so that is one request for each
/// route, however many change in the batch, on every kind of frontend: the
/// removal runs directly before the add on its key. A route that only goes is
/// still removed ahead of them all, and the adds run in the order they would
/// have without any removal, which is the order Sōzu ends up holding.
#[test]
fn a_re_pointed_route_is_absent_for_one_request_whatever_the_batch() {
    const HOSTS: usize = 50;
    let l4 = |protocol, port: u16, cluster_id: &str| ir::L4Frontend {
        protocol,
        listener: addr(&format!("0.0.0.0:{port}")),
        cluster_id: cluster_id.into(),
    };
    // `api` serves every `/api`; `stay` keeps both clusters in the state, so
    // the batch is the re-pointing alone.
    let model = |api: &str, gone: bool| {
        let mut frontends = Vec::new();
        for tls in [false, true] {
            for host in 0..HOSTS {
                let host = format!("h{host}.example.com");
                let path = ir::PathMatch::Prefix("/api".into());
                frontends.push(frontend(&host, path.clone(), api, tls));
                let mut canary = frontend(&host, path, api, tls);
                canary.header_matches = vec![exact_header("x-canary", "always")];
                frontends.push(canary);
            }
        }
        if gone {
            frontends.push(frontend(
                "zz.example.com",
                ir::PathMatch::Prefix("/".into()),
                "a",
                false,
            ));
        }
        ir::Ir {
            clusters: vec![
                cluster("a", ir::LbAlgorithm::RoundRobin, false),
                cluster("b", ir::LbAlgorithm::RoundRobin, false),
            ],
            frontends,
            l4_frontends: vec![
                l4(ir::L4Protocol::Tcp, 5432, api),
                l4(ir::L4Protocol::Tcp, 5433, api),
                l4(ir::L4Protocol::Udp, 5353, api),
                l4(ir::L4Protocol::Udp, 5354, api),
            ],
            ..Default::default()
        }
    };
    let (before, after) = (model("a", true), model("b", false));
    let reqs = tr::reconcile(&before, &after).expect("reconcile");

    // (key, whether it is an add) of each frontend request, in batch order.
    let steps: Vec<(String, bool)> = reqs
        .iter()
        .filter_map(|r| {
            Some(match r.request_type.as_ref()? {
                RequestType::RemoveHttpFrontend(f)
                | RequestType::RemoveHttpFrontendWithHeaderPredicates(f) => {
                    (format!("http {f}"), false)
                }
                RequestType::RemoveHttpsFrontend(f)
                | RequestType::RemoveHttpsFrontendWithHeaderPredicates(f) => {
                    (format!("https {f}"), false)
                }
                RequestType::RemoveTcpFrontend(f) => (format!("tcp {}", f.address), false),
                RequestType::RemoveUdpFrontend(f) => (format!("udp {}", f.address), false),
                RequestType::AddHttpFrontend(f)
                | RequestType::AddHttpFrontendWithHeaderPredicates(f) => {
                    (format!("http {f}"), true)
                }
                RequestType::AddHttpsFrontend(f)
                | RequestType::AddHttpsFrontendWithHeaderPredicates(f) => {
                    (format!("https {f}"), true)
                }
                RequestType::AddTcpFrontend(f) => (format!("tcp {}", f.address), true),
                RequestType::AddUdpFrontend(f) => (format!("udp {}", f.address), true),
                _ => return None,
            })
        })
        .collect();
    let (gone, pairs) = steps.split_first().expect("frontend requests");
    assert!(
        !gone.1 && gone.0.contains(";zz.example.com;"),
        "the route that only goes is removed first: {gone:?}"
    );
    assert_eq!(pairs.len(), 2 * (4 * HOSTS + 4));
    for pair in pairs.chunks(2) {
        assert!(
            pair[0].0 == pair[1].0 && !pair[0].1 && pair[1].1,
            "a removal directly before the add on its key: {pair:?}"
        );
    }
    // Nothing else sits between the two either.
    let first = reqs
        .iter()
        .position(|r| matches!(r.request_type, Some(RequestType::RemoveHttpFrontend(_))))
        .expect("a removal");
    assert_eq!(reqs.len() - first, steps.len(), "{}", dump(&reqs));

    let adds = |reqs: &[Request]| -> Vec<Request> {
        reqs.iter()
            .filter(|r| {
                added_frontend(r).is_some()
                    || matches!(
                        r.request_type,
                        Some(RequestType::AddTcpFrontend(_) | RequestType::AddUdpFrontend(_))
                    )
            })
            .cloned()
            .collect()
    };
    assert_eq!(adds(&reqs), adds(&tr::ir_to_requests(&after)));

    // Sōzu's own state accepts the whole batch, and holds the desired routes.
    let mut state = ConfigState::new();
    for r in tr::ir_to_requests(&before).iter().chain(&reqs) {
        state
            .dispatch(r)
            .unwrap_or_else(|e| panic!("{e}: {}", dump(std::slice::from_ref(r))));
    }
    let mut fresh = ConfigState::new();
    for r in tr::ir_to_requests(&after) {
        fresh.dispatch(&r).expect("dispatch");
    }
    assert!(state.diff(&fresh).is_empty(), "{:?}", state.diff(&fresh));
}

#[test]
fn reconcile_retarget_https_route_removes_before_adds() {
    // Same retarget but on a TLS frontend: RemoveHttpsFrontend must precede
    // AddHttpsFrontend. Assertion-only (the HTTP case already pins a snapshot).
    let ir_for = |cluster_id: &str, addr_s: &str| ir::Ir {
        clusters: vec![cluster(cluster_id, ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend(cluster_id, addr_s, None)],
        frontends: vec![frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            cluster_id,
            true,
        )],
        certificates: vec![cert(CERT_A, KEY_A)],
        l4_frontends: vec![],
    };
    let before = ir_for("old", "10.0.0.1:8080");
    let after = ir_for("new", "10.0.0.2:8080");
    let reqs = tr::reconcile(&before, &after).expect("reconcile");

    let remove_idx = reqs
        .iter()
        .position(|r| matches!(r.request_type, Some(RequestType::RemoveHttpsFrontend(_))))
        .expect("a RemoveHttpsFrontend for the old route");
    let add_idx = reqs
        .iter()
        .position(|r| matches!(r.request_type, Some(RequestType::AddHttpsFrontend(_))))
        .expect("an AddHttpsFrontend for the new route");
    assert!(
        remove_idx < add_idx,
        "old HTTPS frontend must be removed before the new one is added, \
         got remove at {remove_idx}, add at {add_idx}: {dump}",
        dump = dump(&reqs)
    );
}

#[test]
fn ir_to_requests_with_filters() {
    let mut f = frontend(
        "app.example.com",
        ir::PathMatch::Prefix("/".into()),
        "app",
        false,
    );
    f.filters = ir::FrontendFilters {
        header_mods: vec![
            ir::HeaderMod {
                on: ir::HeaderTarget::Request,
                key: "X-Env".into(),
                value: Some("prod".into()),
            },
            ir::HeaderMod {
                on: ir::HeaderTarget::Response,
                key: "Server".into(),
                value: None, // delete
            },
        ],
        redirect: Some(ir::Redirect {
            scheme: Some(ir::Scheme::Https),
            status: ir::RedirectStatus::MovedPermanently,
            hostname: None,
            path: None,
            port: None,
        }),
        rewrite: Some(ir::Rewrite {
            hostname: Some("backend.svc".into()),
            path: Some("/v2".into()),
        }),
    };
    let model = ir::Ir {
        clusters: vec![cluster("app", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("app", "10.0.0.1:8080", None)],
        frontends: vec![f],
        certificates: vec![],
        l4_frontends: vec![],
    };
    insta::assert_json_snapshot!(tr::ir_to_requests(&model));
}

/// A hostname-only rewrite (HTTPRoute `URLRewrite.hostname`) sets
/// `rewrite_host` and nothing else: no path rewrite, and none of the fields
/// that would make Sōzu answer a redirect instead of forwarding.
#[test]
fn a_hostname_rewrite_sets_rewrite_host_alone() {
    for tls in [false, true] {
        let mut f = frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            "app",
            tls,
        );
        f.filters.rewrite = Some(ir::Rewrite {
            hostname: Some("internal.example.com".into()),
            path: None,
        });
        let model = ir::Ir {
            clusters: vec![cluster("app", ir::LbAlgorithm::RoundRobin, false)],
            backends: vec![backend("app", "10.0.0.1:8080", None)],
            frontends: vec![f],
            certificates: vec![],
            l4_frontends: vec![],
        };
        let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("reconcile");
        let adds: Vec<_> = reqs.iter().filter_map(added_frontend).collect();
        assert_eq!(adds.len(), 1, "{}", dump(&reqs));
        let (https, payload) = adds[0];
        assert_eq!(https, tls);
        assert_eq!(
            payload.rewrite_host.as_deref(),
            Some("internal.example.com")
        );
        assert_eq!(payload.rewrite_path, None);
        assert_eq!(payload.rewrite_port, None);
        assert_eq!(payload.redirect, None);
        assert_eq!(payload.redirect_scheme, None);
        assert_eq!(payload.cluster_id.as_deref(), Some("app"));
        // A desired state equal to itself diffs to nothing.
        assert!(tr::reconcile(&model, &model).expect("reconcile").is_empty());
    }
}

/// A redirect naming only its status (an HTTPRoute `RequestRedirect` with
/// every target unset) sets the policy and nothing else: no `redirect_scheme`
/// and no `rewrite_*` field, so Sōzu builds the `Location` from the request.
#[test]
fn a_status_only_redirect_sets_the_policy_alone() {
    for (status, policy) in [
        (
            ir::RedirectStatus::MovedPermanently,
            RedirectPolicy::Permanent,
        ),
        (ir::RedirectStatus::Found, RedirectPolicy::Found),
        (
            ir::RedirectStatus::PermanentRedirect,
            RedirectPolicy::PermanentRedirect,
        ),
    ] {
        for tls in [false, true] {
            let mut f = frontend(
                "app.example.com",
                ir::PathMatch::Prefix("/permanent".into()),
                "x",
                tls,
            );
            f.cluster_id = None;
            f.filters.redirect = Some(ir::Redirect {
                scheme: None,
                status,
                hostname: None,
                path: None,
                port: None,
            });
            let model = ir::Ir {
                frontends: vec![f],
                ..Default::default()
            };
            let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("reconcile");
            let adds: Vec<_> = reqs.iter().filter_map(added_frontend).collect();
            assert_eq!(adds.len(), 1, "{}", dump(&reqs));
            let (https, payload) = adds[0];
            assert_eq!(https, tls);
            assert_eq!(payload.redirect, Some(policy as i32));
            assert_eq!(payload.redirect_scheme, None);
            assert_eq!(payload.rewrite_host, None);
            assert_eq!(payload.rewrite_path, None);
            assert_eq!(payload.rewrite_port, None);
            assert_eq!(payload.cluster_id, None);
            // A desired state equal to itself diffs to nothing.
            assert!(tr::reconcile(&model, &model).expect("reconcile").is_empty());
        }
    }
}

#[test]
fn reconcile_add_new_route() {
    let small = ir::Ir {
        clusters: vec![cluster("app", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("app", "10.0.0.1:8080", None)],
        frontends: vec![frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            "app",
            false,
        )],
        certificates: vec![],
        l4_frontends: vec![],
    };
    insta::assert_json_snapshot!(tr::reconcile(&small, &sample_ir()).expect("reconcile"));
}

#[test]
fn reconcile_redirect_only_frontend_folds() {
    let mut f = frontend(
        "app.example.com",
        ir::PathMatch::Prefix("/".into()),
        "x",
        false,
    );
    f.cluster_id = None;
    f.filters.redirect = Some(ir::Redirect {
        scheme: Some(ir::Scheme::Https),
        status: ir::RedirectStatus::Found,
        hostname: None,
        path: None,
        port: None,
    });
    let model = ir::Ir {
        frontends: vec![f],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("redirect-only frontend must fold");
    assert_eq!(reqs.len(), 1);
}

/// A redirect whose `Location` port changes is sent again: `rewrite_port` is
/// part of the frontend Sōzu holds, so a shadow from before the builder gave
/// a listener's redirects its port diffs onto the new one rather than to
/// nothing, the removal first as for any frontend changed in place. Both ways.
#[test]
fn a_redirect_port_change_sends_the_frontend_again() {
    let redirect = |port: Option<u16>| {
        let mut f = frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/".into()),
            "x",
            false,
        );
        f.cluster_id = None;
        f.filters.redirect = Some(ir::Redirect {
            scheme: None,
            status: ir::RedirectStatus::Found,
            hostname: Some("example.org".into()),
            path: None,
            port,
        });
        ir::Ir {
            frontends: vec![f],
            ..Default::default()
        }
    };
    for (from, to) in [(None, Some(8080)), (Some(8080), None)] {
        let reqs = tr::reconcile(&redirect(from), &redirect(to)).expect("reconcile");
        assert_eq!(reqs.len(), 2, "{}", dump(&reqs));
        let Some(RequestType::RemoveHttpFrontend(removed)) = &reqs[0].request_type else {
            panic!("the removal comes first: {}", dump(&reqs));
        };
        assert_eq!(removed.rewrite_port, from.map(u32::from));
        let (https, added) = added_frontend(&reqs[1]).expect("then the add");
        assert!(!https);
        assert_eq!(added.rewrite_port, to.map(u32::from));
        assert_eq!(added.rewrite_host.as_deref(), Some("example.org"));
        assert_eq!(added.redirect_scheme, None, "the request's own scheme");
    }
}

#[test]
fn cluster_connection_limit_maps_to_request() {
    let mut c = cluster("app", ir::LbAlgorithm::RoundRobin, false);
    c.max_connections_per_ip = Some(100);
    c.retry_after = Some(30);
    let model = ir::Ir {
        clusters: vec![c],
        ..Default::default()
    };
    insta::assert_json_snapshot!(tr::ir_to_requests(&model));
}

/// A cluster whose backends speak h2c asks Sōzu for HTTP/2 towards them; the
/// cluster next to it keeps the request it always had (`http2` absent).
#[test]
fn h2c_cluster_maps_to_http2() {
    let mut grpc = cluster("grpc", ir::LbAlgorithm::RoundRobin, false);
    grpc.http2 = true;
    let model = ir::Ir {
        clusters: vec![cluster("app", ir::LbAlgorithm::RoundRobin, false), grpc],
        ..Default::default()
    };
    insta::assert_json_snapshot!(tr::ir_to_requests(&model));
}

/// `http2` of each `AddCluster` a reconcile emits, by cluster id.
fn cluster_http2(reqs: &[Request]) -> Vec<(String, Option<bool>)> {
    reqs.iter()
        .filter_map(|r| match &r.request_type {
            Some(RequestType::AddCluster(c)) => Some((c.cluster_id.clone(), c.http2)),
            _ => None,
        })
        .collect()
}

/// A Service port gaining or losing `kubernetes.io/h2c` reaches Sōzu as one
/// `AddCluster` upsert, both ways, and nothing else moves. Off is the field
/// left out, never `Some(false)`: the worker reads it as `unwrap_or(false)`
/// and an upsert replaces the whole cluster, so `None` resets the backend to
/// HTTP/1.1 (measured on 2.3.2, see docs/probes/h2c-backend_*).
#[test]
fn reconcile_flips_http2_both_ways() {
    let off = sample_ir();
    let mut on = sample_ir();
    on.clusters[0].http2 = true;

    let up = tr::reconcile(&off, &on).expect("reconcile");
    assert_eq!(up.len(), 1, "{}", dump(&up));
    assert_eq!(cluster_http2(&up), [("app".to_string(), Some(true))]);
    insta::assert_json_snapshot!("reconcile_turns_http2_on", up);

    let down = tr::reconcile(&on, &off).expect("reconcile");
    assert_eq!(down.len(), 1, "{}", dump(&down));
    assert_eq!(cluster_http2(&down), [("app".to_string(), None)]);
    insta::assert_json_snapshot!("reconcile_turns_http2_off", down);

    assert!(tr::reconcile(&on, &on).expect("reconcile").is_empty());
}

#[test]
fn a_udp_cluster_carries_no_per_ip_cap() {
    // Sōzu 2.3 would turn the cap into a silent per-source UDP flow limit;
    // the same annotation keeps capping a TCP cluster.
    let mut dns = cluster("dns", ir::LbAlgorithm::RoundRobin, false);
    dns.max_connections_per_ip = Some(10);
    let mut pg = cluster("pg", ir::LbAlgorithm::RoundRobin, false);
    pg.max_connections_per_ip = Some(10);
    let model = ir::Ir {
        clusters: vec![dns, pg],
        l4_frontends: vec![
            ir::L4Frontend {
                protocol: ir::L4Protocol::Udp,
                listener: addr("0.0.0.0:5353"),
                cluster_id: "dns".into(),
            },
            ir::L4Frontend {
                protocol: ir::L4Protocol::Tcp,
                listener: addr("0.0.0.0:5432"),
                cluster_id: "pg".into(),
            },
        ],
        ..Default::default()
    };
    let caps: Vec<(String, Option<u64>, bool)> = tr::ir_to_requests(&model)
        .into_iter()
        .filter_map(|r| match r.request_type {
            Some(RequestType::AddCluster(c)) => {
                Some((c.cluster_id, c.max_connections_per_ip, c.udp.is_some()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        caps,
        [("pg".into(), Some(10), false), ("dns".into(), None, true)]
    );
}

fn tcp_check(interval_secs: u32) -> ir::HealthCheck {
    ir::HealthCheck {
        interval_secs,
        timeout_secs: 2,
        healthy_threshold: 2,
        unhealthy_threshold: 2,
        port: None,
    }
}

/// `pg` behind a TCPRoute, with `check` on its cluster.
fn checked_pg(check: Option<ir::HealthCheck>) -> ir::Ir {
    let mut pg = cluster("pg", ir::LbAlgorithm::RoundRobin, false);
    pg.health_check = check;
    ir::Ir {
        clusters: vec![pg],
        backends: vec![backend("pg", "10.0.0.1:5432", None)],
        l4_frontends: vec![ir::L4Frontend {
            protocol: ir::L4Protocol::Tcp,
            listener: addr("0.0.0.0:5432"),
            cluster_id: "pg".into(),
        }],
        ..Default::default()
    }
}

/// The health check of each `AddCluster` in `requests`.
fn checks_of(
    requests: &[Request],
) -> Vec<(
    String,
    Option<sozu_command_lib::proto::command::HealthCheckConfig>,
)> {
    requests
        .iter()
        .filter_map(|r| match &r.request_type {
            Some(RequestType::AddCluster(c)) => {
                Some((c.cluster_id.clone(), c.health_check.clone()))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn cluster_health_check_maps_to_a_tcp_mode_request() {
    // Every field spelled out: the proto default is an HTTP probe with an
    // empty uri, which Sōzu refuses — failing the whole reconcile.
    let mut model = checked_pg(Some(tcp_check(3)));
    model.clusters[0].health_check.as_mut().unwrap().port = Some(9187);
    let requests = tr::ir_to_requests(&model);
    let mut state = ConfigState::new();
    for request in &requests {
        state.dispatch(request).unwrap_or_else(|e| panic!("{e}"));
    }
    let held = state.clusters["pg"]
        .health_check
        .as_ref()
        .expect("Sōzu holds the check");
    assert_eq!(
        held.mode,
        sozu_command_lib::proto::command::HealthCheckMode::Tcp as i32
    );
    assert_eq!(
        held.uri, "/",
        "a pre-2.3 peer runs GET <uri> and refuses \"\""
    );
    assert_eq!(held.port, Some(9187));
    insta::assert_json_snapshot!(checks_of(&requests));
}

#[test]
fn a_health_check_change_is_one_add_cluster_upsert() {
    // `ConfigState::diff` carries a check-only change as the cluster's own
    // `AddCluster` — an upsert Sōzu applies in place; on, retimed and off
    // alike, and nothing at all when the check is unchanged. No
    // `SetHealthCheck`/`RemoveHealthCheck` verb is ever needed.
    let off = checked_pg(None);
    let on = checked_pg(Some(tcp_check(3)));
    let retimed = checked_pg(Some(tcp_check(5)));
    for (from, to, expected) in [
        (&off, &on, Some(3)),
        (&on, &retimed, Some(5)),
        (&retimed, &off, None),
    ] {
        let requests = tr::reconcile(from, to).unwrap();
        let checks = checks_of(&requests);
        assert_eq!(requests.len(), 1, "{}", dump(&requests));
        assert_eq!(checks.len(), 1, "{}", dump(&requests));
        assert_eq!(checks[0].1.as_ref().map(|c| c.interval), expected);
    }
    assert!(tr::reconcile(&on, &on).unwrap().is_empty());
    insta::assert_json_snapshot!(tr::reconcile(&off, &on).unwrap());
}

#[test]
fn a_udp_cluster_never_carries_a_health_check() {
    // Sōzu does not refuse a TCP check on a UDP cluster; it simply means
    // nothing to datagrams, and the builder has dropped and reported it.
    let mut model = checked_pg(Some(tcp_check(3)));
    let mut dns = cluster("dns", ir::LbAlgorithm::RoundRobin, false);
    dns.health_check = Some(tcp_check(3));
    model.clusters.push(dns);
    model.l4_frontends.push(ir::L4Frontend {
        protocol: ir::L4Protocol::Udp,
        listener: addr("0.0.0.0:5353"),
        cluster_id: "dns".into(),
    });
    let checks: Vec<(String, bool)> = checks_of(&tr::ir_to_requests(&model))
        .into_iter()
        .map(|(id, check)| (id, check.is_some()))
        .collect();
    assert_eq!(checks, [("pg".into(), true), ("dns".into(), false)]);

    // A TCP cluster that also takes a UDP frontend — one Service port over
    // both — loses its check in place.
    let mut shared = checked_pg(Some(tcp_check(3)));
    shared.l4_frontends.push(ir::L4Frontend {
        protocol: ir::L4Protocol::Udp,
        listener: addr("0.0.0.0:5432"),
        cluster_id: "pg".into(),
    });
    let requests = tr::reconcile(&checked_pg(Some(tcp_check(3))), &shared).unwrap();
    let checks = checks_of(&requests);
    assert_eq!(checks.len(), 1, "{}", dump(&requests));
    assert_eq!(checks[0].1, None);
}

#[test]
fn a_frontend_naming_an_undeclared_cluster_is_refused() {
    // Upstream's diff re-adds such a frontend after removing its cluster; our
    // tiers would add it first and Sōzu 2.3's cascade would then delete it.
    let previous = sample_ir();
    let mut desired = previous.clone();
    let named = desired.frontends[0]
        .cluster_id
        .clone()
        .expect("sample frontends name a cluster");
    desired.clusters.retain(|c| c.id != named);
    desired.backends.retain(|b| b.cluster_id != named);
    let err = tr::reconcile(&previous, &desired).unwrap_err();
    assert!(
        matches!(&err, tr::TranslatorError::UnknownCluster(_, id) if *id == named),
        "{err:?}"
    );
    assert!(
        tr::reconcile(&desired.clone(), &previous).is_ok(),
        "only the desired state is checked"
    );
}

#[test]
fn ir_to_requests_with_l4_tcp() {
    let model = ir::Ir {
        clusters: vec![cluster("pg", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("pg", "10.0.0.1:5432", None)],
        l4_frontends: vec![ir::L4Frontend {
            protocol: ir::L4Protocol::Tcp,
            listener: addr("0.0.0.0:5432"),
            cluster_id: "pg".into(),
        }],
        ..Default::default()
    };
    insta::assert_json_snapshot!(tr::ir_to_requests(&model));
}

/// A weighted TCPRoute and a weighted UDPRoute as the builder compiles them:
/// a cluster of the route's own each, balancing by weighted random draw, its
/// backends carrying their weights, the UDP one with its UDP settings and
/// neither cap nor check.
#[test]
fn ir_to_requests_with_weighted_l4() {
    let weighted = |id: &str, port: u16| {
        let addr_s = |ip: &str| format!("{ip}:{port}");
        let backend = |ip: &str, weight: i32| ir::Backend {
            cluster_id: id.to_string(),
            backend_id: format!("{id}#{}", addr_s(ip)),
            address: addr(&addr_s(ip)),
            weight: Some(weight),
            sticky_id: None,
        };
        (
            cluster(id, ir::LbAlgorithm::Random, false),
            [backend("10.0.0.1", 7), backend("10.0.0.2", 3)],
        )
    };
    let (tcp, tcp_backends) = weighted("tcproute/demo/split", 3000);
    let (udp, udp_backends) = weighted("udproute/demo/split", 8080);
    let model = ir::Ir {
        clusters: vec![tcp, udp],
        backends: tcp_backends.into_iter().chain(udp_backends).collect(),
        l4_frontends: vec![
            ir::L4Frontend {
                protocol: ir::L4Protocol::Tcp,
                listener: addr("0.0.0.0:9300"),
                cluster_id: "tcproute/demo/split".into(),
            },
            ir::L4Frontend {
                protocol: ir::L4Protocol::Udp,
                listener: addr("0.0.0.0:5300"),
                cluster_id: "udproute/demo/split".into(),
            },
        ],
        ..Default::default()
    };
    let requests = tr::ir_to_requests(&model);
    let mut state = ConfigState::new();
    for request in &requests {
        state
            .dispatch(request)
            .unwrap_or_else(|e| panic!("{e}: {}", dump(std::slice::from_ref(request))));
    }
    insta::assert_json_snapshot!(requests);
}

/// A layer-4 listener without its frontend has no IR spelling, nor has a
/// cluster with UDP affinity and no UDP frontend, so a batch that stops while
/// it holds one leaves nothing the shadow can record. Each new listener is
/// therefore added and activated directly before its frontend, with the
/// cluster and backends only it uses when it is UDP, once everything else but
/// the cluster removals has run.
#[test]
fn a_new_layer4_listener_goes_with_its_frontend_late_in_the_batch() {
    let l4 = |protocol, port: u16, cluster_id: &str| ir::L4Frontend {
        protocol,
        listener: addr(&format!("0.0.0.0:{port}")),
        cluster_id: cluster_id.into(),
    };
    let plain = |id: &str| cluster(id, ir::LbAlgorithm::RoundRobin, false);
    let route = |host: &str, id: &str| frontend(host, ir::PathMatch::Prefix("/".into()), id, false);
    let before = ir::Ir {
        clusters: vec![plain("old"), plain("web")],
        backends: vec![
            backend("old", "10.0.0.1:80", None),
            backend("web", "10.0.0.2:80", None),
        ],
        frontends: vec![
            route("gone.example.com", "old"),
            route("w.example.com", "web"),
        ],
        l4_frontends: vec![l4(ir::L4Protocol::Tcp, 7000, "old")],
        ..Default::default()
    };
    // `dns` serves two new UDP ports, `both` a new UDP port and a new route.
    let after = ir::Ir {
        clusters: vec![plain("web"), plain("pg"), plain("dns"), plain("both")],
        backends: vec![
            backend("web", "10.0.0.3:80", None),
            backend("pg", "10.0.0.4:5432", None),
            backend("dns", "10.0.0.5:53", None),
            backend("both", "10.0.0.6:443", None),
        ],
        frontends: vec![
            route("w.example.com", "web"),
            route("b.example.com", "both"),
        ],
        l4_frontends: vec![
            l4(ir::L4Protocol::Tcp, 5432, "pg"),
            l4(ir::L4Protocol::Udp, 5353, "dns"),
            l4(ir::L4Protocol::Udp, 5354, "dns"),
            l4(ir::L4Protocol::Udp, 5443, "both"),
        ],
        ..Default::default()
    };
    let steps = |reqs: &[Request]| -> Vec<String> {
        reqs.iter()
            .map(|r| match r.request_type.as_ref().expect("a request") {
                RequestType::AddCluster(c) => format!("add cluster {}", c.cluster_id),
                RequestType::RemoveCluster(id) => format!("remove cluster {id}"),
                RequestType::AddBackend(b) => format!("add backend {}", b.cluster_id),
                RequestType::RemoveBackend(b) => format!("remove backend {}", b.cluster_id),
                RequestType::AddHttpFrontend(f) => format!("add http {}", f.hostname),
                RequestType::RemoveHttpFrontend(f) => format!("remove http {}", f.hostname),
                RequestType::AddTcpListener(l) => format!("add listener {}", l.address),
                RequestType::AddUdpListener(l) => format!("add listener {}", l.address),
                RequestType::ActivateListener(l) => format!("activate {}", l.address),
                RequestType::DeactivateListener(l) => format!("deactivate {}", l.address),
                RequestType::RemoveListener(l) => format!("remove listener {}", l.address),
                RequestType::AddTcpFrontend(f) => format!("add tcp {}", f.address),
                RequestType::RemoveTcpFrontend(f) => format!("remove tcp {}", f.address),
                RequestType::AddUdpFrontend(f) => format!("add udp {}", f.address),
                RequestType::RemoveUdpFrontend(f) => format!("remove udp {}", f.address),
                _ => panic!("unexpected: {}", dump(std::slice::from_ref(r))),
            })
            .collect()
    };
    let listeners = [
        "add listener 0.0.0.0:5432",
        "activate 0.0.0.0:5432",
        "add tcp 0.0.0.0:5432",
        "add listener 0.0.0.0:5443",
        "activate 0.0.0.0:5443",
        "add udp 0.0.0.0:5443",
        "add cluster dns",
        "add backend dns",
        "add listener 0.0.0.0:5353",
        "activate 0.0.0.0:5353",
        "add udp 0.0.0.0:5353",
        "add listener 0.0.0.0:5354",
        "activate 0.0.0.0:5354",
        "add udp 0.0.0.0:5354",
    ];
    let mut expected = vec![
        "add cluster both",
        "add cluster pg",
        "add backend both",
        "add backend pg",
        "add backend web",
        "remove http gone.example.com",
        "remove tcp 0.0.0.0:7000",
        "add http b.example.com",
        "remove backend old",
        "remove backend web",
        "deactivate 0.0.0.0:7000",
        "remove listener 0.0.0.0:7000",
    ];
    expected.extend(listeners);
    expected.push("remove cluster old");
    let reqs = tr::reconcile(&before, &after).expect("reconcile");
    assert_eq!(steps(&reqs), expected);
    assert!(
        steps(&tr::ir_to_requests(&after)).ends_with(&listeners.map(String::from)),
        "a fresh apply too"
    );

    // The way back: a cluster left without its UDP frontend has no IR spelling
    // either until it is removed, so the UDP routes stay whole until the new
    // listener is up. One port of `dns` moves to `ns`, a cluster of its own.
    let mut back = before.clone();
    back.clusters.push(plain("ns"));
    back.backends.push(backend("ns", "10.0.0.8:53", None));
    back.l4_frontends.push(l4(ir::L4Protocol::Udp, 5353, "ns"));
    assert_eq!(
        steps(&tr::reconcile(&after, &back).expect("reconcile")),
        [
            "add cluster old",
            "add backend old",
            "add backend web",
            "remove http b.example.com",
            "remove tcp 0.0.0.0:5432",
            "add http gone.example.com",
            "remove backend pg",
            "remove backend web",
            "deactivate 0.0.0.0:5432",
            "remove listener 0.0.0.0:5432",
            "add listener 0.0.0.0:7000",
            "activate 0.0.0.0:7000",
            "add tcp 0.0.0.0:7000",
            "add cluster ns",
            "add backend ns",
            "remove udp 0.0.0.0:5353",
            "add udp 0.0.0.0:5353",
            "remove udp 0.0.0.0:5443",
            "deactivate 0.0.0.0:5443",
            "remove listener 0.0.0.0:5443",
            "remove udp 0.0.0.0:5354",
            "deactivate 0.0.0.0:5354",
            "remove listener 0.0.0.0:5354",
            "remove backend both",
            "remove backend dns",
            "remove cluster both",
            "remove cluster dns",
            "remove cluster pg",
        ]
    );

    // A cluster that replaces a backend keeps its adds ahead of the removal.
    let mut moved = after.clone();
    moved.l4_frontends.retain(|f| f.cluster_id != "dns");
    let mut back = after.clone();
    back.backends[2] = backend("dns", "10.0.0.7:53", None);
    let steps = steps(&tr::reconcile(&moved, &back).expect("reconcile"));
    assert_eq!(
        steps[..3],
        ["add cluster dns", "add backend dns", "remove backend dns"],
        "{steps:?}"
    );
}

#[test]
fn reconcile_tolerates_exact_duplicate_l4_frontends() {
    // Two sources mapping the same port to the same cluster are a benign
    // duplicate, exactly like overlapping HTTP frontends: the reconcile must
    // fold them into one AddTcpFrontend, not hard-fail with
    // `StateError::Exists` on every cycle.
    let l4 = ir::L4Frontend {
        protocol: ir::L4Protocol::Tcp,
        listener: addr("0.0.0.0:5432"),
        cluster_id: "pg".into(),
    };
    let model = ir::Ir {
        clusters: vec![cluster("pg", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("pg", "10.0.0.1:5432", None)],
        l4_frontends: vec![l4.clone(), l4],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("exact duplicates must fold");
    assert_eq!(
        reqs.iter()
            .filter(|r| matches!(r.request_type, Some(RequestType::AddTcpFrontend(_))))
            .count(),
        1,
        "exactly one AddTcpFrontend for the deduplicated pair: {dump}",
        dump = dump(&reqs)
    );
    assert!(
        tr::reconcile(&model, &model).expect("idem").is_empty(),
        "the duplicate-carrying IR must stay idempotent"
    );
}

#[test]
fn reconcile_rejects_conflicting_l4_frontends() {
    // Same port, DIFFERENT cluster: a real conflict. It must still fail the
    // reconcile — silently picking a winner would route the port's traffic to
    // an arbitrary Service.
    let front = |cluster_id: &str| ir::L4Frontend {
        protocol: ir::L4Protocol::Tcp,
        listener: addr("0.0.0.0:5432"),
        cluster_id: cluster_id.into(),
    };
    let model = ir::Ir {
        clusters: vec![
            cluster("pg", ir::LbAlgorithm::RoundRobin, false),
            cluster("redis", ir::LbAlgorithm::RoundRobin, false),
        ],
        backends: vec![
            backend("pg", "10.0.0.1:5432", None),
            backend("redis", "10.0.0.2:6379", None),
        ],
        l4_frontends: vec![front("pg"), front("redis")],
        ..Default::default()
    };
    assert!(
        tr::reconcile(&ir::Ir::default(), &model).is_err(),
        "two clusters claiming one L4 port must fail, not pick a winner"
    );
}

#[test]
fn reconcile_adds_then_removes_l4_route() {
    let model = ir::Ir {
        clusters: vec![cluster("pg", ir::LbAlgorithm::RoundRobin, false)],
        backends: vec![backend("pg", "10.0.0.1:5432", None)],
        l4_frontends: vec![ir::L4Frontend {
            protocol: ir::L4Protocol::Tcp,
            listener: addr("0.0.0.0:5432"),
            cluster_id: "pg".into(),
        }],
        ..Default::default()
    };
    // empty -> model: listener added + activated, plus the TCP frontend.
    let add = tr::reconcile(&ir::Ir::default(), &model).expect("reconcile add");
    assert!(add
        .iter()
        .any(|r| matches!(r.request_type, Some(RequestType::AddTcpListener(_)))));
    // ConfigState::diff emits the activation of a new active listener twice
    // (inline + trailing sweep); exactly one may survive the reconcile.
    assert_eq!(
        add.iter()
            .filter(|r| matches!(r.request_type, Some(RequestType::ActivateListener(_))))
            .count(),
        1,
        "a new listener must be activated exactly once: {add:#?}"
    );
    assert!(add
        .iter()
        .any(|r| matches!(r.request_type, Some(RequestType::AddTcpFrontend(_)))));
    insta::assert_json_snapshot!(add);

    // Re-applying the same state is a no-op.
    assert!(tr::reconcile(&model, &model).expect("idem").is_empty());

    // model -> empty: the frontend and listener are torn down, and the
    // listener is deactivated *before* it is removed (Sōzu's own teardown
    // order — pinned by explicit tiers, not by request-name sort order).
    let rm = tr::reconcile(&model, &ir::Ir::default()).expect("reconcile rm");
    assert!(rm
        .iter()
        .any(|r| matches!(r.request_type, Some(RequestType::RemoveTcpFrontend(_)))));
    let deactivate_idx = rm
        .iter()
        .position(|r| matches!(r.request_type, Some(RequestType::DeactivateListener(_))))
        .expect("a DeactivateListener for the torn-down listener");
    let remove_idx = rm
        .iter()
        .position(|r| matches!(r.request_type, Some(RequestType::RemoveListener(_))))
        .expect("a RemoveListener for the torn-down listener");
    assert!(
        deactivate_idx < remove_idx,
        "the listener must be deactivated before it is removed, \
         got deactivate at {deactivate_idx}, remove at {remove_idx}: {rm:#?}"
    );
}

#[test]
fn two_spellings_of_one_prefix_never_fail_the_translation() {
    // `/foo` and `/foo/` are one path in Kubernetes and compile to one rule.
    // The builder canonicalises the spelling, but the translator must never be
    // able to fail on an IR: one clash would take down every route, not just
    // this one.
    let model = ir::Ir {
        clusters: vec![
            cluster("a", ir::LbAlgorithm::RoundRobin, false),
            cluster("b", ir::LbAlgorithm::RoundRobin, false),
        ],
        backends: vec![],
        frontends: vec![
            frontend(
                "h.example.com",
                ir::PathMatch::Prefix("/foo".into()),
                "a",
                false,
            ),
            frontend(
                "h.example.com",
                ir::PathMatch::Prefix("/foo/".into()),
                "b",
                false,
            ),
        ],
        ..Default::default()
    };
    let reqs = tr::reconcile(&ir::Ir::default(), &model).expect("must not fail the translation");
    assert_eq!(
        reqs.iter()
            .filter(|r| matches!(r.request_type, Some(RequestType::AddHttpFrontend(_))))
            .count(),
        1,
        "one route key, first frontend wins: {dump}",
        dump = dump(&reqs)
    );
}

// ----------------------------------------------------------------------------
// Path-only rules (`REGEX_PATH`, Sōzu ≥ 2.3.4)
// ----------------------------------------------------------------------------

/// Every HTTP(S) frontend request of `reqs`, in order: its verb, the kind of
/// its path rule and the key Sōzu files it under.
fn frontend_requests(reqs: &[Request]) -> Vec<(&'static str, i32, String)> {
    reqs.iter()
        .filter_map(|r| {
            let (verb, payload) = match &r.request_type {
                Some(RequestType::AddHttpFrontend(p)) => ("add http", p),
                Some(RequestType::AddHttpsFrontend(p)) => ("add https", p),
                Some(RequestType::AddHttpFrontendWithHeaderPredicates(p)) => {
                    ("add http predicates", p)
                }
                Some(RequestType::AddHttpsFrontendWithHeaderPredicates(p)) => {
                    ("add https predicates", p)
                }
                Some(RequestType::RemoveHttpFrontend(p)) => ("remove http", p),
                Some(RequestType::RemoveHttpsFrontend(p)) => ("remove https", p),
                Some(RequestType::RemoveHttpFrontendWithHeaderPredicates(p)) => {
                    ("remove http predicates", p)
                }
                Some(RequestType::RemoveHttpsFrontendWithHeaderPredicates(p)) => {
                    ("remove https predicates", p)
                }
                _ => return None,
            };
            Some((verb, payload.path.kind, payload.to_string()))
        })
        .collect()
}

/// `ir` as a shadow written before `path_only` existed describes it: every
/// regex rule sent as `REGEX`, which is what Sōzu then holds.
fn legacy_ir(ir: &ir::Ir) -> ir::Ir {
    let mut out = ir.clone();
    out.frontends = out.frontends.into_iter().map(legacy).collect();
    out
}

/// What the main process files under its HTTP and HTTPS maps once `reqs`
/// have been applied on top of `ir`.
fn filed_keys(ir: &ir::Ir, reqs: &[Request]) -> (Vec<String>, Vec<String>) {
    let mut state = ConfigState::new();
    for r in tr::ir_to_requests(ir).iter().chain(reqs) {
        state.dispatch(r).expect("request folds into ConfigState");
    }
    (
        state.http_fronts.keys().cloned().collect(),
        state.https_fronts.keys().cloned().collect(),
    )
}

/// Sōzu's helpers pick the verb from the payload, plain or with header
/// predicates (66-69), and the rule kind rides along on each: a path-only
/// route goes out as kind 3 on HTTP and HTTPS, with and without predicates,
/// added and removed.
#[test]
fn a_path_only_rule_goes_out_as_kind_3_on_every_frontend_verb() {
    let mut frontends = Vec::new();
    for tls in [false, true] {
        let plain = frontend(
            "app.example.com",
            ir::PathMatch::Prefix("/api".into()),
            "app",
            tls,
        );
        assert!(plain.path_only);
        frontends.push(ir::Frontend {
            header_matches: vec![exact_header("x-canary", "always")],
            ..plain.clone()
        });
        frontends.push(plain);
    }
    let model = ir::Ir {
        clusters: vec![cluster("app", ir::LbAlgorithm::RoundRobin, false)],
        frontends,
        ..Default::default()
    };
    let check = |reqs: &[Request], verbs: [&str; 4]| {
        let sent = frontend_requests(reqs);
        assert_eq!(
            sent.iter()
                .map(|(verb, _, _)| *verb)
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from(verbs),
            "{dump}",
            dump = dump(reqs)
        );
        for (verb, kind, key) in &sent {
            assert_eq!(*kind, PathRuleKind::RegexPath as i32, "{verb} {key}");
            assert!(
                key.starts_with("0.0.0.0:80;app.example.com;Q^/api")
                    || key.starts_with("0.0.0.0:443;app.example.com;Q^/api"),
                "{verb} {key}"
            );
        }
    };
    check(
        &tr::reconcile(&ir::Ir::default(), &model).expect("translate"),
        [
            "add http",
            "add https",
            "add http predicates",
            "add https predicates",
        ],
    );
    check(
        &tr::reconcile(&model, &ir::Ir::default()).expect("translate"),
        [
            "remove http",
            "remove https",
            "remove http predicates",
            "remove https predicates",
        ],
    );
}

/// A controller restarted alone onto this build, over a Sōzu and a shadow
/// from before `path_only`: Sōzu holds every compiled route as `REGEX`, the
/// shadow says so, and the desired IR wants `REGEX_PATH`. Each such route is
/// removed under its `R` key, then added under its `Q` key, removals first,
/// in one batch; the root prefix, which has no path-only kind, is left
/// alone, and so is everything else. Once applied, the IR the shadow
/// advances to deletes the route under its `Q` key, where the legacy shadow
/// would have named the `R` key Sōzu held until then.
#[test]
fn a_legacy_shadow_moves_each_compiled_route_from_its_r_key_to_its_q_key() {
    let desired = sample_ir();
    let shadow = legacy_ir(&desired);
    assert_ne!(shadow, desired);
    let r_key = "0.0.0.0:80;api.example.com;R^/v1(?:\\?(?-u:.*))?$".to_string();
    let q_key = "0.0.0.0:80;api.example.com;Q^/v1(?:\\?(?-u:.*))?$".to_string();

    let reqs = tr::reconcile(&shadow, &desired).expect("reconcile");
    assert_eq!(
        frontend_requests(&reqs),
        vec![
            ("remove http", PathRuleKind::Regex as i32, r_key.clone()),
            ("add http", PathRuleKind::RegexPath as i32, q_key.clone()),
        ],
        "{dump}",
        dump = dump(&reqs)
    );
    assert_eq!(
        reqs.len(),
        2,
        "nothing else moves: {dump}",
        dump = dump(&reqs)
    );
    assert_eq!(
        filed_keys(&shadow, &reqs),
        filed_keys(&desired, &[]),
        "the batch leaves the main process holding the desired keys"
    );
    assert!(tr::reconcile(&desired, &desired)
        .expect("reconcile")
        .is_empty());

    let mut deleted = desired.clone();
    deleted
        .frontends
        .retain(|f| f.hostname != "api.example.com");
    assert_eq!(
        frontend_requests(&tr::reconcile(&desired, &deleted).expect("reconcile")),
        vec![("remove http", PathRuleKind::RegexPath as i32, q_key)]
    );
    assert_eq!(
        frontend_requests(&tr::reconcile(&shadow, &deleted).expect("reconcile")),
        vec![("remove http", PathRuleKind::Regex as i32, r_key)]
    );
}
