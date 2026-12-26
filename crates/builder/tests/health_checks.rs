//! Active health checks: what a Service's `sozu.io/health-check*` annotations
//! and the controller-wide default compile to, what is refused and reported,
//! and why a cluster carrying UDP never gets one.

use std::collections::BTreeMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::Ingress;
use serde_json::json;
use sozu_command_lib::proto::command::request::RequestType;
use sozu_command_lib::state::ConfigState;

use sozu_gw_builder::{
    build, health_check_refusal, BuildConfig, BuildOutput, ExposedPort, ExposedProtocol,
    HealthCheckDefault, Inputs, Problem,
};
use sozu_gw_gateway_api::{Gateway, GatewayClass, GrpcRoute, HttpRoute, TcpRoute, UdpRoute};
use sozu_gw_ir as ir;

fn from_json<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
    serde_json::from_value(v).expect("valid k8s object json")
}

fn arcs<T>(items: Vec<T>) -> Vec<Arc<T>> {
    items.into_iter().map(Arc::new).collect()
}

/// Service `web` in `demo` (port 80 → 8080) carrying `annotations`.
fn web_service(annotations: &[(&str, &str)]) -> Service {
    let annotations: BTreeMap<&str, &str> = annotations.iter().copied().collect();
    from_json(json!({
        "metadata": { "name": "web", "namespace": "demo", "annotations": annotations },
        "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
    }))
}

fn web_slice() -> EndpointSlice {
    from_json(json!({
        "metadata": { "name": "web-1", "namespace": "demo",
            "labels": { "kubernetes.io/service-name": "web" } },
        "addressType": "IPv4",
        "ports": [{ "name": "http", "port": 8080 }],
        "endpoints": [{ "addresses": ["10.244.0.5"], "conditions": { "ready": true } }]
    }))
}

fn ingress(name: &str, host: &str) -> Ingress {
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo" },
        "spec": {
            "ingressClassName": "sozu",
            "rules": [{ "host": host, "http": { "paths": [
                { "path": "/", "pathType": "Prefix",
                  "backend": { "service": { "name": "web", "port": { "number": 80 } } } }
            ]}}]
        }
    }))
}

fn web_inputs(annotations: &[(&str, &str)]) -> Inputs {
    Inputs {
        ingresses: arcs(vec![ingress("web", "app.example.com")]),
        services: arcs(vec![web_service(annotations)]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    }
}

fn with_default_on() -> BuildConfig {
    BuildConfig {
        health_check: HealthCheckDefault {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// The only cluster's check.
fn check_of(out: &BuildOutput) -> Option<ir::HealthCheck> {
    assert_eq!(out.ir.clusters.len(), 1, "{:?}", out.ir.clusters);
    out.ir.clusters[0].health_check.clone()
}

fn health_problems(problems: &[Problem]) -> Vec<&Problem> {
    problems
        .iter()
        .filter(|p| {
            matches!(
                p,
                Problem::InvalidHealthCheck { .. }
                    | Problem::HealthCheckNotApplied { .. }
                    | Problem::HealthCheckAnnotationsIgnored { .. }
            )
        })
        .collect()
}

const DEFAULT: ir::HealthCheck = HealthCheckDefault::DEFAULT_CHECK;

#[test]
fn the_default_is_off_and_a_service_turns_a_check_on_with_tcp() {
    assert!(!BuildConfig::default().health_check.enabled);
    assert_eq!(
        DEFAULT,
        ir::HealthCheck {
            interval_secs: 3,
            timeout_secs: 2,
            healthy_threshold: 2,
            unhealthy_threshold: 2,
            port: None,
        },
        "the timing the chart and docs promise"
    );

    let out = build(&BuildConfig::default(), &web_inputs(&[]));
    assert_eq!(check_of(&out), None);

    for spelling in ["tcp", "TCP", " Tcp "] {
        let out = build(
            &BuildConfig::default(),
            &web_inputs(&[("sozu.io/health-check", spelling)]),
        );
        assert_eq!(check_of(&out), Some(DEFAULT), "{spelling:?}");
        assert!(out.results[0].problems.is_empty(), "{spelling:?}");
    }
}

#[test]
fn a_tcp_default_reaches_every_service_and_off_opts_one_out() {
    let out = build(&with_default_on(), &web_inputs(&[]));
    assert_eq!(check_of(&out), Some(DEFAULT));

    let out = build(
        &with_default_on(),
        &web_inputs(&[("sozu.io/health-check", "off")]),
    );
    assert_eq!(check_of(&out), None);
    assert!(out.results[0].problems.is_empty());
}

#[test]
fn tuning_annotations_override_one_field_each() {
    let out = build(
        &BuildConfig::default(),
        &web_inputs(&[
            ("sozu.io/health-check", "tcp"),
            ("sozu.io/health-check-interval", "10"),
            ("sozu.io/health-check-timeout", " 4 "),
            ("sozu.io/health-check-healthy-threshold", "3"),
            ("sozu.io/health-check-unhealthy-threshold", "5"),
            ("sozu.io/health-check-port", "9090"),
        ]),
    );
    assert_eq!(
        check_of(&out),
        Some(ir::HealthCheck {
            interval_secs: 10,
            timeout_secs: 4,
            healthy_threshold: 3,
            unhealthy_threshold: 5,
            port: Some(9090),
        })
    );
    assert!(out.results[0].problems.is_empty());

    // Anything left unset keeps the controller's own timing, not Sōzu's.
    let mut cfg = with_default_on();
    cfg.health_check.check.interval_secs = 7;
    let out = build(&cfg, &web_inputs(&[("sozu.io/health-check-timeout", "1")]));
    assert_eq!(
        check_of(&out),
        Some(ir::HealthCheck {
            interval_secs: 7,
            timeout_secs: 1,
            ..DEFAULT
        })
    );
}

#[test]
fn tuning_a_check_that_is_off_changes_nothing_and_reports_nothing() {
    for cfg in [BuildConfig::default(), with_default_on()] {
        let out = build(
            &cfg,
            &web_inputs(&[
                ("sozu.io/health-check", "off"),
                ("sozu.io/health-check-interval", "soon"),
                ("sozu.io/health-check-port", "0"),
            ]),
        );
        assert_eq!(check_of(&out), None);
        assert!(out.results[0].problems.is_empty());
    }
    // Off by default, tuned but never turned on.
    let out = build(
        &BuildConfig::default(),
        &web_inputs(&[("sozu.io/health-check-interval", "5")]),
    );
    assert_eq!(check_of(&out), None);
}

#[test]
fn an_unusable_check_is_reported_and_programs_no_check_at_all() {
    // Each would either never reach Sōzu as written or be refused by
    // `ConfigState::add_cluster` — failing the whole reconcile, since
    // translation is all-or-nothing. The cluster gets no check rather than
    // the default the Service set out to change, even with the default on.
    let cases: &[(&[(&str, &str)], &str)] = &[
        (
            &[("sozu.io/health-check", "http")],
            "expected \"tcp\" or \"off\"",
        ),
        (
            &[("sozu.io/health-check", "")],
            "expected \"tcp\" or \"off\"",
        ),
        (
            &[("sozu.io/health-check", "true")],
            "expected \"tcp\" or \"off\"",
        ),
        (
            &[("sozu.io/health-check-interval", "5s")],
            "sozu.io/health-check-interval is \"5s\", not a whole number",
        ),
        (
            &[("sozu.io/health-check-interval", "4294967296")],
            "not a whole number",
        ),
        (
            &[("sozu.io/health-check-interval", "0")],
            "health check interval must be > 0",
        ),
        (
            &[("sozu.io/health-check-timeout", "0")],
            "health check timeout must be > 0",
        ),
        (
            &[("sozu.io/health-check-healthy-threshold", "0")],
            "healthy_threshold must be > 0",
        ),
        (
            &[("sozu.io/health-check-unhealthy-threshold", "-1")],
            "sozu.io/health-check-unhealthy-threshold is \"-1\", not a whole number",
        ),
        (
            &[("sozu.io/health-check-port", "0")],
            "health check port must lie in 1..=65535",
        ),
        (
            &[("sozu.io/health-check-port", "70000")],
            "sozu.io/health-check-port is \"70000\", not a port number",
        ),
        (
            &[("sozu.io/health-check-port", "metrics")],
            "not a port number",
        ),
    ];
    for (annotations, reason) in cases {
        let out = build(&with_default_on(), &web_inputs(annotations));
        assert_eq!(check_of(&out), None, "{annotations:?}");
        let problems = health_problems(&out.results[0].problems);
        assert_eq!(problems.len(), 1, "{annotations:?}: {problems:?}");
        let Problem::InvalidHealthCheck {
            service,
            reason: why,
        } = problems[0]
        else {
            panic!("{annotations:?}: {problems:?}");
        };
        assert_eq!(service, "demo/web");
        assert!(why.contains(reason), "{annotations:?}: {why:?}");
        // The rest of the Service still routes.
        assert_eq!(out.ir.backends.len(), 1);
        assert_eq!(out.ir.frontends.len(), 1);
        assert_eq!(problems[0].reason(), "InvalidHealthCheck");
        assert!(
            problems[0].to_string().contains("not health-checked"),
            "{}",
            problems[0]
        );
    }
}

#[test]
fn a_huge_annotation_value_is_cut_in_the_report() {
    let value = "x".repeat(10_000);
    let out = build(
        &BuildConfig::default(),
        &web_inputs(&[("sozu.io/health-check", &value)]),
    );
    let message = out.results[0].problems[0].to_string();
    assert!(message.len() < 400, "{} bytes", message.len());
}

#[test]
fn every_object_routing_to_an_unusable_check_is_told() {
    let mut inputs = web_inputs(&[("sozu.io/health-check", "on")]);
    inputs.ingresses = arcs(vec![
        ingress("a", "a.example.com"),
        ingress("b", "b.example.com"),
    ]);
    let out = build(&BuildConfig::default(), &inputs);
    assert_eq!(out.results.len(), 2);
    for result in &out.results {
        assert_eq!(
            health_problems(&result.problems).len(),
            1,
            "{}: {:?}",
            result.name,
            result.problems
        );
    }
}

// ---------------------------------------------------------------------------
// Service annotations turned off by the operator
// ---------------------------------------------------------------------------

/// `cfg` with the Services' `sozu.io/health-check*` annotations ignored.
fn ignoring_annotations(mut cfg: BuildConfig) -> BuildConfig {
    cfg.health_check.service_annotations = false;
    cfg
}

fn annotations_ignored(service: &str) -> Problem {
    Problem::HealthCheckAnnotationsIgnored {
        service: service.to_string(),
    }
}

#[test]
fn only_the_operators_default_applies_once_annotations_are_turned_off() {
    assert!(BuildConfig::default().health_check.service_annotations);
    let fast = ir::HealthCheck {
        interval_secs: 1,
        port: Some(9090),
        ..DEFAULT
    };
    // What each Service gets while annotations are honoured, with the default
    // off and on: `Err` for one refused and reported.
    type Honoured = Result<Option<ir::HealthCheck>, ()>;
    type Case<'a> = (&'a [(&'a str, &'a str)], [Honoured; 2]);
    let cases: &[Case] = &[
        (&[], [Ok(None), Ok(Some(DEFAULT))]),
        (
            &[("sozu.io/health-check", "tcp")],
            [Ok(Some(DEFAULT)), Ok(Some(DEFAULT))],
        ),
        (&[("sozu.io/health-check", "off")], [Ok(None), Ok(None)]),
        (&[("sozu.io/health-check", "http")], [Err(()), Err(())]),
        (
            &[
                ("sozu.io/health-check", "tcp"),
                ("sozu.io/health-check-interval", "1"),
                ("sozu.io/health-check-port", "9090"),
            ],
            [Ok(Some(fast.clone())), Ok(Some(fast))],
        ),
        // Tuning alone, one annotation at a time: each is reported on its own.
        (
            &[("sozu.io/health-check-interval", "0")],
            [Ok(None), Err(())],
        ),
        (
            &[("sozu.io/health-check-timeout", "1s")],
            [Ok(None), Err(())],
        ),
        (
            &[("sozu.io/health-check-healthy-threshold", "0")],
            [Ok(None), Err(())],
        ),
        (
            &[("sozu.io/health-check-unhealthy-threshold", "0")],
            [Ok(None), Err(())],
        ),
        (&[("sozu.io/health-check-port", "0")], [Ok(None), Err(())]),
    ];
    for (annotations, honoured) in cases {
        for (cfg, expected) in [BuildConfig::default(), with_default_on()]
            .into_iter()
            .zip(honoured)
        {
            let default_on = cfg.health_check.enabled;
            let context = format!("{annotations:?}, default on: {default_on}");

            let out = build(&cfg, &web_inputs(annotations));
            assert_eq!(
                check_of(&out),
                expected.clone().unwrap_or(None),
                "{context}"
            );
            let problems = &out.results[0].problems;
            match expected {
                Ok(_) => assert!(problems.is_empty(), "{context}: {problems:?}"),
                Err(()) => assert!(
                    matches!(problems[..], [Problem::InvalidHealthCheck { .. }]),
                    "{context}: {problems:?}"
                ),
            }

            // Turned off, the whole graph is the one the Service gets without
            // the annotations, and its owner is told once if it has any.
            let cfg = ignoring_annotations(cfg);
            let out = build(&cfg, &web_inputs(annotations));
            assert_eq!(out.ir, build(&cfg, &web_inputs(&[])).ir, "{context}");
            assert_eq!(check_of(&out), default_on.then_some(DEFAULT), "{context}");
            let told = if annotations.is_empty() {
                vec![]
            } else {
                vec![annotations_ignored("demo/web")]
            };
            assert_eq!(out.results[0].problems, told, "{context}");
        }
    }
}

#[test]
fn ignored_annotations_are_reported_once_on_each_object_and_spare_the_others() {
    // `a` reaches the Service through two paths, `b` through one.
    let mut inputs = web_inputs(&[
        ("sozu.io/health-check", "tcp"),
        ("sozu.io/load-balancing", "random"),
    ]);
    let twice: Ingress = {
        let mut ingress = ingress("a", "a.example.com");
        let rules = ingress.spec.as_mut().unwrap().rules.as_mut().unwrap();
        let mut other = rules[0].clone();
        other.host = Some("a2.example.com".to_string());
        rules.push(other);
        ingress
    };
    inputs.ingresses = arcs(vec![twice, ingress("b", "b.example.com")]);
    let out = build(&ignoring_annotations(BuildConfig::default()), &inputs);
    assert_eq!(out.results.len(), 2);
    for result in &out.results {
        assert_eq!(
            result.problems,
            vec![annotations_ignored("demo/web")],
            "{}",
            result.name
        );
    }
    let problem = &out.results[0].problems[0];
    assert_eq!(problem.reason(), "HealthCheckAnnotationsIgnored");
    // It names the setting that counts and promises no check: a UDPRoute gets
    // this report too, and a UDP cluster never runs one.
    assert_eq!(
        problem.to_string(),
        "the sozu.io/health-check* annotations of Service \"demo/web\" are ignored: this \
         gateway's operator turned them off, and only its own health-check setting counts"
    );
    // Only health checks are taken from the Service: its policy still applies.
    assert_eq!(
        out.ir.clusters[0].load_balancing,
        ir::LbAlgorithm::Random,
        "{:?}",
        out.ir.clusters
    );
}

/// The builder's admission and the translator's emission are separate pieces
/// of code over one wire type: whatever the builder admits must be what
/// `ConfigState` accepts from the translator, and whatever it refuses must be
/// refused there too — otherwise a check could pass the builder and fail every
/// reconcile, or be refused for no reason.
#[test]
fn the_builder_admits_exactly_the_checks_sozu_accepts_from_the_translator() {
    let samples = [
        DEFAULT,
        ir::HealthCheck {
            port: Some(1),
            ..DEFAULT
        },
        ir::HealthCheck {
            port: Some(65535),
            interval_secs: u32::MAX,
            timeout_secs: u32::MAX,
            healthy_threshold: u32::MAX,
            unhealthy_threshold: u32::MAX,
        },
        ir::HealthCheck {
            interval_secs: 1,
            timeout_secs: 30,
            ..DEFAULT
        },
        ir::HealthCheck {
            interval_secs: 0,
            ..DEFAULT
        },
        ir::HealthCheck {
            timeout_secs: 0,
            ..DEFAULT
        },
        ir::HealthCheck {
            healthy_threshold: 0,
            ..DEFAULT
        },
        ir::HealthCheck {
            unhealthy_threshold: 0,
            ..DEFAULT
        },
        ir::HealthCheck {
            port: Some(0),
            ..DEFAULT
        },
    ];
    for check in samples {
        let graph = ir::Ir {
            clusters: vec![ir::Cluster {
                id: "demo.web.80".into(),
                load_balancing: ir::LbAlgorithm::RoundRobin,
                sticky_session: false,
                https_redirect: false,
                max_connections_per_ip: None,
                retry_after: None,
                http2: false,
                health_check: Some(check.clone()),
            }],
            ..Default::default()
        };
        let requests = sozu_gw_translator::ir_to_requests(&graph);
        let Some(RequestType::AddCluster(cluster)) = &requests[0].request_type else {
            panic!("{check:?}: {requests:?}");
        };
        assert_eq!(
            cluster.health_check,
            Some(sozu_gw_translator::health_check_config(&check))
        );
        let accepted = ConfigState::new().dispatch(&requests[0]).is_ok();
        assert_eq!(
            health_check_refusal(&check).is_none(),
            accepted,
            "{check:?}: builder and ConfigState disagree"
        );
        // The translator's own fold agrees, so a refused check can only ever
        // fail translation, never reach the socket.
        assert_eq!(
            sozu_gw_translator::reconcile(&ir::Ir::default(), &graph).is_ok(),
            accepted,
            "{check:?}"
        );
    }
}

#[test]
fn an_unusable_check_leaves_an_http_route_accepted_and_resolved() {
    let class: GatewayClass = from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }));
    let gateway: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu",
            "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![class]),
        gateways: arcs(vec![gateway]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service(&[("sozu.io/health-check-interval", "0")])]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&with_default_on(), &inputs);
    assert_eq!(check_of(&out), None);
    let parent = &out.routes[0].parents[0];
    assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
    assert_eq!(health_problems(&parent.problems).len(), 1);
    assert_eq!(out.ir.frontends.len(), 1, "the route still routes");
}

// ---------------------------------------------------------------------------
// Clusters nothing routes to
// ---------------------------------------------------------------------------

/// Service `name` in `demo` (port 80 → 8080) with one ready endpoint at `ip`.
fn http_backend(name: &str, ip: &str) -> (Service, EndpointSlice) {
    (
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo" },
            "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": 8080 }] }
        })),
        from_json(json!({
            "metadata": { "name": format!("{name}-1"), "namespace": "demo",
                "labels": { "kubernetes.io/service-name": name } },
            "addressType": "IPv4",
            "ports": [{ "name": "http", "port": 8080 }],
            "endpoints": [{ "addresses": [ip], "conditions": { "ready": true } }]
        })),
    )
}

/// The checks every `AddCluster` the translator emits for `graph` carries,
/// by cluster id: what Sōzu would actually probe.
fn emitted_checks(graph: &ir::Ir) -> BTreeMap<String, bool> {
    sozu_gw_translator::ir_to_requests(graph)
        .into_iter()
        .filter_map(|request| match request.request_type {
            Some(RequestType::AddCluster(cluster)) => {
                Some((cluster.cluster_id, cluster.health_check.is_some()))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn a_route_collision_loser_leaves_its_cluster_unchecked() {
    // Two Ingresses claim app.example.com/ for two Services: the older one
    // wins the route key, the newer one routes nothing, and its Service's
    // cluster — created when its backend resolved, before arbitration — must
    // not send TCP probes to backends no request can reach.
    let (web, web_slice) = http_backend("web", "10.244.0.5");
    let (api, api_slice) = http_backend("api", "10.244.0.6");
    let ingress_to = |name: &str, service: &str, created: &str| -> Ingress {
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
            "spec": {
                "ingressClassName": "sozu",
                "rules": [{ "host": "app.example.com", "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": service, "port": { "number": 80 } } } }
                ]}}]
            }
        }))
    };
    let inputs = Inputs {
        ingresses: arcs(vec![
            ingress_to("older", "web", "2026-01-01T00:00:00Z"),
            ingress_to("newer", "api", "2026-02-01T00:00:00Z"),
        ]),
        services: arcs(vec![web, api]),
        endpointslices: arcs(vec![web_slice, api_slice]),
        ..Default::default()
    };
    let out = build(&with_default_on(), &inputs);
    assert_eq!(out.ir.frontends.len(), 1);
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.web.80")
    );
    let newer = out.results.iter().find(|r| r.name == "newer").unwrap();
    assert!(
        newer
            .problems
            .iter()
            .any(|p| matches!(p, Problem::RouteCollision { .. })),
        "{:?}",
        newer.problems
    );
    assert_eq!(check_on(&out, "demo.web.80"), Some(&DEFAULT));
    assert_eq!(check_on(&out, "demo.api.80"), None);
    assert!(health_problems(&newer.problems).is_empty());
    assert_eq!(
        emitted_checks(&out.ir),
        BTreeMap::from([
            ("demo.api.80".to_string(), false),
            ("demo.web.80".to_string(), true),
        ])
    );
}

#[test]
fn a_rule_whose_every_match_is_skipped_leaves_its_cluster_unchecked() {
    // A query match is reported and skipped after the backend resolved: the
    // rule programs no frontend, so its cluster carries nothing to check.
    let class: GatewayClass = from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }));
    let gateway: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu",
            "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
    }));
    let route: HttpRoute = from_json(json!({
        "metadata": { "name": "web", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw" }],
            "rules": [{
                "matches": [{ "queryParams": [{ "name": "canary", "value": "1" }] }],
                "backendRefs": [{ "name": "web", "port": 80 }]
            }]
        }
    }));
    let inputs = Inputs {
        gateway_classes: arcs(vec![class]),
        gateways: arcs(vec![gateway]),
        http_routes: arcs(vec![route]),
        services: arcs(vec![web_service(&[])]),
        endpointslices: arcs(vec![web_slice()]),
        ..Default::default()
    };
    let out = build(&with_default_on(), &inputs);
    assert!(out.ir.frontends.is_empty(), "{:?}", out.ir.frontends);
    assert_eq!(check_of(&out), None);
}

#[test]
fn a_header_match_skipped_for_precedence_leaves_its_cluster_unchecked() {
    // A plain Exact `/foo/bar` outranks a header match on the prefix `/foo`,
    // and Sōzu cannot order the plain route's copy above it in every order,
    // so the header match is skipped after collision resolution
    // (`HeaderMatchOutranksRoute`). Nothing then routes to its Service: no
    // more than a collision loser may its cluster keep a check — nor through
    // an identical header match from another route, folded into the skipped
    // one, which Sōzu would have served through that same frontend.
    let (web, web_slice) = http_backend("web", "10.244.0.5");
    let (api, api_slice) = http_backend("api", "10.244.0.6");
    let class: GatewayClass = from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }));
    let gateway: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu",
            "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
    }));
    let route = |name: &str, created: &str, matched: serde_json::Value, service: &str| {
        from_json::<HttpRoute>(json!({
            "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
            "spec": {
                "parentRefs": [{ "name": "gw" }],
                "hostnames": ["app.example.com"],
                "rules": [{
                    "matches": [matched],
                    "backendRefs": [{ "name": service, "port": 80 }]
                }]
            }
        }))
    };
    let canary = json!({
        "path": { "type": "PathPrefix", "value": "/foo" },
        "headers": [{ "name": "x-canary", "value": "1" }]
    });
    let inputs = Inputs {
        gateway_classes: arcs(vec![class]),
        gateways: arcs(vec![gateway]),
        http_routes: arcs(vec![
            route(
                "plain",
                "2026-01-01T00:00:00Z",
                json!({ "path": { "type": "Exact", "value": "/foo/bar" } }),
                "api",
            ),
            route("canary", "2026-02-01T00:00:00Z", canary.clone(), "web"),
            route("canary-twin", "2026-03-01T00:00:00Z", canary, "web"),
        ]),
        services: arcs(vec![web, api]),
        endpointslices: arcs(vec![web_slice, api_slice]),
        ..Default::default()
    };
    let out = build(&with_default_on(), &inputs);
    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.api.80")
    );
    let canary = out.routes.iter().find(|r| r.name == "canary").unwrap();
    assert!(
        canary.parents.iter().any(|p| p
            .problems
            .iter()
            .any(|p| matches!(p, Problem::HeaderMatchOutranksRoute { .. }))),
        "{:?}",
        canary.parents
    );
    assert_eq!(check_on(&out, "demo.api.80"), Some(&DEFAULT));
    assert_eq!(check_on(&out, "demo.web.80"), None);
    assert!(route_problems(&out, "canary").is_empty());
    assert!(route_problems(&out, "canary-twin").is_empty());
    assert_eq!(
        emitted_checks(&out.ir),
        BTreeMap::from([
            ("demo.api.80".to_string(), true),
            ("demo.web.80".to_string(), false),
        ])
    );
}

// ---------------------------------------------------------------------------
// UDP
// ---------------------------------------------------------------------------

fn l4_config(default_on: bool) -> BuildConfig {
    let mut cfg = BuildConfig::default();
    cfg.health_check.enabled = default_on;
    for (name, port, protocol, transport) in [
        ("dns-tcp", 5353, ExposedProtocol::Tcp, "TCP"),
        ("dns-udp", 5354, ExposedProtocol::Udp, "UDP"),
        ("dns-tcp2", 5355, ExposedProtocol::Tcp, "TCP"),
    ] {
        cfg.exposure.push(ExposedPort {
            name: name.to_string(),
            port,
            bind: port,
            protocol,
            transport: Some(transport.to_string()),
            owner: None,
        });
    }
    cfg
}

/// A Service serving 53 over TCP and over UDP: two entries, so two clusters,
/// `demo.<name>.53` for the TCP one, listed first, which TCPRoutes and HTTP
/// routes resolve, and `demo.<name>.53.udp` for the one UDPRoutes resolve.
fn dns_service(name: &str, annotations: &[(&str, &str)]) -> Service {
    let annotations: BTreeMap<&str, &str> = annotations.iter().copied().collect();
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "annotations": annotations },
        "spec": { "ports": [
            { "name": "dns-tcp", "port": 53, "protocol": "TCP", "targetPort": 53 },
            { "name": "dns-udp", "port": 53, "protocol": "UDP", "targetPort": 53 }
        ] }
    }))
}

/// `inputs` with `dns` serving 53 over UDP only: an HTTPRoute to it by number
/// then resolves the entry a UDPRoute routes to, `demo.dns.53`. A TCPRoute
/// resolves a TCP entry alone, and an HTTPRoute names a Service port by
/// number only, so a number the Service exposes over no TCP is its one way
/// onto a UDP routed cluster (an Ingress names the UDP entry instead, see
/// [`naming_the_udp_entry`]).
fn udp_only(mut inputs: Inputs, annotations: &[(&str, &str)]) -> Inputs {
    let annotations: BTreeMap<&str, &str> = annotations.iter().copied().collect();
    inputs.services[0] = Arc::new(from_json(json!({
        "metadata": { "name": "dns", "namespace": "demo", "annotations": annotations },
        "spec": { "ports": [
            { "name": "dns-udp", "port": 53, "protocol": "UDP", "targetPort": 53 }
        ] }
    })));
    inputs
}

/// `inputs` with every Ingress backend naming `dns-udp`, the UDP entry of
/// `dns`'s 53 and the one a UDPRoute to it resolves: `demo.dns.53.udp`.
fn naming_the_udp_entry(mut inputs: Inputs) -> Inputs {
    let ingresses: Vec<Ingress> = inputs
        .ingresses
        .iter()
        .map(|ingress| {
            let mut ingress = (**ingress).clone();
            for rule in ingress.spec.as_mut().unwrap().rules.as_mut().unwrap() {
                for path in &mut rule.http.as_mut().unwrap().paths {
                    let service = path.backend.service.as_mut().unwrap();
                    service.port = Some(from_json(json!({ "name": "dns-udp" })));
                }
            }
            ingress
        })
        .collect();
    inputs.ingresses = arcs(ingresses);
    inputs
}

fn dns_slice(name: &str, ip: &str) -> EndpointSlice {
    from_json(json!({
        "metadata": { "name": format!("{name}-1"), "namespace": "demo",
            "labels": { "kubernetes.io/service-name": name } },
        "addressType": "IPv4",
        "ports": [
            { "name": "dns-tcp", "port": 53, "protocol": "TCP" },
            { "name": "dns-udp", "port": 53, "protocol": "UDP" }
        ],
        "endpoints": [{ "addresses": [ip], "conditions": { "ready": true } }]
    }))
}

/// A TCPRoute or UDPRoute `name` to `service`:53, attached to the listener
/// named `listener`, or to every listener of its kind with `None`.
fn l4_route<T: serde::de::DeserializeOwned>(
    name: &str,
    listener: Option<&str>,
    service: &str,
    created: &str,
) -> T {
    let mut parent = json!({ "name": "gw" });
    if let Some(listener) = listener {
        parent["sectionName"] = json!(listener);
    }
    from_json(json!({
        "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
        "spec": {
            "parentRefs": [parent],
            "rules": [{ "backendRefs": [{ "name": service, "port": 53 }] }]
        }
    }))
}

fn tcp_route(name: &str, listener: Option<&str>, service: &str, created: &str) -> TcpRoute {
    l4_route(name, listener, service, created)
}

fn udp_route(name: &str, listener: Option<&str>, service: &str, created: &str) -> UdpRoute {
    l4_route(name, listener, service, created)
}

/// The Gateway's listeners: an HTTP one, two TCP ones and a UDP one.
fn dns_world(annotations: &[(&str, &str)]) -> Inputs {
    let class: GatewayClass = from_json(json!({
        "metadata": { "name": "sozu" },
        "spec": { "controllerName": "sozu.io/gateway-controller" }
    }));
    let gateway: Gateway = from_json(json!({
        "metadata": { "name": "gw", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu", "listeners": [
            { "name": "http", "protocol": "HTTP", "port": 80 },
            { "name": "dns-tcp", "protocol": "TCP", "port": 5353 },
            { "name": "dns-udp", "protocol": "UDP", "port": 5354 },
            { "name": "dns-tcp2", "protocol": "TCP", "port": 5355 }
        ]}
    }));
    Inputs {
        gateway_classes: arcs(vec![class]),
        gateways: arcs(vec![gateway]),
        services: arcs(vec![
            dns_service("dns", annotations),
            dns_service("other", &[]),
        ]),
        endpointslices: arcs(vec![
            dns_slice("dns", "10.244.0.12"),
            dns_slice("other", "10.244.0.13"),
        ]),
        ..Default::default()
    }
}

const OLD: &str = "2026-01-01T00:00:00Z";
const NEW: &str = "2026-02-01T00:00:00Z";

/// `dns`, with the TCPRoute `dns-tcp` and/or the UDPRoute `dns-udp` routing
/// to it, and an Ingress too when `ingress_too`.
fn dns_inputs(annotations: &[(&str, &str)], tcp: bool, udp: bool, ingress_too: bool) -> Inputs {
    let mut inputs = dns_world(annotations);
    if tcp {
        inputs.tcp_routes = arcs(vec![tcp_route("dns-tcp", Some("dns-tcp"), "dns", OLD)]);
    }
    if udp {
        inputs.udp_routes = arcs(vec![udp_route("dns-udp", Some("dns-udp"), "dns", OLD)]);
    }
    if ingress_too {
        inputs.ingresses = arcs(vec![from_json(json!({
            "metadata": { "name": "dns-over-http", "namespace": "demo" },
            "spec": {
                "ingressClassName": "sozu",
                "rules": [{ "host": "dns.example.com", "http": { "paths": [
                    { "path": "/", "pathType": "Prefix",
                      "backend": { "service": { "name": "dns", "port": { "number": 53 } } } }
                ]}}]
            }
        }))]);
    }
    inputs
}

/// The health-check problems on each parent of the route named `name`.
fn route_problems<'a>(out: &'a BuildOutput, name: &str) -> Vec<&'a Problem> {
    let route = out
        .routes
        .iter()
        .find(|r| r.name == name)
        .unwrap_or_else(|| panic!("no route {name}"));
    route
        .parents
        .iter()
        .flat_map(|p| health_problems(&p.problems))
        .collect()
}

/// The check on cluster `id`.
fn check_on<'a>(out: &'a BuildOutput, id: &str) -> Option<&'a ir::HealthCheck> {
    out.ir
        .clusters
        .iter()
        .find(|c| c.id == id)
        .unwrap_or_else(|| panic!("no cluster {id}: {:?}", out.ir.clusters))
        .health_check
        .as_ref()
}

#[test]
fn a_tcp_route_keeps_its_check() {
    let out = build(&l4_config(true), &dns_inputs(&[], true, false, false));
    assert_eq!(check_on(&out, "demo.dns.53"), Some(&DEFAULT));
    assert!(route_problems(&out, "dns-tcp").is_empty());
}

#[test]
fn a_tcp_route_and_a_udp_route_to_one_number_keep_their_own_clusters() {
    // The TCPRoute resolves the TCP entry and the UDPRoute the UDP one: the
    // UDP cluster runs no check, and takes none away from the TCP one.
    for (default_on, annotations) in [
        (true, &[][..]),
        (false, &[("sozu.io/health-check", "tcp")][..]),
    ] {
        let out = build(
            &l4_config(default_on),
            &dns_inputs(annotations, true, true, false),
        );
        let clusters: BTreeMap<ir::L4Protocol, &str> = out
            .ir
            .l4_frontends
            .iter()
            .map(|f| (f.protocol, f.cluster_id.as_str()))
            .collect();
        assert_eq!(
            clusters,
            BTreeMap::from([
                (ir::L4Protocol::Tcp, "demo.dns.53"),
                (ir::L4Protocol::Udp, "demo.dns.53.udp"),
            ])
        );
        assert_eq!(check_on(&out, "demo.dns.53"), Some(&DEFAULT));
        assert_eq!(check_on(&out, "demo.dns.53.udp"), None);
        assert_eq!(
            emitted_checks(&out.ir),
            BTreeMap::from([
                ("demo.dns.53".to_string(), true),
                ("demo.dns.53.udp".to_string(), false),
            ])
        );
        assert!(route_problems(&out, "dns-tcp").is_empty());

        // Told only when its Service asked for the check itself.
        let udp = route_problems(&out, "dns-udp");
        if default_on {
            assert!(udp.is_empty(), "{udp:?}");
        } else {
            assert_eq!(udp.len(), 1, "{udp:?}");
            assert!(udp[0].to_string().contains("UDP traffic"), "{}", udp[0]);
        }
        for route in &out.routes {
            assert!(route.parents[0].accepted && route.parents[0].resolved_refs);
        }
    }
}

#[test]
fn a_udp_route_to_the_twin_entry_changes_nothing_on_the_tcp_cluster() {
    let tcp_cluster = |udp: bool| {
        let out = build(&l4_config(true), &dns_inputs(&[], true, udp, false));
        out.ir
            .clusters
            .iter()
            .find(|c| c.id == "demo.dns.53")
            .cloned()
            .expect("the TCP entry's cluster")
    };
    assert_eq!(tcp_cluster(true), tcp_cluster(false));
    assert_eq!(tcp_cluster(true).health_check, Some(DEFAULT));
}

#[test]
fn a_udp_route_that_loses_its_socket_takes_no_check_away() {
    // The Ingress names `dns`'s UDP entry, so it shares the UDP entry's
    // cluster. `other-udp` holds the UDP socket (older); `dns-udp` loses it,
    // so no UDP frontend names that cluster and the Ingress keeps the check.
    let mut inputs = naming_the_udp_entry(dns_inputs(&[], false, false, true));
    inputs.udp_routes = arcs(vec![
        udp_route("other-udp", Some("dns-udp"), "other", OLD),
        udp_route("dns-udp", Some("dns-udp"), "dns", NEW),
    ]);
    let out = build(&l4_config(true), &inputs);
    assert_eq!(out.ir.l4_frontends.len(), 1);
    assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.other.53.udp");
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.dns.53.udp")
    );
    assert_eq!(check_on(&out, "demo.dns.53.udp"), Some(&DEFAULT));
    assert!(health_problems(&out.results[0].problems).is_empty());
    assert!(route_problems(&out, "dns-udp").is_empty());
    assert_eq!(check_on(&out, "demo.other.53.udp"), None);
}

#[test]
fn a_udp_route_that_loses_its_socket_leaves_its_cluster_unchecked() {
    // `dns-udp` is the only route to `dns` and loses the UDP socket to the
    // older `other-udp`: no frontend names `demo.dns.53.udp`, so no UDP
    // frontend makes it a UDP cluster either. With a check left on it, the
    // translator would send a TCP-mode `AddCluster` and every worker would
    // TCP-probe backends that only ever serve datagrams.
    for (default_on, annotations) in [
        (true, &[][..]),
        (false, &[("sozu.io/health-check", "tcp")][..]),
    ] {
        let mut inputs = dns_world(annotations);
        inputs.udp_routes = arcs(vec![
            udp_route("other-udp", Some("dns-udp"), "other", OLD),
            udp_route("dns-udp", Some("dns-udp"), "dns", NEW),
        ]);
        let out = build(&l4_config(default_on), &inputs);
        assert_eq!(out.ir.l4_frontends.len(), 1);
        assert_eq!(out.ir.l4_frontends[0].cluster_id, "demo.other.53.udp");
        assert_eq!(check_on(&out, "demo.dns.53.udp"), None);
        assert_eq!(check_on(&out, "demo.other.53.udp"), None);
        assert!(
            emitted_checks(&out.ir).values().all(|checked| !checked),
            "{:?}",
            emitted_checks(&out.ir)
        );
        // It routes nothing, so it is told about its socket, not a check.
        assert!(route_problems(&out, "dns-udp").is_empty());
    }
}

#[test]
fn tcp_routes_beside_a_udp_route_to_the_twin_entry_are_never_told() {
    // `dns-tcp-dup` claims `dns-tcp`'s socket for the same Service — a benign
    // duplicate that never wins a socket of its own — and `dns-tcp-both`
    // attaches to both TCP listeners through one parentRef without
    // sectionName. None of them reaches the UDP entry's cluster.
    let mut inputs = dns_world(&[]);
    inputs.tcp_routes = arcs(vec![
        tcp_route("dns-tcp", Some("dns-tcp"), "dns", OLD),
        tcp_route("dns-tcp-dup", Some("dns-tcp"), "dns", NEW),
        tcp_route("dns-tcp-both", None, "dns", NEW),
    ]);
    inputs.udp_routes = arcs(vec![udp_route("dns-udp", Some("dns-udp"), "dns", OLD)]);
    let out = build(&l4_config(true), &inputs);
    assert_eq!(check_on(&out, "demo.dns.53"), Some(&DEFAULT));
    for name in ["dns-tcp", "dns-tcp-dup", "dns-tcp-both", "dns-udp"] {
        assert!(route_problems(&out, name).is_empty(), "{name}");
    }
}

/// The one health-check problem on the Ingress or HTTPRoute that lost its
/// check to `UDPRoute demo/dns-udp`.
fn assert_told_once_about_dns_udp(problems: Vec<&Problem>) {
    assert_eq!(problems.len(), 1, "{problems:?}");
    let Problem::HealthCheckNotApplied { service, reason } = problems[0] else {
        panic!("{problems:?}");
    };
    assert_eq!(service, "demo/dns");
    assert!(reason.contains("UDPRoute demo/dns-udp"), "{reason}");
}

#[test]
fn an_ingress_sharing_the_udp_entry_with_a_udp_route_is_told_and_so_is_the_udp_route() {
    for (default_on, annotations) in [
        (true, &[][..]),
        (false, &[("sozu.io/health-check", "tcp")][..]),
    ] {
        let mut inputs = naming_the_udp_entry(dns_inputs(annotations, false, true, true));
        // Two hosts, and a second path on one: three frontends of one owner,
        // one problem.
        let mut ingress = (*inputs.ingresses[0]).clone();
        let spec = ingress.spec.as_mut().unwrap();
        let mut rules = spec.rules.clone().unwrap();
        let mut second = rules[0].clone();
        second.host = Some("dns2.example.com".to_string());
        let http = rules[0].http.as_mut().unwrap();
        let mut path = http.paths[0].clone();
        path.path = Some("/resolve".to_string());
        http.paths.push(path);
        rules.push(second);
        spec.rules = Some(rules);
        inputs.ingresses = arcs(vec![ingress]);

        let out = build(&l4_config(default_on), &inputs);
        assert_eq!(out.ir.frontends.len(), 3, "{:?}", out.ir.frontends);
        assert!(out
            .ir
            .frontends
            .iter()
            .all(|f| f.cluster_id.as_deref() == Some("demo.dns.53.udp")));
        assert_eq!(check_on(&out, "demo.dns.53.udp"), None);
        assert_eq!(route_problems(&out, "dns-udp").len(), 1);
        assert_eq!(out.results.len(), 1);
        assert_told_once_about_dns_udp(health_problems(&out.results[0].problems));
    }

    // Off: nothing lost, nothing said.
    let out = build(
        &l4_config(true),
        &naming_the_udp_entry(dns_inputs(
            &[("sozu.io/health-check", "off")],
            false,
            true,
            true,
        )),
    );
    assert!(health_problems(&out.results[0].problems).is_empty());
    assert!(route_problems(&out, "dns-udp").is_empty());

    // By number, the Ingress resolves the TCP entry and keeps its check.
    let out = build(&l4_config(true), &dns_inputs(&[], false, true, true));
    assert_eq!(
        out.ir.frontends[0].cluster_id.as_deref(),
        Some("demo.dns.53")
    );
    assert_eq!(check_on(&out, "demo.dns.53"), Some(&DEFAULT));
    assert!(health_problems(&out.results[0].problems).is_empty());
    assert!(route_problems(&out, "dns-udp").is_empty());
}

#[test]
fn an_http_route_sharing_the_udp_entry_with_a_udp_route_is_told_and_so_is_the_udp_route() {
    let mut inputs = udp_only(dns_inputs(&[], false, true, false), &[]);
    // Two rules to the same Service: two frontends of one parent, one problem.
    inputs.http_routes = arcs(vec![from_json::<HttpRoute>(json!({
        "metadata": { "name": "dns-over-http", "namespace": "demo" },
        "spec": {
            "parentRefs": [{ "name": "gw", "sectionName": "http" }],
            "rules": [
                { "matches": [{ "path": { "type": "PathPrefix", "value": "/a" } }],
                  "backendRefs": [{ "name": "dns", "port": 53 }] },
                { "matches": [{ "path": { "type": "PathPrefix", "value": "/b" } }],
                  "backendRefs": [{ "name": "dns", "port": 53 }] }
            ]
        }
    }))]);
    let out = build(&l4_config(true), &inputs);
    assert_eq!(out.ir.frontends.len(), 2, "{:?}", out.routes);
    assert_eq!(check_on(&out, "demo.dns.53"), None);
    assert_eq!(route_problems(&out, "dns-udp").len(), 1);
    assert_told_once_about_dns_udp(route_problems(&out, "dns-over-http"));
    // Reported, not refused: the route still reads healthy.
    let parent = &out
        .routes
        .iter()
        .find(|r| r.name == "dns-over-http")
        .unwrap()
        .parents[0];
    assert!(parent.accepted && parent.resolved_refs, "{parent:?}");
}

#[test]
fn identical_ingresses_sharing_a_udp_routed_cluster_are_each_told() {
    // Two Ingresses asking for the identical host and path on the same Service
    // port: one route key, one effect, so arbitration keeps the older one's
    // frontend and folds the other in without a collision — both still route,
    // both through the cluster the UDPRoute strips of its check.
    let mut inputs = naming_the_udp_entry(dns_inputs(&[], false, true, true));
    let older = (*inputs.ingresses[0]).clone();
    let mut newer = older.clone();
    newer.metadata.name = Some("dns-over-http-dup".to_string());
    newer.metadata.creation_timestamp = Some(from_json(json!(NEW)));
    let mut older = older;
    older.metadata.creation_timestamp = Some(from_json(json!(OLD)));
    inputs.ingresses = arcs(vec![newer, older]);

    let out = build(&l4_config(true), &inputs);
    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert_eq!(check_on(&out, "demo.dns.53.udp"), None);
    assert_eq!(out.results.len(), 2);
    for result in &out.results {
        assert!(
            !result
                .problems
                .iter()
                .any(|p| matches!(p, Problem::RouteCollision { .. })),
            "{}: a benign duplicate, not a collision: {:?}",
            result.name,
            result.problems
        );
        assert_told_once_about_dns_udp(health_problems(&result.problems));
    }
    assert_eq!(route_problems(&out, "dns-udp").len(), 1);
}

#[test]
fn identical_http_route_parents_sharing_a_udp_routed_cluster_are_each_told() {
    // `dns-over-http` attaches to the HTTP listeners of two Gateways, which
    // share the static HTTP listener: two parents emitting the identical
    // frontend. `dns-over-http-dup`, a second route asking for the same thing,
    // folds in the same way. One frontend is kept; every parent routes
    // through it, so every parent is told — once, whatever its rule count.
    let mut inputs = udp_only(dns_inputs(&[], false, true, false), &[]);
    let mut gateways: Vec<Gateway> = inputs.gateways.iter().map(|g| (**g).clone()).collect();
    gateways.push(from_json(json!({
        "metadata": { "name": "gw2", "namespace": "demo" },
        "spec": { "gatewayClassName": "sozu",
            "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
    })));
    inputs.gateways = arcs(gateways);
    let http_route = |name: &str, created: &str| -> HttpRoute {
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo", "creationTimestamp": created },
            "spec": {
                "parentRefs": [
                    { "name": "gw", "sectionName": "http" },
                    { "name": "gw2", "sectionName": "http" }
                ],
                "hostnames": ["dns.example.com"],
                "rules": [{ "backendRefs": [{ "name": "dns", "port": 53 }] }]
            }
        }))
    };
    inputs.http_routes = arcs(vec![
        http_route("dns-over-http-dup", NEW),
        http_route("dns-over-http", OLD),
    ]);

    let out = build(&l4_config(true), &inputs);
    assert_eq!(out.ir.frontends.len(), 1, "{:?}", out.ir.frontends);
    assert_eq!(check_on(&out, "demo.dns.53"), None);
    let told: Vec<(&str, Vec<usize>)> = ["dns-over-http", "dns-over-http-dup"]
        .into_iter()
        .map(|name| {
            let route = out.routes.iter().find(|r| r.name == name).unwrap();
            let counts = route
                .parents
                .iter()
                .map(|p| health_problems(&p.problems).len())
                .collect();
            (name, counts)
        })
        .collect();
    assert_eq!(
        told,
        [
            ("dns-over-http", vec![1, 1]),
            ("dns-over-http-dup", vec![1, 1])
        ],
        "health-check problems per parent"
    );
    for route in out.routes.iter().filter(|r| r.name != "dns-udp") {
        for parent in &route.parents {
            assert!(
                parent.accepted && parent.resolved_refs,
                "{}: a benign duplicate stays accepted: {parent:?}",
                route.name
            );
            assert_told_once_about_dns_udp(health_problems(&parent.problems));
        }
    }
    assert_eq!(route_problems(&out, "dns-udp").len(), 1);
}

#[test]
fn a_udp_only_service_is_reported_only_when_it_asks_for_a_check() {
    // The default never applied to datagrams: nothing to report.
    let out = build(
        &l4_config(true),
        &udp_only(dns_inputs(&[], false, true, false), &[]),
    );
    assert_eq!(check_on(&out, "demo.dns.53"), None);
    assert!(route_problems(&out, "dns-udp").is_empty());

    // The Service asked for one itself: say it is not running.
    let tcp = &[("sozu.io/health-check", "tcp")][..];
    let out = build(
        &l4_config(false),
        &udp_only(dns_inputs(tcp, false, true, false), tcp),
    );
    assert_eq!(check_on(&out, "demo.dns.53"), None);
    let udp = route_problems(&out, "dns-udp");
    assert_eq!(udp.len(), 1, "{udp:?}");
    assert!(udp[0].to_string().contains("UDP traffic"), "{}", udp[0]);

    // Off, nothing lost, nothing said.
    let out = build(
        &l4_config(true),
        &dns_inputs(&[("sozu.io/health-check", "off")], true, true, false),
    );
    assert_eq!(check_on(&out, "demo.dns.53"), None);
    assert_eq!(check_on(&out, "demo.dns.53.udp"), None);
    assert!(route_problems(&out, "dns-tcp").is_empty());
    assert!(route_problems(&out, "dns-udp").is_empty());
}

#[test]
fn a_udp_route_is_not_told_of_a_check_its_ignored_annotation_asked_for() {
    // The check on a UDP cluster is lost either way, but once annotations are
    // ignored the Service asked for none: only the default did, which never
    // applied to datagrams. The one report left is about the annotation.
    let tcp = &[("sozu.io/health-check", "tcp")][..];
    let inputs = udp_only(dns_inputs(tcp, false, true, false), tcp);
    for default_on in [false, true] {
        let out = build(&ignoring_annotations(l4_config(default_on)), &inputs);
        assert_eq!(check_on(&out, "demo.dns.53"), None);
        assert_eq!(
            route_problems(&out, "dns-udp"),
            vec![&annotations_ignored("demo/dns")],
            "default on: {default_on}"
        );
    }
}

#[test]
fn ignored_annotations_are_reported_on_every_route_kind_and_change_no_condition() {
    // An HTTPRoute and a TCPRoute share the port's own cluster, a GRPCRoute
    // reaches the port through its HTTP/2 variant.
    fn route<T: serde::de::DeserializeOwned>(name: &str) -> T {
        from_json(json!({
            "metadata": { "name": name, "namespace": "demo", "creationTimestamp": OLD },
            "spec": {
                "parentRefs": [{ "name": "gw", "sectionName": "http" }],
                "hostnames": [format!("{name}.example.com")],
                "rules": [{ "backendRefs": [{ "name": "dns", "port": 53 }] }]
            }
        }))
    }
    let inputs = |annotations: &[(&str, &str)]| {
        let mut inputs = dns_inputs(annotations, true, false, false);
        inputs.http_routes = arcs(vec![route::<HttpRoute>("http")]);
        inputs.grpc_routes = arcs(vec![route::<GrpcRoute>("grpc")]);
        inputs
    };
    for default_on in [false, true] {
        let mut cfg = ignoring_annotations(l4_config(default_on));
        cfg.h2c_prior_knowledge = true;
        let plain = build(&cfg, &inputs(&[]));
        for value in ["tcp", "off", "http"] {
            let context = format!("{value:?}, default on: {default_on}");
            let out = build(&cfg, &inputs(&[("sozu.io/health-check", value)]));
            assert_eq!(out.ir, plain.ir, "{context}");
            for cluster in ["demo.dns.53", "demo.dns.53.h2c"] {
                assert_eq!(
                    check_on(&out, cluster),
                    default_on.then_some(&DEFAULT),
                    "{cluster}, {context}"
                );
            }
            for name in ["http", "grpc", "dns-tcp"] {
                assert!(route_problems(&plain, name).is_empty(), "{name}");
                assert_eq!(
                    route_problems(&out, name),
                    vec![&annotations_ignored("demo/dns")],
                    "{name}, {context}"
                );
                let route = out.routes.iter().find(|r| r.name == name).unwrap();
                let parent = &route.parents[0];
                assert!(
                    parent.accepted && parent.resolved_refs,
                    "{name}, {context}: {parent:?}"
                );
            }
        }
    }
}
