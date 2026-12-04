//! HTTPRoute `retry` joined the standard channel in v1.7.0. Before these types
//! were generated from it the field was dropped at decode time, so a route
//! asking for retries read exactly like one that did not, and the builder had
//! nothing to report. These tests pin that every field now reaches it.

use sozu_gw_gateway_api::HttpRoute;

fn route_with_rule(rule: serde_json::Value) -> HttpRoute {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
        "metadata": { "name": "r", "namespace": "demo" },
        "spec": { "rules": [rule] }
    }))
    .expect("must parse")
}

#[test]
fn every_retry_field_is_decoded() {
    let route = route_with_rule(serde_json::json!({
        "retry": { "codes": [500, 503], "attempts": 0, "backoff": "100ms" },
        "backendRefs": [{ "name": "web", "port": 80 }]
    }));
    let rules = route.spec.rules.expect("one rule");
    let retry = rules[0].retry.as_ref().expect("retry is kept");
    assert_eq!(retry.codes.as_deref(), Some(&[500, 503][..]));
    assert_eq!(retry.attempts, Some(0), "an explicit zero is not unset");
    assert_eq!(retry.backoff.as_deref(), Some("100ms"));
}

#[test]
fn a_rule_without_retry_reads_none() {
    let route = route_with_rule(serde_json::json!({
        "backendRefs": [{ "name": "web", "port": 80 }]
    }));
    let rules = route.spec.rules.expect("one rule");
    assert!(rules[0].retry.is_none());
}
