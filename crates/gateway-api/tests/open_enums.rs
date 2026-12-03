//! Kubernetes API enums are open: a newer CRD may carry members generated
//! before they existed. A closed Rust enum makes the *whole list page* fail to
//! deserialize, which hides every object of that kind from the controller — the
//! reflector store never syncs and the process exits. These tests pin the
//! catch-all that `scripts/add-unknown-variants.py` adds after generation.

use sozu_gw_gateway_api::httproute::HttpRouteRulesFiltersType;
use sozu_gw_gateway_api::HttpRoute;

fn route_with_filter(kind: &str) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
        "metadata": { "name": "r", "namespace": "demo" },
        "spec": { "rules": [{ "filters": [{ "type": kind }] }] }
    })
}

#[test]
fn a_filter_type_from_a_newer_crd_deserialises_as_unknown() {
    // Deliberately a value no Gateway API release defines: the point is the
    // mechanism, not any one member. Naming a real future member would make
    // this test expire the day the types are regenerated past it — which is
    // exactly what happened when `CORS` landed in v1.6.1.
    let route: HttpRoute =
        serde_json::from_value(route_with_filter("AFilterFromAFutureRelease")).expect("must parse");
    let rules = route.spec.rules.expect("one rule");
    let filters = rules[0].filters.as_ref().expect("one filter");
    assert!(matches!(
        filters[0].r#type,
        HttpRouteRulesFiltersType::Unknown
    ));
}

#[test]
fn one_unknown_member_does_not_hide_the_whole_page() {
    // This is the failure that matters: the reflector decodes a list, not one
    // object, so a single unparseable item used to take every route with it.
    // `CORS` was the real-world instance — it landed in v1.6.1 while the types
    // were generated from v1.2.1.
    let page = serde_json::json!({
        "apiVersion": "v1", "kind": "List",
        "items": [
            { "apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
              "metadata": { "name": "healthy", "namespace": "demo" },
              "spec": { "rules": [{ "backendRefs": [{ "name": "web", "port": 80 }] }] } },
            route_with_filter("AFilterFromAFutureRelease"),
        ]
    });
    let list: kube::core::ObjectList<HttpRoute> =
        serde_json::from_value(page).expect("the page must still decode");
    assert_eq!(
        list.items.len(),
        2,
        "the healthy route survives its neighbour"
    );
}

#[test]
fn known_members_are_unaffected() {
    let route: HttpRoute =
        serde_json::from_value(route_with_filter("RequestRedirect")).expect("must parse");
    let rules = route.spec.rules.expect("one rule");
    let filters = rules[0].filters.as_ref().expect("one filter");
    assert!(matches!(
        filters[0].r#type,
        HttpRouteRulesFiltersType::RequestRedirect
    ));
}

/// ListenerSet's enums get the same post-processing as the other kinds': a
/// page carrying a member no release defines, under the CRD's `Pending` status
/// defaults, must still decode whole.
#[test]
fn a_listener_set_page_survives_an_unknown_member() {
    use sozu_gw_gateway_api::listenerset::{
        ListenerSetListenersAllowedRoutesNamespacesFrom, ListenerSetListenersTlsMode,
    };
    use sozu_gw_gateway_api::ListenerSet;
    let pending = |kind: &str| {
        serde_json::json!({ "type": kind, "status": "Unknown", "reason": "Pending",
            "message": "Waiting for controller", "lastTransitionTime": "1970-01-01T00:00:00Z" })
    };
    let page = serde_json::json!({
        "apiVersion": "v1", "kind": "List",
        "items": [{
            "apiVersion": "gateway.networking.k8s.io/v1", "kind": "ListenerSet",
            "metadata": { "name": "ls", "namespace": "demo" },
            "spec": {
                "parentRef": { "name": "gw" },
                "listeners": [{
                    "name": "a", "port": 443, "protocol": "HTTPS",
                    "tls": { "mode": "AModeFromAFutureRelease" },
                    "allowedRoutes": { "namespaces": { "from": "AFromOfAFutureRelease" } }
                }]
            },
            "status": { "conditions": [pending("Accepted"), pending("Programmed")] }
        }]
    });
    let list: kube::core::ObjectList<ListenerSet> =
        serde_json::from_value(page).expect("the page must still decode");
    let listener = &list.items[0].spec.listeners[0];
    assert!(matches!(
        listener.tls.as_ref().and_then(|t| t.mode.as_ref()),
        Some(ListenerSetListenersTlsMode::Unknown)
    ));
    assert!(matches!(
        listener
            .allowed_routes
            .as_ref()
            .and_then(|r| r.namespaces.as_ref())
            .and_then(|n| n.from.as_ref()),
        Some(ListenerSetListenersAllowedRoutesNamespacesFrom::Unknown)
    ));
}

#[test]
fn grpc_route_enums_are_open_too() {
    // GRPCRoute's enums take the same post-processing as the other kinds': a
    // filter type or a method match type from a newer CRD must land on
    // `Unknown`, not fail the page.
    use sozu_gw_gateway_api::grpcroute::{
        GrpcRouteRulesFiltersType, GrpcRouteRulesMatchesMethodType,
    };
    use sozu_gw_gateway_api::GrpcRoute;
    let route: GrpcRoute = serde_json::from_value(serde_json::json!({
        "apiVersion": "gateway.networking.k8s.io/v1", "kind": "GRPCRoute",
        "metadata": { "name": "r", "namespace": "demo" },
        "spec": { "rules": [{
            "filters": [{ "type": "AFilterFromAFutureRelease" }],
            "matches": [{ "method": { "type": "AMatchFromAFutureRelease", "service": "s" } }]
        }] }
    }))
    .expect("must parse");
    let rules = route.spec.rules.expect("one rule");
    assert!(matches!(
        rules[0].filters.as_ref().expect("one filter")[0].r#type,
        GrpcRouteRulesFiltersType::Unknown
    ));
    let method = rules[0].matches.as_ref().expect("one match")[0]
        .method
        .as_ref()
        .expect("a method match");
    assert!(matches!(
        method.r#type,
        Some(GrpcRouteRulesMatchesMethodType::Unknown)
    ));
}
