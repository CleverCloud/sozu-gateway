//! ListenerSets: refused, with the reason the Gateway API asks for.
//!
//! A ListenerSet (GEP-1713, `v1` in the standard channel since Gateway API
//! v1.5) adds listeners to a Gateway whose `spec.allowedListeners` admits it.
//! This controller attaches none: a Gateway serves only the listeners it
//! declares itself. It still owes every ListenerSet naming one of its Gateways
//! an answer — the Gateway API requires `Accepted` and `Programmed` on every
//! ListenerSet, and one left without them reads to its author as an
//! attachment still pending:
//!
//! - **`NotAllowed`** when the Gateway does not admit it: `from: None` (the
//!   default, and what a Gateway without the field means), `Same` from another
//!   namespace, a `Selector` that does not select its namespace. A selector
//!   this build cannot evaluate, or a `from` it does not know, admits nothing:
//!   it fails closed, as for routes.
//! - **`ListenersNotValid`** when the Gateway admits it, the reason GEP-1713
//!   gives for listeners "using an unsupported feature". Each listener is
//!   refused in `status.listeners` with `TooManyListeners`, the reason the GEP
//!   sets aside for an implementation rejecting ListenerSet listeners: here a
//!   Gateway takes none.
//!
//! Nothing here reaches the IR, so no ListenerSet can change what Sōzu serves.
//! The parent Gateway's conditions are left alone, as GEP-1713 asks; the
//! status writer reports its `status.attachedListenerSets` as 0, the count.
//!
//! A refusal tells the ListenerSet's author which rule refused it (the `from`
//! value) in terms of namespaces they already know (the Gateway's, which their
//! `parentRef` names, and their own), never the selector's content: GEP-1713
//! asks an implementation to be careful with what a child learns of its
//! parent. What is wrong with the Gateway's selector goes to the Gateway.
//!
//! Unlike routing, the answer does not depend on which data plane serves the
//! Gateway, so it is computed apart from [`crate::build`], over every Gateway
//! of our class: one controller instance answers them all (see the status
//! writer), including where each Gateway has a data plane of its own.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use sozu_gw_gateway_api::gateway::GatewayAllowedListenersNamespacesFrom as ListenersFrom;
use sozu_gw_gateway_api::Gateway;

use crate::selector::NamespaceSelector;
use crate::{meta_nn, BuildConfig, Inputs, Problem};

const GW_GROUP: &str = "gateway.networking.k8s.io";

/// Why a ListenerSet is refused, which is its `Accepted` and `Programmed`
/// reason alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ListenerSetRefusal {
    /// The parent Gateway's `allowedListeners` does not admit it.
    NotAllowed,
    /// Admitted, but this controller attaches no ListenerSet listener.
    ListenersNotValid,
}

impl ListenerSetRefusal {
    /// Every refusal, which the status writer needs to tell one of its own.
    pub const ALL: [Self; 2] = [Self::NotAllowed, Self::ListenersNotValid];

    /// The condition reason, as the Gateway API spells it.
    pub fn reason(self) -> &'static str {
        match self {
            ListenerSetRefusal::NotAllowed => "NotAllowed",
            ListenerSetRefusal::ListenersNotValid => "ListenersNotValid",
        }
    }
}

/// Status of one ListenerSet whose `parentRef` is a Gateway we own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ListenerSetResult {
    pub namespace: String,
    pub name: String,
    /// `metadata.uid` of the source ListenerSet (see `IngressResult::uid`).
    pub uid: Option<String>,
    /// The `metadata.generation` this result was computed from. A status
    /// write must not claim to have observed a newer spec.
    pub generation: Option<i64>,
    pub refusal: ListenerSetRefusal,
    /// The listeners to refuse one by one in `status.listeners`, by name, in
    /// spec order: every listener under `ListenersNotValid`, which summarises
    /// them, and none under `NotAllowed`, which is about the whole set.
    pub listeners: Vec<String>,
    /// The one problem saying why, for the condition messages and the Event.
    pub problems: Vec<Problem>,
}

/// What the Gateway itself is told about its `allowedListeners`: nothing when
/// it asks for no ListenerSet (`from: None`, spelled or defaulted, asks for
/// exactly what is done), `AllowedListenersUnsupported` otherwise, carrying
/// why its selector cannot be evaluated when that is so. That detail is the
/// Gateway owner's to fix, and it stays off the ListenerSets it refuses.
pub(crate) fn gateway_problem(gw: &Gateway) -> Option<Problem> {
    match listeners_from(gw) {
        None | Some(ListenersFrom::None) => None,
        Some(ListenersFrom::Selector) => Some(Problem::AllowedListenersUnsupported {
            selector_unevaluable: listeners_selector(gw).unevaluable().map(str::to_string),
        }),
        Some(_) => Some(Problem::AllowedListenersUnsupported {
            selector_unevaluable: None,
        }),
    }
}

fn listeners_from(gw: &Gateway) -> Option<&ListenersFrom> {
    gw.spec
        .allowed_listeners
        .as_ref()
        .and_then(|a| a.namespaces.as_ref())
        .and_then(|n| n.from.as_ref())
}

fn listeners_selector(gw: &Gateway) -> NamespaceSelector {
    NamespaceSelector::parse_allowed_listeners(
        gw.spec
            .allowed_listeners
            .as_ref()
            .and_then(|a| a.namespaces.as_ref())
            .and_then(|n| n.selector.as_ref()),
    )
}

/// Namespace name -> its labels, for a `Selector`.
type NamespaceLabels<'a> = BTreeMap<&'a str, &'a BTreeMap<String, String>>;

/// The labels of a namespace that has none.
static NO_LABELS: BTreeMap<String, String> = BTreeMap::new();

/// Does the Gateway (in `gw_ns`) admit a ListenerSet from `ls_ns`? `Err`
/// carries why not, in the terms of the Gateway's own spec.
fn admission(
    gw: &Gateway,
    gw_ns: &str,
    ls_ns: &str,
    namespaces: &NamespaceLabels,
) -> Result<(), String> {
    match listeners_from(gw) {
        None | Some(ListenersFrom::None) => Err(
            "its spec.allowedListeners admits no ListenerSet (namespaces.from: None, the default)"
                .to_string(),
        ),
        Some(ListenersFrom::All) => Ok(()),
        Some(ListenersFrom::Same) if ls_ns == gw_ns => Ok(()),
        Some(ListenersFrom::Same) => Err(format!(
            "its spec.allowedListeners admits ListenerSets from namespace {gw_ns} only"
        )),
        Some(ListenersFrom::Selector) => {
            let selector = listeners_selector(gw);
            if selector.unevaluable().is_some() {
                // Why is the Gateway's business (`gateway_problem`).
                return Err(
                    "its spec.allowedListeners selector cannot be evaluated, so it admits no \
                     ListenerSet"
                        .to_string(),
                );
            }
            // A namespace missing from the cache cannot be matched: the same
            // fail-closed answer as for a route, only reachable before sync.
            if namespaces
                .get(ls_ns)
                .is_some_and(|labels| selector.matches(labels))
            {
                Ok(())
            } else {
                Err(format!(
                    "its spec.allowedListeners selector does not select namespace {ls_ns}"
                ))
            }
        }
        Some(ListenersFrom::Unknown) => Err(
            "its spec.allowedListeners.namespaces.from holds a value this controller does not \
             know, so it admits no ListenerSet"
                .to_string(),
        ),
    }
}

/// Refuse every ListenerSet whose `parentRef` is a Gateway of a class this
/// controller runs (`cfg.controller_name`), among all of `inputs.gateways`,
/// with the reason its Gateway calls for. A ListenerSet naming any other
/// Gateway, or something that is no Gateway, is not ours to answer.
///
/// Fed the Gateways before any instance scope narrows them: which data plane
/// serves a Gateway, if any yet, changes nothing to the answer.
pub fn build_listener_sets(cfg: &BuildConfig, inputs: &Inputs) -> Vec<ListenerSetResult> {
    if inputs.listener_sets.is_empty() {
        return Vec::new();
    }
    // The classes, then the Gateways, `crate::gateway` builds a result for.
    let classes: BTreeSet<&str> = inputs
        .gateway_classes
        .iter()
        .filter(|gc| gc.spec.controller_name == cfg.controller_name)
        .filter_map(|gc| gc.metadata.name.as_deref())
        .collect();
    let specs: BTreeMap<(String, String), &Gateway> = inputs
        .gateways
        .iter()
        .filter(|gw| classes.contains(gw.spec.gateway_class_name.as_str()))
        .map(|gw| {
            (
                meta_nn(&gw.metadata.namespace, &gw.metadata.name),
                gw.as_ref(),
            )
        })
        .collect();
    // A namespace missing here cannot be selected (`admission`).
    let namespaces: NamespaceLabels = inputs
        .namespaces
        .iter()
        .filter_map(|ns| {
            let labels = ns.metadata.labels.as_ref().unwrap_or(&NO_LABELS);
            Some((ns.metadata.name.as_deref()?, labels))
        })
        .collect();

    let mut results = Vec::new();
    for ls in &inputs.listener_sets {
        let (namespace, name) = meta_nn(&ls.metadata.namespace, &ls.metadata.name);
        let parent = &ls.spec.parent_ref;
        let is_gateway = parent.group.as_deref().unwrap_or(GW_GROUP) == GW_GROUP
            && parent.kind.as_deref().unwrap_or("Gateway") == "Gateway";
        if !is_gateway {
            continue;
        }
        let gw_ns = parent
            .namespace
            .clone()
            .unwrap_or_else(|| namespace.clone());
        let Some(gw) = specs.get(&(gw_ns.clone(), parent.name.clone())) else {
            continue;
        };
        let gateway = format!("{gw_ns}/{}", parent.name);
        let (refusal, problem, listeners) = match admission(gw, &gw_ns, &namespace, &namespaces) {
            Err(reason) => (
                ListenerSetRefusal::NotAllowed,
                Problem::ListenerSetNotAllowed { gateway, reason },
                Vec::new(),
            ),
            Ok(()) => {
                // `status.listeners` is a map keyed by name: a duplicate would
                // get every status write refused. The CRD rules them out; this
                // keeps a hand-crafted object from wedging its own status.
                let mut seen = BTreeSet::new();
                let names = ls
                    .spec
                    .listeners
                    .iter()
                    .filter(|l| seen.insert(l.name.as_str()))
                    .map(|l| l.name.clone())
                    .collect();
                (
                    ListenerSetRefusal::ListenersNotValid,
                    Problem::ListenerSetUnsupported { gateway },
                    names,
                )
            }
        };
        results.push(ListenerSetResult {
            namespace,
            name,
            uid: crate::obj_uid(&ls.metadata),
            generation: ls.metadata.generation,
            refusal,
            listeners,
            problems: vec![problem],
        });
    }
    results.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{build, BuildConfig};
    use serde_json::{json, Value};
    use std::sync::Arc;

    fn object<T: serde::de::DeserializeOwned>(v: Value) -> Arc<T> {
        Arc::new(serde_json::from_value(v).expect("valid object"))
    }

    fn gateway(namespace: &str, name: &str, allowed: Option<Value>) -> Value {
        let mut spec = json!({
            "gatewayClassName": "sozu",
            "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }]
        });
        if let Some(allowed) = allowed {
            spec["allowedListeners"] = allowed;
        }
        json!({ "metadata": { "namespace": namespace, "name": name }, "spec": spec })
    }

    fn listener_set(namespace: &str, name: &str, parent: Value) -> Value {
        json!({
            "metadata": { "namespace": namespace, "name": name, "generation": 3, "uid": "u-1" },
            "spec": {
                "parentRef": parent,
                "listeners": [
                    { "name": "a", "protocol": "HTTP", "port": 80, "hostname": "a.example.com" },
                    { "name": "b", "protocol": "HTTPS", "port": 443, "hostname": "b.example.com",
                      "tls": { "certificateRefs": [{ "name": "b-cert" }] } }
                ]
            }
        })
    }

    fn inputs(gateways: Vec<Value>, listener_sets: Vec<Value>) -> Inputs {
        Inputs {
            gateway_classes: vec![object(json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))],
            gateways: gateways.into_iter().map(object).collect(),
            listener_sets: listener_sets.into_iter().map(object).collect(),
            namespaces: ["infra", "apps", "other"]
                .iter()
                .map(|ns| {
                    object(json!({ "metadata": { "name": ns, "labels": {
                        "kubernetes.io/metadata.name": ns,
                        "team": if *ns == "apps" { "web" } else { "none" }
                    } } }))
                })
                .collect(),
            ..Default::default()
        }
    }

    fn answers(inputs: &Inputs) -> Vec<ListenerSetResult> {
        build_listener_sets(&BuildConfig::default(), inputs)
    }

    fn refusal_of(gateway_allowed: Option<Value>, ls_namespace: &str) -> ListenerSetResult {
        let answered = answers(&inputs(
            vec![gateway("infra", "gw", gateway_allowed)],
            vec![listener_set(
                ls_namespace,
                "ls",
                json!({ "name": "gw", "namespace": "infra" }),
            )],
        ));
        assert_eq!(answered.len(), 1, "{answered:?}");
        answered[0].clone()
    }

    /// The two refusals the conformance suite checks on their own
    /// (`ListenerSetDefaultNotAllowed`, `ListenerSetAllowedNamespaceNone`):
    /// no `allowedListeners`, and `from: None`, admit nothing.
    #[test]
    fn a_gateway_admits_no_listener_set_by_default() {
        for allowed in [
            None,
            Some(json!({})),
            Some(json!({ "namespaces": {} })),
            Some(json!({ "namespaces": { "from": "None" } })),
        ] {
            let ls = refusal_of(allowed.clone(), "infra");
            assert_eq!(ls.refusal, ListenerSetRefusal::NotAllowed, "{allowed:?}");
            assert_eq!(ls.refusal.reason(), "NotAllowed");
            assert!(ls.listeners.is_empty(), "no per-listener entries");
            assert_eq!(ls.generation, Some(3));
            assert_eq!(ls.uid.as_deref(), Some("u-1"));
            let message = ls.problems[0].to_string();
            assert!(message.contains("infra/gw"), "{message}");
            assert!(message.contains("namespaces.from: None"), "{message}");
        }
    }

    #[test]
    fn admission_follows_allowed_listeners_and_admitted_sets_are_still_refused() {
        let same = json!({ "namespaces": { "from": "Same" } });
        let all = json!({ "namespaces": { "from": "All" } });
        let selector = json!({ "namespaces": { "from": "Selector",
            "selector": { "matchLabels": { "team": "web" } } } });
        let cases = [
            (same.clone(), "infra", ListenerSetRefusal::ListenersNotValid),
            (same, "apps", ListenerSetRefusal::NotAllowed),
            (all.clone(), "apps", ListenerSetRefusal::ListenersNotValid),
            (
                selector.clone(),
                "apps",
                ListenerSetRefusal::ListenersNotValid,
            ),
            (selector, "other", ListenerSetRefusal::NotAllowed),
        ];
        for (allowed, namespace, want) in cases {
            let ls = refusal_of(Some(allowed.clone()), namespace);
            assert_eq!(ls.refusal, want, "{allowed} from {namespace}");
            match want {
                ListenerSetRefusal::ListenersNotValid => {
                    assert_eq!(ls.refusal.reason(), "ListenersNotValid");
                    assert_eq!(ls.listeners, ["a", "b"]);
                    assert!(matches!(
                        &ls.problems[..],
                        [Problem::ListenerSetUnsupported { gateway }] if gateway == "infra/gw"
                    ));
                }
                ListenerSetRefusal::NotAllowed => {
                    assert!(ls.listeners.is_empty());
                    assert!(matches!(
                        &ls.problems[..],
                        [Problem::ListenerSetNotAllowed { .. }]
                    ));
                }
            }
        }
    }

    /// What this build cannot read admits nothing: a selector it cannot
    /// evaluate, `from: Selector` without one, a `from` it does not know.
    /// Why a selector cannot be evaluated is told to the Gateway, never to the
    /// ListenerSet, whose author may not read the Gateway.
    #[test]
    fn what_cannot_be_evaluated_admits_nothing() {
        for (allowed, selector_detail) in [
            (
                json!({ "namespaces": { "from": "Selector" } }),
                Some("no selector is set"),
            ),
            (
                json!({ "namespaces": { "from": "Selector", "selector": { "matchExpressions": [
                    { "key": "secret-team-label", "operator": "Sorta", "values": ["web"] }
                ] } } }),
                Some("secret-team-label"),
            ),
            (
                json!({ "namespaces": { "from": "AFromOfAFutureRelease" } }),
                None,
            ),
        ] {
            let ls = refusal_of(Some(allowed.clone()), "apps");
            assert_eq!(ls.refusal, ListenerSetRefusal::NotAllowed, "{allowed}");
            let message = ls.problems[0].to_string();
            assert!(message.contains("admits no ListenerSet"), "{message}");
            assert!(!message.contains("secret-team-label"), "{message}");
            assert!(!message.contains("Sorta"), "{message}");

            let out = build(
                &BuildConfig::default(),
                &inputs(vec![gateway("infra", "gw", Some(allowed.clone()))], vec![]),
            );
            let told: Vec<String> = out.gateways[0]
                .problems
                .iter()
                .filter(|p| matches!(p, Problem::AllowedListenersUnsupported { .. }))
                .map(|p| p.to_string())
                .collect();
            assert_eq!(told.len(), 1, "{allowed}: {told:?}");
            match selector_detail {
                Some(detail) => assert!(told[0].contains(detail), "{}", told[0]),
                None => assert!(!told[0].contains("selector"), "{}", told[0]),
            }
        }
    }

    /// A selector's key and operator are unbounded strings in the CRD, and a
    /// diagnostic quoting them whole would outgrow what the apiserver takes:
    /// an Event note past 1024 bytes is refused (and never retried), a
    /// condition message past 32768 characters gets the whole status patch
    /// refused. Every message naming them stays far below both, whatever
    /// their size, and is cut on a character boundary.
    #[test]
    fn an_oversized_selector_keeps_every_diagnostic_bounded() {
        let operator = "é".repeat(16_500) + "x";
        let key = "ü".repeat(20_000);
        let selector = json!({ "from": "Selector", "selector": { "matchExpressions": [
            { "key": key, "operator": operator, "values": ["web"] }
        ] } });
        let mut gw = gateway(
            "infra",
            "gw",
            Some(json!({ "namespaces": selector.clone() })),
        );
        gw["spec"]["listeners"][0]["allowedRoutes"] = json!({ "namespaces": selector });
        let inputs = inputs(
            vec![gw],
            vec![listener_set(
                "apps",
                "ls",
                json!({ "name": "gw", "namespace": "infra" }),
            )],
        );
        let out = build(&BuildConfig::default(), &inputs);
        let answered = answers(&inputs);
        let messages: Vec<String> = out.gateways[0]
            .problems
            .iter()
            .chain(&answered[0].problems)
            .map(|p| p.to_string())
            .collect();
        for kind in [
            "AllowedListenersUnsupported",
            "NamespaceSelectorInvalid",
            "ListenerSetNotAllowed",
        ] {
            assert!(
                out.gateways[0]
                    .problems
                    .iter()
                    .chain(&answered[0].problems)
                    .any(|p| p.reason() == kind),
                "{kind} missing"
            );
        }
        for message in &messages {
            assert!(message.len() <= 1024, "{} bytes", message.len());
        }
        let told = out.gateways[0]
            .problems
            .iter()
            .find(|p| matches!(p, Problem::AllowedListenersUnsupported { .. }))
            .map(|p| p.to_string())
            .unwrap();
        // The cut is marked, and what follows the quoted pieces survives it.
        assert!(told.contains('…'), "{told}");
        assert!(told.contains("does not know"), "{told}");
        assert!(told.ends_with("(fail closed)"), "{told}");
    }

    /// A namespace the label index does not hold cannot be selected: a
    /// `Selector` refuses it rather than guess, as for routes.
    #[test]
    fn a_namespace_missing_from_the_index_is_not_selected() {
        let selector = json!({ "namespaces": { "from": "Selector",
            "selector": { "matchExpressions": [
                { "key": "team", "operator": "NotIn", "values": ["none"] }
            ] } } });
        // `NotIn` holds for a namespace without the label, so only the
        // missing entry can keep `elsewhere` out.
        assert_eq!(
            refusal_of(Some(selector.clone()), "apps").refusal,
            ListenerSetRefusal::ListenersNotValid
        );
        let ls = refusal_of(Some(selector), "elsewhere");
        assert_eq!(ls.refusal, ListenerSetRefusal::NotAllowed);
        assert!(ls.problems[0].to_string().contains("namespace elsewhere"));
    }

    /// A parent of ours that is not Accepted itself (here `InvalidParameters`)
    /// is answered like any other: `NotAllowed` or `ListenersNotValid`, never
    /// `ParentNotAccepted`, which would tell the author that fixing the
    /// Gateway attaches the set. It never does here.
    #[test]
    fn a_parent_that_is_not_accepted_still_gets_the_same_answer() {
        for (allowed, want) in [
            (None, ListenerSetRefusal::NotAllowed),
            (
                Some(json!({ "namespaces": { "from": "All" } })),
                ListenerSetRefusal::ListenersNotValid,
            ),
        ] {
            let mut gw = gateway("infra", "gw", allowed);
            gw["spec"]["infrastructure"] = json!({ "parametersRef": {
                "group": "example.com", "kind": "Params", "name": "p" } });
            let inputs = inputs(
                vec![gw],
                vec![listener_set(
                    "apps",
                    "ls",
                    json!({ "name": "gw", "namespace": "infra" }),
                )],
            );
            let out = build(&BuildConfig::default(), &inputs);
            assert!(!out.gateways[0].accepted);
            assert_eq!(out.gateways[0].accepted_reason, "InvalidParameters");
            let answered = answers(&inputs);
            assert_eq!(answered.len(), 1);
            assert_eq!(answered[0].refusal, want);
        }
    }

    /// A ListenerSet is answered only for a Gateway of this controller: one
    /// naming another class's Gateway, a missing Gateway, or a parent that is
    /// no Gateway at all gets nothing written. Another controller's class is
    /// not ours even when it is declared here.
    #[test]
    fn only_listener_sets_of_our_gateways_are_answered() {
        let mut foreign = gateway("infra", "theirs", None);
        foreign["spec"]["gatewayClassName"] = json!("someone-else");
        let mut inputs = inputs(
            vec![gateway("infra", "gw", None), foreign],
            vec![
                listener_set("infra", "to-theirs", json!({ "name": "theirs" })),
                listener_set("infra", "to-missing", json!({ "name": "missing" })),
                listener_set(
                    "infra",
                    "to-a-service",
                    json!({ "group": "", "kind": "Service", "name": "gw" }),
                ),
                // Same namespace by default.
                listener_set("infra", "to-ours", json!({ "name": "gw" })),
                // Named from elsewhere, so not in `infra`.
                listener_set("apps", "to-ours-elsewhere", json!({ "name": "gw" })),
            ],
        );
        inputs.gateway_classes.push(object(json!({
            "metadata": { "name": "someone-else" },
            "spec": { "controllerName": "example.com/another-controller" }
        })));
        let answered: Vec<_> = answers(&inputs)
            .iter()
            .map(|ls| format!("{}/{}", ls.namespace, ls.name))
            .collect();
        assert_eq!(answered, ["infra/to-ours"]);
    }

    /// The Gateway is told when its `allowedListeners` asks for ListenerSets,
    /// and only then: `from: None` asks for what is done, nothing to report.
    /// Its own acceptance never depends on it.
    #[test]
    fn the_gateway_is_told_only_when_it_asks_for_listener_sets() {
        for (allowed, told) in [
            (None, false),
            (Some(json!({ "namespaces": { "from": "None" } })), false),
            (Some(json!({ "namespaces": { "from": "Same" } })), true),
            (Some(json!({ "namespaces": { "from": "All" } })), true),
        ] {
            let out = build(
                &BuildConfig::default(),
                &inputs(vec![gateway("infra", "gw", allowed.clone())], vec![]),
            );
            let gw = &out.gateways[0];
            assert!(gw.accepted, "{allowed:?}");
            assert_eq!(
                gw.problems
                    .iter()
                    .any(|p| matches!(p, Problem::AllowedListenersUnsupported { .. })),
                told,
                "{allowed:?}: {:?}",
                gw.problems
            );
        }
    }

    /// Duplicate listener names would get every status write refused
    /// (`status.listeners` is a map keyed by name): only the first is kept.
    #[test]
    fn duplicate_listener_names_are_refused_once() {
        let mut ls = listener_set("infra", "ls", json!({ "name": "gw" }));
        ls["spec"]["listeners"][1]["name"] = json!("a");
        let answered = answers(&inputs(
            vec![gateway(
                "infra",
                "gw",
                Some(json!({ "namespaces": { "from": "Same" } })),
            )],
            vec![ls],
        ));
        assert_eq!(answered[0].listeners, ["a"]);
    }

    /// No ListenerSet reaches the IR, whatever the Gateway admits.
    #[test]
    fn listener_sets_never_change_what_is_served() {
        let gw = gateway(
            "infra",
            "gw",
            Some(json!({ "namespaces": { "from": "All" } })),
        );
        let without = build(&BuildConfig::default(), &inputs(vec![gw.clone()], vec![]));
        let inputs = inputs(
            vec![gw],
            vec![listener_set(
                "apps",
                "ls",
                json!({ "name": "gw", "namespace": "infra" }),
            )],
        );
        let with = build(&BuildConfig::default(), &inputs);
        assert_eq!(with, without);
        assert_eq!(answers(&inputs).len(), 1);
    }
}
