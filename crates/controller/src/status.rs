//! Gateway API status reporting (Phase 2).
//!
//! Writes Accepted/Programmed (Gateway, GatewayClass; on a Gateway whose
//! `spec.tls.frontend` selects `AllowInsecureFallback`, also
//! InsecureFrontendValidationMode) and Accepted/ResolvedRefs (routes, per
//! parent) conditions back to the objects, plus PartiallyInvalid on a route
//! parent that stays accepted while some of its rules are dropped. Also the
//! refusal of every ListenerSet naming one of our Gateways (Accepted and
//! Programmed, and its listeners when the refusal is about them), written by
//! the default instance alone, for every Gateway of our class
//! ([`answer_listener_sets_then_scope`]). And Accepted/ResolvedRefs on each
//! BackendTLSPolicy, per ancestor Gateway (`status.ancestors`, see
//! [`policy_ancestors`]).
//!
//! **Loop-safe:** it reads the current status, reuses `lastTransitionTime` for
//! conditions whose `status` is unchanged, and skips the PATCH entirely when
//! nothing changed — so a write of ours, which is a watch event like any other,
//! costs one more pass that finds nothing to write.
//! **Best-effort:** every failure is logged, never propagated, so status
//! reporting can never break routing.
//!
//! **Cache first:** all of this runs in the reconcile loop, one object after
//! the other, so a request per object would hold back the next endpoint change
//! for as long as the cluster has objects. Each status is therefore decided
//! against the object the build read from the reflector cache first, by the
//! very function that decides it against the live one, and an object that
//! already reads what would be written costs no request. Any other goes through
//! the live read, merge and preconditions below: nothing is ever written from
//! the cache. The cache may lag, and neither way it can be wrong matters:
//!
//! - It misses a write that made the status right: the live read finds nothing
//!   to change. That is one request too many, never a PATCH, so no loop.
//! - It shows a status that is right and no longer the live one: the write is
//!   skipped, but whatever changed the object is a watch event the cache has
//!   yet to receive, and every event of these kinds wakes the loop once the
//!   cache holds it. The pass it triggers sees the difference and writes. A
//!   skip leaves no state behind, so nothing can keep that pass from writing.
//!
//! **Concurrent between objects, within a bound:** the reconcile loop waits for
//! these writes before it takes the next change, so the objects of one phase
//! (the GatewayClasses, then the Gateways, then the routes of every kind, …)
//! are read and written several at a time ([`for_each_object`]). The requests
//! about one object stay in sequence, and a phase starts only once the one
//! before it is over.
//!
//! **Read-merge-write:** what this controller does not own is written back
//! exactly as it was read, in its place: a condition of a type the Gateway API
//! does not define at that level — on a GatewayClass, a Gateway, a listener,
//! our own route parent entry, a ListenerSet or one of the listener entries it
//! still writes (a `NotAllowed` refusal or a release drops them whole), our own
//! BackendTLSPolicy ancestor entry — and a route parent or policy ancestor
//! entry of another controller or instance (see [`RawCondition`],
//! [`build_conditions`], [`route_parents`] and [`policy_ancestors`]). The types
//! the API defines are ours, and one we no longer want is removed. Every write
//! carries the `resourceVersion` it was merged against, so it cannot land on a
//! newer version and drop what that version added; a conflict is merged again
//! from a fresh read (by the route and GatewayClass writers at once, by the
//! next pass for the Gateway).
//!
//! The route writer is generic over the route kind. Every Gateway API route
//! carries the same `status.parents[]` shape, but kopium generates a separate
//! `…Status` / `…StatusParents` / `…StatusParentsParentRef` triple per kind with
//! nothing in common — they are foreign types, so the trait tying them together
//! ([`RouteParents`]) is declared here and implemented once per kind.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::scope::GatewayScope;
use futures::StreamExt;
use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::networking::v1::{Ingress, IngressLoadBalancerIngress};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::api::{ApiResource, DynamicObject, Patch, PatchParams};
use kube::core::object::HasStatus;
use kube::core::{NamespaceResourceScope, ObjectMeta};
use kube::{Api, Client, Resource};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{debug, warn};

use sozu_gw_builder::{
    build_listener_sets, clip, AddressType, BackendTlsPolicyResult, BuildConfig, DroppedRule,
    ExposedPort, ExposedProtocol, GatewayClassResult, GatewayResult, IngressResult, Inputs,
    ListenerSetRefusal, ListenerSetResult, PolicyAncestorResult, Problem, RequestedAddress,
    RouteKind, RouteParentResult, RouteResult,
};
use sozu_gw_gateway_api::gateway::{GatewayStatusAddresses, GatewayStatusListenersSupportedKinds};
use sozu_gw_gateway_api::gatewayclass::GatewayClassStatusSupportedFeatures;
use sozu_gw_gateway_api::{
    BackendTlsPolicy, Gateway, GatewayClass, GrpcRoute, HttpRoute, ListenerSet, TcpRoute, UdpRoute,
};

const GW_GROUP: &str = "gateway.networking.k8s.io";

/// The most bytes a condition message is given. The CRDs refuse a message
/// over 32768 characters, and with it the whole status patch, which would
/// leave the object's previous status standing; a byte never counts for less
/// than a character, so a message held to this many bytes always fits. The
/// margin is wide on purpose: a route has up to 32 parents of ours, each with
/// up to three conditions, and the object as a whole must stay under etcd's
/// object size limit (1.5 MiB by default) beside its spec.
const MAX_MESSAGE_BYTES: usize = 8 * 1024;

/// One desired condition before timestamping.
struct Desired {
    type_: &'static str,
    status: bool,
    reason: &'static str,
    message: String,
}

/// Compose a condition message from problem details, so `kubectl describe`
/// shows *which* Secret/Service/port is wrong instead of a generic sentence
/// (the detail otherwise only reaches controller logs). Sorted and deduped —
/// the no-op guards compare the message, so it must be deterministic across
/// reconciles — and capped so a pathological object cannot bloat its own
/// status: five problems shown, the others counted, within
/// [`MAX_MESSAGE_BYTES`] shared out among them ([`share_out`]). A tenant sets
/// the length of some details (a regex diagnostic quotes its pattern), so each
/// problem shown is clipped rather than left to push the message past what the
/// CRDs accept.
fn problems_message(problems: &[&Problem], fallback: &str) -> String {
    if problems.is_empty() {
        return fallback.to_string();
    }
    let mut lines: Vec<String> = problems.iter().map(|p| p.to_string()).collect();
    lines.sort();
    lines.dedup();
    const MAX_SHOWN: usize = 5;
    let extra = lines.len().saturating_sub(MAX_SHOWN);
    lines.truncate(MAX_SHOWN);
    share_out(&lines, &more_suffix(extra), MAX_MESSAGE_BYTES)
}

/// Whether `problem` can explain a condition that is `False`. Unread
/// `tls.options` never can: they change nothing about how a listener is served,
/// so beside a refusal they would name the wrong cause, or push the right one
/// out of a message that shows only a few. The listener's Programmed message
/// tells them after everything else instead ([`with_unread_options`]).
fn is_cause(problem: &Problem) -> bool {
    !matches!(problem, Problem::ListenerTlsOptionsUnsupported { .. })
}

/// A listener's Programmed `message`, then the `tls.options` it sets, which are
/// not read. Every listener tells its own, served or refused: the Event
/// recorder folds the reports of one Gateway into a single Event, which names
/// only the first listener. They come after the capped list of problems, so
/// they neither hide a cause nor get counted out of it; five problems and this
/// one, at most 900 bytes each, stay well within [`MAX_MESSAGE_BYTES`].
fn with_unread_options<'a>(
    mut message: String,
    problems: impl Iterator<Item = &'a Problem>,
) -> String {
    for problem in problems.filter(|p| !is_cause(p)) {
        message.push_str("; ");
        message.push_str(&problem.to_string());
    }
    message
}

/// " (+N more)", or nothing when nothing is left out.
fn more_suffix(extra: usize) -> String {
    if extra > 0 {
        format!(" (+{extra} more)")
    } else {
        String::new()
    }
}

/// `entries` joined by "; ", then `suffix`, in at most `max` bytes. The budget
/// is shared out among the entries, so long text in one entry clips that
/// entry and never pushes a later one out of the message: shortest first,
/// each taking at most an even share of what is left, so what a short entry
/// does not use goes to the longer ones. A cut is on a character boundary and
/// marked `…`.
fn share_out(entries: &[String], suffix: &str, max: usize) -> String {
    const SEPARATOR: &str = "; ";
    let mut left = max
        .saturating_sub(suffix.len())
        .saturating_sub(SEPARATOR.len() * entries.len().saturating_sub(1));
    let mut by_length: Vec<usize> = (0..entries.len()).collect();
    by_length.sort_by_key(|&at| entries[at].len());
    let mut shares = vec![0; entries.len()];
    for (settled, &at) in by_length.iter().enumerate() {
        shares[at] = entries[at].len().min(left / (entries.len() - settled));
        left -= shares[at];
    }
    let mut msg = entries
        .iter()
        .zip(shares)
        .map(|(entry, share)| clip(entry, share))
        .collect::<Vec<_>>()
        .join(SEPARATOR);
    msg.push_str(suffix);
    msg
}

/// The `PartiallyInvalid` message of a route parent. The Gateway API wants it
/// to start with "Dropped Rule" and say which rules were dropped, so it gives
/// one entry per rule, in rule order: its index, its name when it has one, the
/// matches dropped when the rule's other matches are kept, and why.
/// Deterministic, since the no-op guards compare it, and bounded, so a route
/// cannot bloat its own status: in entries like
/// [`problems_message`], the others counted, then in bytes. The byte budget
/// is shared out among the entries shown ([`share_out`]), so long reasons in
/// one entry clip that entry and never push a later one out of the message:
/// every rule shown keeps its index, and every rule not shown is counted.
fn dropped_rules_message(dropped: &[DroppedRule]) -> String {
    const MAX_SHOWN: usize = 5;
    // Its own, smaller budget: each reason is also a Warning Event on the
    // route, and a rule's index and name are what this message must hold.
    // The smallest share, a fifth, holds both (a rule name is at most 253
    // bytes).
    const MAX_BYTES: usize = 2048;
    let entry = |rule: &DroppedRule| {
        let mut entry = format!("Dropped Rule {}", rule.index);
        if let Some(name) = &rule.name {
            entry.push_str(&format!(" {name:?}"));
        }
        if let Some(matches) = &rule.matches {
            let matches: Vec<String> = matches.iter().map(usize::to_string).collect();
            entry.push_str(&format!(
                " matches {} (the rule's other matches are kept)",
                matches.join(", ")
            ));
        }
        let mut reasons: Vec<String> = Vec::new();
        for problem in &rule.problems {
            let reason = problem.to_string();
            if !reasons.contains(&reason) {
                reasons.push(reason);
            }
        }
        if !reasons.is_empty() {
            entry.push_str(": ");
            entry.push_str(&reasons.join("; "));
        }
        entry
    };
    let entries: Vec<String> = dropped.iter().take(MAX_SHOWN).map(entry).collect();
    let extra = dropped.len().saturating_sub(MAX_SHOWN);
    share_out(&entries, &more_suffix(extra), MAX_BYTES)
}

/// Run `write` on every object of one phase, at most `concurrency` of them at
/// once, and return when all are done. An object's requests follow one another,
/// so `concurrency` is also the most requests in flight; at 1 the objects are
/// taken strictly one after the other, in order. `write` handles its own
/// failure, so one object's never stops another's.
///
/// Each object of a phase must be there once: two writes of one object at a
/// time would only make each other conflict.
async fn for_each_object<'a, T: 'a, F: Future<Output = ()>>(
    objects: impl IntoIterator<Item = &'a T>,
    concurrency: NonZeroUsize,
    write: impl FnMut(&'a T) -> F,
) {
    futures::stream::iter(objects)
        .for_each_concurrent(concurrency.get(), write)
        .await;
}

/// `features` is the GatewayClass feature list, from [`supported_features`].
/// `listener_sets_served`: the cluster serves the ListenerSet kind, so each
/// Gateway's `status.attachedListenerSets` is reported.
/// `inputs` is what the results were built from: a GatewayClass or Gateway
/// already reading its status there costs no request (`routes` leaves such
/// routes out already, see [`route_updates`]). `concurrency`: see
/// [`for_each_object`], as for every writer below.
#[allow(clippy::too_many_arguments)]
pub async fn write_status(
    client: &Client,
    controller_name: &str,
    gateway_classes: &[GatewayClassResult],
    gateways: &[GatewayResult],
    routes: &[RouteStatusUpdate],
    published: &Publication,
    scope: &GatewayScope,
    features: &[GatewayClassStatusSupportedFeatures],
    listener_sets_served: bool,
    inputs: &Inputs,
    concurrency: NonZeroUsize,
) {
    let accepted_classes = gateway_classes
        .iter()
        .filter(|gc| gc.accepted && scope.is_default());
    for_each_object(accepted_classes, concurrency, |gc| async move {
        let settled = inputs
            .gateway_classes
            .iter()
            .find(|class| class.metadata.name.as_deref() == Some(gc.name.as_str()))
            .is_some_and(|class| {
                gatewayclass_status(&cached_object(class.as_ref()), features).is_none()
            });
        if settled {
            return;
        }
        if let Err(e) = write_gatewayclass(client, gc, features).await {
            warn!(name = %gc.name, error = %e, "failed to write GatewayClass status");
        }
    })
    .await;
    // No ListenerSet is ever attached (the builder's `listenerset` module).
    let attached_listener_sets = listener_sets_served.then_some(0);
    let cached = &by_name(&inputs.gateways);
    for_each_object(gateways, concurrency, |gw| async move {
        let settled = cached
            .get(&(gw.namespace.as_str(), gw.name.as_str()))
            .is_some_and(|object| {
                let object = cached_object(*object);
                built_from(&object, &gw.uid, gw.generation)
                    && gateway_status(gw, &object, published, attached_listener_sets).is_none()
            });
        if settled {
            return;
        }
        if let Err(e) = write_gateway(client, gw, published, attached_listener_sets).await {
            warn!(namespace = %gw.namespace, name = %gw.name, error = %e, "failed to write Gateway status");
        }
    })
    .await;
    for_each_object(routes, concurrency, |update| async move {
        let route = &update.route;
        // One arm per route kind: the writer is generic, but `Api<K>` needs a
        // concrete type, so the kind carried by the build result picks it.
        let written = match route.kind {
            RouteKind::HttpRoute => {
                write_route::<HttpRoute>(client, controller_name, update, scope).await
            }
            RouteKind::TcpRoute => {
                write_route::<TcpRoute>(client, controller_name, update, scope).await
            }
            RouteKind::UdpRoute => {
                write_route::<UdpRoute>(client, controller_name, update, scope).await
            }
            RouteKind::GrpcRoute => {
                write_route::<GrpcRoute>(client, controller_name, update, scope).await
            }
        };
        if let Err(e) = written {
            warn!(kind = route.kind.as_str(), namespace = %route.namespace, name = %route.name, error = %e, "failed to write route status");
        }
    })
    .await;
}

/// Write the refusal of every ListenerSet naming one of our Gateways, and hand
/// back to the CRD's `Pending` each refusal of ours that nothing of ours
/// answers any more. Best-effort and loop-safe, like [`write_status`].
/// `listener_sets` is the cache the answers were built from: a ListenerSet
/// already reading its refusal there costs no request. A release always has
/// something to write, since the cache is where the refusal was found.
pub async fn write_listener_set_status(
    client: &Client,
    controller_name: &str,
    answers: &ListenerSetAnswers,
    listener_sets: &[Arc<ListenerSet>],
    concurrency: NonZeroUsize,
) {
    let cached = &by_name(listener_sets);
    for_each_object(&answers.refusals, concurrency, |ls| async move {
        let settled = cached
            .get(&(ls.namespace.as_str(), ls.name.as_str()))
            .is_some_and(|object| {
                let object = cached_object(*object);
                let status = object.data.get("status");
                let (conditions, listeners) = listener_set_status(ls, status, controller_name);
                built_from(&object, &ls.uid, ls.generation)
                    && listener_set_status_unchanged(status, &conditions, &listeners)
            });
        if settled {
            return;
        }
        if let Err(e) = write_listener_set(client, ls, controller_name).await {
            warn!(namespace = %ls.namespace, name = %ls.name, error = %e, "failed to write ListenerSet status");
        }
    })
    .await;
    for_each_object(&answers.releases, concurrency, |release| async move {
        if let Err(e) = release_listener_set(client, release, controller_name).await {
            warn!(namespace = %release.namespace, name = %release.name, error = %e, "failed to release ListenerSet status");
        }
    })
    .await;
}

fn now() -> Time {
    Time(k8s_openapi::jiff::Timestamp::now())
}

/// The condition types the Gateway API defines on a GatewayClass, a Gateway, a
/// Gateway listener, a route's parent entry, a ListenerSet, an entry of a
/// ListenerSet's `status.listeners` and a BackendTLSPolicy's ancestor entry
/// (the `…ConditionType` constants of `apis/v1`, deprecated and reserved ones
/// included). Those are the
/// implementation's to write, so on an object this controller reconciles they
/// are this controller's, whether or not it writes them today: one that a pass
/// does not want is removed, so a condition written only some of the time
/// goes away with its cause, and one left by a previous implementation of the
/// object or by another build is cleared. Any other type — domain-prefixed,
/// or unknown to the API — is another controller's, and [`build_conditions`]
/// keeps it.
const GATEWAY_CLASS_CONDITIONS: &[&str] = &["Accepted", "SupportedVersion"];
const GATEWAY_CONDITIONS: &[&str] = &[
    "Accepted",
    "AddressesAssigned",
    "InsecureFrontendValidationMode",
    "Programmed",
    "Ready",
    "ResolvedRefs",
    "Scheduled",
];
const LISTENER_CONDITIONS: &[&str] = &[
    "Accepted",
    "Conflicted",
    "Detached",
    "OverlappingTLSConfig",
    "Programmed",
    "Ready",
    "ResolvedRefs",
];
const ROUTE_PARENT_CONDITIONS: &[&str] = &["Accepted", "PartiallyInvalid", "ResolvedRefs"];
/// `ListenerSetConditionType`.
const LISTENER_SET_CONDITIONS: &[&str] = &["Accepted", "Programmed"];
/// `ListenerEntryConditionType`, which a ListenerSet's listener entries use
/// rather than the Gateway listeners' `ListenerConditionType`.
const LISTENER_SET_LISTENER_CONDITIONS: &[&str] = &[
    "Accepted",
    "Conflicted",
    "Programmed",
    "Ready",
    "ResolvedRefs",
];
/// `PolicyConditionType` (`Accepted`), and the one type GEP-1897 adds for a
/// BackendTLSPolicy (`BackendTLSPolicyConditionResolvedRefs`).
const POLICY_ANCESTOR_CONDITIONS: &[&str] = &["Accepted", "ResolvedRefs"];

/// The CRDs cap every one of those `conditions` lists at eight entries.
const MAX_CONDITIONS: usize = 8;

/// A status condition as the apiserver holds it, never decoded into
/// `metav1.Condition`: that type re-spells `lastTransitionTime` in whole
/// seconds, UTC, so a condition another controller owns, written with a
/// fraction of a second or an offset, would go back changed whenever we write
/// the list it sits in, which the Gateway API forbids. Kept as read, every
/// condition we do not own is written back as it was, and ours keep the
/// transition time they hold.
type RawCondition = Value;

/// The `type` of a condition as read.
fn condition_type(condition: &RawCondition) -> Option<&str> {
    condition.get("type").and_then(Value::as_str)
}

/// The list at `key` of a raw object or list entry, as read; `None` when the
/// key is absent (or not a list, which the CRDs rule out).
fn raw_list<'a>(object: Option<&'a Value>, key: &str) -> Option<&'a [Value]> {
    object?.get(key)?.as_array().map(Vec::as_slice)
}

/// Whether a status list as read already holds `ours`, an absent list
/// reading as an empty one.
fn list_unchanged<T: Serialize>(current: Option<&[Value]>, ours: &[T]) -> bool {
    let current = current.unwrap_or_default();
    current.len() == ours.len()
        && current
            .iter()
            .zip(ours)
            .all(|(current, ours)| serde_json::to_value(ours).is_ok_and(|ours| *current == ours))
}

/// The `Api` the status writers read and patch `K` through: untyped, so the
/// status comes back as the apiserver holds it and nothing this controller
/// does not own is re-encoded on its way back (see [`RawCondition`]).
fn raw_api<K>(client: &Client, namespace: Option<&str>) -> Api<DynamicObject>
where
    K: Resource,
    K::DynamicType: Default,
{
    let resource = ApiResource::erase::<K>(&K::DynamicType::default());
    match namespace {
        Some(namespace) => Api::namespaced_with(client.clone(), namespace, &resource),
        None => Api::all_with(client.clone(), &resource),
    }
}

/// The cached `object` as [`raw_api`] would have read it, cut down to what
/// deciding a status takes: identity, generation and status.
///
/// The cache holds typed objects, so a condition's `lastTransitionTime` may
/// come back re-spelled ([`RawCondition`]), which is why this is only ever
/// compared, never written back. That cannot turn the comparison: every
/// `lastTransitionTime`, and every condition that is not ours, is carried from
/// this object into the status compared with it.
///
/// A field the generated types do not know is lost too. In an entry of
/// `status.listeners` or `status.addresses`, which are compared whole, the live
/// object reads as different for it and the cached one does not: the entry is
/// left as it is until the status has another reason to be written, rather than
/// rewritten only to drop that field.
fn cached_object<K>(object: &K) -> DynamicObject
where
    K: Resource + HasStatus,
    K::Status: Serialize,
{
    DynamicObject {
        types: None,
        metadata: ObjectMeta {
            uid: object.meta().uid.clone(),
            generation: object.meta().generation,
            ..Default::default()
        },
        // One that would not serialize reads as no status: not settled, so
        // the live object is read.
        data: json!({ "status": serde_json::to_value(object.status()).unwrap_or_default() }),
    }
}

/// Whether `object` is the incarnation and the generation a result was built
/// from, the only ones its status may be written for.
fn built_from(object: &DynamicObject, uid: &Option<String>, generation: Option<i64>) -> bool {
    object.metadata.uid == *uid && object.metadata.generation == generation
}

/// Cached objects under the `(namespace, name)` the build results carry.
fn by_name<K: Resource>(objects: &[Arc<K>]) -> HashMap<(&str, &str), &K> {
    objects
        .iter()
        .map(|object| {
            let meta = object.meta();
            let namespace = meta.namespace.as_deref().unwrap_or("default");
            let name = meta.name.as_deref().unwrap_or_default();
            ((namespace, name), object.as_ref())
        })
        .collect()
}

/// The whole `conditions` list to write back: `current` with our conditions
/// merged in, reusing the previous `lastTransitionTime`, as read, when a
/// condition's `status` is unchanged (so repeated writes are byte-identical).
///
/// `level` names the types this controller is responsible for on that object
/// (one of the lists above; a type in `desired` is ours too), and `desired`
/// holds every one of them this pass wants, in a single call: a type of the
/// level that is not in it is removed. A condition of any other type belongs
/// to someone else: the Gateway API forbids removing, changing or reordering
/// it, so it is carried through in place exactly as read. Ours replace the
/// entry of their type where it stands and the missing ones are appended, so a
/// list that already holds what we want comes back equal and the caller's
/// no-op guard holds whatever the foreign entries are. A JSON merge patch
/// replaces an array whole, which is why the merged list, not ours alone, is
/// what gets sent.
///
/// Every message of ours is held to [`MAX_MESSAGE_BYTES`] here, whatever
/// composed it, so no condition this controller writes can get its status
/// patch refused; the clipped message is the one returned, so the caller's
/// no-op guard compares it with what is stored. A foreign condition is carried
/// through as read, never clipped.
///
/// `observed_generation` must be a `metadata.generation` the desired conditions
/// hold for: the Gateway API requires every condition to carry it, and
/// conformance checks that it tracks the latest generation. The Gateway and
/// route writers pass the generation their build saw, never that of a later
/// read, which would declare a spec observed that no build has seen.
/// `lastTransitionTime` only moves when `status` flips, as `metav1.Condition`
/// defines it: a new reason, message or generation is written without
/// resetting the transition time, so the age of a condition says how long its
/// status has held.
fn build_conditions(
    level: &[&str],
    desired: &[Desired],
    current: Option<&[RawCondition]>,
    generation: Option<i64>,
) -> Vec<RawCondition> {
    let current = current.unwrap_or_default();
    merge_conditions(
        level,
        &desired_conditions(desired, current, generation),
        current,
    )
}

/// Each of `desired` as [`build_conditions`] writes it, under its type: its
/// message clipped, its `lastTransitionTime` reused from `current` when its
/// `status` is unchanged. Split out for the one writer that keeps some of
/// its own conditions as read before merging ([`policy_conditions`]).
fn desired_conditions(
    desired: &[Desired],
    current: &[RawCondition],
    generation: Option<i64>,
) -> Vec<(&'static str, RawCondition)> {
    let ours = |d: &Desired| {
        let status = if d.status { "True" } else { "False" };
        let message = clip(&d.message, MAX_MESSAGE_BYTES).into_owned();
        let last_transition_time = current
            .iter()
            .find(|c| condition_type(c) == Some(d.type_))
            .filter(|p| p["status"] == status)
            .and_then(|p| p.get("lastTransitionTime"))
            .cloned()
            .unwrap_or_else(|| json!(now()));
        let mut condition = json!({
            "type": d.type_,
            "status": status,
            "reason": d.reason,
            "message": message,
            "lastTransitionTime": last_transition_time,
        });
        if let Some(generation) = generation {
            condition["observedGeneration"] = json!(generation);
        }
        (d.type_, condition)
    };
    desired.iter().map(ours).collect()
}

/// `current` with `ours`, each under its type, put in as
/// [`build_conditions`] puts them: in place of the entry of their type, the
/// missing ones appended, every other type of `level` removed, and every type
/// outside it carried through in place exactly as read. Split out for the one
/// list whose conditions are no [`Desired`]: the CRD's own `Pending` pair a
/// released ListenerSet goes back to ([`released_conditions`]).
fn merge_conditions(
    level: &[&str],
    ours: &[(&str, RawCondition)],
    current: &[RawCondition],
) -> Vec<RawCondition> {
    let mut written: Vec<&str> = Vec::with_capacity(ours.len());
    let mut merged = Vec::with_capacity(current.len().max(ours.len()));
    for condition in current {
        let type_ = condition_type(condition);
        match ours.iter().find(|(t, _)| Some(*t) == type_) {
            Some((t, condition)) if !written.contains(t) => {
                written.push(t);
                merged.push(condition.clone());
            }
            // A second entry of one of our types (the CRD keys the list on
            // `type`, so only a hand-edited object could hold one): merged
            // into the first, never written twice.
            Some(_) => {}
            // Ours, and no longer wanted.
            None if type_.is_some_and(|t| level.contains(&t)) => {}
            None => merged.push(condition.clone()),
        }
    }
    for (_, condition) in ours.iter().filter(|(t, _)| !written.contains(t)) {
        merged.push(condition.clone());
    }
    merged
}

/// A merged list the apiserver would refuse for its length, told as such.
///
/// Only conditions of other controllers can crowd ours out (ours are at most
/// one per type of the level, and no level defines eight), and those are never
/// removed to make room, so the write cannot succeed until their owner removes
/// some. The apiserver's refusal names only the count, so the writer refuses
/// with this instead of sending the patch.
fn crowded_out(level: &[&str], conditions: &[RawCondition], at: &str) -> Result<(), kube::Error> {
    if conditions.len() <= MAX_CONDITIONS {
        return Ok(());
    }
    let foreign: Vec<&str> = conditions
        .iter()
        .filter_map(condition_type)
        .filter(|t| !level.contains(t))
        .collect();
    Err(kube::Error::Service(Box::new(std::io::Error::other(
        format!(
            "{at} would hold {} conditions, over the CRD's limit of {MAX_CONDITIONS}: the {} \
             written by other controllers ({}) are never removed, so ours cannot be written \
             until some of them are",
            conditions.len(),
            foreign.len(),
            foreign.join(", ")
        ),
    ))))
}

/// A feature `GatewayClass.status.supportedFeatures` may claim, with what its
/// tests needed of the deployment to pass in the recorded run.
///
/// `FeatureName` is an **upstream, boolean-per-feature** vocabulary, and the
/// conformance tooling cross-checks it: GEP-2162 wants conformance reports
/// generated from this very list, a run given conformance profiles and no
/// feature flag runs every test of a listed feature, and one failure fails
/// the profile. A name here whose tests do not pass is a lie told in the one
/// machine-readable channel that exists for honesty — and a lie the next
/// conformance run contradicts on the spot. So an entry is added only when a
/// **recorded run** shows *every* test of the feature passing, never because
/// the code appears to implement the feature, and it is published only on a
/// deployment that offers what those tests needed.
///
/// These are the features whose every Gateway API v1.7.0 test passed in the
/// run of 2026-12-01 (Sōzu 2.3.7, recorded in `docs/conformance/`
/// `gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md`). Left
/// out although their tests passed there: `HTTPRouteDestinationPortMatching`,
/// experimental; `GatewayAddressEmpty`, which passed only because
/// `spec.addresses` was ignored then, and which, now that it is checked, needs
/// the Service in front of the proxy to publish an IP address, with no
/// recorded run since; `HTTPRouteRetryConnectionError`, which passed
/// on Sōzu's own connect failover while `retry` is reported, not applied. Core
/// features (`Gateway`, `HTTPRoute`, …) are not listed either: a conformance
/// profile adds its own, and no profile passes in full here.
///
/// What every test shares is not a feature's requirement: the suite's base
/// Gateways declare HTTP on 80 and HTTPS on 443, the chart's default
/// exposure, and the suite stops in setup without them.
struct Claim {
    name: &'static str,
    /// Advertised HTTP ports, beyond the base 80, its tests declare Gateway
    /// listeners on. A listener on a port the exposure does not advertise is
    /// refused (`PortUnavailable`), and its routes with it.
    http_ports: &'static [u16],
    /// Its test reaches the gateway over cleartext HTTP/2 by prior knowledge,
    /// which Sōzu's HTTP listeners take only with `h2c_prior_knowledge`.
    prior_knowledge: bool,
}

impl Claim {
    const fn plain(name: &'static str) -> Self {
        Claim {
            name,
            http_ports: &[],
            prior_knowledge: false,
        }
    }
}

/// **Kept sorted and unique by name**: the specification requires ascending
/// order, the CRD keys the list on it (`x-kubernetes-list-type: map`, so a
/// duplicate is refused) and caps it at 64 entries.
const CLAIMS: &[Claim] = &[
    // Failed on 2026-12-01 with the option off (Sōzu reads the preface as
    // HTTP/1 and answers `400`) and passed in a focused re-run with it on. The
    // other claims were recorded with it off only. Their tests speak HTTP/1.1,
    // which a prior-knowledge listener hands to the same HTTP/1 handling:
    // WebSocket upgrade, response header edit, scheme redirect and host
    // rewrite measured alike with and without the option
    // (`docs/probes/h2c-prior-knowledge-http1_sozu-2.3.7_2026-12-03.txt`), not
    // in a conformance run.
    Claim {
        prior_knowledge: true,
        ..Claim::plain("HTTPRouteBackendProtocolH2C")
    },
    Claim::plain("HTTPRouteBackendProtocolWebSocket"),
    Claim::plain("HTTPRouteHostRewrite"),
    Claim::plain("HTTPRouteNamedRouteRule"),
    // HTTPRouteListenerPortMatching declares listeners on 80, 8080 and 8090;
    // the run passed it with HTTP exposed on all three.
    Claim {
        http_ports: &[8080, 8090],
        ..Claim::plain("HTTPRouteParentRefPort")
    },
    Claim::plain("HTTPRouteResponseHeaderModification"),
    Claim::plain("HTTPRouteSchemeRedirect"),
];

/// The feature list to publish for this deployment, sorted and unique:
/// `exposure` is the chart's table and `h2c_prior_knowledge` whether Sōzu's
/// HTTP listeners take cleartext HTTP/2 by prior knowledge
/// (`sozu.h2cPriorKnowledge`).
pub fn supported_features(
    exposure: &[ExposedPort],
    h2c_prior_knowledge: bool,
) -> Vec<GatewayClassStatusSupportedFeatures> {
    let serves_http = |port: u16| {
        exposure
            .iter()
            .any(|e| e.protocol == ExposedProtocol::Http && e.port == port)
    };
    let mut names: Vec<&str> = CLAIMS
        .iter()
        .filter(|c| h2c_prior_knowledge || !c.prior_knowledge)
        .filter(|c| c.http_ports.iter().all(|&port| serves_http(port)))
        .map(|c| c.name)
        .collect();
    names.sort_unstable();
    names.dedup();
    names
        .into_iter()
        .map(|name| GatewayClassStatusSupportedFeatures {
            name: name.to_string(),
        })
        .collect()
}

/// Is the published feature list already what we want?
///
/// A GatewayClass that has never been written carries `None`, which matches
/// no list, the empty one included: the first pass writes the field even when
/// the conditions are already right, or it would stay absent forever.
fn features_equal(
    current: Option<&[Value]>,
    desired: &[GatewayClassStatusSupportedFeatures],
) -> bool {
    current.is_some() && list_unchanged(current, desired)
}

/// The `Accepted` message of a class of ours. Its `spec.parametersRef` is not
/// read, and the class is accepted all the same: the Gateway API would rather
/// have it refused (`InvalidParameters`, a SHOULD), but every Gateway of a class
/// that has worked so far would be refused with it. So the message says it.
fn gatewayclass_accepted_message(class: &DynamicObject) -> String {
    const ACCEPTED: &str = "Accepted by sozu-gateway";
    let Some(parameters) = class
        .data
        .get("spec")
        .and_then(|spec| spec.get("parametersRef"))
        .filter(|parameters| !parameters.is_null())
    else {
        return ACCEPTED.to_string();
    };
    let field = |key: &str| parameters.get(key).and_then(Value::as_str).unwrap_or("");
    let group = match field("group") {
        "" => "core",
        group => group,
    };
    let namespace = match field("namespace") {
        "" => String::new(),
        namespace => format!("{namespace}/"),
    };
    format!(
        "{ACCEPTED}; spec.parametersRef {group}/{} {namespace}{} is not read: this controller \
         supports no parameters, and the class's Gateways are served as without it",
        field("kind"),
        field("name")
    )
}

/// The `status.conditions` to write on a GatewayClass, or `None` when it
/// already reads them and `features`.
fn gatewayclass_status(
    current: &DynamicObject,
    features: &[GatewayClassStatusSupportedFeatures],
) -> Option<Vec<RawCondition>> {
    let status = current.data.get("status");
    let cur = raw_list(status, "conditions");
    let desired = build_conditions(
        GATEWAY_CLASS_CONDITIONS,
        &[Desired {
            type_: "Accepted",
            status: true,
            reason: "Accepted",
            message: gatewayclass_accepted_message(current),
        }],
        cur,
        // The object's own generation is one this condition holds for: it reads
        // only `controllerName`, which is immutable for the life of the object,
        // and `parametersRef`, off this very object.
        current.metadata.generation,
    );
    // The no-op guard has to cover the features too. Comparing conditions
    // alone means a list changed by a version bump — the whole reason it is
    // versioned against the run log — or by a change of exposure or of h2c
    // prior knowledge would be computed and then never written, because
    // the conditions it travels with did not move.
    let features_unchanged = features_equal(raw_list(status, "supportedFeatures"), features);
    (cur != Some(desired.as_slice()) || !features_unchanged).then_some(desired)
}

async fn write_gatewayclass(
    client: &Client,
    gc: &GatewayClassResult,
    features: &[GatewayClassStatusSupportedFeatures],
) -> Result<(), kube::Error> {
    let api = raw_api::<GatewayClass>(client, None);
    let mut conflicts = 0;
    loop {
        let current = api.get(&gc.name).await?;
        let Some(desired) = gatewayclass_status(&current, features) else {
            return Ok(());
        };
        crowded_out(GATEWAY_CLASS_CONDITIONS, &desired, "status.conditions")?;
        // `desired` is the merged list, so a write that lands on a newer
        // version would put back what that version removed or drop what it
        // added. The precondition makes such a write fail instead.
        let version = current.metadata.resource_version.as_ref().ok_or_else(|| {
            kube::Error::Service(Box::new(std::io::Error::other(
                "GatewayClass has no resourceVersion",
            )))
        })?;
        let patch = json!({
            "metadata": { "resourceVersion": version },
            "status": { "conditions": desired, "supportedFeatures": features },
        });
        match api
            .patch_status(&gc.name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            Err(kube::Error::Api(error)) if error.code == 409 && conflicts < 2 => {
                conflicts += 1;
                // Someone wrote between GET and PATCH — most often another
                // replica, writing this same status, which every replica of
                // the default instance does. Re-read and merge again: what it
                // wrote is then usually what we want, and the pass ends there,
                // with at most three attempts in all.
            }
            Err(error) => return Err(error),
            Ok(_) => {
                debug!(name = %gc.name, "GatewayClass status updated");
                return Ok(());
            }
        }
    }
}

/// One `Gateway.status.listeners[]` entry as written: kopium's
/// `GatewayStatusListeners`, its conditions kept as read (see [`RawCondition`]).
#[derive(Debug, Serialize)]
struct ListenerStatus {
    name: String,
    #[serde(rename = "supportedKinds")]
    supported_kinds: Vec<GatewayStatusListenersSupportedKinds>,
    #[serde(rename = "attachedRoutes")]
    attached_routes: i32,
    conditions: Vec<RawCondition>,
}

/// Build `Gateway.status.listeners[]`, reusing each listener condition's previous
/// `lastTransitionTime` (matched by listener name) so repeated writes are stable.
/// The conditions carry the generation `gw` was built from.
fn build_listeners_status(gw: &GatewayResult, current: &DynamicObject) -> Vec<ListenerStatus> {
    let cur_listeners = raw_list(current.data.get("status"), "listeners").unwrap_or_default();
    gw.listeners
        .iter()
        .map(|l| {
            let prev = cur_listeners
                .iter()
                .find(|cl| cl["name"] == l.name)
                .and_then(|cl| raw_list(Some(cl), "conditions"));
            // Problems that name this listener carry the user-facing detail
            // for its False conditions.
            let own_problems = || {
                gw.problems
                    .iter()
                    .filter(|p| p.listener() == Some(l.name.as_str()))
            };
            let listener_problems: Vec<&Problem> = own_problems().filter(|p| is_cause(p)).collect();
            let conditions = build_conditions(
                LISTENER_CONDITIONS,
                &[
                    Desired {
                        type_: "Accepted",
                        status: l.accepted,
                        reason: l.accepted_reason,
                        message: if l.accepted {
                            "Listener accepted by sozu-gateway".to_string()
                        } else {
                            problems_message(
                                &listener_problems,
                                "Listener cannot be accepted as declared",
                            )
                        },
                    },
                    Desired {
                        type_: "Programmed",
                        status: l.programmed,
                        reason: l.programmed_reason,
                        message: with_unread_options(
                            if l.programmed {
                                // A name an older object claims leaves the
                                // listener programmed — its routes are served,
                                // under that object's certificate — so the loss is
                                // told here, as an L4 route conflict is told in a
                                // route's Accepted condition.
                                let claimed: Vec<&Problem> = listener_problems
                                    .iter()
                                    .copied()
                                    .filter(|p| matches!(p, Problem::CertificateNameClaimed { .. }))
                                    .collect();
                                problems_message(&claimed, "Listener programmed into Sōzu")
                            } else {
                                problems_message(
                                    &listener_problems,
                                    "Listener could not be programmed into Sōzu",
                                )
                            },
                            own_problems(),
                        ),
                    },
                    Desired {
                        type_: "ResolvedRefs",
                        status: l.resolved_refs,
                        reason: l.resolved_refs_reason,
                        message: if l.resolved_refs {
                            "Listener references resolved".to_string()
                        } else {
                            problems_message(
                                &listener_problems,
                                "Listener references could not be resolved",
                            )
                        },
                    },
                ],
                prev,
                gw.generation,
            );
            ListenerStatus {
                name: l.name.clone(),
                supported_kinds: l
                    .supported_kinds
                    .iter()
                    .map(|k| GatewayStatusListenersSupportedKinds {
                        group: Some(GW_GROUP.to_string()),
                        kind: k.clone(),
                    })
                    .collect(),
                attached_routes: l.attached_routes,
                conditions,
            }
        })
        .collect()
}

/// `published` is what the Service in front of the proxy publishes: the
/// Gateway's requested addresses are checked against it
/// ([`address_shortfall`]), and while it is pending its reason, which names
/// the Service waited for, is the `AddressNotAssigned` message.
fn build_gateway_conditions(
    gw: &GatewayResult,
    current: &DynamicObject,
    published: &Publication,
) -> Vec<RawCondition> {
    let cur = raw_list(current.data.get("status"), "conditions");
    let all_problems: Vec<&Problem> = gw.problems.iter().filter(|p| is_cause(p)).collect();
    let (programmed, reason, mut message) = if !gw.programmed {
        let mut message = problems_message(&all_problems, "No listeners could be programmed");
        // `Invalid` stays the reason, but a requested address that cannot be
        // met is still told: the API wants it in the conditions whatever
        // else is wrong, and it would otherwise surface only once the
        // listeners are fixed. Only a request is told here; a Gateway that
        // requests nothing keeps its listener message alone. Nothing of it is
        // served, so nothing says it is.
        if !gw.requested_addresses.is_empty() {
            if let Some((_, shortfall)) = address_shortfall(&gw.requested_addresses, published) {
                message.push_str("; ");
                message.push_str(&shortfall);
            }
        }
        (false, "Invalid", message)
    } else if let Some((reason, mut message)) =
        address_shortfall(&gw.requested_addresses, published)
    {
        // Programmed listeners are served on the published addresses whatever
        // the request; only when there are some does the message say so.
        if matches!(published, Publication::Ready(_)) {
            message.push_str("; meanwhile its programmed listeners are served on those addresses");
        }
        (false, reason, message)
    } else {
        (
            true,
            "Programmed",
            "Listeners programmed into Sōzu".to_string(),
        )
    };
    if let Some(cut) = addresses_cut(published) {
        message.push_str("; ");
        message.push_str(&cut);
    }
    let mut desired = vec![
        Desired {
            type_: "Accepted",
            status: gw.accepted,
            reason: gw.accepted_reason,
            message: if gw.accepted_reason == "Accepted" {
                "Accepted by sozu-gateway".to_string()
            } else {
                problems_message(&all_problems, "One or more listeners are invalid")
            },
        },
        Desired {
            type_: "Programmed",
            status: programmed,
            reason,
            message,
        },
    ];
    // Present only while `spec.tls.frontend` selects `AllowInsecureFallback`:
    // the Gateway API removes it as soon as the mode goes back. The type is
    // one of `GATEWAY_CONDITIONS`, so leaving it out of this one merge is what
    // removes it, and the conditions of other controllers are carried through
    // once, whichever of ours are wanted.
    if gw.insecure_frontend_validation {
        desired.push(Desired {
            type_: "InsecureFrontendValidationMode",
            status: true,
            reason: "ConfigurationChanged",
            message: "spec.tls.frontend selects AllowInsecureFallback; this controller \
                      cannot request client certificates on Sōzu that way, so the HTTPS \
                      listeners it covers are not served (see their Accepted condition)"
                .to_string(),
        });
    }
    build_conditions(GATEWAY_CONDITIONS, &desired, cur, gw.generation)
}

/// Why the Gateway does not have the addresses it should, as the `Programmed`
/// reason and message, or `None` when it does.
///
/// A Gateway is served on the addresses of the Service in front of its Sōzu
/// and nowhere else: the publish Service, shared by every Gateway of the
/// instance, or a provisioned instance's own Service, which nothing projects
/// a requested address onto yet. So a requested address is one the gateway
/// can use exactly when that Service publishes it. The Gateway API requires
/// a requested address that is unavailable to be told in the conditions
/// (`spec.addresses`), with `AddressNotUsable` when a value was given and
/// `AddressNotAssigned` when none could be assigned.
///
/// A Gateway whose listeners are programmed stays served on the published
/// addresses meanwhile, and `status.addresses` keeps listing them: that list
/// is where the Gateway is reachable, which the API lets differ from the
/// request when "a specified address was unusable". Withdrawing its routes
/// would not move it anywhere else. A controller with no publish Service
/// knows of no address at all, so it cannot tell a requested one is in use
/// and reports it, rather than read `Programmed: True` over a request nothing
/// checked.
///
/// A request is met by what `status.addresses` lists ([`status_addresses`]),
/// never by an address cut from that list, so the condition and the list
/// always agree. The message says nothing of whether the Gateway is served:
/// that depends on its listeners, which the caller knows.
fn address_shortfall(
    requested: &[RequestedAddress],
    published: &Publication,
) -> Option<(&'static str, String)> {
    let addresses = match published {
        // Whatever was requested, no address is known yet; why, naming the
        // Service waited for and what would give it an address, is the
        // whole message.
        Publication::Pending(waiting) => return Some(("AddressNotAssigned", waiting.clone())),
        _ if requested.is_empty() => return None,
        Publication::NotPublished => None,
        Publication::Ready(addresses) => Some(addresses.as_slice()),
    };
    let held = status_addresses(requested, addresses.unwrap_or_default());
    let missing = |given: bool| -> Vec<&RequestedAddress> {
        requested
            .iter()
            .filter(|want| want.value.is_some() == given)
            .filter(|want| !held.iter().any(|have| address_matches(want, have)))
            .collect()
    };
    let (unusable, unassigned) = (missing(true), missing(false));
    // The types an empty value asks for and the gateway has none of.
    let unassigned_types = || {
        let types: BTreeSet<&str> = unassigned
            .iter()
            .map(|want| want.address_type.as_str())
            .collect();
        types.into_iter().collect::<Vec<_>>().join(" or ")
    };
    let (reason, subject, advice) = if !unusable.is_empty() {
        let values = list_message(unusable.iter().map(|want| {
            format!(
                "{:?} ({})",
                want.value.as_deref().unwrap_or_default(),
                want.address_type.as_str()
            )
        }));
        let mut subject = match unusable.as_slice() {
            [_] => format!("Requested address {values} is not available"),
            _ => format!("Requested addresses {values} are not available"),
        };
        // `AddressNotUsable` is the one reason; the message still names every
        // shortfall, so the request is fixed in one round.
        let advice = if unassigned.is_empty() {
            "Request one of those, or leave the value empty"
        } else {
            subject.push_str(&format!(
                ", and no {} address can be assigned",
                unassigned_types()
            ));
            "Request one of those"
        };
        ("AddressNotUsable", subject, advice)
    } else if !unassigned.is_empty() {
        (
            "AddressNotAssigned",
            format!("No {} address can be assigned", unassigned_types()),
            "Request a type of address it has",
        )
    } else {
        return None;
    };
    let message = match addresses {
        Some(addresses) => {
            let published = list_message(addresses.iter().map(|have| {
                format!(
                    "{:?} ({})",
                    have.value,
                    have.r#type.as_deref().unwrap_or("IPAddress")
                )
            }));
            format!(
                "{subject}: a Gateway has only the addresses of the Service in front of its \
                 proxy, which are {published}. {advice}"
            )
        }
        None => format!(
            "{subject}: this gateway publishes no address (no publish Service is configured, \
             or its type, such as NodePort, carries none), so it can neither assign one nor \
             tell that one is in use. Configure a LoadBalancer or ClusterIP publish Service \
             (--publish-service; the Helm chart publishes its own Service, whose type is its \
             service.type value, or gatewayProvisioning.service.type for a provisioned \
             Gateway), or remove the request"
        ),
    };
    Some((reason, message))
}

/// Does the published address `have` satisfy the request `want`? Types must
/// agree; IPs compare as addresses, so `2001:DB8::1` is `2001:db8::1` and the
/// IPv4-mapped `::ffff:198.51.100.4` (which the CRD admits as IPv6) is
/// `198.51.100.4`, and hostnames compare without case. A request with no value
/// takes any address of its type.
///
/// `have` is one of the addresses `status.addresses` lists, which is what the
/// API wants every assigned address to appear in: a load-balancer ingress
/// point carrying both an IP and a hostname contributes both
/// ([`gateway_addresses`]), so either one meets a request.
fn address_matches(want: &RequestedAddress, have: &GatewayStatusAddresses) -> bool {
    if have.r#type.as_deref().unwrap_or("IPAddress") != want.address_type.as_str() {
        return false;
    }
    let Some(value) = &want.value else {
        return true;
    };
    match want.address_type {
        AddressType::IpAddress => {
            match (
                value.parse::<std::net::IpAddr>(),
                have.value.parse::<std::net::IpAddr>(),
            ) {
                (Ok(want), Ok(have)) => want.to_canonical() == have.to_canonical(),
                _ => *value == have.value,
            }
        }
        AddressType::Hostname => value.eq_ignore_ascii_case(&have.value),
    }
}

/// The most addresses a Gateway's `status.addresses` holds, the CRD's
/// `maxItems`: the apiserver refuses a longer list, and with it the whole
/// status patch, conditions and listeners included.
const MAX_STATUS_ADDRESSES: usize = 16;

/// The addresses a Gateway's `status.addresses` lists, out of the `published`
/// ones (in [`gateway_addresses`]' order), at most [`MAX_STATUS_ADDRESSES`].
///
/// One address meeting each request comes first, in the order requested (an
/// address that already meets an earlier request meets a later one too, and
/// a request with no value takes the first published address of its type),
/// then the others in the published order, up to the limit. A Gateway
/// requests at most sixteen addresses (the CRD's `maxItems` on
/// `spec.addresses`), so a request the Service can meet is always met by the
/// list, however many addresses are cut; a Gateway that requests nothing
/// lists the first sixteen. Fixed for fixed inputs, so a resync rewrites
/// nothing.
fn status_addresses(
    requested: &[RequestedAddress],
    published: &[GatewayStatusAddresses],
) -> Vec<GatewayStatusAddresses> {
    let mut first: Vec<usize> = Vec::new();
    for want in requested {
        if first
            .iter()
            .any(|&index| address_matches(want, &published[index]))
        {
            continue;
        }
        if let Some(index) = published
            .iter()
            .position(|have| address_matches(want, have))
        {
            first.push(index);
        }
    }
    let rest = (0..published.len()).filter(|index| !first.contains(index));
    first
        .iter()
        .copied()
        .chain(rest)
        .take(MAX_STATUS_ADDRESSES)
        .map(|index| published[index].clone())
        .collect()
}

/// What the `Programmed` message says when the Service publishes more
/// addresses than `status.addresses` holds, so a cut is never silent.
fn addresses_cut(published: &Publication) -> Option<String> {
    let total = published.addresses().len();
    (total > MAX_STATUS_ADDRESSES).then(|| {
        format!(
            "status.addresses lists {MAX_STATUS_ADDRESSES} of the {total} addresses of the \
             Service in front of the proxy, the most the Gateway API allows: one meeting each \
             spec.addresses entry first, then the others in the Service's order"
        )
    })
}

/// A few items joined for a condition message, the rest counted: a Gateway
/// requests at most 16 addresses, but a Service can carry many more.
fn list_message(items: impl Iterator<Item = String>) -> String {
    const SHOWN: usize = 5;
    let items: Vec<String> = items.collect();
    let mut message = items[..items.len().min(SHOWN)].join(", ");
    if items.len() > SHOWN {
        message.push_str(&format!(" (+{} more)", items.len() - SHOWN));
    }
    message
}

/// What a Gateway's status is written with. An empty `addresses` leaves the
/// list alone.
struct GatewayStatusWrite {
    conditions: Vec<RawCondition>,
    listeners: Vec<ListenerStatus>,
    addresses: Vec<GatewayStatusAddresses>,
}

/// The status to write on a Gateway, or `None` when `current` already reads it.
/// `attached_listener_sets`: the `status.attachedListenerSets` to report, or
/// `None` to leave the field alone (the cluster serves no ListenerSet).
fn gateway_status(
    gw: &GatewayResult,
    current: &DynamicObject,
    published: &Publication,
    attached_listener_sets: Option<i32>,
) -> Option<GatewayStatusWrite> {
    let status = current.data.get("status");
    let cur = raw_list(status, "conditions");
    let conditions = build_gateway_conditions(gw, current, published);
    let listeners = build_listeners_status(gw, current);
    let addresses = status_addresses(&gw.requested_addresses, published.addresses());
    // Publish the LoadBalancer address into the Gateway's status (what
    // external-dns's gateway-httproute source reads), at most the sixteen the
    // CRD admits (`status_addresses`). Skipped when there is no address yet.
    // Scope alone cannot attribute an old address to a previous instance;
    // preserve it while Programmed=False signals the pending state.
    let addresses_unchanged =
        addresses.is_empty() || list_unchanged(raw_list(status, "addresses"), &addresses);
    let listeners_unchanged = list_unchanged(raw_list(status, "listeners"), &listeners);
    // Both condition lists, the Gateway's and each listener's, are merged ones
    // that carry other controllers' conditions as read: only ours can differ,
    // so a foreign write alone never makes this pass patch.
    let conditions_unchanged = cur == Some(conditions.as_slice());
    // Absent reads as 0, which is what it means (the conformance suite reads it
    // so too). Comparing it with `None` instead would re-patch on every pass
    // against a Gateway CRD older than the field, which prunes it: the count
    // goes out with the next write that has a reason of its own.
    let attached_unchanged = attached_listener_sets.is_none_or(|count| {
        status
            .and_then(|s| s.get("attachedListenerSets"))
            .and_then(Value::as_i64)
            .unwrap_or(0)
            == i64::from(count)
    });
    if conditions_unchanged && addresses_unchanged && listeners_unchanged && attached_unchanged {
        return None;
    }
    Some(GatewayStatusWrite {
        conditions,
        listeners,
        addresses,
    })
}

/// `attached_listener_sets`: see [`gateway_status`].
async fn write_gateway(
    client: &Client,
    gw: &GatewayResult,
    published: &Publication,
    attached_listener_sets: Option<i32>,
) -> Result<(), kube::Error> {
    let api = raw_api::<Gateway>(client, Some(&gw.namespace));
    let current = api.get(&gw.name).await?;
    if current.metadata.uid != gw.uid {
        // A Gateway recreated after the build belongs to a different worker.
        // Its name alone must not inherit the previous instance's addresses.
        return Ok(());
    }
    if current.metadata.generation != gw.generation {
        // The spec moved on after the build. Stamping this result with the
        // live generation would declare a spec observed (and programmed) that
        // no build has seen; the watch event for that change brings the
        // reconcile that reports it. `status.addresses` waits with the
        // conditions: it is published by that same reconcile, so a reflector
        // lagging the apiserver holds it back until its watch catches up. The
        // `resourceVersion` precondition below closes the same window between
        // this read and the patch.
        debug!(
            namespace = %gw.namespace,
            name = %gw.name,
            built = ?gw.generation,
            live = ?current.metadata.generation,
            "Gateway status deferred: its spec changed since the build"
        );
        return Ok(());
    }
    let Some(GatewayStatusWrite {
        conditions,
        listeners,
        addresses,
    }) = gateway_status(gw, &current, published, attached_listener_sets)
    else {
        return Ok(());
    };
    crowded_out(GATEWAY_CONDITIONS, &conditions, "status.conditions")?;
    for listener in &listeners {
        crowded_out(
            LISTENER_CONDITIONS,
            &listener.conditions,
            &format!("the conditions of listener {}", listener.name),
        )?;
    }
    let mut status = serde_json::Map::new();
    status.insert("conditions".to_string(), json!(conditions));
    status.insert("listeners".to_string(), json!(listeners));
    if !addresses.is_empty() {
        status.insert("addresses".to_string(), json!(addresses));
    }
    if let Some(count) = attached_listener_sets {
        status.insert("attachedListenerSets".to_string(), json!(count));
    }
    let uid = current.metadata.uid.as_ref().ok_or_else(|| {
        kube::Error::Service(Box::new(std::io::Error::other("Gateway has no UID")))
    })?;
    let version = current.metadata.resource_version.as_ref().ok_or_else(|| {
        kube::Error::Service(Box::new(std::io::Error::other(
            "Gateway has no resourceVersion",
        )))
    })?;
    let patch = json!({
        "metadata": { "uid": uid, "resourceVersion": version },
        "status": status,
    });
    api.patch_status(&gw.name, &PatchParams::default(), &Patch::Merge(&patch))
        .await?;
    debug!(namespace = %gw.namespace, name = %gw.name, "Gateway status updated");
    Ok(())
}

/// What the publish Service can contribute to `status.addresses` right now.
/// One named state rather than an `Option` whose emptiness re-encodes "pending":
/// `Programmed` gates on that distinction, and "not configured" and "this type
/// publishes no address" are the same outcome for entirely different reasons.
#[derive(Debug)]
pub(crate) enum Publication {
    /// No publish Service configured, or its type publishes no address.
    NotPublished,
    /// Configured, but no address exists yet: why, naming the Service and
    /// what would give it one, as the API asks of an `AddressNotAssigned`
    /// message. On a cluster without a load-balancer implementation, every
    /// Gateway of a default install reads it.
    Pending(String),
    Ready(Vec<GatewayStatusAddresses>),
}

impl Publication {
    fn addresses(&self) -> &[GatewayStatusAddresses] {
        match self {
            Publication::Ready(addresses) => addresses,
            _ => &[],
        }
    }
}

/// A configured publish Service (`namespace`, `name`) must reach the cache
/// before the Gateway can claim its address is ready. Once observed, only
/// address-bearing Service types make publication a readiness gate; NodePort
/// keeps listener-only status, but for a Gateway that requests an address,
/// until node address publication is supported — which is one arm here, and
/// nothing anywhere else.
pub(crate) fn publication(configured: Option<(&str, &str)>, svc: Option<&Service>) -> Publication {
    let Some((namespace, name)) = configured else {
        return Publication::NotPublished;
    };
    let Some(svc) = svc else {
        return Publication::Pending(format!(
            "Publish Service {namespace}/{name} (--publish-service) not found; its address is \
             published once it exists"
        ));
    };
    let type_ = svc.spec.as_ref().and_then(|s| s.type_.as_deref());
    if !matches!(type_, Some("LoadBalancer" | "ClusterIP")) {
        return Publication::NotPublished;
    }
    let addresses = gateway_addresses(svc);
    if !addresses.is_empty() {
        return Publication::Ready(addresses);
    }
    Publication::Pending(if type_ == Some("LoadBalancer") {
        format!(
            "Waiting for LoadBalancer Service {namespace}/{name} to receive an address from the \
             cluster's load-balancer implementation; where there is none, a ClusterIP Service \
             publishes its cluster IP instead"
        )
    } else {
        format!(
            "ClusterIP Service {namespace}/{name} has no cluster IP to publish (a headless \
             Service has none)"
        )
    })
}

/// Map the publish Service's load-balancer address(es) to Gateway status
/// addresses: an ingress point's IP as `IPAddress`, its hostname as
/// `Hostname`, and both when it carries both, since the load balancer answers
/// on each (the Ingress status lists both fields too). In the canonical
/// [`lb_points`] order, IP first within a point, each address once: a
/// hostname several points share is one address.
pub(crate) fn gateway_addresses(svc: &Service) -> Vec<GatewayStatusAddresses> {
    let points = lb_points(svc);
    if points.is_empty() {
        if let Some(spec) = svc
            .spec
            .as_ref()
            .filter(|s| s.type_.as_deref() == Some("ClusterIP"))
        {
            return spec
                .cluster_ips
                .iter()
                .flatten()
                .chain(spec.cluster_ip.iter())
                .filter_map(|ip| ip.parse::<std::net::IpAddr>().ok())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .map(|ip| GatewayStatusAddresses {
                    r#type: Some("IPAddress".into()),
                    value: ip.to_string(),
                })
                .collect();
        }
    }
    let mut seen = std::collections::HashSet::new();
    points
        .into_iter()
        .flat_map(|p| {
            [("IPAddress", p.ip), ("Hostname", p.hostname)]
                .into_iter()
                .filter_map(|(address_type, value)| {
                    Some((address_type, value.filter(|v| !v.is_empty())?))
                })
        })
        .filter(|(address_type, value)| seen.insert((*address_type, value.clone())))
        .map(|(address_type, value)| GatewayStatusAddresses {
            r#type: Some(address_type.to_string()),
            value,
        })
        .collect()
}

/// One entry of a route's `status.parents[]`, in the shape **every** Gateway
/// API route kind shares.
///
/// kopium emits a distinct struct per kind with no trait in common, so this is
/// the controller-side neutral one. It serialises to byte-identical JSON (same
/// field names, same `skip_serializing_if`, conditions kept as read, see
/// [`RawCondition`]), which is what makes it usable both as what we read the
/// current status into and as what we patch back: an entry of another
/// controller goes back as it was read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RouteParentStatus {
    pub conditions: Vec<RawCondition>,
    #[serde(rename = "controllerName")]
    pub controller_name: String,
    #[serde(rename = "parentRef")]
    pub parent_ref: RouteParentRef,
}

/// The `parentRef` a status entry answers for. Its identity is the **whole**
/// reference, `sectionName` and `port` included: a route may legally name the
/// same Gateway several times, once per listener, and each of those parentRefs
/// gets its own entry. Matching on `(name, namespace)` alone collapses them.
/// Two spellings of one reference are one identity, see
/// [`RouteParentRef::same_parent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteParentRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<i32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "sectionName"
    )]
    pub section_name: Option<String>,
}

impl RouteParentRef {
    /// Whether two references on one route name the same parent once the
    /// Gateway API's defaults fill what either leaves out: the Gateway group
    /// and kind, and the route's own namespace (the same defaults
    /// [`GatewayScope::owns_parent`] reads ownership with). `sectionName` and
    /// `port` compare as given: leaving one out names the whole Gateway, not
    /// a default listener. Literal equality would miss an entry of ours
    /// written without its namespace while ownership claims it, so a fresh
    /// entry would replace it and the conditions of other controllers in it
    /// would be lost. Matched this way, it keeps its conditions and goes back
    /// once with the reference spelled out, as we write every one of ours.
    fn same_parent(&self, other: &RouteParentRef, route_namespace: &str) -> bool {
        let same = |a: &Option<String>, b: &Option<String>, default: &str| {
            a.as_deref().unwrap_or(default) == b.as_deref().unwrap_or(default)
        };
        same(&self.group, &other.group, GW_GROUP)
            && same(&self.kind, &other.kind, "Gateway")
            && same(&self.namespace, &other.namespace, route_namespace)
            && self.name == other.name
            && self.section_name == other.section_name
            && self.port == other.port
    }
}

/// A Gateway API route kind that reports per-parent status.
///
/// The writer reads the route it patches untyped (see [`RawCondition`]), so
/// the one thing a *cached* route object must offer is whether it holds an
/// entry of ours: a route whose last parent left still needs that entry
/// pruned. Everything else (condition building, the loop-safety comparison,
/// the patch) is kind-independent.
pub trait RouteParents {
    /// Whether any existing entry is ours. Most cached routes belong to
    /// another instance, so the check runs far more often than a write.
    fn has_owned_parent(
        &self,
        controller_name: &str,
        scope: &GatewayScope,
        namespace: &str,
    ) -> bool;
}

/// Implement [`RouteParents`] for one kopium-generated route kind. The bodies
/// are identical; only the types differ, and they have no trait in common to
/// abstract over.
macro_rules! impl_route_parents {
    ($kind:ty) => {
        impl RouteParents for $kind {
            fn has_owned_parent(
                &self,
                controller_name: &str,
                scope: &GatewayScope,
                namespace: &str,
            ) -> bool {
                self.status.iter().flat_map(|s| s.parents.iter()).any(|p| {
                    p.controller_name == controller_name
                        && scope.owns_parent(
                            namespace,
                            p.parent_ref.group.as_deref(),
                            p.parent_ref.kind.as_deref(),
                            p.parent_ref.namespace.as_deref(),
                            &p.parent_ref.name,
                        )
                })
            }
        }
    };
}

impl_route_parents!(HttpRoute);
impl_route_parents!(TcpRoute);
impl_route_parents!(UdpRoute);
impl_route_parents!(GrpcRoute);

/// The parentRef this controller writes for a parent it resolved, the group,
/// kind and namespace spelled out.
fn gateway_parent_ref(p: &RouteParentResult) -> RouteParentRef {
    RouteParentRef {
        group: Some(GW_GROUP.to_string()),
        kind: Some("Gateway".to_string()),
        name: p.gateway_name.clone(),
        namespace: Some(p.gateway_namespace.clone()),
        port: p.port,
        section_name: p.section_name.clone(),
    }
}

/// The `status.parents[]` we want on a route, **in place**, as
/// [`policy_ancestors`] does for a policy: every entry another controller or
/// Gateway instance owns kept as read where it stands, each of ours still
/// wanted rewritten where it stands, keeping the conditions of types other
/// than ours that it already holds, ours no longer wanted dropped, and only
/// the parents not listed yet appended, in the route's own order. No writer
/// ever moves an entry, so two controllers sharing a route never undo each
/// other's order: with "ours last", two releases with a `controllerName` each
/// swapped their entries on every pass, each patch waking the other. The API
/// gives the order no meaning.
///
/// Pure, so the loop-safety property is testable without an apiserver: feeding
/// this function its own output must be a fixed point, or the controller
/// re-patches on every reconcile.
fn route_parents(
    controller_name: &str,
    route: &RouteResult,
    current: &[RouteParentStatus],
    generation: Option<i64>,
    scope: &GatewayScope,
) -> Vec<RouteParentStatus> {
    let entry = |parent: &RouteParentResult, existing: Option<&RouteParentStatus>| {
        let parent_problems: Vec<&Problem> = parent.problems.iter().collect();
        let mut desired = vec![
            Desired {
                type_: "Accepted",
                status: parent.accepted,
                reason: parent.accepted_reason,
                // What an accepted route asks for and does not get stays in
                // its status: the Warning Event is published once and
                // expires, after which the route would read plainly
                // accepted. Sorted and deduped, so the patch stays a no-op.
                // A retry gap that took its rule out is told with that rule
                // in `PartiallyInvalid` instead.
                message: if parent.accepted {
                    let caveats: Vec<_> = parent_problems
                        .iter()
                        .copied()
                        .filter(|problem| match problem {
                            Problem::L4RouteConflict { .. }
                            | Problem::RouteKindConflict { .. }
                            | Problem::DefaultCertificateServed { .. } => true,
                            Problem::RetryUnsupported { gap } => !gap.skips_rule(),
                            _ => false,
                        })
                        .collect();
                    problems_message(&caveats, "Route accepted by sozu-gateway")
                } else {
                    problems_message(&parent_problems, "Route does not bind to this parent")
                },
            },
            Desired {
                type_: "ResolvedRefs",
                status: parent.resolved_refs,
                reason: parent.resolved_refs_reason,
                message: if parent.resolved_refs {
                    "All backend references resolved".to_string()
                } else {
                    problems_message(
                        &parent_problems,
                        "One or more backend references could not be resolved",
                    )
                },
            },
        ];
        // Only ever `True`, and only beside `Accepted: True`: the Gateway API
        // forbids it on a route that is fully valid, fully invalid or not
        // accepted. Left out of `desired`, the `PartiallyInvalid` our entry
        // holds is removed once the dropped rules are fixed: the type is one
        // of `ROUTE_PARENT_CONDITIONS`, ours whether or not this pass writes
        // it. Another controller's entry, and its own, are left as read.
        if parent.accepted && !parent.dropped_rules.is_empty() {
            desired.push(Desired {
                type_: "PartiallyInvalid",
                status: true,
                reason: "UnsupportedValue",
                message: dropped_rules_message(&parent.dropped_rules),
            });
        }
        let conditions = build_conditions(
            ROUTE_PARENT_CONDITIONS,
            &desired,
            existing.map(|p| p.conditions.as_slice()),
            generation,
        );
        RouteParentStatus {
            conditions,
            controller_name: controller_name.to_string(),
            parent_ref: gateway_parent_ref(parent),
        }
    };
    let mut wanted: Vec<Option<&RouteParentResult>> = route
        .parents
        .iter()
        .filter(|p| scope.owns_gateway(&p.gateway_namespace, &p.gateway_name))
        .map(Some)
        .collect();
    let mut parents: Vec<RouteParentStatus> = Vec::with_capacity(current.len());
    for c in current {
        if c.controller_name != controller_name || !owned_parent(scope, &route.namespace, c) {
            parents.push(c.clone());
            continue;
        }
        // The first entry naming a wanted parent is rewritten; a stale one, or
        // a second spelling of one parent, is dropped. Matched on the full
        // reference, defaults applied. Keying on (name, namespace) made two
        // parentRefs to one Gateway that differ only by `sectionName` share a
        // single entry: each pass rebuilt the second one against the first
        // one's conditions, `lastTransitionTime` moved, the no-op guard never
        // held, and the controller re-patched forever.
        let slot = wanted.iter_mut().find(|w| {
            w.is_some_and(|p| {
                c.parent_ref
                    .same_parent(&gateway_parent_ref(p), &route.namespace)
            })
        });
        if let Some(p) = slot.and_then(Option::take) {
            parents.push(entry(p, Some(c)));
        }
    }
    parents.extend(wanted.into_iter().flatten().map(|p| entry(p, None)));
    parents
}

fn owned_parent(scope: &GatewayScope, namespace: &str, parent: &RouteParentStatus) -> bool {
    let p = &parent.parent_ref;
    scope.owns_parent(
        namespace,
        p.group.as_deref(),
        p.kind.as_deref(),
        p.namespace.as_deref(),
        &p.name,
    )
}

/// A result computed from a specific cached generation. A status retry must
/// not label an older routing decision as observing a newer spec.
pub struct RouteStatusUpdate {
    route: RouteResult,
    generation: Option<i64>,
}

/// The routes whose status may need a write: those with a result, and those
/// still carrying an entry of ours to prune, but for those already reading
/// what would be written. The rest cost no request.
pub fn route_updates(
    results: &[RouteResult],
    inputs: &Inputs,
    controller_name: &str,
    scope: &GatewayScope,
) -> Vec<RouteStatusUpdate> {
    fn collect<K>(
        objects: &[Arc<K>],
        kind: RouteKind,
        results: &HashMap<(RouteKind, &str, &str), &RouteResult>,
        controller_name: &str,
        scope: &GatewayScope,
        updates: &mut Vec<RouteStatusUpdate>,
    ) where
        K: RouteParents + Resource + HasStatus,
        K::Status: Serialize,
    {
        for object in objects {
            let meta = object.meta();
            let namespace = meta.namespace.as_deref().unwrap_or("default");
            let name = meta.name.as_deref().unwrap_or_default();
            let result = results.get(&(kind, namespace, name)).copied();
            if result.is_none() && !object.has_owned_parent(controller_name, scope, namespace) {
                continue;
            }
            // A route absent from build results may have lost its last parent
            // or its Gateway. Its old owned status still needs pruning.
            let update = RouteStatusUpdate {
                route: result.cloned().unwrap_or_else(|| RouteResult {
                    kind,
                    namespace: namespace.to_string(),
                    name: name.to_string(),
                    uid: meta.uid.clone(),
                    parents: vec![],
                }),
                generation: meta.generation,
            };
            let cached = cached_object(object.as_ref());
            if built_from(&cached, &update.route.uid, update.generation)
                && matches!(
                    route_status(controller_name, &update, &cached, scope),
                    Ok(None)
                )
            {
                continue;
            }
            updates.push(update);
        }
    }
    let index: HashMap<(RouteKind, &str, &str), &RouteResult> = results
        .iter()
        .map(|r| ((r.kind, r.namespace.as_str(), r.name.as_str()), r))
        .collect();
    // One call per kind: `collect` is generic over the route type, and the
    // kopium-generated types share no trait to iterate them together.
    let mut updates = Vec::new();
    collect(
        &inputs.http_routes,
        RouteKind::HttpRoute,
        &index,
        controller_name,
        scope,
        &mut updates,
    );
    collect(
        &inputs.tcp_routes,
        RouteKind::TcpRoute,
        &index,
        controller_name,
        scope,
        &mut updates,
    );
    collect(
        &inputs.udp_routes,
        RouteKind::UdpRoute,
        &index,
        controller_name,
        scope,
        &mut updates,
    );
    collect(
        &inputs.grpc_routes,
        RouteKind::GrpcRoute,
        &index,
        controller_name,
        scope,
        &mut updates,
    );
    updates
}

/// The `status.parents` to write on a route, or `None` when `current` already
/// reads them.
fn route_status(
    controller_name: &str,
    update: &RouteStatusUpdate,
    current: &DynamicObject,
    scope: &GatewayScope,
) -> Result<Option<Vec<RouteParentStatus>>, kube::Error> {
    let current_parents: Vec<RouteParentStatus> =
        match current.data.get("status").and_then(|s| s.get("parents")) {
            Some(parents) => {
                serde_json::from_value(parents.clone()).map_err(kube::Error::SerdeError)?
            }
            None => Vec::new(),
        };
    let parents = route_parents(
        controller_name,
        &update.route,
        &current_parents,
        update.generation,
        scope,
    );
    Ok((current_parents != parents).then_some(parents))
}

async fn write_route<K>(
    client: &Client,
    controller_name: &str,
    update: &RouteStatusUpdate,
    scope: &GatewayScope,
) -> Result<(), kube::Error>
where
    K: Resource<Scope = NamespaceResourceScope>,
    K::DynamicType: Default,
{
    let route = &update.route;
    let api = raw_api::<K>(client, Some(&route.namespace));
    let mut conflicts = 0;
    loop {
        let current = api.get(&route.name).await?;
        if current.metadata.generation != update.generation || current.metadata.uid != route.uid {
            // The watch will rebuild the changed or recreated route. Reusing
            // this stale result would claim to have observed an unseen spec.
            return Ok(());
        }
        let Some(parents) = route_status(controller_name, update, &current, scope)? else {
            return Ok(());
        };
        for parent in parents
            .iter()
            .filter(|p| p.controller_name == controller_name)
        {
            crowded_out(
                ROUTE_PARENT_CONDITIONS,
                &parent.conditions,
                &format!("the conditions of parent {}", parent.parent_ref.name),
            )?;
        }
        let version = current.metadata.resource_version.as_ref().ok_or_else(|| {
            kube::Error::Service(Box::new(std::io::Error::other(
                "route has no resourceVersion",
            )))
        })?;
        let patch =
            json!({ "metadata": { "resourceVersion": version }, "status": { "parents": parents } });
        match api
            .patch_status(&route.name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            Err(kube::Error::Api(error)) if error.code == 409 && conflicts < 2 => {
                conflicts += 1;
                // Another instance wrote between GET and PATCH. Re-read its
                // entries and merge again, with at most three total attempts.
            }
            Err(error) => return Err(error),
            Ok(_) => {
                debug!(kind = route.kind.as_str(), namespace = %route.namespace, name = %route.name, "route status updated");
                return Ok(());
            }
        }
    }
}

// ---- ListenerSet status ----------------------------------------------------

/// What separates a refusal's message from the name of the controller that
/// wrote it. A ListenerSet's status names no controller, unlike a route's
/// parent entries, and another sozu-gateway deployment writes the very same
/// messages for its own Gateways: the name is how a refusal is known to be
/// ours to release, and theirs never. A GatewayClass `controllerName` holds no
/// space, so what follows the last separator is the whole name.
const REFUSED_BY: &str = "; refused by ";

/// The refusal's condition message: why, then whose. `why` is clipped to what
/// [`MAX_MESSAGE_BYTES`] leaves beside the name, so the clip
/// [`build_conditions`] applies to every message never cuts the name off: a
/// refusal without it would be nobody's, and never released. (A
/// `controllerName` is at most 253 bytes; a longer one names no GatewayClass,
/// so it answers no ListenerSet.)
fn refusal_message(why: &str, controller_name: &str) -> String {
    let by = format!("{REFUSED_BY}{controller_name}");
    format!(
        "{}{by}",
        clip(why, MAX_MESSAGE_BYTES.saturating_sub(by.len()))
    )
}

/// The ListenerSet status this instance answers for: one refusal per
/// ListenerSet naming a Gateway of our class, and the refusals of ours that
/// nothing of ours answers any more, to hand back to the CRD's `Pending`.
#[derive(Debug, Default)]
pub struct ListenerSetAnswers {
    pub refusals: Vec<ListenerSetResult>,
    pub releases: Vec<ListenerSetRelease>,
}

/// Narrows `inputs` to what this instance serves
/// ([`GatewayScope::filter_inputs`]), and returns the ListenerSet status it
/// answers, taken from `inputs` **before** they are narrowed.
///
/// A refusal never touches Sōzu, so which data plane serves its Gateway, if
/// any yet, does not matter to it. It is cluster-wide status, like
/// GatewayClass status, and goes to the default instance alone, over every
/// Gateway of our class: one writer, which survives every Gateway. Narrowed
/// first, the Ingress-only default of automatic provisioning would keep no
/// Gateway, answer nothing and release every refusal it wrote. The scoped
/// instances could not do it either: none owns the name a `parentRef` is
/// moved to, and a provisioned one stops reconciling the moment its Gateway
/// is deleted. Scoped instances answer nothing.
pub fn answer_listener_sets_then_scope(
    cfg: &BuildConfig,
    inputs: &mut Inputs,
    scope: &GatewayScope,
) -> ListenerSetAnswers {
    let answers = listener_set_answers(cfg, inputs, scope);
    scope.filter_inputs(inputs);
    answers
}

/// What `scope` answers of ListenerSet status, from `inputs` not yet narrowed
/// (see [`answer_listener_sets_then_scope`], the only way in).
fn listener_set_answers(
    cfg: &BuildConfig,
    inputs: &Inputs,
    scope: &GatewayScope,
) -> ListenerSetAnswers {
    if !scope.answers_listener_sets() {
        return ListenerSetAnswers::default();
    }
    let refusals = build_listener_sets(cfg, inputs);
    let releases = listener_set_releases(&refusals, &inputs.listener_sets, &cfg.controller_name);
    ListenerSetAnswers { refusals, releases }
}

/// One entry of a ListenerSet's `status.listeners` as written: kopium's
/// `ListenerSetStatusListeners`, its conditions kept as read (see
/// [`RawCondition`]). `supportedKinds` is left out: the listener is not
/// attached, so it supports no route kind, and saying nothing is the honest
/// spelling of that.
#[derive(Debug, Serialize)]
struct ListenerSetListenerStatus {
    name: String,
    #[serde(rename = "attachedRoutes")]
    attached_routes: i32,
    conditions: Vec<RawCondition>,
}

/// What a refused ListenerSet's status should read: its conditions, and its
/// `status.listeners` (empty when the refusal is about the whole set, which
/// removes the field). `Accepted` and `Programmed` replace the CRD's `Pending`
/// defaults; both carry the refusal's reason, as the Gateway API's own
/// examples do, and the problem saying why. Both condition lists are merged
/// ones ([`build_conditions`]): a condition of a type the API does not define
/// at that level stays where it was, as read.
///
/// Pure, so the loop-safety property is testable without an apiserver:
/// feeding it its own output must be a fixed point.
fn listener_set_status(
    ls: &ListenerSetResult,
    status: Option<&Value>,
    controller_name: &str,
) -> (Vec<RawCondition>, Vec<ListenerSetListenerStatus>) {
    let problems: Vec<&Problem> = ls.problems.iter().collect();
    let message = refusal_message(
        &problems_message(&problems, "ListenerSet refused by sozu-gateway"),
        controller_name,
    );
    let reason = ls.refusal.reason();
    let conditions = build_conditions(
        LISTENER_SET_CONDITIONS,
        &[
            Desired {
                type_: "Accepted",
                status: false,
                reason,
                message: message.clone(),
            },
            Desired {
                type_: "Programmed",
                status: false,
                reason,
                message,
            },
        ],
        raw_list(status, "conditions"),
        ls.generation,
    );

    let cur_listeners = raw_list(status, "listeners").unwrap_or_default();
    let listeners = ls
        .listeners
        .iter()
        .map(|name| {
            let prev = cur_listeners
                .iter()
                .find(|l| l["name"] == *name)
                .and_then(|l| raw_list(Some(l), "conditions"));
            let conditions = build_conditions(
                LISTENER_SET_LISTENER_CONDITIONS,
                &[
                    // The reason GEP-1713 sets aside for an implementation
                    // that rejects ListenerSet listeners: a Gateway here
                    // takes none beyond its own.
                    Desired {
                        type_: "Accepted",
                        status: false,
                        reason: "TooManyListeners",
                        message: "This controller attaches no ListenerSet listener: a Gateway \
                                  serves only the listeners it declares itself"
                            .to_string(),
                    },
                    Desired {
                        type_: "Programmed",
                        status: false,
                        reason: "Invalid",
                        message: "Listener not programmed into Sōzu: it is not attached"
                            .to_string(),
                    },
                ],
                prev,
                ls.generation,
            );
            ListenerSetListenerStatus {
                name: name.clone(),
                // Routes naming a ListenerSet are not attached to it.
                attached_routes: 0,
                conditions,
            }
        })
        .collect();
    (conditions, listeners)
}

/// Does the current status already read what we would write? An absent list
/// and an empty one are the same thing.
fn listener_set_status_unchanged(
    status: Option<&Value>,
    conditions: &[RawCondition],
    listeners: &[ListenerSetListenerStatus],
) -> bool {
    raw_list(status, "conditions").unwrap_or_default() == conditions
        && list_unchanged(raw_list(status, "listeners"), listeners)
}

async fn write_listener_set(
    client: &Client,
    ls: &ListenerSetResult,
    controller_name: &str,
) -> Result<(), kube::Error> {
    let api = raw_api::<ListenerSet>(client, Some(&ls.namespace));
    let current = api.get(&ls.name).await?;
    if current.metadata.generation != ls.generation || current.metadata.uid != ls.uid {
        // The watch rebuilds a changed or recreated ListenerSet. This result
        // would claim to have observed a spec it never saw.
        debug!(
            namespace = %ls.namespace,
            name = %ls.name,
            built = ?ls.generation,
            live = ?current.metadata.generation,
            "ListenerSet status deferred: it changed since the build"
        );
        return Ok(());
    }
    let status = current.data.get("status");
    let (conditions, listeners) = listener_set_status(ls, status, controller_name);
    if listener_set_status_unchanged(status, &conditions, &listeners) {
        return Ok(());
    }
    crowded_out(LISTENER_SET_CONDITIONS, &conditions, "status.conditions")?;
    for listener in &listeners {
        crowded_out(
            LISTENER_SET_LISTENER_CONDITIONS,
            &listener.conditions,
            &format!("the conditions of listener {}", listener.name),
        )?;
    }
    let version = current.metadata.resource_version.as_ref().ok_or_else(|| {
        kube::Error::Service(Box::new(std::io::Error::other(
            "ListenerSet has no resourceVersion",
        )))
    })?;
    // A merge patch replaces both lists whole; `null` removes `listeners`.
    let listeners = if listeners.is_empty() {
        Value::Null
    } else {
        json!(listeners)
    };
    let patch = json!({
        "metadata": { "resourceVersion": version },
        "status": { "conditions": conditions, "listeners": listeners },
    });
    match api
        .patch_status(&ls.name, &PatchParams::default(), &Patch::Merge(&patch))
        .await
    {
        // Someone wrote in between. That write is itself a watch event, so
        // the next pass re-reads it and merges our conditions again.
        Err(kube::Error::Api(error)) if error.code == 409 => {
            debug!(namespace = %ls.namespace, name = %ls.name, "ListenerSet status changed under us; the next pass rewrites it");
            Ok(())
        }
        Err(error) => Err(error),
        Ok(_) => {
            debug!(namespace = %ls.namespace, name = %ls.name, reason = ls.refusal.reason(), "ListenerSet status updated");
            Ok(())
        }
    }
}

/// A ListenerSet still reading a refusal of ours that nothing of ours answers
/// any more, to hand back to the CRD's `Pending`. Carries the identity and
/// generation it was chosen at, like [`RouteStatusUpdate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenerSetRelease {
    namespace: String,
    name: String,
    uid: Option<String>,
    generation: Option<i64>,
}

/// Does this ListenerSet status, as read, hold a refusal `controller_name`
/// wrote? Decided on its `Accepted` condition, the one both refusals and the
/// conformance suite key on: `False`, a refusal's reason, and our name after
/// [`REFUSED_BY`]. The name is the proof, never the words before it, so that a
/// build which rewords a refusal still releases those an earlier one wrote.
fn carries_our_refusal(status: Option<&Value>, controller_name: &str) -> bool {
    raw_list(status, "conditions")
        .unwrap_or_default()
        .iter()
        .find(|c| condition_type(c) == Some("Accepted"))
        .is_some_and(|c| {
            c["status"] == "False"
                && ListenerSetRefusal::ALL
                    .iter()
                    .any(|refusal| c["reason"] == refusal.reason())
                && c["message"]
                    .as_str()
                    .and_then(|message| message.rsplit_once(REFUSED_BY))
                    .is_some_and(|(_, by)| by == controller_name)
        })
}

/// The ListenerSets reading a refusal of ours that `answered` (every refusal
/// the default instance writes, over every Gateway of our class) leaves out:
/// whatever moved — the Gateway deleted or moved to another class, or the
/// `parentRef` moved to a missing Gateway, another class's or no Gateway at
/// all — nothing of ours answers them any more. A refusal another controller
/// wrote, another sozu-gateway deployment's included, names that controller
/// and is left alone, so two deployments never undo each other.
///
/// Read from the cache, so the common case (nothing of ours to release) costs
/// no apiserver call; the status of a ListenerSet that is answered is not even
/// looked at.
fn listener_set_releases(
    answered: &[ListenerSetResult],
    listener_sets: &[Arc<ListenerSet>],
    controller_name: &str,
) -> Vec<ListenerSetRelease> {
    let answered: HashSet<(&str, &str)> = answered
        .iter()
        .map(|r| (r.namespace.as_str(), r.name.as_str()))
        .collect();
    listener_sets
        .iter()
        .filter_map(|ls| {
            let namespace = ls.metadata.namespace.as_deref().unwrap_or("default");
            let name = ls.metadata.name.as_deref().unwrap_or_default();
            if answered.contains(&(namespace, name)) {
                return None;
            }
            // The cache decodes the status; the check reads it raw, as the
            // live object is read before a release.
            let status = serde_json::to_value(&ls.status).ok();
            carries_our_refusal(status.as_ref(), controller_name).then(|| ListenerSetRelease {
                namespace: namespace.to_string(),
                name: name.to_string(),
                uid: ls.metadata.uid.clone(),
                generation: ls.metadata.generation,
            })
        })
        .collect()
}

/// The conditions of a released ListenerSet: the CRD's own `Pending` pair,
/// byte for byte what it defaults a ListenerSet nobody answered to, in place
/// of our refusal, and every condition of a type the API does not define on a
/// ListenerSet where it was, as read ([`merge_conditions`]).
fn released_conditions(current: Option<&[RawCondition]>) -> Vec<RawCondition> {
    let pending = |type_: &'static str| {
        (
            type_,
            json!({
                "type": type_,
                "status": "Unknown",
                "reason": "Pending",
                "message": "Waiting for controller",
                "lastTransitionTime": "1970-01-01T00:00:00Z",
            }),
        )
    };
    merge_conditions(
        LISTENER_SET_CONDITIONS,
        &[pending("Accepted"), pending("Programmed")],
        current.unwrap_or_default(),
    )
}

async fn release_listener_set(
    client: &Client,
    release: &ListenerSetRelease,
    controller_name: &str,
) -> Result<(), kube::Error> {
    let api = raw_api::<ListenerSet>(client, Some(&release.namespace));
    let current = api.get(&release.name).await?;
    let status = current.data.get("status");
    if current.metadata.generation != release.generation
        || current.metadata.uid != release.uid
        || !carries_our_refusal(status, controller_name)
    {
        // Changed since the cache showed it, or answered by someone else
        // meanwhile: the watch brings a fresh decision.
        return Ok(());
    }
    let conditions = released_conditions(raw_list(status, "conditions"));
    crowded_out(LISTENER_SET_CONDITIONS, &conditions, "status.conditions")?;
    let version = current.metadata.resource_version.as_ref().ok_or_else(|| {
        kube::Error::Service(Box::new(std::io::Error::other(
            "ListenerSet has no resourceVersion",
        )))
    })?;
    // The listener entries are ours: nothing else answers a ListenerSet that
    // reads our refusal.
    let patch = json!({
        "metadata": { "resourceVersion": version },
        "status": { "conditions": conditions, "listeners": Value::Null },
    });
    match api
        .patch_status(
            &release.name,
            &PatchParams::default(),
            &Patch::Merge(&patch),
        )
        .await
    {
        Err(kube::Error::Api(error)) if error.code == 409 => {
            debug!(namespace = %release.namespace, name = %release.name, "ListenerSet status changed under us; the next pass decides again");
            Ok(())
        }
        Err(error) => Err(error),
        Ok(_) => {
            debug!(namespace = %release.namespace, name = %release.name, "ListenerSet refusal released: nothing of ours answers it any more");
            Ok(())
        }
    }
}

// ---- BackendTLSPolicy status (.status.ancestors) ---------------------------

/// The most `status.ancestors` entries a policy carries, every controller's
/// together (the CRD's `maxItems`). A full list takes no more: the policy is
/// closed all the same, only not reported towards the Gateways left out.
const MAX_POLICY_ANCESTORS: usize = 16;

/// The controller and the ancestor an entry of `status.ancestors` names, as
/// read. `None` for an entry that names neither readably: no controller can
/// own it under the map key the API gives the list, so it is kept as read.
fn ancestor_identity(entry: &Value) -> Option<(&str, RouteParentRef)> {
    let controller = entry.get("controllerName")?.as_str()?;
    let ancestor_ref = serde_json::from_value(entry.get("ancestorRef")?.clone()).ok()?;
    Some((controller, ancestor_ref))
}

/// Whether an entry is this instance's to rewrite: ours by controller name,
/// and about a Gateway this instance serves (another instance of the same
/// controller writes its own Gateways' entries).
fn owned_ancestor(
    controller_name: &str,
    scope: &GatewayScope,
    namespace: &str,
    (controller, ancestor_ref): (&str, &RouteParentRef),
) -> bool {
    controller == controller_name
        && scope.owns_parent(
            namespace,
            ancestor_ref.group.as_deref(),
            ancestor_ref.kind.as_deref(),
            ancestor_ref.namespace.as_deref(),
            &ancestor_ref.name,
        )
}

/// Whether a cached policy holds an entry this instance owns: one that needs
/// pruning once nothing supports it. Most cached policies hold none, so this
/// runs far more often than a write; it reads the typed cache, as
/// [`RouteParents::has_owned_parent`] does.
fn has_owned_ancestor(
    policy: &BackendTlsPolicy,
    controller_name: &str,
    scope: &GatewayScope,
    namespace: &str,
) -> bool {
    policy
        .status
        .iter()
        .flat_map(|s| s.ancestors.iter())
        .any(|a| {
            a.controller_name == controller_name
                && scope.owns_parent(
                    namespace,
                    a.ancestor_ref.group.as_deref(),
                    a.ancestor_ref.kind.as_deref(),
                    a.ancestor_ref.namespace.as_deref(),
                    &a.ancestor_ref.name,
                )
        })
}

/// The conditions of an ancestor entry of ours: [`build_conditions`], but for
/// a condition of ours the entry already holds observed at a later generation
/// than this pass reconciled, which stays as read. The policy status contract
/// forbids updating that one ("wait for a future reconciliation and status
/// update"): whoever wrote it saw a spec this result did not.
fn policy_conditions(
    desired: &[Desired],
    current: Option<&[RawCondition]>,
    generation: Option<i64>,
) -> Vec<RawCondition> {
    let current = current.unwrap_or_default();
    let mut ours = desired_conditions(desired, current, generation);
    if let Some(generation) = generation {
        for (type_, condition) in &mut ours {
            let newer = current.iter().find(|c| {
                condition_type(c) == Some(*type_)
                    && c.get("observedGeneration")
                        .and_then(Value::as_i64)
                        .is_some_and(|seen| seen > generation)
            });
            if let Some(newer) = newer {
                *condition = newer.clone();
            }
        }
    }
    merge_conditions(POLICY_ANCESTOR_CONDITIONS, &ours, current)
}

/// The ancestorRef this controller writes for a Gateway, every default
/// spelled out.
fn gateway_ancestor_ref(a: &PolicyAncestorResult) -> RouteParentRef {
    RouteParentRef {
        group: Some(GW_GROUP.to_string()),
        kind: Some("Gateway".to_string()),
        name: a.gateway_name.clone(),
        namespace: Some(a.gateway_namespace.clone()),
        port: None,
        section_name: None,
    }
}

/// The `status.ancestors[]` we want on a policy, **in place**: every entry
/// another controller or instance owns kept exactly as read where it stands,
/// each of ours still wanted rewritten where it stands, ours no longer wanted
/// dropped, and only the Gateways not listed yet appended, in ancestor order,
/// while the list has room. No writer ever moves an entry, so two instances
/// of this controller (one scoped Gateway each), or another controller with
/// its own order, never undo each other's order: with "ours last", two
/// instances swapped their entries on every pass. The list is atomic and
/// keyed by ancestor and controller, so the order means nothing.
///
/// Entries are handled as read (raw JSON), and an entry of ours keeps every
/// condition of a type it does not own, in place, as [`build_conditions`]
/// does for every other level; see [`RawCondition`]. Pure, and a fixed point
/// when fed its own output.
fn policy_ancestors(
    controller_name: &str,
    policy: &BackendTlsPolicyResult,
    current: &[Value],
    generation: Option<i64>,
    scope: &GatewayScope,
) -> Vec<Value> {
    let entry = |a: &PolicyAncestorResult, existing: Option<&Value>| {
        let desired = [
            // Never `True`: nothing programmed can honour a policy.
            Desired {
                type_: "Accepted",
                status: false,
                reason: a.accepted_reason,
                message: a.accepted_message.clone(),
            },
            Desired {
                type_: "ResolvedRefs",
                status: a.resolved_refs,
                reason: a.resolved_refs_reason,
                message: a.resolved_refs_message.clone(),
            },
        ];
        let conditions = policy_conditions(&desired, raw_list(existing, "conditions"), generation);
        json!({
            "ancestorRef": gateway_ancestor_ref(a),
            "conditions": conditions,
            "controllerName": controller_name,
        })
    };
    let mut wanted: Vec<Option<&PolicyAncestorResult>> = policy
        .ancestors
        .iter()
        .filter(|a| scope.owns_gateway(&a.gateway_namespace, &a.gateway_name))
        .map(Some)
        .collect();
    let mut ancestors: Vec<Value> = Vec::with_capacity(current.len());
    for c in current {
        let identity = ancestor_identity(c);
        let Some((_, ancestor_ref)) = identity.as_ref().filter(|(controller, ancestor_ref)| {
            owned_ancestor(
                controller_name,
                scope,
                &policy.namespace,
                (controller, ancestor_ref),
            )
        }) else {
            ancestors.push(c.clone());
            continue;
        };
        // The first entry naming a wanted Gateway is rewritten; a stale one,
        // or a second spelling of one Gateway, is dropped. The API's defaults
        // fill what a reference leaves out, the namespace being the policy's
        // own, so an entry of ours written without them keeps its conditions.
        let slot = wanted.iter_mut().find(|w| {
            w.is_some_and(|a| ancestor_ref.same_parent(&gateway_ancestor_ref(a), &policy.namespace))
        });
        if let Some(a) = slot.and_then(Option::take) {
            ancestors.push(entry(a, Some(c)));
        }
    }
    for a in wanted.into_iter().flatten() {
        if ancestors.len() >= MAX_POLICY_ANCESTORS {
            break;
        }
        ancestors.push(entry(a, None));
    }
    ancestors
}

/// A policy result computed from a specific cached generation (see
/// [`RouteStatusUpdate`]).
pub struct PolicyStatusUpdate {
    policy: BackendTlsPolicyResult,
    generation: Option<i64>,
}

/// The policies whose status may need a write: those with an ancestor now,
/// and those still carrying an entry of ours to prune, but for those already
/// reading what would be written. The rest cost no request.
pub fn policy_updates(
    results: &[BackendTlsPolicyResult],
    inputs: &Inputs,
    controller_name: &str,
    scope: &GatewayScope,
) -> Vec<PolicyStatusUpdate> {
    let index: HashMap<(&str, &str), &BackendTlsPolicyResult> = results
        .iter()
        .map(|r| ((r.namespace.as_str(), r.name.as_str()), r))
        .collect();
    let mut updates = Vec::new();
    for object in &inputs.backend_tls_policies {
        let meta = object.meta();
        let namespace = meta.namespace.as_deref().unwrap_or("default");
        let name = meta.name.as_deref().unwrap_or_default();
        let result = index.get(&(namespace, name)).copied();
        let reached = result.is_some_and(|r| !r.ancestors.is_empty());
        if !reached && !has_owned_ancestor(object, controller_name, scope, namespace) {
            continue;
        }
        let update = PolicyStatusUpdate {
            policy: result.cloned().unwrap_or_else(|| BackendTlsPolicyResult {
                namespace: namespace.to_string(),
                name: name.to_string(),
                uid: meta.uid.clone(),
                ancestors: vec![],
            }),
            generation: meta.generation,
        };
        let cached = cached_object(object.as_ref());
        if built_from(&cached, &update.policy.uid, update.generation)
            && policy_status(controller_name, &update, &cached, scope).is_none()
        {
            continue;
        }
        updates.push(update);
    }
    updates
}

/// Write `status.ancestors` on every policy in `updates`. Best-effort and
/// loop-safe, as [`write_status`].
pub async fn write_policy_status(
    client: &Client,
    controller_name: &str,
    updates: &[PolicyStatusUpdate],
    scope: &GatewayScope,
    concurrency: NonZeroUsize,
) {
    for_each_object(updates, concurrency, |update| async move {
        if let Err(e) = write_policy(client, controller_name, update, scope).await {
            warn!(namespace = %update.policy.namespace, name = %update.policy.name, error = %e, "failed to write BackendTLSPolicy status");
        }
    })
    .await;
}

/// The `status.ancestors` to write on a policy, or `None` when `current`
/// already reads them.
fn policy_status(
    controller_name: &str,
    update: &PolicyStatusUpdate,
    current: &DynamicObject,
    scope: &GatewayScope,
) -> Option<Vec<Value>> {
    let current_ancestors = raw_list(current.data.get("status"), "ancestors");
    let ancestors = policy_ancestors(
        controller_name,
        &update.policy,
        current_ancestors.unwrap_or_default(),
        update.generation,
        scope,
    );
    (!list_unchanged(current_ancestors, &ancestors)).then_some(ancestors)
}

async fn write_policy(
    client: &Client,
    controller_name: &str,
    update: &PolicyStatusUpdate,
    scope: &GatewayScope,
) -> Result<(), kube::Error> {
    let policy = &update.policy;
    let api = raw_api::<BackendTlsPolicy>(client, Some(&policy.namespace));
    let mut conflicts = 0;
    loop {
        let current = api.get(&policy.name).await?;
        if current.metadata.generation != update.generation || current.metadata.uid != policy.uid {
            // As for a route: the watch rebuilds the changed policy, and this
            // result must not claim to have observed its new spec.
            return Ok(());
        }
        let Some(ancestors) = policy_status(controller_name, update, &current, scope) else {
            return Ok(());
        };
        for entry in &ancestors {
            let Some(identity) = ancestor_identity(entry) else {
                continue;
            };
            if !owned_ancestor(
                controller_name,
                scope,
                &policy.namespace,
                (identity.0, &identity.1),
            ) {
                continue;
            }
            crowded_out(
                POLICY_ANCESTOR_CONDITIONS,
                raw_list(Some(entry), "conditions").unwrap_or_default(),
                &format!("the conditions of ancestor {}", identity.1.name),
            )?;
        }
        let version = current.metadata.resource_version.as_ref().ok_or_else(|| {
            kube::Error::Service(Box::new(std::io::Error::other(
                "BackendTLSPolicy has no resourceVersion",
            )))
        })?;
        // `ancestors` is required by the CRD: an empty list is written as such.
        let patch = json!({
            "metadata": { "resourceVersion": version },
            "status": { "ancestors": ancestors }
        });
        match api
            .patch_status(&policy.name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            Err(kube::Error::Api(error)) if error.code == 409 && conflicts < 2 => {
                // Another instance wrote between GET and PATCH: merge again
                // from a fresh read, at most three attempts in all.
                conflicts += 1;
            }
            Err(error) => return Err(error),
            Ok(_) => {
                debug!(namespace = %policy.namespace, name = %policy.name, "BackendTLSPolicy status updated");
                return Ok(());
            }
        }
    }
}

// ---- Ingress status (.status.loadBalancer.ingress) -------------------------

/// Map the publish Service's load-balancer address(es) into the shape an Ingress
/// status expects. Pure, so it is unit-tested without a cluster.
///
/// The result is sorted by `(ip, hostname)` so the order is independent of the
/// Service status's array order. The loop-safety guard in [`write_one_ingress`]
/// compares element-wise, so without this a provider that re-orders its
/// `loadBalancer.ingress` between reads would cause endless no-op re-patches.
pub(crate) fn lb_points(svc: &Service) -> Vec<IngressLoadBalancerIngress> {
    let mut points: Vec<IngressLoadBalancerIngress> = svc
        .status
        .as_ref()
        .and_then(|s| s.load_balancer.as_ref())
        .and_then(|lb| lb.ingress.as_ref())
        .map(|points| {
            points
                .iter()
                .map(|p| IngressLoadBalancerIngress {
                    hostname: p.hostname.clone(),
                    ip: p.ip.clone(),
                    ports: None,
                })
                .collect()
        })
        .unwrap_or_default();
    points.sort_by(|a, b| (&a.ip, &a.hostname).cmp(&(&b.ip, &b.hostname)));
    points
}

/// Publish the gateway's external address into each managed Ingress's
/// `.status.loadBalancer.ingress`. Loop-safe (skips no-op patches) and
/// best-effort. Does nothing when there is no address yet, so a still-pending
/// LoadBalancer never clears an Ingress's status. An Ingress already
/// publishing it in the cache the results were built from (`cached`) costs no
/// request.
pub async fn write_ingress_status(
    client: &Client,
    ingresses: &[IngressResult],
    cached: &[Arc<Ingress>],
    points: &[IngressLoadBalancerIngress],
    concurrency: NonZeroUsize,
) {
    if points.is_empty() {
        return;
    }
    let cached = &by_name(cached);
    for_each_object(ingresses, concurrency, |r| async move {
        let settled = cached
            .get(&(r.namespace.as_str(), r.name.as_str()))
            .is_some_and(|ingress| ingress_points(ingress) == points);
        if settled {
            return;
        }
        if let Err(e) = write_one_ingress(client, &r.namespace, &r.name, points).await {
            warn!(namespace = %r.namespace, name = %r.name, error = %e, "failed to write Ingress status");
        }
    })
    .await;
}

/// The addresses an Ingress's status publishes.
fn ingress_points(ingress: &Ingress) -> &[IngressLoadBalancerIngress] {
    ingress
        .status
        .as_ref()
        .and_then(|s| s.load_balancer.as_ref())
        .and_then(|lb| lb.ingress.as_deref())
        .unwrap_or_default()
}

async fn write_one_ingress(
    client: &Client,
    namespace: &str,
    name: &str,
    points: &[IngressLoadBalancerIngress],
) -> Result<(), kube::Error> {
    let api: Api<Ingress> = Api::namespaced(client.clone(), namespace);
    let current = api.get(name).await?;
    if ingress_points(&current) == points {
        return Ok(()); // already published — skip to stay loop-safe
    }
    let patch = json!({ "status": { "loadBalancer": { "ingress": points } } });
    api.patch_status(name, &PatchParams::default(), &Patch::Merge(&patch))
        .await?;
    debug!(namespace = %namespace, name = %name, "Ingress status updated");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;

    /// One object at a time.
    const SEQUENTIAL: NonZeroUsize = NonZeroUsize::MIN;

    /// A condition as `metav1.Condition`, to read its fields in assertions.
    fn typed(condition: &RawCondition) -> Condition {
        serde_json::from_value(condition.clone()).unwrap()
    }

    fn parent(section: Option<&str>, accepted: bool) -> RouteParentResult {
        RouteParentResult {
            gateway_namespace: "sozu-system".to_string(),
            gateway_name: "gw".to_string(),
            section_name: section.map(str::to_string),
            port: None,
            accepted,
            accepted_reason: if accepted {
                "Accepted"
            } else {
                "NoMatchingParent"
            },
            resolved_refs: true,
            resolved_refs_reason: "ResolvedRefs",
            problems: vec![],
            dropped_rules: vec![],
        }
    }

    fn route(parents: Vec<RouteParentResult>) -> RouteResult {
        RouteResult {
            kind: RouteKind::HttpRoute,
            namespace: "demo".to_string(),
            name: "web".to_string(),
            uid: Some("11111111-2222-3333-4444-555555555555".to_string()),
            parents,
        }
    }

    /// Two parentRefs to one Gateway that differ only by `sectionName` must
    /// produce two *distinguishable* status entries, or neither can be matched
    /// back to its own conditions on the next pass. This is the normal shape
    /// for a layer-4 route, where a Gateway may declare several listeners on
    /// one port and `sectionName` is the only way to pick one.
    #[test]
    fn parent_entries_carry_section_name_and_port() {
        let mut with_port = parent(Some("b"), true);
        with_port.port = Some(8443);
        let r = route(vec![parent(Some("a"), true), with_port]);
        let parents = route_parents(
            "sozu.io/gateway-controller",
            &r,
            &[],
            Some(3),
            &GatewayScope::default(),
        );

        assert_eq!(parents.len(), 2);
        assert_eq!(parents[0].parent_ref.section_name.as_deref(), Some("a"));
        assert_eq!(parents[1].parent_ref.section_name.as_deref(), Some("b"));
        assert_eq!(parents[1].parent_ref.port, Some(8443));
        assert_ne!(parents[0].parent_ref, parents[1].parent_ref);
    }

    /// The loop-safety contract, mechanically: feeding the writer its own
    /// output must change nothing, so the PATCH is skipped. With two parents
    /// differing only by `sectionName` and *different* conditions this used to
    /// fail — both matched the first stored entry, the second one's
    /// `lastTransitionTime` moved every pass, and the controller re-patched on
    /// every reconcile forever.
    #[test]
    fn rebuilding_from_our_own_status_is_a_fixed_point() {
        let controller = "sozu.io/gateway-controller";
        let r = route(vec![parent(Some("a"), true), parent(Some("b"), false)]);
        let first = route_parents(controller, &r, &[], Some(3), &GatewayScope::default());
        let second = route_parents(controller, &r, &first, Some(3), &GatewayScope::default());
        assert_eq!(first, second, "a second pass must be a no-op");
    }

    fn status_for_section<'a>(
        parents: &'a [RouteParentStatus],
        section: &str,
    ) -> &'a RouteParentStatus {
        parents
            .iter()
            .find(|parent| parent.parent_ref.section_name.as_deref() == Some(section))
            .unwrap()
    }

    #[test]
    fn l4_conflict_is_reported_only_on_the_affected_parent() {
        for (kind, protocol) in [(RouteKind::TcpRoute, "TCP"), (RouteKind::UdpRoute, "UDP")] {
            let mut competing = parent(Some("shared"), true);
            competing.problems.push(Problem::L4RouteConflict {
                port: 5432,
                protocol,
                winner: "other/older".into(),
            });
            let mut r = route(vec![competing, parent(Some("dedicated"), true)]);
            r.kind = kind;
            let parents = route_parents(
                "sozu.io/gateway-controller",
                &r,
                &[],
                Some(3),
                &GatewayScope::default(),
            );
            let accepted = typed(&status_for_section(&parents, "shared").conditions[0]);
            assert_eq!(accepted.status, "True");
            assert_eq!(accepted.reason, "Accepted");
            assert!(accepted.message.contains(&format!("{protocol} port 5432")));
            assert!(accepted.message.contains("other/older"));
            assert!(accepted.message.contains("does not receive traffic"));
            for parent in &parents {
                let refs = typed(&parent.conditions[1]);
                assert_eq!(refs.status, "True");
                assert_eq!(refs.reason, "ResolvedRefs");
                assert_eq!(refs.message, "All backend references resolved");
            }
            assert_eq!(
                status_for_section(&parents, "dedicated").conditions[0]["message"],
                "Route accepted by sozu-gateway"
            );
        }
    }

    /// A route kept off one listener by an older route of the other kind, and
    /// served on another, is accepted and says in that condition which
    /// listener it lost and to whom.
    #[test]
    fn a_kind_conflict_on_one_listener_stays_in_the_accepted_message() {
        let mut partial = parent(None, true);
        partial.problems.push(Problem::RouteKindConflict {
            listener: "https".into(),
            hostname: "app.example.com".into(),
            winner: "GRPCRoute demo/echo".into(),
        });
        let parents = route_parents(
            "sozu.io/gateway-controller",
            &route(vec![partial]),
            &[],
            Some(3),
            &GatewayScope::default(),
        );
        let accepted = typed(&parents[0].conditions[0]);
        assert_eq!(accepted.status, "True");
        assert_eq!(accepted.reason, "Accepted");
        for piece in ["GRPCRoute demo/echo", "listener https", "app.example.com"] {
            assert!(accepted.message.contains(piece), "{}", accepted.message);
        }
    }

    /// GEP-1911 end to end: an HTTPRoute whose backend port declares
    /// `kubernetes.io/wss` reads `ResolvedRefs: False` / `UnsupportedProtocol`
    /// with the reason in the message, and stays `Accepted` with its rule
    /// still programmed: the status says what the route cannot do without
    /// taking the route out.
    #[test]
    fn a_wss_backend_reads_unsupported_protocol() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let inputs = sozu_gw_builder::Inputs {
            gateway_classes: vec![object(json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))],
            gateways: vec![object(json!({
                "metadata": { "name": "gw", "namespace": "demo" },
                "spec": { "gatewayClassName": "sozu",
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            }))],
            http_routes: vec![object(json!({
                "metadata": { "name": "ws", "namespace": "demo" },
                "spec": { "parentRefs": [{ "name": "gw" }],
                    "rules": [{ "backendRefs": [{ "name": "ws", "port": 443 }] }] }
            }))],
            services: vec![object(json!({
                "metadata": { "name": "ws", "namespace": "demo" },
                "spec": { "ports": [{ "port": 443, "appProtocol": "kubernetes.io/wss" }] }
            }))],
            ..Default::default()
        };
        let out = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
        assert_eq!(out.ir.frontends.len(), 1, "still programmed");
        assert_eq!(
            out.ir.frontends[0].cluster_id.as_deref(),
            Some("demo.ws.443")
        );
        let parents = route_parents(
            "sozu.io/gateway-controller",
            &out.routes[0],
            &[],
            Some(1),
            &GatewayScope::default(),
        );
        let accepted = typed(&parents[0].conditions[0]);
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("True", "Accepted")
        );
        let refs = typed(&parents[0].conditions[1]);
        assert_eq!(refs.status, "False");
        assert_eq!(refs.reason, "UnsupportedProtocol");
        assert!(
            refs.message.contains("kubernetes.io/wss"),
            "{}",
            refs.message
        );
        assert!(
            refs.message.contains("still sends it cleartext HTTP/1.1"),
            "{}",
            refs.message
        );
    }

    /// A served `retry` gap stays in the `Accepted: True` message, where it
    /// outlives the one-shot Warning Event, and the status is still a fixed
    /// point. A skipping gap takes its rule out: on the route's only rule it
    /// reads `Accepted: False` / `UnsupportedValue` (see
    /// `a_skipping_retry_gap_beside_a_served_rule` for a route that keeps
    /// one).
    #[test]
    fn retry_gaps_stay_in_the_accepted_message() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let inputs = |retry: serde_json::Value| sozu_gw_builder::Inputs {
            gateway_classes: vec![object(json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))],
            gateways: vec![object(json!({
                "metadata": { "name": "gw", "namespace": "demo" },
                "spec": { "gatewayClassName": "sozu",
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            }))],
            http_routes: vec![object(json!({
                "metadata": { "name": "web", "namespace": "demo" },
                "spec": { "parentRefs": [{ "name": "gw" }],
                    "rules": [{ "retry": retry,
                        "backendRefs": [{ "name": "web", "port": 80 }] }] }
            }))],
            services: vec![object(json!({
                "metadata": { "name": "web", "namespace": "demo" },
                "spec": { "ports": [{ "port": 80 }] }
            }))],
            ..Default::default()
        };
        let controller = "sozu.io/gateway-controller";
        let status = |retry: serde_json::Value, current: &[RouteParentStatus]| {
            let out =
                sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs(retry));
            route_parents(
                controller,
                &out.routes[0],
                current,
                Some(1),
                &GatewayScope::default(),
            )
        };

        let served = json!({ "attempts": 3, "codes": [503] });
        let first = status(served.clone(), &[]);
        let accepted = typed(&first[0].conditions[0]);
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("True", "Accepted")
        );
        assert!(
            accepted.message.contains("rule.retry.codes")
                && accepted.message.contains("rule.retry.attempts 3"),
            "{}",
            accepted.message
        );
        assert_eq!(first[0].conditions[1]["reason"], "ResolvedRefs");
        assert_eq!(status(served, &first), first, "a second pass is a no-op");

        let skipped = status(json!({ "attempts": 2, "backoff": "1s" }), &[]);
        let accepted = typed(&skipped[0].conditions[0]);
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("False", "UnsupportedValue")
        );
        assert!(
            accepted.message.contains("rule.retry.backoff"),
            "{}",
            accepted.message
        );
        assert!(raw_condition(&skipped[0], "PartiallyInvalid").is_none());
    }

    /// Beside a rule still served, `attempts: 0` drops its rule and leaves the
    /// route accepted: the rule is told in `PartiallyInvalid`, never in the
    /// `Accepted` message, which keeps the gaps of the rules it serves. A
    /// `backoff` rejects the route whatever its other rules, as the Gateway
    /// API asks, with no `PartiallyInvalid` beside it.
    #[test]
    fn a_skipping_retry_gap_beside_a_served_rule() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let inputs = |skipping: serde_json::Value| sozu_gw_builder::Inputs {
            gateway_classes: vec![object(json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))],
            gateways: vec![object(json!({
                "metadata": { "name": "gw", "namespace": "demo" },
                "spec": { "gatewayClassName": "sozu",
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            }))],
            http_routes: vec![object(json!({
                "metadata": { "name": "web", "namespace": "demo" },
                "spec": { "parentRefs": [{ "name": "gw" }], "rules": [
                    { "name": "skipped",
                      "matches": [{ "path": { "type": "PathPrefix", "value": "/a" } }],
                      "retry": skipping, "backendRefs": [{ "name": "web", "port": 80 }] },
                    { "matches": [{ "path": { "type": "PathPrefix", "value": "/b" } }],
                      "retry": { "attempts": 3 }, "backendRefs": [{ "name": "web", "port": 80 }] }
                ] }
            }))],
            services: vec![object(json!({
                "metadata": { "name": "web", "namespace": "demo" },
                "spec": { "ports": [{ "port": 80 }] }
            }))],
            ..Default::default()
        };
        let controller = "sozu.io/gateway-controller";
        let status = |skipping: serde_json::Value, current: &[RouteParentStatus]| {
            let out =
                sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs(skipping));
            route_parents(
                controller,
                &out.routes[0],
                current,
                Some(1),
                &GatewayScope::default(),
            )
        };

        let disabled = json!({ "attempts": 0 });
        let first = status(disabled.clone(), &[]);
        let accepted = condition(&first[0], "Accepted").unwrap();
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("True", "Accepted")
        );
        assert!(
            accepted.message.contains("rule.retry.attempts 3")
                && !accepted.message.contains("rule.retry.attempts 0"),
            "{}",
            accepted.message
        );
        let invalid = condition(&first[0], "PartiallyInvalid").expect("rule 0 is dropped");
        assert_eq!(
            (invalid.status.as_str(), invalid.reason.as_str()),
            ("True", "UnsupportedValue")
        );
        assert!(
            invalid.message.starts_with(
                "Dropped Rule 0 \"skipped\": rule.retry.attempts 0 asks for no retries"
            ),
            "{}",
            invalid.message
        );
        assert_eq!(status(disabled, &first), first, "a second pass is a no-op");

        let backoff = status(json!({ "attempts": 2, "backoff": "1s" }), &first);
        let accepted = condition(&backoff[0], "Accepted").unwrap();
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("False", "UnsupportedValue")
        );
        assert!(
            accepted.message.contains("rule.retry.backoff"),
            "{}",
            accepted.message
        );
        assert!(
            condition(&backoff[0], "PartiallyInvalid").is_none(),
            "never beside Accepted: False, and the one written before is gone"
        );
    }

    #[test]
    fn backend_reference_errors_stay_in_the_resolved_refs_message() {
        let mut unresolved = parent(Some("tcp"), true);
        unresolved.resolved_refs = false;
        unresolved.resolved_refs_reason = "BackendNotFound";
        unresolved.problems.push(Problem::ServiceNotFound {
            service: "missing-backend".into(),
        });
        let mut r = route(vec![unresolved]);
        r.kind = RouteKind::TcpRoute;
        let parents = route_parents(
            "sozu.io/gateway-controller",
            &r,
            &[],
            Some(3),
            &GatewayScope::default(),
        );
        let accepted = typed(&parents[0].conditions[0]);
        assert_eq!(accepted.status, "True");
        assert_eq!(accepted.reason, "Accepted");
        assert_eq!(accepted.message, "Route accepted by sozu-gateway");
        let refs = typed(&parents[0].conditions[1]);
        assert_eq!(refs.status, "False");
        assert_eq!(refs.reason, "BackendNotFound");
        assert!(refs.message.contains("missing-backend"));
    }

    /// A name served with Sōzu's default certificate leaves the route accepted,
    /// and stays in the `Accepted: True` message, where it outlives the
    /// one-shot Warning Event, until a certificate covers it.
    #[test]
    fn a_name_served_with_the_default_certificate_stays_in_the_accepted_message() {
        let controller = "sozu.io/gateway-controller";
        let mut uncovered = parent(None, true);
        uncovered.problems.push(Problem::DefaultCertificateServed {
            hostnames: vec!["uncovered.example.org".into()],
            listener: "https".into(),
        });
        let mut r = route(vec![uncovered]);
        let first = route_parents(controller, &r, &[], Some(3), &GatewayScope::default());
        let accepted = typed(&first[0].conditions[0]);
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("True", "Accepted")
        );
        assert!(
            accepted.message.contains("\"uncovered.example.org\"")
                && accepted.message.contains("default certificate"),
            "{}",
            accepted.message
        );
        assert_eq!(typed(&first[0].conditions[1]).status, "True");
        assert_eq!(
            route_parents(controller, &r, &first, Some(3), &GatewayScope::default()),
            first,
            "a second pass is a no-op"
        );

        r.parents[0].problems.clear();
        let covered = route_parents(controller, &r, &first, Some(3), &GatewayScope::default());
        assert_eq!(
            covered[0].conditions[0]["message"],
            "Route accepted by sozu-gateway"
        );
    }

    #[test]
    fn l4_conflict_messages_are_stable_across_reconciles() {
        let controller = "sozu.io/gateway-controller";
        let mut competing = parent(None, true);
        for (port, winner) in [(5433, "other/b"), (5432, "other/a")] {
            competing.problems.push(Problem::L4RouteConflict {
                port,
                protocol: "TCP",
                winner: winner.into(),
            });
        }
        let mut r = route(vec![competing]);
        r.kind = RouteKind::TcpRoute;
        let mut first = route_parents(controller, &r, &[], Some(3), &GatewayScope::default());
        for condition in &mut first[0].conditions {
            condition["lastTransitionTime"] = json!("2026-01-01T00:00:00Z");
        }
        r.parents[0].problems.reverse();
        let duplicate = r.parents[0].problems[0].clone();
        r.parents[0].problems.push(duplicate);
        let second = route_parents(controller, &r, &first, Some(3), &GatewayScope::default());
        assert_eq!(
            first, second,
            "order and duplicate diagnostics must not cause a patch"
        );
    }

    #[test]
    fn l4_conflict_message_clears_when_the_route_can_forward() {
        let controller = "sozu.io/gateway-controller";
        let mut competing = parent(Some("shared"), true);
        competing.problems.push(Problem::L4RouteConflict {
            port: 5432,
            protocol: "TCP",
            winner: "other/older".into(),
        });
        let mut r = route(vec![competing, parent(Some("dedicated"), true)]);
        r.kind = RouteKind::TcpRoute;
        let first = route_parents(controller, &r, &[], Some(3), &GatewayScope::default());
        r.parents[0].problems.clear();
        let cleared = route_parents(controller, &r, &first, Some(3), &GatewayScope::default());
        let first_shared = status_for_section(&first, "shared");
        let cleared_shared = status_for_section(&cleared, "shared");
        let accepted = typed(&cleared_shared.conditions[0]);
        assert_eq!(accepted.status, "True");
        assert_eq!(accepted.reason, "Accepted");
        assert_eq!(accepted.message, "Route accepted by sozu-gateway");
        assert_ne!(
            cleared_shared.conditions[0]["message"],
            first_shared.conditions[0]["message"]
        );
        assert_eq!(cleared_shared.conditions[1], first_shared.conditions[1]);
        assert_eq!(
            status_for_section(&cleared, "dedicated"),
            status_for_section(&first, "dedicated")
        );
        assert_eq!(
            route_parents(controller, &r, &cleared, Some(3), &GatewayScope::default()),
            cleared
        );
    }

    /// Entries written by another controller are carried through untouched:
    /// a route may be attached to somebody else's Gateway as well as ours.
    #[test]
    fn other_controllers_entries_are_preserved() {
        let controller = "sozu.io/gateway-controller";
        let theirs = RouteParentStatus {
            conditions: vec![],
            controller_name: "example.net/other".to_string(),
            parent_ref: RouteParentRef {
                group: Some(GW_GROUP.to_string()),
                kind: Some("Gateway".to_string()),
                name: "other-gw".to_string(),
                namespace: Some("other".to_string()),
                port: None,
                section_name: None,
            },
        };
        let parents = route_parents(
            controller,
            &route(vec![parent(None, true)]),
            std::slice::from_ref(&theirs),
            None,
            &GatewayScope::default(),
        );
        assert_eq!(parents.len(), 2);
        assert!(parents.contains(&theirs));
    }

    fn dropped(index: usize, matches: Option<Vec<usize>>) -> DroppedRule {
        DroppedRule {
            index,
            name: None,
            matches,
            problems: vec![Problem::FilterUnsupported {
                kind: "CORS".into(),
            }],
            unknown_value: false,
        }
    }

    /// The condition of `type_` in a route parent entry, as written.
    fn raw_condition<'a>(entry: &'a RouteParentStatus, type_: &str) -> Option<&'a RawCondition> {
        entry
            .conditions
            .iter()
            .find(|c| condition_type(c) == Some(type_))
    }

    /// The condition of `type_` in a route parent entry, typed to read its
    /// fields.
    fn condition(entry: &RouteParentStatus, type_: &str) -> Option<Condition> {
        raw_condition(entry, type_).map(typed)
    }

    /// `PartiallyInvalid` is written only while the parent stays accepted
    /// with rules dropped: never on a fully valid route, nor beside
    /// `Accepted: False` (the Gateway API forbids it on a route that is fully
    /// invalid or not accepted).
    #[test]
    fn partially_invalid_is_written_only_beside_accepted_with_dropped_rules() {
        let controller = "sozu.io/gateway-controller";
        let status = |p: RouteParentResult| {
            route_parents(
                controller,
                &route(vec![p]),
                &[],
                Some(4),
                &GatewayScope::default(),
            )
            .remove(0)
        };

        let valid = status(parent(None, true));
        assert!(condition(&valid, "PartiallyInvalid").is_none());
        assert_eq!(valid.conditions.len(), 2);

        let mut partly = parent(None, true);
        partly.dropped_rules = vec![dropped(1, None)];
        let partly = status(partly);
        assert_eq!(condition(&partly, "Accepted").unwrap().status, "True");
        let invalid = condition(&partly, "PartiallyInvalid").expect("written");
        assert_eq!(invalid.status, "True");
        assert_eq!(invalid.reason, "UnsupportedValue");
        assert_eq!(
            invalid.message, "Dropped Rule 1: unsupported filter: CORS",
            "the Gateway API wants the \"Dropped Rule\" prefix"
        );
        assert_eq!(invalid.observed_generation, Some(4));

        let mut rejected = parent(None, false);
        rejected.accepted_reason = "UnsupportedValue";
        rejected.dropped_rules = vec![dropped(0, None)];
        let rejected = status(rejected);
        assert_eq!(condition(&rejected, "Accepted").unwrap().status, "False");
        assert!(condition(&rejected, "PartiallyInvalid").is_none());
    }

    /// Loop safety holds with the condition present, and fixing the rules
    /// removes it without moving the other conditions' `lastTransitionTime`;
    /// another controller's own `PartiallyInvalid` is never touched, nor is a
    /// condition of another controller's type held in our own entry.
    #[test]
    fn partially_invalid_is_stable_and_removed_once_the_rules_are_fixed() {
        let controller = "sozu.io/gateway-controller";
        let mut theirs = RouteParentStatus {
            conditions: vec![],
            controller_name: "example.net/other".to_string(),
            parent_ref: RouteParentRef {
                group: Some(GW_GROUP.to_string()),
                kind: Some("Gateway".to_string()),
                name: "other-gw".to_string(),
                namespace: Some("demo".to_string()),
                port: None,
                section_name: None,
            },
        };
        theirs.conditions = vec![json!({
            "type": "PartiallyInvalid", "status": "True", "reason": "UnsupportedValue",
            "message": "Dropped Rule 0: theirs", "observedGeneration": 1,
            "lastTransitionTime": "2026-01-01T01:00:00.123456+01:00"
        })];
        let mut partly = parent(None, true);
        partly.dropped_rules = vec![dropped(0, Some(vec![2]))];
        let r = route(vec![partly]);
        let scope = GatewayScope::default();
        let first = route_parents(
            controller,
            &r,
            std::slice::from_ref(&theirs),
            Some(3),
            &scope,
        );
        let second = route_parents(controller, &r, &first, Some(3), &scope);
        assert_eq!(first, second, "a second pass must be a no-op");
        let ours = first
            .iter()
            .find(|p| p.controller_name == controller)
            .unwrap();
        assert!(condition(ours, "PartiallyInvalid")
            .unwrap()
            .message
            .starts_with("Dropped Rule 0 matches 2 (the rule's other matches are kept): "));

        // Another controller's condition in our entry, between ours.
        let foreign = foreign_condition("example.net/Policy", 3);
        let mut seeded = second.clone();
        seeded
            .iter_mut()
            .find(|p| p.controller_name == controller)
            .unwrap()
            .conditions
            .insert(1, foreign.clone());
        assert_eq!(
            route_parents(controller, &r, &seeded, Some(3), &scope),
            seeded,
            "a foreign condition must not make us patch"
        );

        let fixed = route(vec![parent(None, true)]);
        let cleared = route_parents(controller, &fixed, &seeded, Some(4), &scope);
        let cleared_ours = cleared
            .iter()
            .find(|p| p.controller_name == controller)
            .unwrap();
        assert!(condition(cleared_ours, "PartiallyInvalid").is_none());
        let types: Vec<&str> = cleared_ours
            .conditions
            .iter()
            .filter_map(condition_type)
            .collect();
        assert_eq!(types, ["Accepted", "example.net/Policy", "ResolvedRefs"]);
        assert_eq!(cleared_ours.conditions[1], foreign, "kept byte for byte");
        for type_ in ["Accepted", "ResolvedRefs"] {
            assert_eq!(
                raw_condition(cleared_ours, type_).unwrap()["lastTransitionTime"],
                raw_condition(ours, type_).unwrap()["lastTransitionTime"],
                "{type_} did not change"
            );
        }
        assert!(cleared.contains(&theirs), "theirs is kept verbatim");
        assert_eq!(
            route_parents(controller, &fixed, &cleared, Some(4), &scope),
            cleared
        );
    }

    /// A `PartiallyInvalid` in our entry that no pass of this build wrote
    /// (left by an older build, or by hand) is ours all the same: a route
    /// with nothing dropped clears it, a route still dropping rules
    /// rewrites it, and neither leaves a second entry of the type.
    #[test]
    fn a_stale_partially_invalid_in_our_entry_is_cleared_or_rewritten() {
        let controller = "sozu.io/gateway-controller";
        let scope = GatewayScope::default();
        let stale = json!({
            "type": "PartiallyInvalid", "status": "True", "reason": "UnsupportedValue",
            "message": "Dropped Rule 7: stale", "observedGeneration": 1,
            "lastTransitionTime": "2026-01-01T01:00:00Z"
        });
        let mut current = route_parents(
            controller,
            &route(vec![parent(None, true)]),
            &[],
            Some(1),
            &scope,
        );
        current[0].conditions.push(stale.clone());

        let valid = route_parents(
            controller,
            &route(vec![parent(None, true)]),
            &current,
            Some(2),
            &scope,
        );
        assert!(condition(&valid[0], "PartiallyInvalid").is_none());
        assert_eq!(valid[0].conditions.len(), 2);

        let mut partly = parent(None, true);
        partly.dropped_rules = vec![dropped(1, None)];
        let rewritten = route_parents(controller, &route(vec![partly]), &current, Some(2), &scope);
        let invalid: Vec<&RawCondition> = rewritten[0]
            .conditions
            .iter()
            .filter(|c| condition_type(c) == Some("PartiallyInvalid"))
            .collect();
        assert_eq!(invalid.len(), 1);
        assert_eq!(
            invalid[0]["message"],
            "Dropped Rule 1: unsupported filter: CORS"
        );
        assert_eq!(
            invalid[0]["lastTransitionTime"], stale["lastTransitionTime"],
            "other rules are dropped, but the condition was True all along"
        );

        let mut rejected = parent(None, false);
        rejected.accepted_reason = "UnsupportedValue";
        rejected.dropped_rules = vec![dropped(0, None)];
        let rejected = route_parents(
            controller,
            &route(vec![rejected]),
            &current,
            Some(2),
            &scope,
        );
        assert!(condition(&rejected[0], "PartiallyInvalid").is_none());
    }

    #[test]
    fn dropped_rules_message_names_each_rule_and_is_bounded() {
        let mut named = dropped(3, Some(vec![0, 4]));
        named.name = Some("api".into());
        named.problems.push(named.problems[0].clone());
        named.problems.push(Problem::QueryMatchUnsupported);
        assert_eq!(
            dropped_rules_message(&[dropped(1, None), named]),
            "Dropped Rule 1: unsupported filter: CORS; Dropped Rule 3 \"api\" matches 0, 4 \
             (the rule's other matches are kept): unsupported filter: CORS; query \
             parameter matches are not supported by Sōzu; the match was skipped",
            "rule order, duplicates once"
        );

        let many: Vec<DroppedRule> = (0..16).map(|i| dropped(i, None)).collect();
        let message = dropped_rules_message(&many);
        assert!(message.starts_with("Dropped Rule 0: "));
        assert!(message.ends_with(" (+11 more)"), "{message}");
        assert_eq!(message.matches("Dropped Rule").count(), 5);

        // A tenant sets the reasons' length: the message stays bounded, cut
        // on a character boundary, the count of what is not shown kept.
        let long: Vec<DroppedRule> = (0..16)
            .map(|i| DroppedRule {
                problems: vec![Problem::FilterUnsupported {
                    kind: "é".repeat(1000),
                }],
                ..dropped(i, None)
            })
            .collect();
        let message = dropped_rules_message(&long);
        assert!(message.len() <= 2048, "{}", message.len());
        assert!(message.starts_with("Dropped Rule 0: "));
        assert!(message.ends_with("… (+11 more)"), "{message}");
        for index in 0..5 {
            assert!(
                message.contains(&format!("Dropped Rule {index}: unsupported filter: é")),
                "each entry shown keeps its index: {message}"
            );
        }

        // Long reasons in one entry clip that entry alone: a later, short
        // one is still there whole, with fewer than five rules dropped.
        let mut verbose = dropped(0, None);
        verbose.problems = (0..40)
            .map(|i| Problem::HeaderMatchRefused {
                header: format!("x-{i}"),
                reason: "r".repeat(200),
            })
            .collect();
        let named = DroppedRule {
            name: Some("last".into()),
            ..dropped(1, None)
        };
        let message = dropped_rules_message(&[verbose, named]);
        assert!(message.len() <= 2048, "{}", message.len());
        assert!(message.starts_with("Dropped Rule 0: header match on \"x-0\""));
        assert!(
            message.ends_with("…; Dropped Rule 1 \"last\": unsupported filter: CORS"),
            "{message}"
        );
    }

    /// The CRDs refuse a condition message over 32768 characters, and the
    /// whole status patch with it, which leaves the route's previous status
    /// in place: `Accepted: True` on a route no longer served. A tenant sets
    /// the diagnostics' length: here five matches, each refused for a header
    /// regex Sōzu cannot compile, whose diagnostic quotes the 4 KiB pattern
    /// and underlines it, five of them past that limit unclipped. The builder
    /// holds each to an Event note's budget, cut and marked, and the message
    /// built from them stays within its own. Every match refused rejects the
    /// route with the five in `Accepted`; beside a rule to a missing Service
    /// the route stays accepted with them in `ResolvedRefs`, and rule 0 in
    /// `PartiallyInvalid`.
    #[test]
    fn route_condition_messages_stay_bounded_whatever_the_diagnostics() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let controller = "sozu.io/gateway-controller";
        // 4094 bytes, within the CRD's 4096 for a header value.
        let group = "a".repeat(2040);
        let pattern = format!("(?P<{group}>a)(?P<{group}>a)");
        let refused: Vec<serde_json::Value> = (0..5)
            .map(|i| {
                json!({ "headers": [{ "name": format!("x-{i}"),
                    "type": "RegularExpression", "value": pattern }] })
            })
            .collect();
        let refused_rule =
            json!({ "matches": refused, "backendRefs": [{ "name": "web", "port": 80 }] });
        let missing_rule = json!({ "backendRefs": [{ "name": "missing", "port": 80 }] });
        let refusal = |i: usize| format!("header match on \"x-{i}\"");
        for (rules, accepted, carrying, shown, more) in [
            (
                json!([refused_rule]),
                "False",
                "Accepted",
                (0..5).map(refusal).collect::<Vec<_>>(),
                "",
            ),
            (
                json!([refused_rule, missing_rule]),
                "True",
                "ResolvedRefs",
                std::iter::once("backend Service \"missing\" not found".to_string())
                    .chain((0..4).map(refusal))
                    .collect(),
                " (+1 more)",
            ),
        ] {
            let inputs = sozu_gw_builder::Inputs {
                gateway_classes: vec![object(json!({
                    "metadata": { "name": "sozu" },
                    "spec": { "controllerName": controller }
                }))],
                gateways: vec![object(json!({
                    "metadata": { "name": "gw", "namespace": "demo" },
                    "spec": { "gatewayClassName": "sozu",
                        "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
                }))],
                http_routes: vec![object(json!({
                    "metadata": { "name": "web", "namespace": "demo" },
                    "spec": { "parentRefs": [{ "name": "gw" }], "rules": rules }
                }))],
                services: vec![object(json!({
                    "metadata": { "name": "web", "namespace": "demo" },
                    "spec": { "ports": [{ "port": 80 }] }
                }))],
                endpointslices: vec![object(json!({
                    "metadata": { "name": "web-1", "namespace": "demo",
                        "labels": { "kubernetes.io/service-name": "web" } },
                    "addressType": "IPv4",
                    "ports": [{ "port": 80 }],
                    "endpoints": [{ "addresses": ["10.244.0.1"], "conditions": { "ready": true } }]
                }))],
                ..Default::default()
            };
            let out = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
            let problems = &out.routes[0].parents[0].problems;
            // Each refusal quotes the 4 KiB pattern twice: the builder cuts it
            // to an Event note's budget, and marks the cut.
            let refusals: Vec<String> = problems
                .iter()
                .filter(|p| matches!(p, Problem::HeaderMatchRefused { .. }))
                .map(Problem::to_string)
                .collect();
            assert_eq!(refusals.len(), 5);
            for note in &refusals {
                assert!(note.len() <= 900 && note.ends_with('…'), "{note}");
            }
            let scope = GatewayScope::default();
            let parents = route_parents(controller, &out.routes[0], &[], Some(1), &scope);
            let entry = &parents[0];
            assert_eq!(condition(entry, "Accepted").unwrap().status, accepted);
            for c in entry.conditions.iter().map(typed) {
                assert!(
                    c.message.chars().count() <= 32_768,
                    "{}: refused by the CRD",
                    c.type_
                );
                assert!(
                    c.message.len() <= MAX_MESSAGE_BYTES,
                    "{}: {} bytes",
                    c.type_,
                    c.message.len()
                );
            }
            // Every problem shown keeps its head, so the message still says
            // which headers were refused; the cut is marked, and what is not
            // shown is counted.
            let message = condition(entry, carrying).unwrap().message;
            for head in &shown {
                assert!(message.contains(head.as_str()), "{carrying}: {head}");
            }
            assert!(message.ends_with(&format!("…{more}")), "{carrying}");
            assert_eq!(
                condition(entry, "PartiallyInvalid").is_some(),
                accepted == "True"
            );
            assert_eq!(
                route_parents(controller, &out.routes[0], &parents, Some(1), &scope),
                parents,
                "a second pass must be a no-op"
            );
        }
    }

    /// Whatever composed it, no message of ours leaves [`build_conditions`]
    /// longer than [`MAX_MESSAGE_BYTES`], and the clipped one is what the
    /// next pass returns, so the no-op guard holds. Another controller's
    /// condition goes back as read, its message never clipped.
    #[test]
    fn every_condition_message_is_held_to_the_byte_budget() {
        let desired = [Desired {
            type_: "Accepted",
            status: false,
            reason: "UnsupportedValue",
            message: "é".repeat(MAX_MESSAGE_BYTES),
        }];
        let first = build_conditions(ROUTE_PARENT_CONDITIONS, &desired, None, Some(1));
        let message = first[0]["message"].as_str().unwrap();
        assert!(message.len() <= MAX_MESSAGE_BYTES);
        assert!(message.ends_with("é…"), "cut on a character");
        let mut stamped = first.clone();
        stamped[0]["lastTransitionTime"] = json!("2026-01-01T00:00:00Z");
        assert_eq!(
            build_conditions(ROUTE_PARENT_CONDITIONS, &desired, Some(&stamped), Some(1)),
            stamped
        );

        let mut theirs = foreign_condition("example.net/Verbose", 1);
        theirs["message"] = json!("é".repeat(MAX_MESSAGE_BYTES));
        stamped.insert(0, theirs.clone());
        assert_eq!(
            build_conditions(ROUTE_PARENT_CONDITIONS, &desired, Some(&stamped), Some(1)),
            stamped,
            "theirs is kept as read"
        );
    }

    #[test]
    fn gateway_listener_acceptance_conditions_are_correct_and_stable() {
        for (protocols, parameters, awaiting_address, accepted, reason) in [
            (vec!["HTTP"], false, false, "True", "Accepted"),
            (vec!["HTTP"], false, true, "True", "Accepted"),
            (
                vec!["example.com/unsupported"],
                false,
                false,
                "False",
                "ListenersNotValid",
            ),
            (
                vec!["example.com/unsupported"],
                false,
                true,
                "False",
                "ListenersNotValid",
            ),
            (
                vec!["HTTP", "example.com/unsupported"],
                false,
                false,
                "True",
                "ListenersNotValid",
            ),
            (
                vec!["HTTP", "example.com/unsupported"],
                false,
                true,
                "True",
                "ListenersNotValid",
            ),
            (vec!["HTTP"], true, false, "False", "InvalidParameters"),
            (vec!["HTTP"], true, true, "False", "InvalidParameters"),
        ] {
            let listeners: Vec<_> = protocols
                .iter()
                .enumerate()
                .map(|(index, protocol)| {
                    json!({ "name": format!("listener-{index}"), "protocol": protocol, "port": 80 })
                })
                .collect();
            let infrastructure = parameters.then(|| json!({
                "parametersRef": { "group": "invalid.io", "kind": "InvalidParameters", "name": "invalid" }
            }));
            let object = json!({
                "metadata": { "name": "gw", "namespace": "demo", "generation": 3 },
                "spec": { "gatewayClassName": "sozu", "listeners": listeners, "infrastructure": infrastructure }
            });
            let typed_gateway: Gateway = serde_json::from_value(object.clone()).unwrap();
            let mut current: DynamicObject = serde_json::from_value(object).unwrap();
            let class: GatewayClass = serde_json::from_value(json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))
            .unwrap();
            let mut inputs = sozu_gw_builder::Inputs {
                gateway_classes: vec![std::sync::Arc::new(class)],
                gateways: vec![std::sync::Arc::new(typed_gateway)],
                ..Default::default()
            };
            let result = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
            let gateway = &result.gateways[0];
            let published = if awaiting_address {
                Publication::Pending("Waiting for LoadBalancer Service demo/sozu".to_string())
            } else {
                Publication::NotPublished
            };
            assert_eq!(gateway.generation, Some(3), "the build keeps what it saw");
            let mut conditions = build_gateway_conditions(gateway, &current, &published);
            let (first, second) = (typed(&conditions[0]), typed(&conditions[1]));
            assert_eq!(first.status, accepted);
            assert_eq!(first.reason, reason);
            assert_eq!(first.observed_generation, Some(3));
            if reason == "ListenersNotValid" {
                assert!(first.message.contains("example.com/unsupported"));
            }
            if awaiting_address && gateway.programmed {
                assert_eq!(second.status, "False");
                assert_eq!(second.reason, "AddressNotAssigned");
                assert_eq!(second.message, "Waiting for LoadBalancer Service demo/sozu");
            }
            if parameters {
                assert_eq!(second.status, "False");
                assert_eq!(second.reason, "Invalid");
                assert!(first
                    .message
                    .contains("invalid.io/InvalidParameters demo/invalid"));
                assert!(first.message.contains("not supported"));
            }

            let mut listeners = build_listeners_status(gateway, &current);
            for (listener, protocol) in listeners.iter().zip(&protocols) {
                assert_eq!(
                    listener.conditions[0]["reason"],
                    if *protocol != "HTTP" {
                        "UnsupportedProtocol"
                    } else if parameters {
                        "Invalid"
                    } else {
                        "Accepted"
                    }
                );
            }

            // Existing timestamps make accidental renewal visible even when
            // two reconciles run within the same clock tick.
            let previous = json!("2000-01-01T00:00:00Z");
            for condition in &mut conditions {
                condition["lastTransitionTime"] = previous.clone();
            }
            for listener in &mut listeners {
                for condition in &mut listener.conditions {
                    condition["lastTransitionTime"] = previous.clone();
                }
            }
            current.data["status"] = json!({
                "conditions": conditions,
                "listeners": listeners
            });
            let rebuilt = build_gateway_conditions(gateway, &current, &published);
            assert_eq!(conditions, rebuilt, "reconciliation must be a no-op");
            assert_eq!(
                serde_json::to_value(&listeners).unwrap(),
                serde_json::to_value(build_listeners_status(gateway, &current)).unwrap()
            );

            // A live object that moved on does not move the result built
            // before it: generation 4 is observed only once a build saw it.
            current.metadata.generation = Some(4);
            let stale = build_gateway_conditions(gateway, &current, &published);
            assert_eq!(conditions, stale);
            let moved_on: Gateway =
                serde_json::from_value(serde_json::to_value(&current).unwrap()).unwrap();
            inputs.gateways = vec![std::sync::Arc::new(moved_on)];
            let result = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
            let gateway = &result.gateways[0];
            let updated = build_gateway_conditions(gateway, &current, &published);
            assert_ne!(conditions, updated);
            let updated_listeners = build_listeners_status(gateway, &current);
            let listener_conditions = updated_listeners.iter().flat_map(|l| &l.conditions);
            for condition in updated.iter().chain(listener_conditions) {
                assert_eq!(condition["observedGeneration"], 4);
                assert_eq!(condition["lastTransitionTime"], previous);
            }
        }
    }

    /// A listener whose certificate lost a name to an older object still
    /// serves its routes, so it stays Programmed; the loss is told in that
    /// condition's message, on that listener only, and the message is stable
    /// across passes and clears with the problem.
    #[test]
    fn a_claimed_certificate_name_is_told_on_its_own_listener() {
        let listener = |name: &str| sozu_gw_builder::ListenerStatus {
            name: name.into(),
            supported_kinds: vec!["HTTPRoute".into()],
            attached_routes: 1,
            accepted: true,
            accepted_reason: "Accepted",
            programmed: true,
            programmed_reason: "Programmed",
            resolved_refs: true,
            resolved_refs_reason: "ResolvedRefs",
        };
        let mut gw = gateway_result();
        gw.listeners = vec![listener("https"), listener("other")];
        gw.problems = vec![Problem::CertificateNameClaimed {
            secret: "gw-tls".into(),
            listener: Some("https".into()),
            names: vec![sozu_gw_builder::ClaimedName {
                name: "api.example.com".into(),
                owner_kind: "Ingress",
                owner: "victim/web".into(),
            }],
        }];
        let programmed = |listeners: &[ListenerStatus], index: usize| {
            typed(
                listeners[index]
                    .conditions
                    .iter()
                    .find(|c| c["type"] == "Programmed")
                    .expect("a Programmed condition"),
            )
        };
        let mut current: DynamicObject = serde_json::from_value(current_gateway()).unwrap();
        let first = build_listeners_status(&gw, &current);
        let claimed = programmed(&first, 0);
        assert_eq!(
            (claimed.status.as_str(), claimed.reason.as_str()),
            ("True", "Programmed")
        );
        assert!(
            claimed.message.contains("\"api.example.com\""),
            "{}",
            claimed.message
        );
        assert!(
            claimed.message.contains("Ingress victim/web"),
            "{}",
            claimed.message
        );
        assert_eq!(
            programmed(&first, 1).message,
            "Listener programmed into Sōzu"
        );

        current.data["status"] = json!({ "listeners": first });
        assert_eq!(
            serde_json::to_value(build_listeners_status(&gw, &current)).unwrap(),
            serde_json::to_value(&first).unwrap(),
            "rebuilding from our own status must be a no-op"
        );

        gw.problems.clear();
        let cleared = build_listeners_status(&gw, &current);
        assert_eq!(
            programmed(&cleared, 0).message,
            "Listener programmed into Sōzu"
        );
    }

    /// A listener's Programmed message ends with the `tls.options` it sets,
    /// served or refused, and each listener tells its own: one Event may stand
    /// for all of them. They never explain a False condition: the cause, or the
    /// generic sentence when none names the listener, comes first, and no other
    /// condition mentions them.
    #[test]
    fn ignored_tls_options_are_told_on_every_listener_after_any_cause() {
        let https = |name: &str, port: u16| {
            json!({ "name": name, "protocol": "HTTPS", "port": port, "tls": {
                "certificateRefs": [{ "name": "missing" }],
                "options": { (format!("example.com/{name}")): "1.3" } } })
        };
        let object = json!({
            "metadata": { "name": "gw", "namespace": "demo", "generation": 1 },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "http", "protocol": "HTTP", "port": 80 },
                https("https-a", 443),
                https("https-b", 9443)
            ] }
        });
        let inputs = sozu_gw_builder::Inputs {
            gateway_classes: vec![class_object("sozu", "sozu.io/gateway-controller")],
            gateways: vec![Arc::new(serde_json::from_value(object).unwrap())],
            ..Default::default()
        };
        let mut gw = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs)
            .gateways
            .remove(0);
        let current: DynamicObject = serde_json::from_value(current_gateway()).unwrap();
        let message = |gw: &GatewayResult, listener: usize, type_: &str| {
            let listeners = build_listeners_status(gw, &current);
            let conditions = &listeners[listener].conditions;
            let condition = conditions.iter().find(|c| c["type"] == type_).unwrap();
            condition["message"].as_str().unwrap().to_string()
        };
        let told = |listener: &str| {
            format!("; listener {listener:?} sets tls.options example.com/{listener}, which")
        };

        // No certificate: `SecretNotFound` names no listener.
        let refused = message(&gw, 1, "Programmed");
        let cause = "Listener could not be programmed into Sōzu";
        assert!(
            refused.starts_with(&format!("{cause}{}", told("https-a"))),
            "{refused}"
        );
        assert_eq!(
            message(&gw, 1, "ResolvedRefs"),
            "Listener references could not be resolved"
        );

        // Refused for its port: the port comes first, and alone elsewhere.
        let refused = message(&gw, 2, "Programmed");
        let at = refused.find(&told("https-b")).expect(&refused);
        assert!(refused[..at].contains("9443"), "{refused}");
        assert!(!refused.contains("https-a"), "{refused}");
        let accepted = message(&gw, 2, "Accepted");
        assert!(accepted.contains("9443"), "{accepted}");
        assert!(!accepted.contains("tls.options"), "{accepted}");
        let conditions = build_gateway_conditions(&gw, &current, &Publication::NotPublished);
        assert_eq!(conditions[0]["reason"], "ListenersNotValid");
        let invalid = conditions[0]["message"].as_str().unwrap();
        assert!(invalid.contains("9443"), "{invalid}");
        for condition in &conditions {
            let message = condition["message"].as_str().unwrap();
            assert!(!message.contains("tls.options"), "{message}");
        }

        // Served, and past more claimed names than a message shows.
        gw.listeners[1].programmed = true;
        gw.listeners[1].programmed_reason = "Programmed";
        assert!(message(&gw, 1, "Programmed")
            .starts_with(&format!("Listener programmed into Sōzu{}", told("https-a"))));
        assert_eq!(
            message(&gw, 0, "Programmed"),
            "Listener programmed into Sōzu"
        );
        gw.problems
            .extend((0..6).map(|i| Problem::CertificateNameClaimed {
                secret: format!("tls-{i}"),
                listener: Some("https-a".into()),
                names: vec![sozu_gw_builder::ClaimedName {
                    name: "api.example.com".into(),
                    owner_kind: "Ingress",
                    owner: "victim/web".into(),
                }],
            }));
        let served = message(&gw, 1, "Programmed");
        assert!(
            served.contains(&format!("(+1 more){}", told("https-a"))),
            "{served}"
        );
    }

    /// An HTTPS listener refused for the client-certificate validation it asks
    /// for says why in its Accepted condition, in either mode, and its
    /// unread CA reference fails ResolvedRefs, saying it was not read. The
    /// whole of it is merged in once, around a condition another controller
    /// keeps on the listener, and rebuilding from what was written is a no-op.
    #[test]
    fn client_certificate_validation_is_told_on_its_listener() {
        let listener = |name: &str| sozu_gw_builder::ListenerStatus {
            name: name.into(),
            supported_kinds: vec!["HTTPRoute".into()],
            attached_routes: 0,
            accepted: false,
            accepted_reason: "UnsupportedValue",
            programmed: false,
            programmed_reason: "Invalid",
            resolved_refs: false,
            resolved_refs_reason: "CACertificateRefNotResolved",
        };
        let mut gw = gateway_result();
        gw.listeners = vec![listener("valid-only"), listener("fallback")];
        gw.problems = vec![];
        for (name, port, insecure_fallback) in
            [("valid-only", 443, false), ("fallback", 8443, true)]
        {
            gw.problems.extend([
                Problem::CACertificateRefNotResolved {
                    listener: name.into(),
                    reference: "core/ConfigMap demo/client-ca".into(),
                },
                Problem::ClientCertificateValidationUnsupported {
                    listener: name.into(),
                    port,
                    insecure_fallback,
                },
            ]);
        }
        let foreign = foreign_condition("example.net/ClientAuthAudit", 1);
        let mut current: DynamicObject = serde_json::from_value(current_gateway()).unwrap();
        current.data["status"]["listeners"] = json!([{
            "name": "valid-only", "attachedRoutes": 0, "supportedKinds": [],
            "conditions": [foreign]
        }]);
        let listeners = build_listeners_status(&gw, &current);
        let condition = |index: usize, type_: &str| {
            let mut found = listeners[index]
                .conditions
                .iter()
                .filter(|c| c["type"] == type_);
            let condition = typed(found.next().expect("the condition"));
            assert!(found.next().is_none(), "{type_} written once");
            condition
        };
        for index in [0, 1] {
            let accepted = condition(index, "Accepted");
            assert_eq!(
                (accepted.status.as_str(), accepted.reason.as_str()),
                ("False", "UnsupportedValue")
            );
            assert!(
                accepted.message.contains("fail closed"),
                "{}",
                accepted.message
            );
            // Never `True` for a reference this controller did not read.
            let resolved = condition(index, "ResolvedRefs");
            assert_eq!(
                (resolved.status.as_str(), resolved.reason.as_str()),
                ("False", "CACertificateRefNotResolved")
            );
            assert!(
                resolved.message.contains("does not look the ConfigMap up"),
                "{}",
                resolved.message
            );
            let programmed = condition(index, "Programmed");
            assert_eq!(
                (programmed.status.as_str(), programmed.reason.as_str()),
                ("False", "Invalid")
            );
        }
        assert!(!condition(0, "Accepted")
            .message
            .contains("AllowInsecureFallback"));
        assert!(condition(1, "Accepted")
            .message
            .contains("AllowInsecureFallback"));
        // The other controller's condition stays where it was, once, beside
        // the three of ours; the listener it was not on gets ours alone.
        assert_eq!(listeners[0].conditions.len(), 4);
        assert_eq!(listeners[0].conditions[0], foreign);
        assert_eq!(
            listeners[0]
                .conditions
                .iter()
                .filter(|c| **c == foreign)
                .count(),
            1
        );
        assert_eq!(listeners[1].conditions.len(), 3);

        current.data["status"] = json!({ "listeners": listeners });
        assert_eq!(
            serde_json::to_value(build_listeners_status(&gw, &current)).unwrap(),
            serde_json::to_value(&listeners).unwrap(),
            "rebuilding from our own status must be a no-op"
        );
    }

    fn features(names: &[&str]) -> Vec<GatewayClassStatusSupportedFeatures> {
        names
            .iter()
            .map(|n| GatewayClassStatusSupportedFeatures {
                name: n.to_string(),
            })
            .collect()
    }

    /// The guard that decides whether to PATCH must look at the features, not
    /// only the conditions. A list changed by a Gateway API bump travels with
    /// conditions that did not move, so a conditions-only guard would compute
    /// the new list and then never write it.
    #[test]
    fn the_no_op_guard_notices_a_changed_feature_list() {
        let read = |names: &[&str]| -> Vec<Value> {
            names.iter().map(|name| json!({ "name": name })).collect()
        };
        assert!(features_equal(
            Some(&read(&["A", "B"])),
            &features(&["A", "B"])
        ));
        assert!(!features_equal(Some(&read(&["A"])), &features(&["A", "B"])));
        assert!(!features_equal(
            Some(&read(&["A", "B"])),
            &features(&["A", "C"])
        ));
        // Never written before: `None` matches no list, the empty one included,
        // so the first pass writes the field.
        assert!(!features_equal(None, &features(&[])));
        assert!(features_equal(Some(&[]), &features(&[])));
    }

    /// An exposure entry, as the chart renders one.
    fn exposed(name: &str, port: u16, protocol: ExposedProtocol) -> ExposedPort {
        ExposedPort {
            name: name.into(),
            port,
            bind: port + 10_000,
            protocol,
            transport: Some("TCP".into()),
            owner: None,
        }
    }

    /// The chart's default exposure: HTTP on 80, HTTPS on 443.
    fn default_exposure() -> Vec<ExposedPort> {
        vec![
            exposed("http", 80, ExposedProtocol::Http),
            exposed("https", 443, ExposedProtocol::Https),
        ]
    }

    /// The default exposure plus HTTP on 8080 and 8090, as the 2026-12-01 run
    /// had it.
    fn conformance_exposure() -> Vec<ExposedPort> {
        let mut exposure = default_exposure();
        exposure.push(exposed("http-8080", 8080, ExposedProtocol::Http));
        exposure.push(exposed("http-8090", 8090, ExposedProtocol::Http));
        exposure
    }

    fn feature_names(exposure: &[ExposedPort], h2c: bool) -> Vec<String> {
        supported_features(exposure, h2c)
            .into_iter()
            .map(|f| f.name)
            .collect()
    }

    /// The specification requires ascending order by `name`, and the CRD keys
    /// `supportedFeatures` on it and caps it at 64 entries. Enforced here
    /// because the table is hand-maintained against the conformance run log:
    /// the apiserver refuses a duplicate or a 65th entry, and does not check
    /// the order at all.
    #[test]
    fn declared_features_are_sorted_and_unique() {
        let declared: Vec<&str> = CLAIMS.iter().map(|c| c.name).collect();
        let mut sorted = declared.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted, declared);
        assert!(declared.len() <= 64);
        for exposure in [default_exposure(), conformance_exposure()] {
            for h2c in [false, true] {
                let published = feature_names(&exposure, h2c);
                let mut sorted = published.clone();
                sorted.sort_unstable();
                sorted.dedup();
                assert_eq!(sorted, published);
            }
        }
    }

    /// The chart's defaults claim only what needs nothing more of the
    /// deployment, and the 2026-12-01 run's setup claims every recorded pass.
    #[test]
    fn the_claims_follow_the_deployment() {
        let plain = [
            "HTTPRouteBackendProtocolWebSocket",
            "HTTPRouteHostRewrite",
            "HTTPRouteNamedRouteRule",
            "HTTPRouteResponseHeaderModification",
            "HTTPRouteSchemeRedirect",
        ];
        assert_eq!(feature_names(&default_exposure(), false), plain);
        assert_eq!(
            feature_names(&conformance_exposure(), true),
            [
                "HTTPRouteBackendProtocolH2C",
                "HTTPRouteBackendProtocolWebSocket",
                "HTTPRouteHostRewrite",
                "HTTPRouteNamedRouteRule",
                "HTTPRouteParentRefPort",
                "HTTPRouteResponseHeaderModification",
                "HTTPRouteSchemeRedirect",
            ]
        );
    }

    /// The h2c feature's test reaches the gateway by prior knowledge, so the
    /// listener option decides it, and nothing else in the list moves with it.
    #[test]
    fn the_h2c_feature_follows_prior_knowledge() {
        for exposure in [default_exposure(), conformance_exposure()] {
            let off = feature_names(&exposure, false);
            let mut on = feature_names(&exposure, true);
            assert!(!off.iter().any(|n| n == "HTTPRouteBackendProtocolH2C"));
            assert_eq!(on.remove(0), "HTTPRouteBackendProtocolH2C");
            assert_eq!(on, off);
        }
    }

    /// The parentRef port feature's test declares HTTP listeners on 8080 and
    /// 8090, so it is claimed only when the exposure advertises both for HTTP.
    #[test]
    fn the_parent_ref_port_feature_follows_the_exposure() {
        let claims = |exposure: &[ExposedPort]| {
            feature_names(exposure, false)
                .iter()
                .any(|n| n == "HTTPRouteParentRefPort")
        };
        assert!(!claims(&default_exposure()));
        assert!(claims(&conformance_exposure()));

        let mut only_8080 = default_exposure();
        only_8080.push(exposed("http-8080", 8080, ExposedProtocol::Http));
        assert!(!claims(&only_8080));

        // The ports have to serve HTTP: a TCP or HTTPS entry there would leave
        // the test's HTTP listeners refused all the same.
        let mut other_protocols = default_exposure();
        other_protocols.push(exposed("tcp-8080", 8080, ExposedProtocol::Tcp));
        other_protocols.push(exposed("https-8090", 8090, ExposedProtocol::Https));
        assert!(!claims(&other_protocols));

        // The advertised port counts, not where Sōzu binds it.
        let mut bound_elsewhere = default_exposure();
        bound_elsewhere.push(ExposedPort {
            bind: 8090,
            ..exposed("http-18080", 18080, ExposedProtocol::Http)
        });
        bound_elsewhere.push(ExposedPort {
            bind: 8080,
            ..exposed("http-18090", 18090, ExposedProtocol::Http)
        });
        assert!(!claims(&bound_elsewhere));
    }

    /// The list reaches the object, a second pass with the same list writes
    /// nothing (our own write must not re-trigger a reconcile), and a changed
    /// list is written although the conditions did not move.
    #[tokio::test]
    async fn gatewayclass_features_are_written_once_and_follow_the_deployment() {
        let (client, state) = mock_client(
            json!({
                "apiVersion":"gateway.networking.k8s.io/v1","kind":"GatewayClass",
                "metadata":{"name":"sozu","generation":1,"resourceVersion":"1"},
                "spec":{"controllerName":"sozu.io/gateway-controller"}
            }),
            false,
            false,
        );
        let classes = [GatewayClassResult {
            name: "sozu".into(),
            accepted: true,
        }];
        let published = |state: &Arc<std::sync::Mutex<MockApi>>| -> Vec<String> {
            state.lock().unwrap().object["status"]["supportedFeatures"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["name"].as_str().unwrap().to_string())
                .collect()
        };
        let scope = GatewayScope::default();
        let not_published = Publication::NotPublished;
        let defaults = supported_features(&default_exposure(), false);
        let with_h2c = supported_features(&default_exposure(), true);
        let conformance = supported_features(&conformance_exposure(), true);
        let pass = |features: &[GatewayClassStatusSupportedFeatures]| {
            let features = features.to_vec();
            let (client, classes, not_published, scope) =
                (&client, &classes, &not_published, &scope);
            async move {
                write_status(
                    client,
                    "sozu.io/gateway-controller",
                    classes,
                    &[],
                    &[],
                    not_published,
                    scope,
                    &features,
                    false,
                    &Inputs::default(),
                    SEQUENTIAL,
                )
                .await
            }
        };

        pass(&defaults).await;
        assert_eq!(state.lock().unwrap().patches, 1);
        assert_eq!(published(&state), feature_names(&default_exposure(), false));

        pass(&defaults).await;
        assert_eq!(
            state.lock().unwrap().patches,
            1,
            "an unchanged list is a no-op"
        );

        pass(&with_h2c).await;
        assert_eq!(state.lock().unwrap().patches, 2);
        assert!(published(&state).contains(&"HTTPRouteBackendProtocolH2C".to_string()));

        pass(&with_h2c).await;
        assert_eq!(
            state.lock().unwrap().patches,
            2,
            "an unchanged list is a no-op"
        );

        pass(&conformance).await;
        assert_eq!(state.lock().unwrap().patches, 3);
        assert!(published(&state).contains(&"HTTPRouteParentRefPort".to_string()));

        pass(&defaults).await;
        assert_eq!(state.lock().unwrap().patches, 4);
        assert_eq!(published(&state), feature_names(&default_exposure(), false));
    }

    #[test]
    fn problems_message_is_deterministic_deduped_and_capped() {
        assert_eq!(problems_message(&[], "fallback"), "fallback");

        // Order-insensitive and deduped: the no-op guards compare the
        // message, so it must not flap across reconciles.
        let a = Problem::ServiceNotFound {
            service: "z".into(),
        };
        let b = Problem::ServiceNotFound {
            service: "a".into(),
        };
        let one = problems_message(&[&a, &b, &a], "");
        let two = problems_message(&[&b, &a, &b], "");
        assert_eq!(one, two);
        assert_eq!(one.matches("\"z\"").count(), 1, "duplicates collapse");

        let many: Vec<Problem> = (0..8)
            .map(|i| Problem::ServiceNotFound {
                service: format!("s{i}"),
            })
            .collect();
        let refs: Vec<&Problem> = many.iter().collect();
        assert!(problems_message(&refs, "").ends_with("(+3 more)"));

        // Long details share the byte budget: every problem shown keeps its
        // head, cut on a character boundary, and the count is kept.
        let long: Vec<Problem> = (0..8)
            .map(|i| Problem::ServiceNotFound {
                service: format!("s{i}-{}", "é".repeat(MAX_MESSAGE_BYTES)),
            })
            .collect();
        let refs: Vec<&Problem> = long.iter().collect();
        let message = problems_message(&refs, "");
        assert!(message.len() <= MAX_MESSAGE_BYTES, "{}", message.len());
        for i in 0..5 {
            assert!(message.contains(&format!("\"s{i}-é")), "s{i}");
        }
        assert!(message.ends_with("é… (+3 more)"), "{message}");
    }

    fn svc_with_ips(ips: &[&str]) -> Service {
        let ingress: Vec<_> = ips.iter().map(|ip| json!({ "ip": ip })).collect();
        serde_json::from_value(json!({
            "metadata": { "name": "gw", "namespace": "sozu-system" },
            "status": { "loadBalancer": { "ingress": ingress } }
        }))
        .unwrap()
    }

    #[test]
    fn lb_points_extracts_ip_and_hostname() {
        let svc: Service = serde_json::from_value(json!({
            "metadata": { "name": "gw", "namespace": "sozu-system" },
            "status": { "loadBalancer": { "ingress": [
                { "ip": "1.2.3.4" },
                { "hostname": "lb.example.com" }
            ] } }
        }))
        .unwrap();
        let pts = lb_points(&svc);
        assert_eq!(pts.len(), 2);
        assert!(pts.iter().any(|p| p.ip.as_deref() == Some("1.2.3.4")));
        assert!(pts
            .iter()
            .any(|p| p.hostname.as_deref() == Some("lb.example.com")));
    }

    #[test]
    fn lb_points_order_is_canonical() {
        // Same address set in two different Service orders must map to the same
        // (sorted) Vec, so the loop-safety comparison never flips on reorder.
        let a = lb_points(&svc_with_ips(&["10.0.0.2", "10.0.0.1"]));
        let b = lb_points(&svc_with_ips(&["10.0.0.1", "10.0.0.2"]));
        assert_eq!(a, b);
        assert_eq!(a[0].ip.as_deref(), Some("10.0.0.1"));
    }

    #[test]
    fn lb_points_empty_when_no_loadbalancer_status() {
        let svc: Service = serde_json::from_value(json!({
            "metadata": { "name": "gw", "namespace": "sozu-system" }
        }))
        .unwrap();
        assert!(lb_points(&svc).is_empty());
    }

    #[test]
    fn gateway_addresses_typed_from_lb() {
        let svc: Service = serde_json::from_value(json!({
            "metadata": { "name": "gw", "namespace": "sozu-system" },
            "status": { "loadBalancer": { "ingress": [
                { "ip": "1.2.3.4" },
                { "hostname": "lb.example.com" }
            ] } }
        }))
        .unwrap();
        let addrs = gateway_addresses(&svc);
        assert_eq!(addrs.len(), 2);
        assert!(addrs
            .iter()
            .any(|a| a.r#type.as_deref() == Some("IPAddress") && a.value == "1.2.3.4"));
        assert!(addrs
            .iter()
            .any(|a| a.r#type.as_deref() == Some("Hostname") && a.value == "lb.example.com"));
    }

    #[test]
    fn configured_publication_waits_for_its_service_and_address() {
        // A pending publication names the Service and what would give it an
        // address: it is the `AddressNotAssigned` message.
        let missing = "pending: Publish Service sozu-system/sozu-gateway (--publish-service) not \
                       found; its address is published once it exists";
        let balancer = "pending: Waiting for LoadBalancer Service sozu-system/sozu-gateway to \
                        receive an address from the cluster's load-balancer implementation; \
                        where there is none, a ClusterIP Service publishes its cluster IP instead";
        let headless = "pending: ClusterIP Service sozu-system/sozu-gateway has no cluster IP to \
                        publish (a headless Service has none)";
        for (configured, service, expected) in [
            (false, None, "not published"),
            (true, None, missing),
            (
                true,
                Some(json!({"spec": {"type": "LoadBalancer"}})),
                balancer,
            ),
            (true, Some(json!({"spec": {"type": "ClusterIP"}})), headless),
            (
                true,
                Some(json!({"spec": {"type": "ClusterIP", "clusterIP": "None"}})),
                headless,
            ),
            (
                true,
                Some(json!({"spec": {"type": "NodePort"}})),
                "not published",
            ),
            (
                true,
                Some(json!({"spec": {"type": "ExternalName"}})),
                "not published",
            ),
            (
                true,
                Some(json!({"spec": {"type": "ClusterIP", "clusterIP": "10.0.0.4"}})),
                "ready: 10.0.0.4",
            ),
            (
                true,
                Some(
                    json!({"spec": {"type": "LoadBalancer"}, "status": {"loadBalancer": {"ingress": [{"ip": "198.51.100.4"}]}}}),
                ),
                "ready: 198.51.100.4",
            ),
        ] {
            let service: Option<Service> =
                service.map(|value| serde_json::from_value(value).unwrap());
            let reference = configured.then_some(("sozu-system", "sozu-gateway"));
            let observed = match publication(reference, service.as_ref()) {
                Publication::NotPublished => "not published".to_string(),
                Publication::Pending(waiting) => format!("pending: {waiting}"),
                Publication::Ready(addresses) => format!(
                    "ready: {}",
                    addresses
                        .into_iter()
                        .map(|a| a.value)
                        .collect::<Vec<_>>()
                        .join(",")
                ),
            };
            assert_eq!(
                observed, expected,
                "configured={configured}, service={service:?}"
            );
        }
    }

    #[test]
    fn scopes_preserve_other_parents_and_remove_only_their_own() {
        let controller = "sozu.io/gateway-controller";
        let a = GatewayScope {
            gateway_scope: Some("sozu-system/gw".parse().unwrap()),
            ..Default::default()
        };
        let b = GatewayScope {
            exclude_gateway: vec!["sozu-system/gw".parse().unwrap()],
            ..Default::default()
        };
        let ours = route(vec![parent(Some("http"), true)]);
        let mut other_parent = parent(Some("https"), true);
        other_parent.gateway_name = "other".into();
        let theirs = route(vec![other_parent]);
        let first = route_parents(controller, &ours, &[], Some(1), &a);
        let combined = route_parents(controller, &theirs, &first, Some(1), &b);
        assert_eq!(combined.len(), 2);
        assert_eq!(
            combined,
            route_parents(controller, &ours, &combined, Some(1), &a)
        );
        assert_eq!(
            combined,
            route_parents(controller, &theirs, &combined, Some(1), &b)
        );
        let mut foreign = combined[0].clone();
        foreign.parent_ref.group = Some("example.net".into());
        foreign.parent_ref.kind = Some("CustomParent".into());
        foreign.parent_ref.port = Some(1234);
        let mut current = combined;
        current.push(foreign.clone());
        let removed = route_parents(controller, &route(vec![]), &current, Some(2), &a);
        assert_eq!(removed.len(), 2);
        assert!(
            removed.contains(&foreign),
            "unknown references must survive verbatim"
        );
        assert!(removed.iter().any(|p| p.parent_ref.name == "other"));
    }

    #[test]
    fn foreign_controller_order_is_preserved_across_instance_writers() {
        let controller = "sozu.io/gateway-controller";
        let a = GatewayScope {
            gateway_scope: Some("sozu-system/gw".parse().unwrap()),
            ..Default::default()
        };
        let b = GatewayScope {
            exclude_gateway: vec!["sozu-system/gw".parse().unwrap()],
            ..Default::default()
        };
        let ours = route(vec![parent(Some("http"), true)]);
        let mut other = parent(Some("https"), true);
        other.gateway_name = "other".into();
        let other = route(vec![other]);
        let first = route_parents(controller, &ours, &[], Some(1), &a);
        let mut foreign_z = first[0].clone();
        foreign_z.controller_name = "zzz.example/controller".into();
        let mut foreign_a = first[0].clone();
        foreign_a.controller_name = "aaa.example/controller".into();
        let mixed = vec![foreign_z.clone(), first[0].clone(), foreign_a.clone()];
        let updated = route_parents(controller, &other, &mixed, Some(1), &b);
        assert_eq!(updated[..3], mixed[..], "no entry already listed moves");
        assert_eq!(updated.len(), 4);
        assert_eq!(
            updated,
            route_parents(controller, &ours, &updated, Some(1), &a)
        );
        assert_eq!(
            updated,
            route_parents(controller, &other, &updated, Some(1), &b)
        );
    }

    /// Two writers sharing a route, each serving its own Gateway, write its
    /// status in turn, from any starting order: each writes at most once, then
    /// neither moves an entry of the other, nor one of a third controller.
    /// Holds for two releases with a `controllerName` each as for two
    /// instances of one release.
    #[test]
    fn route_parents_settle_between_alternating_writers() {
        let one = "sozu.io/gateway-controller";
        let two = "sozu.example/internal";
        let everything = GatewayScope::default();
        let only_alpha = GatewayScope {
            gateway_scope: Some("sozu-system/alpha".parse().unwrap()),
            ..Default::default()
        };
        let all_but_alpha = GatewayScope {
            exclude_gateway: vec!["sozu-system/alpha".parse().unwrap()],
            ..Default::default()
        };
        let to = |gateway: &str| {
            let mut parent = parent(None, true);
            parent.gateway_name = gateway.into();
            route(vec![parent])
        };
        for (a, b) in [
            // Each release resolves only the Gateways of its own classes, so
            // neither needs a scope to leave the other's alone.
            ((one, &everything, "alpha"), (two, &everything, "zeta")),
            ((two, &everything, "alpha"), (one, &everything, "zeta")),
            ((one, &only_alpha, "alpha"), (one, &all_but_alpha, "zeta")),
        ] {
            let stored =
                |(controller, _, gateway): (&str, &GatewayScope, &str)| RouteParentStatus {
                    conditions: vec![foreign_condition("Accepted", 1)],
                    controller_name: controller.into(),
                    parent_ref: RouteParentRef {
                        group: Some(GW_GROUP.into()),
                        kind: Some("Gateway".into()),
                        name: gateway.into(),
                        namespace: Some("sozu-system".into()),
                        port: None,
                        section_name: None,
                    },
                };
            let theirs = stored(("example.net/other", &everything, "gw"));
            for start in [
                vec![],
                vec![theirs.clone()],
                vec![stored(a), theirs.clone(), stored(b)],
                vec![stored(b), stored(a), theirs.clone()],
            ] {
                let mut current = start.clone();
                for round in 0..6 {
                    let (controller, scope, gateway) = if round % 2 == 0 { a } else { b };
                    let next = route_parents(controller, &to(gateway), &current, Some(1), scope);
                    assert!(
                        round < 2 || next == current,
                        "round {round} still rewrites {current:?} into {next:?}"
                    );
                    current = next;
                }
                let names = |parents: &[RouteParentStatus]| -> Vec<String> {
                    parents.iter().map(|p| p.parent_ref.name.clone()).collect()
                };
                assert_eq!(
                    names(&current)[..start.len()],
                    names(&start)[..],
                    "an entry already listed stays where it stands"
                );
                for (controller, _, gateway) in [a, b] {
                    assert!(current
                        .iter()
                        .any(|p| p.controller_name == controller && p.parent_ref.name == gateway));
                }
                assert_eq!(current.contains(&theirs), start.contains(&theirs));
                // Another controller with an order of its own is not undone.
                current.reverse();
                for (controller, scope, gateway) in [a, b] {
                    assert_eq!(
                        route_parents(controller, &to(gateway), &current, Some(1), scope),
                        current
                    );
                }
            }
        }
    }

    /// A parentRef added to the route is appended and one removed is dropped,
    /// the entries around them staying where they stand; an entry of ours
    /// listed twice is written once.
    #[test]
    fn route_parents_are_added_and_dropped_in_place() {
        let controller = "sozu.io/gateway-controller";
        let scope = GatewayScope::default();
        let to =
            |sections: &[&str]| route(sections.iter().map(|s| parent(Some(s), true)).collect());
        let first = route_parents(controller, &to(&["m", "z"]), &[], Some(1), &scope);
        let mut theirs = first[0].clone();
        theirs.controller_name = "example.net/other".into();
        let current = vec![
            first[1].clone(),
            first[0].clone(),
            theirs.clone(),
            first[1].clone(),
        ];

        let grown = route_parents(controller, &to(&["a", "m", "z"]), &current, Some(1), &scope);
        assert_eq!(grown[..3], current[..3]);
        assert_eq!(grown.len(), 4, "{grown:?}");
        assert_eq!(grown[3].parent_ref.section_name.as_deref(), Some("a"));

        let shrunk = route_parents(controller, &to(&["a", "m"]), &grown, Some(1), &scope);
        assert_eq!(shrunk, grown[1..]);
    }

    /// Two releases with a `controllerName` each, serving one route: once both
    /// have reported, no pass of either patches it again. Each patch wakes
    /// every controller watching the route, so one that only moves entries
    /// would wake the other release, whose patch moves them back, forever.
    #[tokio::test]
    async fn two_controllers_sharing_a_route_stop_patching_it() {
        let (client, state) = mock_client(current_route(), false, false);
        let update = |gateway: &str| {
            let mut parent = parent(None, true);
            parent.gateway_name = gateway.into();
            RouteStatusUpdate {
                route: route(vec![parent]),
                generation: Some(1),
            }
        };
        let external = update("external");
        let internal = update("internal");
        let scope = GatewayScope::default();
        for _ in 0..4 {
            write_route::<HttpRoute>(&client, "a.example/ctl", &external, &scope)
                .await
                .unwrap();
            write_route::<HttpRoute>(&client, "b.example/ctl", &internal, &scope)
                .await
                .unwrap();
        }
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 2, "one write each, then none");
        assert_eq!(
            state.object["status"]["parents"].as_array().unwrap().len(),
            2
        );
    }

    #[test]
    fn routes_losing_their_last_parent_still_get_a_status_update() {
        let controller = "sozu.io/gateway-controller";
        let scope = GatewayScope {
            gateway_scope: Some("sozu-system/gw".parse().unwrap()),
            ..Default::default()
        };
        let result = route(vec![parent(None, true)]);
        let parents = route_parents(controller, &result, &[], Some(1), &scope);
        let mut inputs = Inputs::default();
        inputs.http_routes.push(Arc::new(
            serde_json::from_value(json!({
                "metadata":{"namespace":"demo","name":"web","uid":result.uid,"generation":2},
                "spec":{"parentRefs":[{"name":"other","namespace":"sozu-system"}]},
                "status":{"parents":parents}
            }))
            .unwrap(),
        ));
        let updates = route_updates(&[], &inputs, controller, &scope);
        assert_eq!(updates.len(), 1);
        assert!(updates[0].route.parents.is_empty());
        assert_eq!(updates[0].generation, Some(2));
        assert!(route_parents(controller, &updates[0].route, &parents, Some(2), &scope).is_empty());
        let unowned = GatewayScope {
            exclude_gateway: vec!["sozu-system/gw".parse().unwrap()],
            ..Default::default()
        };
        assert!(route_updates(&[], &inputs, controller, &unowned).is_empty());
    }

    #[test]
    fn a_grpc_route_gets_its_own_result_beside_an_http_route_of_its_name() {
        // One name, two kinds, two objects: each must be written its own
        // result, never the other's.
        let controller = "sozu.io/gateway-controller";
        let scope = GatewayScope::default();
        let http = route(vec![parent(Some("http"), true)]);
        let mut grpc = route(vec![parent(Some("https"), false)]);
        grpc.kind = RouteKind::GrpcRoute;
        let object = |kind: &str| {
            json!({
                "apiVersion": "gateway.networking.k8s.io/v1", "kind": kind,
                "metadata": {"namespace": http.namespace, "name": http.name, "generation": 1},
                "spec": {"parentRefs": [{"name": "gw"}]}
            })
        };
        let mut inputs = Inputs::default();
        inputs.http_routes.push(Arc::new(
            serde_json::from_value(object("HTTPRoute")).unwrap(),
        ));
        inputs.grpc_routes.push(Arc::new(
            serde_json::from_value(object("GRPCRoute")).unwrap(),
        ));
        let updates = route_updates(&[http.clone(), grpc.clone()], &inputs, controller, &scope);
        assert_eq!(updates.len(), 2);
        let of = |kind| {
            updates
                .iter()
                .find(|u| u.route.kind == kind)
                .map(|u| &u.route)
                .expect("an update per kind")
        };
        assert_eq!(of(RouteKind::HttpRoute), &http);
        assert_eq!(of(RouteKind::GrpcRoute), &grpc);
    }

    #[test]
    fn cluster_ip_addresses_are_internal_and_pending_load_balancers_stay_pending() {
        let mut service: Service = serde_json::from_value(json!({
            "spec":{"type":"ClusterIP","clusterIP":"10.0.0.10","clusterIPs":["10.0.0.10","fd00::10"]}
        })).unwrap();
        let addresses = gateway_addresses(&service);
        assert_eq!(addresses.len(), 2);
        assert!(addresses
            .iter()
            .all(|a| a.r#type.as_deref() == Some("IPAddress")));
        service.spec.as_mut().unwrap().type_ = Some("LoadBalancer".into());
        assert!(gateway_addresses(&service).is_empty());
        service.spec.as_mut().unwrap().type_ = Some("ClusterIP".into());
        service.spec.as_mut().unwrap().cluster_ips = Some(vec!["None".into()]);
        service.spec.as_mut().unwrap().cluster_ip = Some("None".into());
        assert!(gateway_addresses(&service).is_empty());
    }

    struct MockApi {
        object: serde_json::Value,
        gets: usize,
        patches: usize,
        conflicts: usize,
        reject_all: bool,
        replace_before_patch: Option<serde_json::Value>,
        last_patch: Option<serde_json::Value>,
    }

    fn mock_client(
        object: serde_json::Value,
        rendezvous: bool,
        reject_all: bool,
    ) -> (Client, Arc<std::sync::Mutex<MockApi>>) {
        use http_body_util::BodyExt;
        use kube::client::Body;
        let state = Arc::new(std::sync::Mutex::new(MockApi {
            object,
            gets: 0,
            patches: 0,
            conflicts: 0,
            reject_all,
            replace_before_patch: None,
            last_patch: None,
        }));
        let shared = state.clone();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let service = tower::service_fn(move |request: http::Request<Body>| {
            let shared = shared.clone();
            let barrier = barrier.clone();
            async move {
                let (status, body) = if request.method() == http::Method::GET {
                    let (object, initial) = {
                        let mut state = shared.lock().unwrap();
                        state.gets += 1;
                        (state.object.clone(), state.gets <= 2)
                    };
                    if rendezvous && initial {
                        barrier.wait().await;
                    }
                    (200, object)
                } else {
                    assert_eq!(request.method(), http::Method::PATCH);
                    let bytes = request.into_body().collect().await.unwrap().to_bytes();
                    let patch: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    let mut state = shared.lock().unwrap();
                    state.patches += 1;
                    state.last_patch = Some(patch.clone());
                    if let Some(replacement) = state.replace_before_patch.take() {
                        state.object = replacement;
                    }
                    let gateway = state.object["kind"] == "Gateway";
                    // Every status writer merges into what it read, so every
                    // one of them must send the version it read.
                    let versioned = gateway
                        || state.object["kind"] == "HTTPRoute"
                        || state.object["kind"] == "GRPCRoute"
                        || state.object["kind"] == "GatewayClass"
                        || state.object["kind"] == "ListenerSet"
                        || state.object["kind"] == "BackendTLSPolicy";
                    if versioned {
                        assert!(patch["metadata"]["resourceVersion"].is_string());
                    }
                    if gateway {
                        assert!(patch["metadata"]["uid"].is_string());
                    }
                    if state.reject_all
                        || (gateway && patch["metadata"]["uid"] != state.object["metadata"]["uid"])
                        || (versioned
                            && patch["metadata"]["resourceVersion"]
                                != state.object["metadata"]["resourceVersion"])
                    {
                        state.conflicts += 1;
                        (
                            409,
                            json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","message":"identity or resourceVersion changed","code":409}),
                        )
                    } else if gateway
                        && patch["status"]["addresses"]
                            .as_array()
                            .is_some_and(|addresses| addresses.len() > 16)
                    {
                        // The Gateway CRD's `status.addresses` maxItems: the
                        // apiserver refuses the whole status patch.
                        (
                            422,
                            json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Invalid","message":"status.addresses: Too many: must have at most 16 items","code":422}),
                        )
                    } else {
                        let version: u64 = state.object["metadata"]["resourceVersion"]
                            .as_str()
                            .unwrap()
                            .parse()
                            .unwrap();
                        state.object["metadata"]["resourceVersion"] =
                            json!((version + 1).to_string());
                        if !state.object["status"].is_object() {
                            state.object["status"] = json!({});
                        }
                        for (key, value) in patch["status"].as_object().unwrap() {
                            state.object["status"][key] = value.clone();
                        }
                        (200, state.object.clone())
                    }
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
            }
        });
        (Client::new(service, "demo"), state)
    }

    fn current_route() -> serde_json::Value {
        json!({
            "apiVersion":"gateway.networking.k8s.io/v1","kind":"HTTPRoute",
            "metadata":{"namespace":"demo","name":"web","uid":"11111111-2222-3333-4444-555555555555","generation":1,"resourceVersion":"1"},
            "spec":{},"status":{"parents":[]}
        })
    }

    #[tokio::test]
    async fn concurrent_same_controller_writers_retry_without_losing_parents() {
        let controller = "sozu.io/gateway-controller";
        let (client, state) = mock_client(current_route(), true, false);
        let a = GatewayScope {
            gateway_scope: Some("sozu-system/gw".parse().unwrap()),
            ..Default::default()
        };
        let b = GatewayScope {
            exclude_gateway: vec!["sozu-system/gw".parse().unwrap()],
            ..Default::default()
        };
        let first = RouteStatusUpdate {
            route: route(vec![parent(Some("http"), true)]),
            generation: Some(1),
        };
        let mut other = parent(Some("https"), true);
        other.gateway_name = "other".into();
        let second = RouteStatusUpdate {
            route: route(vec![other]),
            generation: Some(1),
        };
        let (x, y) = tokio::join!(
            write_route::<HttpRoute>(&client, controller, &first, &a),
            write_route::<HttpRoute>(&client, controller, &second, &b),
        );
        x.unwrap();
        y.unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 3);
            assert_eq!(state.conflicts, 1);
            assert_eq!(
                state.object["status"]["parents"].as_array().unwrap().len(),
                2
            );
        }
        write_route::<HttpRoute>(&client, controller, &first, &a)
            .await
            .unwrap();
        write_route::<HttpRoute>(&client, controller, &second, &b)
            .await
            .unwrap();
        assert_eq!(
            state.lock().unwrap().patches,
            3,
            "both writers settle on the same order"
        );
    }

    #[tokio::test]
    async fn route_status_conflicts_are_bounded_and_new_specs_are_not_misreported() {
        let update = RouteStatusUpdate {
            route: route(vec![parent(None, true)]),
            generation: Some(1),
        };
        let (client, state) = mock_client(current_route(), false, true);
        let result = write_route::<HttpRoute>(
            &client,
            "sozu.io/gateway-controller",
            &update,
            &GatewayScope::default(),
        )
        .await;
        assert!(matches!(result, Err(kube::Error::Api(error)) if error.code == 409));
        assert_eq!(state.lock().unwrap().patches, 3);
        let mut changed = current_route();
        changed["metadata"]["generation"] = json!(2);
        let (client, state) = mock_client(changed, false, false);
        write_route::<HttpRoute>(
            &client,
            "sozu.io/gateway-controller",
            &update,
            &GatewayScope::default(),
        )
        .await
        .unwrap();
        assert_eq!(state.lock().unwrap().patches, 0);
    }

    /// A GRPCRoute's status goes through the same raw read-merge-write as an
    /// HTTPRoute's: another controller's entry and a foreign condition in our
    /// own entry are kept byte for byte, a dropped rule writes
    /// `PartiallyInvalid`, the write sends the version it read, and a second
    /// pass is a no-op.
    #[tokio::test]
    async fn a_grpc_route_status_is_merged_like_an_http_routes() {
        let controller = "sozu.io/gateway-controller";
        let theirs = json!({
            "controllerName": "example.net/other",
            "parentRef": { "group": GW_GROUP, "kind": "Gateway", "name": "other-gw",
                           "namespace": "demo" },
            "conditions": [foreign_condition("Accepted", 1)]
        });
        let ours = json!({
            "controllerName": controller,
            "parentRef": { "group": GW_GROUP, "kind": "Gateway", "name": "gw",
                           "namespace": "sozu-system" },
            "conditions": [foreign_condition("example.net/Policy", 1)]
        });
        let mut object = current_route();
        object["kind"] = json!("GRPCRoute");
        object["status"]["parents"] = json!([theirs.clone(), ours]);
        let (client, state) = mock_client(object, false, false);
        let mut partly = parent(None, true);
        partly.dropped_rules = vec![dropped(1, None)];
        let mut grpc = route(vec![partly]);
        grpc.kind = RouteKind::GrpcRoute;
        let update = RouteStatusUpdate {
            route: grpc,
            generation: Some(1),
        };
        write_route::<GrpcRoute>(&client, controller, &update, &GatewayScope::default())
            .await
            .unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            let parents = state.object["status"]["parents"].as_array().unwrap();
            assert_eq!(parents.len(), 2, "{parents:?}");
            assert_eq!(
                parents[0], theirs,
                "another controller's entry, byte for byte"
            );
            let types: Vec<&str> = parents[1]["conditions"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|c| c["type"].as_str())
                .collect();
            assert_eq!(
                types,
                [
                    "example.net/Policy",
                    "Accepted",
                    "ResolvedRefs",
                    "PartiallyInvalid"
                ]
            );
            assert_eq!(
                parents[1]["conditions"][0],
                foreign_condition("example.net/Policy", 1),
                "a foreign condition in our entry, byte for byte"
            );
        }
        write_route::<GrpcRoute>(&client, controller, &update, &GatewayScope::default())
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "a second pass is a no-op");
    }

    fn current_gateway() -> serde_json::Value {
        json!({
            "apiVersion":"gateway.networking.k8s.io/v1", "kind":"Gateway",
            "metadata":{"namespace":"demo", "name":"gw", "uid":"gateway-original", "generation":1, "resourceVersion":"1"},
            "spec":{"gatewayClassName":"sozu", "listeners":[]},
            "status":{"addresses":[{"type":"IPAddress", "value":"198.51.100.10"}]}
        })
    }

    fn gateway_result() -> GatewayResult {
        GatewayResult {
            namespace: "demo".into(),
            name: "gw".into(),
            uid: Some("gateway-original".into()),
            generation: Some(1),
            accepted: true,
            accepted_reason: "Accepted",
            programmed: true,
            insecure_frontend_validation: false,
            problems: vec![],
            listeners: vec![],
            requested_addresses: vec![],
        }
    }

    const PENDING: &str = "Waiting for LoadBalancer Service sozu-system/sozu-gateway";

    /// The publish Service the address tests configure.
    const PUBLISH_SERVICE: Option<(&str, &str)> = Some(("sozu-system", "gw"));

    fn pending() -> Publication {
        Publication::Pending(PENDING.to_string())
    }

    #[tokio::test]
    async fn gateway_status_ignores_a_replacement_observed_after_the_build() {
        let mut replacement = current_gateway();
        replacement["metadata"]["uid"] = json!("gateway-replacement");
        replacement["metadata"]["resourceVersion"] = json!("2");
        let (client, state) = mock_client(replacement.clone(), false, false);
        write_gateway(&client, &gateway_result(), &pending(), None)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.gets, 1);
        assert_eq!(state.patches, 0);
        assert_eq!(state.object, replacement);
    }

    #[tokio::test]
    async fn gateway_status_patch_cannot_overwrite_a_replacement_or_concurrent_update() {
        for next_uid in ["gateway-replacement", "gateway-original"] {
            // A replacement or a spec change landing between the read and the
            // patch: the precondition, not the read-time checks, refuses it.
            let mut newer = current_gateway();
            newer["metadata"]["uid"] = json!(next_uid);
            newer["metadata"]["generation"] = json!(2);
            newer["metadata"]["resourceVersion"] = json!("2");
            newer["status"]["addresses"] = json!([{"type":"IPAddress", "value":"198.51.100.20"}]);
            let (client, state) = mock_client(current_gateway(), false, false);
            state.lock().unwrap().replace_before_patch = Some(newer.clone());

            let result = write_gateway(&client, &gateway_result(), &pending(), None).await;
            assert!(matches!(result, Err(kube::Error::Api(error)) if error.code == 409));
            let state = state.lock().unwrap();
            assert_eq!(state.gets, 1);
            assert_eq!(state.patches, 1, "the next reconcile refreshes a conflict");
            assert_eq!(state.conflicts, 1);
            assert_eq!(state.object, newer);
            assert_eq!(
                state.last_patch.as_ref().unwrap()["metadata"],
                json!({"uid":"gateway-original", "resourceVersion":"1"})
            );
        }
    }

    #[tokio::test]
    async fn gateway_status_refuses_an_unversioned_write() {
        let mut current = current_gateway();
        current["metadata"]
            .as_object_mut()
            .unwrap()
            .remove("resourceVersion");
        let (client, state) = mock_client(current, false, false);
        let result = write_gateway(&client, &gateway_result(), &pending(), None).await;
        assert!(matches!(result, Err(kube::Error::Service(_))));
        assert_eq!(state.lock().unwrap().patches, 0);
    }

    /// A spec change that lands after the build must not be declared observed
    /// by the result built before it, on the Gateway or on its listeners: the
    /// write waits for the build that saw the change, then stamps that build's
    /// generation everywhere, and is a fixed point from there. The address
    /// waits with the conditions: a deferred write publishes nothing.
    #[tokio::test]
    async fn gateway_status_reports_only_the_generation_it_was_built_from() {
        let observed = |object: &serde_json::Value| -> Vec<serde_json::Value> {
            let status = &object["status"];
            status["conditions"]
                .as_array()
                .into_iter()
                .flatten()
                .chain(
                    status["listeners"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .flat_map(|l| l["conditions"].as_array().into_iter().flatten()),
                )
                .map(|c| c["observedGeneration"].clone())
                .collect()
        };
        let mut live = current_gateway();
        live["metadata"]["generation"] = json!(2);
        live["metadata"]["resourceVersion"] = json!("2");
        let (client, state) = mock_client(live.clone(), false, false);
        let assigned = vec![GatewayStatusAddresses {
            r#type: Some("IPAddress".into()),
            value: "198.51.100.20".into(),
        }];
        let published = Publication::Ready(assigned.clone());

        let mut built = gateway_result();
        built.listeners = vec![sozu_gw_builder::ListenerStatus {
            name: "http".into(),
            supported_kinds: vec!["HTTPRoute".into()],
            attached_routes: 0,
            accepted: true,
            accepted_reason: "Accepted",
            programmed: true,
            programmed_reason: "Programmed",
            resolved_refs: true,
            resolved_refs_reason: "ResolvedRefs",
        }];
        write_gateway(&client, &built, &published, None)
            .await
            .unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.gets, 1);
            assert_eq!(state.patches, 0, "generation 2 has not been built yet");
            assert_eq!(state.object, live, "nothing written, not even the address");
        }

        built.generation = Some(2);
        write_gateway(&client, &built, &published, None)
            .await
            .unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            let stamps = observed(&state.object);
            assert_eq!(stamps.len(), 5, "two Gateway and three listener conditions");
            assert!(stamps.iter().all(|g| *g == json!(2)), "{stamps:?}");
            assert_eq!(state.object["status"]["addresses"], json!(assigned));
        }
        write_gateway(&client, &built, &published, None)
            .await
            .unwrap();
        assert_eq!(
            state.lock().unwrap().patches,
            1,
            "the result is a fixed point"
        );

        // An older result arriving after a newer one was written (a pass that
        // built before the change and wrote after it) leaves it alone, even
        // though it describes other listeners.
        built.generation = Some(1);
        built.listeners.clear();
        let written = state.lock().unwrap().object.clone();
        write_gateway(&client, &built, &published, None)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 1);
        assert_eq!(state.object, written);
    }

    #[tokio::test]
    async fn pending_address_blocks_programmed_until_the_new_service_is_assigned() {
        let old = json!([{ "type": "IPAddress", "value": "198.51.100.10" }]);
        let current = current_gateway();
        let gateway = gateway_result();
        let (client, state) = mock_client(current, false, false);
        write_gateway(&client, &gateway, &pending(), None)
            .await
            .unwrap();
        {
            let state = state.lock().unwrap();
            let condition = state.object["status"]["conditions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["type"] == "Programmed")
                .unwrap();
            assert_eq!(condition["status"], "False");
            assert_eq!(condition["reason"], "AddressNotAssigned");
            assert_eq!(condition["message"], PENDING);
            assert_eq!(
                state.object["status"]["addresses"], old,
                "unattributed previous addresses are not blindly removed"
            );
            assert_eq!(state.patches, 1);
        }
        write_gateway(&client, &gateway, &pending(), None)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "waiting is a fixed point");
        let assigned = vec![GatewayStatusAddresses {
            r#type: Some("IPAddress".into()),
            value: "198.51.100.20".into(),
        }];
        write_gateway(
            &client,
            &gateway,
            &Publication::Ready(assigned.clone()),
            None,
        )
        .await
        .unwrap();
        {
            let state = state.lock().unwrap();
            let condition = state.object["status"]["conditions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["type"] == "Programmed")
                .unwrap();
            assert_eq!(condition["status"], "True");
            assert_eq!(condition["reason"], "Programmed");
            assert_eq!(state.object["status"]["addresses"], json!(assigned));
            assert_eq!(state.patches, 2);
        }
        write_gateway(
            &client,
            &gateway,
            &Publication::Ready(assigned.clone()),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            state.lock().unwrap().patches,
            2,
            "assigned is a fixed point"
        );
        write_gateway(&client, &gateway, &Publication::NotPublished, None)
            .await
            .unwrap();
        assert_eq!(
            state.lock().unwrap().patches,
            2,
            "deployments without a publish Service retain the programming status"
        );
    }

    /// The Gateway API's `InsecureFrontendValidationMode` comes with the
    /// fallback and goes with it, merged with the other conditions of ours in
    /// one pass: a condition another controller keeps on the Gateway stays in
    /// its place, once, through both writes.
    #[tokio::test]
    async fn insecure_frontend_validation_mode_comes_and_goes_with_the_fallback() {
        let conditions = |object: &serde_json::Value| -> Vec<RawCondition> {
            object["status"]["conditions"].as_array().unwrap().clone()
        };
        let condition = |object: &serde_json::Value, type_: &str| {
            conditions(object).into_iter().find(|c| c["type"] == type_)
        };
        let published = || {
            Publication::Ready(vec![GatewayStatusAddresses {
                r#type: Some("IPAddress".into()),
                value: "198.51.100.10".into(),
            }])
        };
        let foreign = foreign_condition("example.net/GatewayCheck", 1);
        let mut current = current_gateway();
        current["status"]["conditions"] = json!([foreign]);
        let mut gateway = gateway_result();
        gateway.insecure_frontend_validation = true;
        let (client, state) = mock_client(current, false, false);
        write_gateway(&client, &gateway, &published(), None)
            .await
            .unwrap();
        let accepted_since = {
            let state = state.lock().unwrap();
            let insecure = condition(&state.object, "InsecureFrontendValidationMode").unwrap();
            assert_eq!(insecure["status"], "True");
            assert_eq!(insecure["reason"], "ConfigurationChanged");
            assert_eq!(insecure["observedGeneration"], 1);
            assert_eq!(state.patches, 1);
            let types: Vec<_> = conditions(&state.object)
                .iter()
                .map(|c| c["type"].clone())
                .collect();
            assert_eq!(
                types,
                [
                    "example.net/GatewayCheck",
                    "Accepted",
                    "Programmed",
                    "InsecureFrontendValidationMode"
                ]
            );
            assert_eq!(conditions(&state.object)[0], foreign);
            condition(&state.object, "Accepted").unwrap()["lastTransitionTime"].clone()
        };
        write_gateway(&client, &gateway, &published(), None)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "a fixed point");

        // Back to AllowValidOnly, or no validation: the condition goes, and
        // the others keep their transition times and their places.
        gateway.insecure_frontend_validation = false;
        write_gateway(&client, &gateway, &published(), None)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 2);
        assert!(condition(&state.object, "InsecureFrontendValidationMode").is_none());
        assert_eq!(
            condition(&state.object, "Accepted").unwrap()["lastTransitionTime"],
            accepted_since
        );
        let after = conditions(&state.object);
        assert_eq!(after.len(), 3);
        assert_eq!(after[0], foreign);
    }

    fn requested(address_type: AddressType, value: Option<&str>) -> RequestedAddress {
        RequestedAddress {
            address_type,
            value: value.map(str::to_string),
        }
    }

    fn published(addresses: &[(&str, &str)]) -> Publication {
        Publication::Ready(
            addresses
                .iter()
                .map(|(address_type, value)| GatewayStatusAddresses {
                    r#type: Some(address_type.to_string()),
                    value: value.to_string(),
                })
                .collect(),
        )
    }

    /// A requested address is one the gateway can use exactly when its Service
    /// publishes it: `AddressNotUsable` for a value it does not publish,
    /// `AddressNotAssigned` for an empty value of a type it has none of, and
    /// both when no publish Service tells what it has. A pending Service keeps
    /// its own reason whatever was requested.
    #[test]
    fn requested_addresses_are_checked_against_the_published_ones() {
        use AddressType::{Hostname, IpAddress};
        let lb = published(&[("IPAddress", "198.51.100.4"), ("IPAddress", "2001:db8::4")]);
        let elb = published(&[("Hostname", "lb.example.com")]);
        let not_published = Publication::NotPublished;
        let pending = pending();
        for (requests, publication, expected) in [
            (vec![], &lb, None),
            (vec![], &not_published, None),
            (vec![], &pending, Some("AddressNotAssigned")),
            (vec![requested(IpAddress, Some("198.51.100.4"))], &lb, None),
            (vec![requested(IpAddress, Some("2001:DB8:0::4"))], &lb, None),
            (
                vec![requested(IpAddress, Some("::ffff:198.51.100.4"))],
                &lb,
                None,
            ),
            (vec![requested(IpAddress, None)], &lb, None),
            (
                vec![requested(Hostname, Some("LB.example.com"))],
                &elb,
                None,
            ),
            (vec![requested(Hostname, None)], &elb, None),
            (
                vec![
                    requested(IpAddress, Some("198.51.100.4")),
                    requested(IpAddress, Some("203.0.113.9")),
                ],
                &lb,
                Some("AddressNotUsable"),
            ),
            (
                vec![requested(Hostname, Some("198.51.100.4"))],
                &lb,
                Some("AddressNotUsable"),
            ),
            (
                vec![requested(IpAddress, Some("lb.example.com"))],
                &elb,
                Some("AddressNotUsable"),
            ),
            (
                vec![requested(Hostname, None)],
                &lb,
                Some("AddressNotAssigned"),
            ),
            (
                vec![
                    requested(Hostname, None),
                    requested(IpAddress, Some("203.0.113.9")),
                ],
                &lb,
                Some("AddressNotUsable"),
            ),
            (
                vec![requested(IpAddress, Some("198.51.100.4"))],
                &not_published,
                Some("AddressNotUsable"),
            ),
            (
                vec![requested(IpAddress, None)],
                &not_published,
                Some("AddressNotAssigned"),
            ),
            (
                vec![requested(IpAddress, Some("198.51.100.4"))],
                &pending,
                Some("AddressNotAssigned"),
            ),
        ] {
            let shortfall = address_shortfall(&requests, publication);
            assert_eq!(
                shortfall.as_ref().map(|(reason, _)| *reason),
                expected,
                "{requests:?} against {publication:?}"
            );
        }
    }

    /// The spec asks the message to say which address is the problem and how
    /// to resolve it; it names only the missing ones, and what the gateway has.
    /// While the publish Service has no address yet, the message is why, as
    /// the publication tells it, whatever was requested.
    #[test]
    fn an_address_shortfall_names_the_request_and_what_the_gateway_has() {
        use AddressType::{Hostname, IpAddress};
        for requests in [vec![], vec![requested(IpAddress, Some("198.51.100.4"))]] {
            assert_eq!(
                address_shortfall(&requests, &pending()),
                Some(("AddressNotAssigned", PENDING.to_string())),
                "{requests:?}"
            );
        }
        let lb = published(&[("IPAddress", "198.51.100.4")]);
        let (_, message) = address_shortfall(
            &[
                requested(IpAddress, Some("198.51.100.4")),
                requested(IpAddress, Some("203.0.113.9")),
            ],
            &lb,
        )
        .unwrap();
        assert!(
            message.starts_with("Requested address \"203.0.113.9\" (IPAddress) is not available:"),
            "{message}"
        );
        assert!(
            message.contains("\"198.51.100.4\" (IPAddress)."),
            "{message}"
        );
        let (_, message) = address_shortfall(
            &[
                requested(IpAddress, Some("203.0.113.9")),
                requested(IpAddress, Some("203.0.113.10")),
            ],
            &lb,
        )
        .unwrap();
        assert!(message.starts_with("Requested addresses "), "{message}");
        let (_, message) =
            address_shortfall(&[requested(Hostname, None), requested(Hostname, None)], &lb)
                .unwrap();
        assert!(
            message.starts_with("No Hostname address can be assigned:"),
            "{message}"
        );
        // Both shortfalls at once: one reason, but the message names both.
        let (reason, message) = address_shortfall(
            &[
                requested(Hostname, None),
                requested(IpAddress, Some("203.0.113.9")),
            ],
            &lb,
        )
        .unwrap();
        assert_eq!(reason, "AddressNotUsable");
        assert!(
            message.starts_with(
                "Requested address \"203.0.113.9\" (IPAddress) is not available, and no \
                 Hostname address can be assigned:"
            ),
            "{message}"
        );
        assert!(message.ends_with(". Request one of those"), "{message}");
        let (_, message) = address_shortfall(
            &[requested(IpAddress, Some("203.0.113.9"))],
            &Publication::NotPublished,
        )
        .unwrap();
        assert!(message.contains("publishes no address"), "{message}");
        assert!(message.contains("--publish-service"), "{message}");
        // The chart publishes its own Service whenever Gateway status is
        // written, so there only its type can leave nothing to check against.
        assert!(
            message.contains("service.type"),
            "the chart's way to give it an address: {message}"
        );

        let many: Vec<String> = (1..=8).map(|i| format!("198.51.100.{i}")).collect();
        let many: Vec<(&str, &str)> = many.iter().map(|v| ("IPAddress", v.as_str())).collect();
        let (_, message) = address_shortfall(
            &[requested(IpAddress, Some("203.0.113.9"))],
            &published(&many),
        )
        .unwrap();
        assert!(message.contains("(+3 more)"), "{message}");
        assert!(!message.contains("198.51.100.6"), "{message}");
    }

    /// A load-balancer ingress point that carries both an IP and a hostname
    /// publishes both, from the Service through the publication to the
    /// condition and `status.addresses`: requesting either is met, and the
    /// requested one is listed first. The list is the same whatever order the
    /// provider writes its points in, and a hostname several points share is
    /// listed once.
    #[tokio::test]
    async fn an_ingress_point_with_an_ip_and_a_hostname_publishes_both() {
        let service = |points: serde_json::Value| -> Service {
            serde_json::from_value(json!({
                "metadata": { "name": "gw", "namespace": "sozu-system" },
                "spec": { "type": "LoadBalancer" },
                "status": { "loadBalancer": { "ingress": points } }
            }))
            .unwrap()
        };
        let addresses = |publication: Publication| match publication {
            Publication::Ready(addresses) => addresses,
            other => panic!("expected published addresses, got {other:?}"),
        };
        let shared = [
            json!({ "ip": "198.51.100.5", "hostname": "lb.example.com" }),
            json!({ "ip": "198.51.100.4", "hostname": "lb.example.com" }),
            json!({ "ip": "", "hostname": "other.example.com" }),
        ];
        let addresses = |points| {
            serde_json::to_value(addresses(publication(
                PUBLISH_SERVICE,
                Some(&service(points)),
            )))
            .unwrap()
        };
        let forward = addresses(json!(shared));
        let mut reversed = shared.to_vec();
        reversed.reverse();
        assert_eq!(forward, addresses(json!(reversed)));
        assert_eq!(
            forward,
            json!([
                { "type": "Hostname", "value": "other.example.com" },
                { "type": "IPAddress", "value": "198.51.100.4" },
                { "type": "Hostname", "value": "lb.example.com" },
                { "type": "IPAddress", "value": "198.51.100.5" }
            ]),
            "IP first within a point, each address once, never an empty one"
        );

        let published = publication(
            PUBLISH_SERVICE,
            Some(&service(
                json!([{ "ip": "198.51.100.4", "hostname": "lb.example.com" }]),
            )),
        );
        use AddressType::{Hostname, IpAddress};
        for requests in [
            vec![requested(Hostname, Some("LB.example.com"))],
            vec![requested(Hostname, None)],
            vec![requested(IpAddress, Some("198.51.100.4"))],
            vec![
                requested(IpAddress, None),
                requested(Hostname, Some("lb.example.com")),
            ],
        ] {
            assert_eq!(
                address_shortfall(&requests, &published),
                None,
                "{requests:?} against {published:?}"
            );
        }

        let class: GatewayClass = serde_json::from_value(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))
        .unwrap();
        let mut gateway = current_gateway();
        gateway["spec"]["listeners"] = json!([{ "name": "http", "protocol": "HTTP", "port": 80 }]);
        gateway["spec"]["addresses"] = json!([{ "type": "Hostname", "value": "lb.example.com" }]);
        let inputs = Inputs {
            gateway_classes: vec![Arc::new(class)],
            gateways: vec![Arc::new(serde_json::from_value(gateway.clone()).unwrap())],
            ..Default::default()
        };
        let built = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
        let (client, state) = mock_client(gateway, false, false);
        write_gateway(&client, &built.gateways[0], &published, None)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        let programmed = state.object["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == "Programmed")
            .unwrap()
            .clone();
        assert_eq!(
            (programmed["status"].as_str(), programmed["reason"].as_str()),
            (Some("True"), Some("Programmed")),
            "{programmed}"
        );
        assert_eq!(
            state.object["status"]["addresses"],
            json!([
                { "type": "Hostname", "value": "lb.example.com" },
                { "type": "IPAddress", "value": "198.51.100.4" }
            ]),
            "the requested address first"
        );
    }

    /// Nine load-balancer ingress points, each carrying an IP and a hostname,
    /// publish eighteen addresses, past the sixteen a Gateway status holds:
    /// the apiserver would refuse the whole status, conditions and listeners
    /// included, for every Gateway. The list is cut to sixteen, the addresses
    /// meeting the Gateway's requests first in the order requested, then the
    /// others in the Service's order, so a request the Service meets is met by
    /// what is listed even past the cut; the `Programmed` message says the
    /// list was cut. Each state is a fixed point.
    #[tokio::test]
    async fn nine_dual_field_ingress_points_are_cut_to_the_status_limit() {
        let points: Vec<serde_json::Value> = (1..=9)
            .map(|i| json!({ "ip": format!("198.51.100.{i}"), "hostname": format!("lb{i}.example.com") }))
            .collect();
        let service: Service = serde_json::from_value(json!({
            "metadata": { "name": "gw", "namespace": "sozu-system" },
            "spec": { "type": "LoadBalancer" },
            "status": { "loadBalancer": { "ingress": points } }
        }))
        .unwrap();
        let published = publication(PUBLISH_SERVICE, Some(&service));
        let all: Vec<serde_json::Value> = (1..=9)
            .flat_map(|i| {
                [
                    json!({ "type": "IPAddress", "value": format!("198.51.100.{i}") }),
                    json!({ "type": "Hostname", "value": format!("lb{i}.example.com") }),
                ]
            })
            .collect();
        assert_eq!(
            serde_json::to_value(published.addresses()).unwrap(),
            json!(all),
            "the Service publishes eighteen addresses"
        );
        let listed = |first: &[usize]| -> serde_json::Value {
            let rest = (0..all.len()).filter(|i| !first.contains(i));
            json!(first
                .iter()
                .copied()
                .chain(rest)
                .take(16)
                .map(|i| all[i].clone())
                .collect::<Vec<_>>())
        };
        let class: GatewayClass = serde_json::from_value(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))
        .unwrap();
        for (requests, expected, programmed) in [
            (None, listed(&[]), ("True", "Programmed")),
            (
                Some(json!([{ "type": "Hostname", "value": "lb9.example.com" }])),
                listed(&[17]),
                ("True", "Programmed"),
            ),
            (
                Some(json!([
                    { "type": "Hostname", "value": "lb9.example.com" },
                    { "type": "IPAddress", "value": "198.51.100.9" },
                    { "type": "IPAddress", "value": "198.51.100.9" }
                ])),
                listed(&[17, 16]),
                ("True", "Programmed"),
            ),
            (
                Some(json!([{ "type": "Hostname" }, { "type": "IPAddress" }])),
                listed(&[1, 0]),
                ("True", "Programmed"),
            ),
            (
                Some(json!([{ "type": "IPAddress", "value": "203.0.113.9" }])),
                listed(&[]),
                ("False", "AddressNotUsable"),
            ),
        ] {
            let mut gateway = current_gateway();
            gateway["spec"]["listeners"] =
                json!([{ "name": "http", "protocol": "HTTP", "port": 80 }]);
            if let Some(requests) = &requests {
                gateway["spec"]["addresses"] = requests.clone();
            }
            let inputs = Inputs {
                gateway_classes: vec![Arc::new(class.clone())],
                gateways: vec![Arc::new(serde_json::from_value(gateway.clone()).unwrap())],
                ..Default::default()
            };
            let built = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
            let (client, state) = mock_client(gateway, false, false);
            write_gateway(&client, &built.gateways[0], &published, None)
                .await
                .unwrap_or_else(|e| panic!("{requests:?}: {e}"));
            let patches = state.lock().unwrap().patches;
            write_gateway(&client, &built.gateways[0], &published, None)
                .await
                .unwrap();
            let state = state.lock().unwrap();
            assert_eq!(state.patches, patches, "{requests:?}: a fixed point");
            assert_eq!(
                state.object["status"]["addresses"], expected,
                "{requests:?}"
            );
            let condition = state.object["status"]["conditions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["type"] == "Programmed")
                .unwrap()
                .clone();
            assert_eq!(
                (condition["status"].as_str(), condition["reason"].as_str()),
                (Some(programmed.0), Some(programmed.1)),
                "{requests:?}: {condition}"
            );
            let message = condition["message"].as_str().unwrap();
            assert!(
                message.contains("status.addresses lists 16 of the 18 addresses"),
                "{requests:?}: {message}"
            );
        }
    }

    /// Listeners that cannot be programmed keep `Invalid` as the reason, but
    /// a requested address that cannot be met is still told in the message,
    /// so it is not discovered only once the listeners are fixed. A Gateway
    /// that requests nothing keeps its listener message alone, whatever the
    /// publish Service's state. Only a Gateway with programmed listeners is
    /// told it is served on the published addresses meanwhile: one rejected
    /// or with no listener programmed is served nowhere.
    #[test]
    fn a_listener_failure_still_tells_an_unavailable_address() {
        use AddressType::IpAddress;
        let current: DynamicObject = serde_json::from_value(current_gateway()).unwrap();
        let mut gw = gateway_result();
        gw.programmed = false;
        gw.problems = vec![Problem::ServiceNotFound {
            service: "demo/missing".into(),
        }];
        let lb = published(&[("IPAddress", "198.51.100.4")]);
        let programmed = |gw: &GatewayResult, published: &Publication| {
            typed(
                build_gateway_conditions(gw, &current, published)
                    .iter()
                    .find(|c| c["type"] == "Programmed")
                    .unwrap(),
            )
        };

        let alone = programmed(&gw, &lb);
        assert_eq!(
            (alone.status.as_str(), alone.reason.as_str()),
            ("False", "Invalid")
        );
        assert!(alone.message.contains("demo/missing"), "{}", alone.message);
        for publication in [&lb, &pending(), &Publication::NotPublished] {
            assert_eq!(
                programmed(&gw, publication).message,
                alone.message,
                "no request, nothing added against {publication:?}"
            );
        }

        gw.requested_addresses = vec![requested(IpAddress, Some("203.0.113.9"))];
        let waiting = programmed(&gw, &pending());
        assert_eq!(
            (waiting.status.as_str(), waiting.reason.as_str()),
            ("False", "Invalid")
        );
        assert_eq!(
            waiting.message,
            format!("{}; {PENDING}", alone.message),
            "a request waits with the publish Service, which the message names"
        );
        let both = programmed(&gw, &lb);
        assert_eq!(
            (both.status.as_str(), both.reason.as_str()),
            ("False", "Invalid")
        );
        assert!(both.message.starts_with(&alone.message), "{}", both.message);
        assert!(
            both.message
                .contains("Requested address \"203.0.113.9\" (IPAddress) is not available"),
            "{}",
            both.message
        );
        assert!(
            both.message.contains("\"198.51.100.4\""),
            "{}",
            both.message
        );
        assert!(
            !both.message.contains("served"),
            "nothing of it is served: {}",
            both.message
        );
        let mut rejected = gw.clone();
        rejected.accepted = false;
        rejected.accepted_reason = "UnsupportedAddress";
        rejected.problems = vec![Problem::GatewayAddressUnsupported {
            address_type: "NamedAddress".into(),
            value: Some("my-address".into()),
        }];
        let message = programmed(&rejected, &lb).message;
        assert!(
            message.contains("Requested address \"203.0.113.9\" (IPAddress) is not available")
                && !message.contains("served"),
            "a rejected Gateway is served nowhere: {message}"
        );

        let mut served = gw.clone();
        served.programmed = true;
        served.problems.clear();
        let unusable = programmed(&served, &lb);
        assert_eq!(
            (unusable.status.as_str(), unusable.reason.as_str()),
            ("False", "AddressNotUsable")
        );
        assert!(
            unusable
                .message
                .ends_with(". Request one of those, or leave the value empty; meanwhile its programmed listeners are served on those addresses"),
            "{}",
            unusable.message
        );
        let unchecked = programmed(&served, &Publication::NotPublished);
        assert!(
            !unchecked.message.contains("served"),
            "no address is published to be served on: {}",
            unchecked.message
        );

        gw.requested_addresses = vec![requested(IpAddress, Some("198.51.100.4"))];
        assert_eq!(
            programmed(&gw, &lb).message,
            alone.message,
            "a request that is met adds nothing"
        );
    }

    /// The `GatewayStaticAddresses` walk, through the builder and the status
    /// writer: an unsupported type rejects the Gateway; with it removed, an
    /// address the gateway does not publish leaves it accepted but not
    /// programmed; with that removed too, it is programmed, with exactly the
    /// published address. The published address is written all along: it is
    /// where the Gateway's listeners are reachable. Each state is a fixed point,
    /// a result built from the previous spec is never written over the next one,
    /// and a condition another controller keeps on the Gateway stays in its
    /// place, once and as read, all along.
    #[tokio::test]
    async fn static_addresses_walk_from_unsupported_to_unusable_to_programmed() {
        let usable = json!({ "type": "IPAddress", "value": "198.51.100.4" });
        let unusable = json!({ "type": "IPAddress", "value": "203.0.113.9" });
        let invalid = json!({ "type": "test/fake-invalid-type", "value": "fake address teehee!" });
        let published = published(&[("IPAddress", "198.51.100.4")]);
        let foreign = foreign_condition("example.net/GatewayCheck", 1);
        let mut gateway = current_gateway();
        gateway["spec"]["listeners"] = json!([{ "name": "http", "protocol": "HTTP", "port": 80 }]);
        gateway["status"] = json!({ "conditions": [foreign] });
        let (client, state) = mock_client(gateway, false, false);
        let mut previous: Option<GatewayResult> = None;
        let class: GatewayClass = serde_json::from_value(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }))
        .unwrap();
        for (generation, addresses, accepted, programmed) in [
            (
                1,
                json!([invalid, unusable, usable]),
                ("False", "UnsupportedAddress"),
                ("False", "Invalid"),
            ),
            (
                2,
                json!([unusable, usable]),
                ("True", "Accepted"),
                ("False", "AddressNotUsable"),
            ),
            (
                3,
                json!([usable]),
                ("True", "Accepted"),
                ("True", "Programmed"),
            ),
        ] {
            let current = {
                let mut state = state.lock().unwrap();
                state.object["spec"]["addresses"] = addresses;
                state.object["metadata"]["generation"] = json!(generation);
                state.object.clone()
            };
            let inputs = Inputs {
                gateway_classes: vec![Arc::new(class.clone())],
                gateways: vec![Arc::new(serde_json::from_value(current).unwrap())],
                ..Default::default()
            };
            let built = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
            if let Some(stale) = previous.take() {
                let before = state.lock().unwrap().patches;
                write_gateway(&client, &stale, &published, None)
                    .await
                    .unwrap();
                assert_eq!(
                    state.lock().unwrap().patches,
                    before,
                    "generation {generation}: the previous spec's result is deferred"
                );
            }
            write_gateway(&client, &built.gateways[0], &published, None)
                .await
                .unwrap();
            let patches = state.lock().unwrap().patches;
            write_gateway(&client, &built.gateways[0], &published, None)
                .await
                .unwrap();
            previous = Some(built.gateways[0].clone());
            let state = state.lock().unwrap();
            assert_eq!(
                state.patches, patches,
                "generation {generation}: a fixed point"
            );
            let written = state.object["status"]["conditions"].as_array().unwrap();
            assert_eq!(written[0], foreign, "generation {generation}");
            assert_eq!(
                written
                    .iter()
                    .filter(|c| c["type"] == "example.net/GatewayCheck")
                    .count(),
                1,
                "generation {generation}"
            );
            let condition = |type_: &str| {
                let condition = state.object["status"]["conditions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|c| c["type"] == type_)
                    .unwrap()
                    .clone();
                assert_eq!(condition["observedGeneration"], json!(generation));
                (
                    condition["status"].as_str().unwrap().to_string(),
                    condition["reason"].as_str().unwrap().to_string(),
                )
            };
            assert_eq!(
                condition("Accepted"),
                (accepted.0.to_string(), accepted.1.to_string()),
                "generation {generation}"
            );
            assert_eq!(
                condition("Programmed"),
                (programmed.0.to_string(), programmed.1.to_string()),
                "generation {generation}"
            );
            assert_eq!(
                state.object["status"]["addresses"],
                json!([{ "type": "IPAddress", "value": "198.51.100.4" }])
            );
        }
    }

    #[tokio::test]
    async fn only_the_default_instance_writes_gatewayclass_status() {
        let (client, state) = mock_client(
            json!({
                "apiVersion":"gateway.networking.k8s.io/v1","kind":"GatewayClass",
                "metadata":{"name":"sozu","generation":1,"resourceVersion":"1"},
                "spec":{"controllerName":"sozu.io/gateway-controller"}
            }),
            false,
            false,
        );
        let scoped = GatewayScope {
            gateway_scope: Some("demo/gw".parse().unwrap()),
            ..Default::default()
        };
        let classes = [GatewayClassResult {
            name: "sozu".into(),
            accepted: true,
        }];
        write_status(
            &client,
            "sozu.io/gateway-controller",
            &classes,
            &[],
            &[],
            &Publication::NotPublished,
            &scoped,
            &supported_features(&default_exposure(), false),
            false,
            &Inputs::default(),
            SEQUENTIAL,
        )
        .await;
        assert_eq!(state.lock().unwrap().gets, 0);
        write_status(
            &client,
            "sozu.io/gateway-controller",
            &classes,
            &[],
            &[],
            &Publication::NotPublished,
            &GatewayScope::default(),
            &supported_features(&default_exposure(), false),
            false,
            &Inputs::default(),
            SEQUENTIAL,
        )
        .await;
        assert_eq!(state.lock().unwrap().gets, 1);
        assert_eq!(state.lock().unwrap().patches, 1);
    }

    /// A condition of a type another controller writes, as the conformance
    /// suite seeds it (`GatewayPreserveForeignConditions`), but with a
    /// `lastTransitionTime` that `metav1.Condition` would re-spell (a fraction
    /// of a second and an offset, which the CRD's `date-time` admits), so every
    /// test that expects one back unchanged checks it byte for byte.
    fn foreign_condition(type_: &str, generation: i64) -> serde_json::Value {
        json!({
            "type": type_, "status": "True", "reason": "Seeded", "message": "",
            "observedGeneration": generation,
            "lastTransitionTime": "2026-01-01T01:00:00.123456+01:00"
        })
    }

    fn conditions_of(value: &serde_json::Value) -> Vec<RawCondition> {
        value.as_array().unwrap().clone()
    }

    fn desired(type_: &'static str, status: bool) -> Desired {
        Desired {
            type_,
            status,
            reason: if status { "Fine" } else { "Broken" },
            message: String::new(),
        }
    }

    /// The Gateway API forbids removing, changing or reordering a condition
    /// whose type the implementation is not responsible for. Ours replace the
    /// entry of their type where it stands, a missing one is appended, and the
    /// result fed back is a fixed point that a foreign change alone never moves.
    #[test]
    fn foreign_conditions_keep_their_place_and_content() {
        let first_foreign = foreign_condition("example.net/First", 7);
        let last_foreign = foreign_condition("example.net/Last", 7);
        let current = conditions_of(&json!([
            first_foreign,
            {
                "type": "Accepted", "status": "Unknown", "reason": "Pending",
                "message": "Waiting for controller", "lastTransitionTime": "1970-01-01T00:00:00Z"
            },
            last_foreign,
        ]));
        let ours = [desired("Accepted", true), desired("Programmed", false)];
        let merged = build_conditions(GATEWAY_CONDITIONS, &ours, Some(&current), Some(2));
        let types: Vec<&str> = merged.iter().filter_map(condition_type).collect();
        assert_eq!(
            types,
            [
                "example.net/First",
                "Accepted",
                "example.net/Last",
                "Programmed"
            ]
        );
        assert_eq!(
            merged[0], current[0],
            "foreign conditions are kept unchanged"
        );
        assert_eq!(
            merged[2], current[2],
            "foreign conditions are kept unchanged"
        );
        assert_eq!(
            (&merged[1]["status"], &merged[1]["observedGeneration"]),
            (&json!("True"), &json!(2))
        );

        assert_eq!(
            build_conditions(GATEWAY_CONDITIONS, &ours, Some(&merged), Some(2)),
            merged,
            "a second pass is a no-op"
        );
        let mut moved = merged.clone();
        moved[0]["status"] = json!("False");
        moved[0]["reason"] = json!("Changed");
        moved[2]["observedGeneration"] = json!(9);
        assert_eq!(
            build_conditions(GATEWAY_CONDITIONS, &ours, Some(&moved), Some(2)),
            moved,
            "another controller's write alone must not make us patch"
        );

        // A list the CRD would refuse (two entries of our type) is repaired
        // in the first entry's place rather than carried over.
        let mut doubled = merged.clone();
        doubled.push(merged[1].clone());
        assert_eq!(
            build_conditions(GATEWAY_CONDITIONS, &ours, Some(&doubled), Some(2)),
            merged
        );
    }

    /// The parent entries we write on a route follow the same rule
    /// (`RouteParentStatus.conditions`): a condition another controller added
    /// to our entry stays where it is, across passes and condition changes.
    #[test]
    fn our_route_parent_entry_keeps_foreign_conditions() {
        let controller = "sozu.io/gateway-controller";
        let scope = GatewayScope::default();
        let mut r = route(vec![parent(None, true)]);
        let mut current = route_parents(controller, &r, &[], Some(1), &scope);
        let foreign = foreign_condition("example.net/Policy", 1);
        current[0].conditions.insert(1, foreign.clone());

        assert_eq!(
            route_parents(controller, &r, &current, Some(1), &scope),
            current,
            "a foreign condition in our entry must not make us patch"
        );
        r.parents[0].accepted = false;
        let updated = route_parents(controller, &r, &current, Some(2), &scope);
        let conditions = &updated[0].conditions;
        assert_eq!(conditions.len(), 3);
        assert_eq!(conditions[1], foreign);
        assert_eq!(conditions[0]["type"], "Accepted");
        assert_eq!(conditions[0]["status"], "False");
        assert_eq!(conditions[2]["type"], "ResolvedRefs");
        assert_eq!(conditions[2]["observedGeneration"], 2);
    }

    /// End to end through the writer, as `GatewayPreserveForeignConditions`
    /// runs it: conditions seeded on the Gateway and on a listener survive our
    /// first write, a no-op pass, a change of their own, and the write a
    /// generation bump forces once a build has seen it.
    #[tokio::test]
    async fn gateway_status_keeps_foreign_gateway_and_listener_conditions() {
        let gateway_foreign = foreign_condition("example.net/GatewayCheck", 1);
        let listener_foreign = foreign_condition("example.net/ListenerCheck", 1);
        let mut current = current_gateway();
        current["spec"]["listeners"] = json!([{ "name": "http", "protocol": "HTTP", "port": 80 }]);
        current["status"]["conditions"] = json!([gateway_foreign]);
        current["status"]["listeners"] = json!([{
            "name": "http", "attachedRoutes": 0, "supportedKinds": [],
            "conditions": [listener_foreign]
        }]);
        let mut gateway = gateway_result();
        gateway.listeners = vec![sozu_gw_builder::ListenerStatus {
            name: "http".into(),
            supported_kinds: vec!["HTTPRoute".into()],
            attached_routes: 0,
            accepted: true,
            accepted_reason: "Accepted",
            programmed: true,
            programmed_reason: "Programmed",
            resolved_refs: true,
            resolved_refs_reason: "ResolvedRefs",
        }];
        let (client, state) = mock_client(current, false, false);
        let write = || write_gateway(&client, &gateway, &Publication::NotPublished, None);

        write().await.unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            let status = &state.object["status"];
            assert_eq!(status["conditions"][0], gateway_foreign);
            assert_eq!(status["conditions"].as_array().unwrap().len(), 3);
            assert_eq!(status["listeners"][0]["conditions"][0], listener_foreign);
            assert_eq!(
                status["listeners"][0]["conditions"]
                    .as_array()
                    .unwrap()
                    .len(),
                4
            );
        }
        write().await.unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "a second pass is a no-op");

        // Another controller rewrites its own conditions: nothing for us to do.
        {
            let mut state = state.lock().unwrap();
            state.object["status"]["conditions"][0]["status"] = json!("False");
            state.object["status"]["listeners"][0]["conditions"][0]["reason"] = json!("Moved");
        }
        write().await.unwrap();
        assert_eq!(
            state.lock().unwrap().patches,
            1,
            "a foreign change alone must not make us patch"
        );

        // A generation bump makes us write ours again, around theirs.
        let (seeded_gateway, seeded_listener) = {
            let mut state = state.lock().unwrap();
            state.object["metadata"]["generation"] = json!(2);
            (
                state.object["status"]["conditions"][0].clone(),
                state.object["status"]["listeners"][0]["conditions"][0].clone(),
            )
        };
        write().await.unwrap();
        assert_eq!(
            state.lock().unwrap().patches,
            1,
            "a result built before the bump defers"
        );
        gateway.generation = Some(2);
        write_gateway(&client, &gateway, &Publication::NotPublished, None)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 2);
        let status = &state.object["status"];
        assert_eq!(status["conditions"][0], seeded_gateway);
        assert_eq!(status["listeners"][0]["conditions"][0], seeded_listener);
        for condition in status["conditions"].as_array().unwrap()[1..]
            .iter()
            .chain(&status["listeners"][0]["conditions"].as_array().unwrap()[1..])
        {
            assert_eq!(condition["observedGeneration"], 2, "{condition}");
        }
    }

    fn current_gatewayclass() -> serde_json::Value {
        json!({
            "apiVersion":"gateway.networking.k8s.io/v1","kind":"GatewayClass",
            "metadata":{"name":"sozu","generation":1,"resourceVersion":"1"},
            "spec":{"controllerName":"sozu.io/gateway-controller"},
            "status":{"conditions":[foreign_condition("example.net/ClassCheck", 1)]}
        })
    }

    /// The GatewayClass writer merges as the Gateway's does, and says which
    /// version it merged against: a status written in between (here a foreign
    /// condition added) is refused rather than overwritten, then merged into.
    #[tokio::test]
    async fn gatewayclass_status_keeps_foreign_conditions_and_is_versioned() {
        let class = GatewayClassResult {
            name: "sozu".into(),
            accepted: true,
        };
        let (client, state) = mock_client(current_gatewayclass(), false, false);
        write_gatewayclass(&client, &class, &[]).await.unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            assert_eq!(
                state.last_patch.as_ref().unwrap()["metadata"],
                json!({ "resourceVersion": "1" })
            );
            let conditions = state.object["status"]["conditions"].as_array().unwrap();
            assert_eq!(conditions.len(), 2);
            assert_eq!(
                conditions[0],
                foreign_condition("example.net/ClassCheck", 1)
            );
            assert_eq!(conditions[1]["type"], "Accepted");
            assert_eq!(conditions[1]["status"], "True");
        }
        write_gatewayclass(&client, &class, &[]).await.unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "a second pass is a no-op");

        let (client, state) = mock_client(current_gatewayclass(), false, false);
        let mut newer = current_gatewayclass();
        newer["metadata"]["resourceVersion"] = json!("2");
        newer["status"]["conditions"]
            .as_array_mut()
            .unwrap()
            .push(foreign_condition("example.net/Later", 1));
        state.lock().unwrap().replace_before_patch = Some(newer.clone());
        write_gatewayclass(&client, &class, &[]).await.unwrap();
        let state = state.lock().unwrap();
        assert_eq!((state.gets, state.patches, state.conflicts), (2, 2, 1));
        assert_eq!(
            state.last_patch.as_ref().unwrap()["metadata"],
            json!({ "resourceVersion": "2" }),
            "the retry merges into the version that refused the first write"
        );
        let conditions = state.object["status"]["conditions"].as_array().unwrap();
        assert_eq!(
            conditions[..2],
            newer["status"]["conditions"].as_array().unwrap()[..]
        );
        assert_eq!(conditions[2]["type"], "Accepted");
        assert_eq!(conditions.len(), 3);
    }

    /// A class with a `parametersRef` stays accepted, or its Gateways would go
    /// with it, and its message says the reference is not read. It follows the
    /// spec it was read with, and a pass that changes nothing writes nothing.
    #[tokio::test]
    async fn gatewayclass_status_says_its_parameters_are_not_read() {
        let class = GatewayClassResult {
            name: "sozu".into(),
            accepted: true,
        };
        let accepted = |state: &Arc<std::sync::Mutex<MockApi>>| {
            let state = state.lock().unwrap();
            let conditions = state.object["status"]["conditions"].as_array().unwrap();
            typed(conditions.iter().find(|c| c["type"] == "Accepted").unwrap())
        };
        for (reference, told) in [
            (
                json!({ "group": "example.com", "kind": "GatewayConfig", "name": "internal" }),
                "spec.parametersRef example.com/GatewayConfig internal is not read",
            ),
            (
                json!({ "group": "", "kind": "ConfigMap", "namespace": "infra", "name": "lb" }),
                "spec.parametersRef core/ConfigMap infra/lb is not read",
            ),
        ] {
            let mut object = current_gatewayclass();
            object["spec"]["parametersRef"] = reference;
            let (client, state) = mock_client(object, false, false);
            write_gatewayclass(&client, &class, &[]).await.unwrap();
            let condition = accepted(&state);
            assert_eq!(
                (condition.status.as_str(), condition.reason.as_str()),
                ("True", "Accepted")
            );
            assert!(condition.message.contains(told), "{}", condition.message);
            write_gatewayclass(&client, &class, &[]).await.unwrap();
            assert_eq!(state.lock().unwrap().patches, 1, "a second pass is a no-op");

            // The reference removed, the message goes with it.
            {
                let mut state = state.lock().unwrap();
                state.object["spec"]
                    .as_object_mut()
                    .unwrap()
                    .remove("parametersRef");
                state.object["metadata"]["generation"] = json!(2);
            }
            write_gatewayclass(&client, &class, &[]).await.unwrap();
            let condition = accepted(&state);
            assert_eq!(condition.message, "Accepted by sozu-gateway");
            assert_eq!(condition.observed_generation, Some(2));
        }
    }

    /// Every replica of the default instance writes the same GatewayClass
    /// status. The one that loses the race re-reads, finds what it wanted,
    /// and stops there: no second write, and no error to log.
    #[tokio::test]
    async fn gatewayclass_status_settles_a_race_between_replicas_quietly() {
        let class = GatewayClassResult {
            name: "sozu".into(),
            accepted: true,
        };
        let (other, written) = mock_client(current_gatewayclass(), false, false);
        write_gatewayclass(&other, &class, &[]).await.unwrap();
        let by_the_other_replica = written.lock().unwrap().object.clone();

        let (client, state) = mock_client(current_gatewayclass(), false, false);
        state.lock().unwrap().replace_before_patch = Some(by_the_other_replica.clone());
        write_gatewayclass(&client, &class, &[]).await.unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!((state.gets, state.patches, state.conflicts), (2, 1, 1));
            assert_eq!(state.object, by_the_other_replica);
        }

        // A writer that keeps getting in is given up on after three attempts,
        // as on a route; the next pass tries again.
        let (client, state) = mock_client(current_gatewayclass(), false, true);
        let result = write_gatewayclass(&client, &class, &[]).await;
        assert!(matches!(result, Err(kube::Error::Api(error)) if error.code == 409));
        assert_eq!(state.lock().unwrap().patches, 3);
    }

    /// The types the Gateway API defines at a level are ours whether we write
    /// them on this pass or not: one we no longer want is removed — the
    /// conditionally written `InsecureFrontendValidationMode`, a reserved
    /// `Ready` an earlier implementation left — while a domain-prefixed type,
    /// or one the API does not define, is another controller's and stays.
    #[test]
    fn an_owned_type_no_longer_wanted_is_removed_and_foreign_ones_stay() {
        let current = conditions_of(&json!([
            foreign_condition("example.net/First", 1),
            foreign_condition("Ready", 1),
            foreign_condition("Accepted", 1),
            foreign_condition("Healthy", 1),
        ]));
        let base = [desired("Accepted", true), desired("Programmed", true)];
        let with_mode = [
            desired("Accepted", true),
            desired("Programmed", true),
            desired("InsecureFrontendValidationMode", true),
        ];
        let types = |conditions: &[RawCondition]| -> Vec<String> {
            conditions
                .iter()
                .filter_map(condition_type)
                .map(str::to_string)
                .collect()
        };

        let on = build_conditions(GATEWAY_CONDITIONS, &with_mode, Some(&current), Some(1));
        assert_eq!(
            types(&on),
            [
                "example.net/First",
                "Accepted",
                "Healthy",
                "Programmed",
                "InsecureFrontendValidationMode"
            ]
        );
        assert_eq!(on[0], current[0]);
        assert_eq!(on[2], current[3]);
        assert_eq!(
            build_conditions(GATEWAY_CONDITIONS, &with_mode, Some(&on), Some(1)),
            on,
            "a second pass is a no-op"
        );

        let off = build_conditions(GATEWAY_CONDITIONS, &base, Some(&on), Some(1));
        assert_eq!(
            types(&off),
            ["example.net/First", "Accepted", "Healthy", "Programmed"]
        );
        assert_eq!(
            off[..],
            [on[0].clone(), on[1].clone(), on[2].clone(), on[3].clone()]
        );
        assert_eq!(
            build_conditions(GATEWAY_CONDITIONS, &base, Some(&off), Some(1)),
            off,
            "removed for good"
        );

        // The level decides: `Ready` is the Gateway's, but no route type.
        let route = build_conditions(ROUTE_PARENT_CONDITIONS, &base, Some(&current), Some(1));
        assert_eq!(
            types(&route),
            [
                "example.net/First",
                "Ready",
                "Accepted",
                "Healthy",
                "Programmed"
            ]
        );
    }

    /// `metav1.Condition` would re-spell a `lastTransitionTime` written with a
    /// fraction of a second or an offset. Kept as read, a foreign condition
    /// goes back exactly as it was, one of ours whose status did not move
    /// keeps the time it holds, and neither spelling alone makes us write.
    #[test]
    fn conditions_go_back_exactly_as_read() {
        let foreign = foreign_condition("example.net/Python", 1);
        let mut accepted = json!({
            "type": "Accepted", "status": "True", "reason": "Fine", "message": "",
            "observedGeneration": 1, "lastTransitionTime": "2026-01-01T00:00:00.5Z"
        });
        let current = vec![foreign.clone(), accepted.clone()];
        let ours = [desired("Accepted", true)];
        assert_eq!(
            build_conditions(GATEWAY_CLASS_CONDITIONS, &ours, Some(&current), Some(1)),
            current,
            "the spelling alone must not make us patch"
        );

        let bumped = build_conditions(GATEWAY_CLASS_CONDITIONS, &ours, Some(&current), Some(2));
        accepted["observedGeneration"] = json!(2);
        assert_eq!(bumped, [foreign, accepted]);
        let patch = serde_json::to_string(&json!({ "status": { "conditions": bumped } })).unwrap();
        for spelled in [
            "\"2026-01-01T01:00:00.123456+01:00\"",
            "\"2026-01-01T00:00:00.5Z\"",
        ] {
            assert!(patch.contains(spelled), "{patch}");
        }
    }

    /// `lastTransitionTime` is the last change of `status`: a new reason or
    /// message is written without moving it, and only a flip renews it. The
    /// same holds in the policy writer, which merges on its own.
    #[test]
    fn a_condition_keeps_its_transition_time_until_its_status_flips() {
        let since = json!("2026-01-01T00:00:00Z");
        let current = vec![json!({
            "type": "ResolvedRefs", "status": "False", "reason": "BackendNotFound",
            "message": "a missing", "observedGeneration": 1, "lastTransitionTime": since
        })];
        let desired = |status, reason, message: &str| {
            [Desired {
                type_: "ResolvedRefs",
                status,
                reason,
                message: message.to_string(),
            }]
        };
        type Write = fn(&[Desired], &[RawCondition]) -> Vec<RawCondition>;
        let writers: [Write; 2] = [
            |d, c| build_conditions(ROUTE_PARENT_CONDITIONS, d, Some(c), Some(2)),
            |d, c| policy_conditions(d, Some(c), Some(2)),
        ];
        for write in writers {
            for (reason, message) in [
                ("BackendNotFound", "a missing; b missing"),
                ("RefNotPermitted", "a missing"),
            ] {
                assert_eq!(
                    write(&desired(false, reason, message), &current),
                    [json!({
                        "type": "ResolvedRefs", "status": "False", "reason": reason,
                        "message": message, "observedGeneration": 2,
                        "lastTransitionTime": since
                    })]
                );
            }
            // Only the status differs from what is stored.
            let flipped = write(&desired(true, "BackendNotFound", "a missing"), &current);
            assert_eq!(flipped[0]["status"], "True");
            assert_ne!(flipped[0]["lastTransitionTime"], since);
        }
    }

    /// Through the route writer: another controller's parent entry, and a
    /// foreign condition inside ours, reach the patch exactly as read while
    /// ours change around them.
    #[tokio::test]
    async fn route_status_writes_back_what_it_does_not_own_as_read() {
        let controller = "sozu.io/gateway-controller";
        let scope = GatewayScope::default();
        let mut ours = route_parents(
            controller,
            &route(vec![parent(None, true)]),
            &[],
            Some(1),
            &scope,
        );
        let policy = foreign_condition("example.net/Policy", 1);
        ours[0].conditions.insert(1, policy.clone());
        let theirs = json!({
            "controllerName": "example.net/other",
            "parentRef": { "group": GW_GROUP, "kind": "Gateway", "name": "other-gw", "namespace": "other" },
            "conditions": [foreign_condition("Accepted", 1)]
        });
        let mut current = current_route();
        current["status"]["parents"] = json!([theirs, ours[0]]);
        let (client, state) = mock_client(current, false, false);
        let update = RouteStatusUpdate {
            route: route(vec![parent(None, false)]),
            generation: Some(1),
        };
        write_route::<HttpRoute>(&client, controller, &update, &scope)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 1);
        let parents = &state.last_patch.as_ref().unwrap()["status"]["parents"];
        assert_eq!(parents[0], theirs);
        assert_eq!(parents[1]["conditions"][1], policy);
        assert_eq!(parents[1]["conditions"][0]["status"], "False");
        assert_eq!(parents.as_array().unwrap().len(), 2);
    }

    /// A `parentRef` may leave out what the Gateway API defaults: the group,
    /// the kind, and the namespace, which is then the route's own. Our entry
    /// spelled that way (by another writer, or by hand) names the same parent
    /// as the reference we spell out, so the conditions it holds carry over,
    /// a foreign one included, instead of the entry being replaced by a fresh
    /// one without them. The reference is spelled out once, then the writer
    /// settles.
    #[tokio::test]
    async fn an_entry_naming_its_parent_by_default_keeps_its_conditions() {
        let controller = "sozu.io/gateway-controller";
        let scope = GatewayScope::default();
        let mut local = parent(Some("http"), true);
        local.gateway_namespace = "demo".into();
        let r = route(vec![local]);
        let mut ours = route_parents(controller, &r, &[], Some(1), &scope);
        ours[0]
            .conditions
            .insert(1, foreign_condition("example.net/Policy", 1));
        let mut entry = serde_json::to_value(&ours[0]).unwrap();
        let spelled_out = entry["parentRef"].clone();
        entry["parentRef"] = json!({ "name": "gw", "sectionName": "http" });
        let mut current = current_route();
        current["status"]["parents"] = json!([entry]);
        let (client, state) = mock_client(current, false, false);
        let update = RouteStatusUpdate {
            route: r,
            generation: Some(1),
        };

        write_route::<HttpRoute>(&client, controller, &update, &scope)
            .await
            .unwrap();
        {
            let state = state.lock().unwrap();
            let parents = state.object["status"]["parents"].as_array().unwrap();
            assert_eq!(parents.len(), 1, "{parents:?}");
            assert_eq!(parents[0]["parentRef"], spelled_out);
            assert_eq!(
                parents[0]["conditions"], entry["conditions"],
                "the conditions go back exactly as read"
            );
            assert_eq!(state.patches, 1);
        }
        write_route::<HttpRoute>(&client, controller, &update, &scope)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "a second pass is a no-op");
    }

    /// The defaults apply on both sides and to nothing else: the core group
    /// spelled `""`, another namespace, kind, `sectionName` or `port` is
    /// another parent.
    #[test]
    fn parent_references_compare_with_the_api_defaults_applied() {
        let spelled_out = RouteParentRef {
            group: Some(GW_GROUP.into()),
            kind: Some("Gateway".into()),
            name: "gw".into(),
            namespace: Some("demo".into()),
            port: Some(80),
            section_name: Some("http".into()),
        };
        let by_default = RouteParentRef {
            group: None,
            kind: None,
            namespace: None,
            ..spelled_out.clone()
        };
        assert!(by_default.same_parent(&spelled_out, "demo"));
        assert!(spelled_out.same_parent(&by_default, "demo"));
        assert!(by_default.same_parent(&by_default, "demo"));
        assert!(!by_default.same_parent(&spelled_out, "other"));
        for other in [
            RouteParentRef {
                group: Some(String::new()),
                ..by_default.clone()
            },
            RouteParentRef {
                kind: Some("ListenerSet".into()),
                ..by_default.clone()
            },
            RouteParentRef {
                namespace: Some("other".into()),
                ..by_default.clone()
            },
            RouteParentRef {
                section_name: None,
                ..by_default.clone()
            },
            RouteParentRef {
                port: None,
                ..by_default.clone()
            },
            RouteParentRef {
                name: "gw2".into(),
                ..by_default.clone()
            },
        ] {
            assert!(!other.same_parent(&spelled_out, "demo"), "{other:?}");
            assert!(!spelled_out.same_parent(&other, "demo"), "{other:?}");
        }
    }

    /// A list other controllers have filled is never trimmed to make room,
    /// and the write that cannot fit says so instead of being sent.
    #[tokio::test]
    async fn conditions_crowded_out_by_other_controllers_are_told_not_sent() {
        let mut current = current_gatewayclass();
        current["status"]["conditions"] = json!((0..8)
            .map(|i| foreign_condition(&format!("example.net/Check{i}"), 1))
            .collect::<Vec<_>>());
        let (client, state) = mock_client(current.clone(), false, false);
        let class = GatewayClassResult {
            name: "sozu".into(),
            accepted: true,
        };
        let error = write_gatewayclass(&client, &class, &[]).await.unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("limit of 8") && message.contains("example.net/Check7"),
            "{message}"
        );
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 0);
        assert_eq!(state.object, current);
        drop(state);

        let full = conditions_of(&current["status"]["conditions"]);
        assert!(crowded_out(GATEWAY_CLASS_CONDITIONS, &full, "status.conditions").is_ok());
    }

    /// A problem quoting a tenant-chosen string whole (an unbounded CRD
    /// field) must not take the condition past what the CRDs accept, which
    /// would get the whole status patch refused: the message is held to
    /// [`MAX_MESSAGE_BYTES`], shared out among the problems shown, each one
    /// clipped on a character boundary, so the others still show.
    #[test]
    fn problems_message_fits_a_condition_whatever_the_problems_hold() {
        let huge: Vec<Problem> = (0..8)
            .map(|i| Problem::AllowedListenersUnsupported {
                selector_unevaluable: Some(format!("{i}{}", "é".repeat(40_000))),
            })
            .collect();
        let refs: Vec<&Problem> = huge.iter().collect();
        let message = problems_message(&refs, "");
        assert!(
            message.len() <= MAX_MESSAGE_BYTES,
            "{} bytes",
            message.len()
        );
        assert!(message.len() <= 32_768, "{} bytes", message.len());
        assert_eq!(message.matches('…').count(), 5, "five shown, each clipped");
        assert!(message.ends_with("(+3 more)"));

        let short = Problem::ServiceNotFound {
            service: "demo/web".into(),
        };
        let mixed = problems_message(&[&huge[0], &short], "");
        assert!(mixed.contains("demo/web"), "not crowded out");
    }

    // ---- ListenerSet ----------------------------------------------------

    const CONTROLLER: &str = "sozu.io/gateway-controller";

    fn listener_set_result(refusal: ListenerSetRefusal) -> ListenerSetResult {
        let gateway = "infra/gw".to_string();
        let (listeners, problem) = match refusal {
            ListenerSetRefusal::NotAllowed => (
                vec![],
                Problem::ListenerSetNotAllowed {
                    gateway,
                    reason: "its spec.allowedListeners admits no ListenerSet".into(),
                },
            ),
            ListenerSetRefusal::ListenersNotValid => (
                vec!["a".to_string(), "b".to_string()],
                Problem::ListenerSetUnsupported { gateway },
            ),
        };
        ListenerSetResult {
            namespace: "infra".into(),
            name: "ls".into(),
            uid: Some("ls-uid".into()),
            generation: Some(2),
            refusal,
            listeners,
            problems: vec![problem],
        }
    }

    /// A ListenerSet as the apiserver hands it over before any controller
    /// wrote: the CRD defaults both conditions to `Unknown` / `Pending`.
    fn current_listener_set() -> serde_json::Value {
        let pending = |type_: &str| {
            json!({ "type": type_, "status": "Unknown", "reason": "Pending",
                "message": "Waiting for controller", "lastTransitionTime": "1970-01-01T00:00:00Z" })
        };
        json!({
            "apiVersion": "gateway.networking.k8s.io/v1", "kind": "ListenerSet",
            "metadata": { "name": "ls", "namespace": "infra", "generation": 2,
                "uid": "ls-uid", "resourceVersion": "7" },
            "spec": { "parentRef": { "name": "gw" },
                "listeners": [{ "name": "a", "port": 80, "protocol": "HTTP" }] },
            "status": { "conditions": [pending("Accepted"), pending("Programmed")] }
        })
    }

    /// `(type, status, reason)` of each condition, in order.
    fn summary(conditions: &[RawCondition]) -> Vec<(String, String, String)> {
        conditions
            .iter()
            .map(|c| {
                let c = typed(c);
                (c.type_, c.status, c.reason)
            })
            .collect()
    }

    fn triples(expected: &[(&str, &str, &str)]) -> Vec<(String, String, String)> {
        expected
            .iter()
            .map(|(t, s, r)| (t.to_string(), s.to_string(), r.to_string()))
            .collect()
    }

    /// What a write leaves in `status`, as the apiserver would hold it.
    fn written_status(
        conditions: &[RawCondition],
        listeners: &[ListenerSetListenerStatus],
    ) -> serde_json::Value {
        let mut status = json!({ "conditions": conditions });
        if !listeners.is_empty() {
            status["listeners"] = json!(listeners);
        }
        status
    }

    /// The shape `ListenerSetDefaultNotAllowed` and
    /// `ListenerSetAllowedNamespaceNone` check, built end to end: both
    /// conditions `False` / `NotAllowed` at the object's generation, the
    /// CRD's `Pending` defaults gone, and no listener entries.
    #[test]
    fn a_listener_set_its_gateway_does_not_allow_reads_not_allowed() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let inputs = sozu_gw_builder::Inputs {
            gateway_classes: vec![object(json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))],
            gateways: vec![object(json!({
                "metadata": { "name": "gw", "namespace": "infra" },
                "spec": { "gatewayClassName": "sozu",
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            }))],
            listener_sets: vec![object(current_listener_set())],
            ..Default::default()
        };
        let cfg = sozu_gw_builder::BuildConfig::default();
        let out = sozu_gw_builder::build(&cfg, &inputs);
        assert!(out.gateways[0].accepted, "the Gateway itself is unaffected");
        let current = current_listener_set();
        let answered = listener_set_answers(&cfg, &inputs, &GatewayScope::default());
        assert!(answered.releases.is_empty());
        let (conditions, listeners) =
            listener_set_status(&answered.refusals[0], current.get("status"), CONTROLLER);
        let read: Vec<_> = conditions
            .iter()
            .map(|c| {
                let c = typed(c);
                (c.type_, c.status, c.reason, c.observed_generation)
            })
            .collect();
        assert_eq!(
            read,
            [
                (
                    "Accepted".into(),
                    "False".into(),
                    "NotAllowed".into(),
                    Some(2)
                ),
                (
                    "Programmed".into(),
                    "False".into(),
                    "NotAllowed".into(),
                    Some(2)
                ),
            ]
        );
        let message = typed(&conditions[0]).message;
        assert!(
            message.starts_with("Gateway infra/gw does not allow this ListenerSet: "),
            "{message}"
        );
        assert!(
            message.ends_with("; refused by sozu.io/gateway-controller"),
            "{message}"
        );
        assert!(listeners.is_empty());
        assert!(!listener_set_status_unchanged(
            current.get("status"),
            &conditions,
            &listeners
        ));
    }

    /// Admitted, it is refused all the same, and each listener says so.
    #[test]
    fn an_admitted_listener_set_refuses_each_listener() {
        let ls = listener_set_result(ListenerSetRefusal::ListenersNotValid);
        let (conditions, listeners) = listener_set_status(&ls, None, CONTROLLER);
        assert!(conditions.iter().map(typed).all(|c| c.status == "False"
            && c.reason == "ListenersNotValid"
            && c.observed_generation == Some(2)));
        assert!(typed(&conditions[0])
            .message
            .contains("does not support ListenerSets"));
        let names: Vec<&str> = listeners.iter().map(|l| l.name.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
        for listener in &listeners {
            assert_eq!(listener.attached_routes, 0);
            let entry = serde_json::to_value(listener).unwrap();
            assert!(entry.get("supportedKinds").is_none(), "{entry}");
            assert_eq!(
                summary(&listener.conditions),
                triples(&[
                    ("Accepted", "False", "TooManyListeners"),
                    ("Programmed", "False", "Invalid"),
                ])
            );
            assert!(listener
                .conditions
                .iter()
                .all(|c| typed(c).observed_generation == Some(2)));
            // What kopium generates for the CRD reads the entry back.
            let _: sozu_gw_gateway_api::listenerset::ListenerSetStatusListeners =
                serde_json::from_value(entry).unwrap();
        }
    }

    /// The loop-safety contract: rebuilding from our own status is a fixed
    /// point, for both refusals. A condition someone else wrote, on the set or
    /// in one of its listener entries, stays where it was, byte for byte: the
    /// fractional, offset `lastTransitionTime` a typed `Condition` would
    /// re-spell included.
    #[test]
    fn rebuilding_a_listener_set_from_our_own_status_is_a_fixed_point() {
        let foreign = foreign_condition("example.com/Audited", 1);
        for refusal in [
            ListenerSetRefusal::NotAllowed,
            ListenerSetRefusal::ListenersNotValid,
        ] {
            let ls = listener_set_result(refusal);
            let mut seeded = current_listener_set()["status"].clone();
            seeded["conditions"]
                .as_array_mut()
                .unwrap()
                .insert(0, foreign.clone());
            seeded["listeners"] = json!([{
                "name": "a", "attachedRoutes": 0,
                "conditions": [foreign.clone()]
            }]);
            let (conditions, listeners) = listener_set_status(&ls, Some(&seeded), CONTROLLER);
            assert_eq!(conditions.len(), 3, "{refusal:?}");
            assert_eq!(conditions[0], foreign, "kept in place, as read");
            assert_eq!(
                conditions.iter().filter(|c| **c == foreign).count(),
                1,
                "kept once"
            );
            if refusal == ListenerSetRefusal::ListenersNotValid {
                assert_eq!(listeners[0].conditions[0], foreign, "{refusal:?}");
                assert_eq!(listeners[0].conditions.len(), 3);
                assert_eq!(listeners[1].conditions.len(), 2);
            }
            let written = written_status(&conditions, &listeners);
            let (again, again_listeners) = listener_set_status(&ls, Some(&written), CONTROLLER);
            assert_eq!(again, conditions, "{refusal:?}");
            assert_eq!(
                serde_json::to_value(&again_listeners).unwrap(),
                serde_json::to_value(&listeners).unwrap()
            );
            assert!(listener_set_status_unchanged(
                Some(&written),
                &again,
                &again_listeners
            ));
        }
    }

    /// A Gateway that stops admitting the set: the listener entries go, and
    /// the conditions move to `NotAllowed`.
    #[test]
    fn losing_admission_clears_the_listener_entries() {
        let admitted = listener_set_result(ListenerSetRefusal::ListenersNotValid);
        let (conditions, listeners) = listener_set_status(&admitted, None, CONTROLLER);
        let written = written_status(&conditions, &listeners);
        let refused = listener_set_result(ListenerSetRefusal::NotAllowed);
        let (conditions, listeners) = listener_set_status(&refused, Some(&written), CONTROLLER);
        assert!(listeners.is_empty());
        assert_eq!(typed(&conditions[0]).reason, "NotAllowed");
        assert!(!listener_set_status_unchanged(
            Some(&written),
            &conditions,
            &listeners
        ));
    }

    /// Every condition message is clipped to [`MAX_MESSAGE_BYTES`], so a
    /// refusal whose reason is long must still end with the name that makes
    /// it ours: cut off, it would be nobody's refusal and never released.
    #[test]
    fn a_refusal_keeps_its_owner_whatever_its_reason_holds() {
        let mut ls = listener_set_result(ListenerSetRefusal::NotAllowed);
        ls.problems = (0..7)
            .map(|i| Problem::ListenerSetNotAllowed {
                gateway: format!("infra/{i}{}", "g".repeat(250)),
                reason: "é".repeat(20_000),
            })
            .collect();
        let (conditions, _) = listener_set_status(&ls, None, CONTROLLER);
        for condition in &conditions {
            let message = typed(condition).message;
            assert!(
                message.len() <= MAX_MESSAGE_BYTES,
                "{} bytes",
                message.len()
            );
            assert!(message.contains('…'), "the cut is marked");
            assert!(message.ends_with(&format!("{REFUSED_BY}{CONTROLLER}")));
        }
        let written = written_status(&conditions, &[]);
        assert!(carries_our_refusal(Some(&written), CONTROLLER));
        let (again, _) = listener_set_status(&ls, Some(&written), CONTROLLER);
        assert_eq!(again, conditions, "a fixed point once clipped");
    }

    #[tokio::test]
    async fn a_listener_set_is_written_once_then_left_alone() {
        let (client, state) = mock_client(current_listener_set(), false, false);
        let ls = listener_set_result(ListenerSetRefusal::NotAllowed);
        write_listener_set(&client, &ls, CONTROLLER).await.unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            let patch = state.last_patch.as_ref().unwrap();
            assert_eq!(patch["metadata"]["resourceVersion"], "7");
            assert!(patch["status"]["listeners"].is_null(), "removed, not []");
            assert_eq!(patch["status"]["conditions"][0]["reason"], "NotAllowed");
        }
        write_listener_set(&client, &ls, CONTROLLER).await.unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "a fixed point");

        // A result from an older generation, or for a recreated object, is
        // not written: the watch brings the rebuild.
        let mut stale = listener_set_result(ListenerSetRefusal::ListenersNotValid);
        stale.generation = Some(1);
        write_listener_set(&client, &stale, CONTROLLER)
            .await
            .unwrap();
        let mut recreated = listener_set_result(ListenerSetRefusal::ListenersNotValid);
        recreated.uid = Some("another-uid".into());
        write_listener_set(&client, &recreated, CONTROLLER)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 1);
        assert_eq!(state.gets, 4, "each deferral read the live object");
    }

    /// Someone else writing between our read and our patch is not an error:
    /// that write is a watch event of its own, and the next pass merges again.
    #[tokio::test]
    async fn a_listener_set_conflict_waits_for_the_next_pass() {
        let (client, state) = mock_client(current_listener_set(), false, true);
        let ls = listener_set_result(ListenerSetRefusal::NotAllowed);
        write_listener_set(&client, &ls, CONTROLLER).await.unwrap();
        assert_eq!(state.lock().unwrap().conflicts, 1);
    }

    /// A ListenerSet, or one of its listener entries, that other controllers
    /// have filled to the CRD's eight conditions is never trimmed to make
    /// room: the write says so instead of being sent.
    #[tokio::test]
    async fn listener_set_conditions_crowded_out_are_told_not_sent() {
        let full: Vec<serde_json::Value> = (0..7)
            .map(|i| foreign_condition(&format!("example.net/Check{i}"), 1))
            .collect();
        let mut at_set = current_listener_set();
        at_set["status"]["conditions"]
            .as_array_mut()
            .unwrap()
            .extend(full.iter().cloned());
        let mut at_listener = current_listener_set();
        at_listener["status"]["listeners"] = json!([{
            "name": "b", "attachedRoutes": 0, "conditions": full
        }]);
        for (current, at) in [(at_set, "status.conditions"), (at_listener, "listener b")] {
            let (client, state) = mock_client(current.clone(), false, false);
            let ls = listener_set_result(ListenerSetRefusal::ListenersNotValid);
            let error = write_listener_set(&client, &ls, CONTROLLER)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("limit of 8") && error.contains(at),
                "{error}"
            );
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 0);
            assert_eq!(state.object, current);
        }
    }

    // ---- attachedListenerSets ---------------------------------------------

    /// Where the cluster serves ListenerSet, a Gateway reports none attached,
    /// once; where it does not, the field is never written.
    #[tokio::test]
    async fn a_gateway_reports_no_attached_listener_set_where_the_kind_is_served() {
        let (client, state) = mock_client(current_gateway(), false, false);
        write_gateway(
            &client,
            &gateway_result(),
            &Publication::NotPublished,
            Some(0),
        )
        .await
        .unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            assert_eq!(state.object["status"]["attachedListenerSets"], 0);
        }
        write_gateway(
            &client,
            &gateway_result(),
            &Publication::NotPublished,
            Some(0),
        )
        .await
        .unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "a fixed point");

        let (client, state) = mock_client(current_gateway(), false, false);
        write_gateway(&client, &gateway_result(), &Publication::NotPublished, None)
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 1);
        assert!(state.last_patch.as_ref().unwrap()["status"]
            .get("attachedListenerSets")
            .is_none());
    }

    /// A Gateway CRD older than the field prunes it, so it reads back absent
    /// after every write: absent must read as 0, or every pass re-patches.
    #[tokio::test]
    async fn a_pruned_attached_listener_sets_is_not_rewritten() {
        let (client, state) = mock_client(current_gateway(), false, false);
        write_gateway(
            &client,
            &gateway_result(),
            &Publication::NotPublished,
            Some(0),
        )
        .await
        .unwrap();
        // What an older CRD keeps of that write.
        state.lock().unwrap().object["status"]
            .as_object_mut()
            .unwrap()
            .remove("attachedListenerSets");
        write_gateway(
            &client,
            &gateway_result(),
            &Publication::NotPublished,
            Some(0),
        )
        .await
        .unwrap();
        assert_eq!(state.lock().unwrap().patches, 1);
    }

    /// The count rides the Gateway's own write, so it waits with it: a result
    /// built from an older generation writes no count either.
    #[tokio::test]
    async fn attached_listener_sets_waits_for_the_generation_it_was_built_from() {
        let mut current = current_gateway();
        current["metadata"]["generation"] = json!(2);
        let (client, state) = mock_client(current, false, false);
        write_gateway(
            &client,
            &gateway_result(),
            &Publication::NotPublished,
            Some(0),
        )
        .await
        .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 0);
        assert!(state.object["status"].get("attachedListenerSets").is_none());
    }

    // ---- ListenerSet release ----------------------------------------------

    /// A cached ListenerSet in `namespace` naming `parent`, whose status reads
    /// the refusal `controller` wrote for it.
    fn refused_by(
        controller: &str,
        namespace: &str,
        name: &str,
        parent: serde_json::Value,
    ) -> Arc<ListenerSet> {
        let (conditions, listeners) = listener_set_status(
            &listener_set_result(ListenerSetRefusal::ListenersNotValid),
            None,
            controller,
        );
        let mut object = current_listener_set();
        object["metadata"]["namespace"] = json!(namespace);
        object["metadata"]["name"] = json!(name);
        object["spec"]["parentRef"] = parent;
        object["status"] = written_status(&conditions, &listeners);
        Arc::new(serde_json::from_value(object).unwrap())
    }

    /// The refusal this controller wrote.
    fn refused_listener_set(
        namespace: &str,
        name: &str,
        parent: serde_json::Value,
    ) -> Arc<ListenerSet> {
        refused_by(CONTROLLER, namespace, name, parent)
    }

    /// The status of a cached ListenerSet, as the release reads it.
    fn status_value(ls: &ListenerSet) -> serde_json::Value {
        serde_json::to_value(&ls.status).unwrap()
    }

    fn gateway_object(namespace: &str, name: &str, class: &str) -> Arc<Gateway> {
        Arc::new(
            serde_json::from_value(json!({
                "metadata": { "namespace": namespace, "name": name },
                "spec": { "gatewayClassName": class,
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            }))
            .unwrap(),
        )
    }

    fn class_object(name: &str, controller: &str) -> Arc<GatewayClass> {
        Arc::new(
            serde_json::from_value(json!({
                "metadata": { "name": name }, "spec": { "controllerName": controller }
            }))
            .unwrap(),
        )
    }

    fn names(releases: &[ListenerSetRelease]) -> Vec<String> {
        releases
            .iter()
            .map(|r| format!("{}/{}", r.namespace, r.name))
            .collect()
    }

    /// Every refusal of ours that nothing of ours answers is handed back,
    /// whatever moved: its Gateway deleted, its `parentRef` moved to a missing
    /// Gateway, to another class's (another controller answers there, or
    /// nothing does) or to no Gateway at all. A refusal another controller
    /// wrote — another sozu-gateway deployment's, in the very same words but
    /// for its own name — is left alone, so two deployments never undo each
    /// other, and so is any other implementation's.
    #[test]
    fn every_refusal_of_ours_left_unanswered_is_released() {
        let mut theirs =
            (*refused_listener_set("infra", "other-impl", json!({ "name": "gw" }))).clone();
        let condition = &mut theirs.status.as_mut().unwrap().conditions.as_mut().unwrap()[0];
        condition.reason = "NotAllowed".into();
        condition.message = "ListenerSet is not allowed by its parent Gateway".into();
        let listener_sets = vec![
            refused_listener_set("infra", "gateway-gone", json!({ "name": "gw" })),
            refused_listener_set(
                "apps",
                "moved-to-missing",
                json!({ "name": "nothing", "namespace": "infra" }),
            ),
            refused_listener_set(
                "infra",
                "moved-to-another-class",
                json!({ "name": "elsewhere" }),
            ),
            refused_listener_set(
                "infra",
                "not-a-gateway",
                json!({ "group": "example.com", "kind": "Proxy", "name": "gw" }),
            ),
            refused_listener_set("infra", "still-answered", json!({ "name": "gw" })),
            // Never answered by us: the CRD's defaults.
            Arc::new(serde_json::from_value(current_listener_set()).unwrap()),
            refused_by(
                "example.com/another-sozu-gateway",
                "infra",
                "another-deployment",
                json!({ "name": "elsewhere" }),
            ),
            Arc::new(theirs),
        ];
        let mut still_answered = listener_set_result(ListenerSetRefusal::NotAllowed);
        still_answered.name = "still-answered".into();
        assert_eq!(
            names(&listener_set_releases(
                &[still_answered],
                &listener_sets,
                CONTROLLER
            )),
            [
                "infra/gateway-gone",
                "apps/moved-to-missing",
                "infra/moved-to-another-class",
                "infra/not-a-gateway",
            ]
        );
    }

    /// The name after the separator is matched whole, and a refusal without it
    /// is no refusal of ours.
    #[test]
    fn a_refusal_is_ours_only_under_our_exact_name() {
        let ours = |status: &serde_json::Value| carries_our_refusal(Some(status), CONTROLLER);
        assert!(ours(&status_value(&refused_listener_set(
            "infra",
            "ls",
            json!({ "name": "gw" })
        ))));
        for other in [
            "sozu.io/gateway-controller-2",
            "example.com/sozu.io/gateway-controller",
            "sozu.io/gateway",
        ] {
            let status = status_value(&refused_by(other, "infra", "ls", json!({ "name": "gw" })));
            assert!(!ours(&status), "{other}");
        }
        let mut untagged = status_value(&refused_listener_set(
            "infra",
            "ls",
            json!({ "name": "gw" }),
        ));
        let accepted = &mut untagged["conditions"][0];
        let message = accepted["message"].as_str().unwrap();
        accepted["message"] = json!(message.rsplit_once(REFUSED_BY).unwrap().0);
        assert!(!ours(&untagged), "{}", untagged["conditions"][0]["message"]);
    }

    /// A refusal is ours by its reason and the name it ends with, never by the
    /// words before it: a later build that rewords a refusal still releases
    /// the ones an earlier build wrote, and none is left behind.
    #[test]
    fn a_refusal_of_ours_is_known_by_its_name_not_its_words() {
        let ours = |status: &serde_json::Value| carries_our_refusal(Some(status), CONTROLLER);
        for refusal in [
            ListenerSetRefusal::NotAllowed,
            ListenerSetRefusal::ListenersNotValid,
        ] {
            let (conditions, _) =
                listener_set_status(&listener_set_result(refusal), None, CONTROLLER);
            let reworded = |status: &str, reason: &str| {
                let conditions: Vec<RawCondition> = conditions
                    .iter()
                    .cloned()
                    .map(|mut c| {
                        c["status"] = json!(status);
                        c["reason"] = json!(reason);
                        c["message"] =
                            json!(refusal_message("An older wording, any wording", CONTROLLER));
                        c
                    })
                    .collect();
                json!({ "conditions": conditions })
            };
            assert!(ours(&reworded("False", refusal.reason())), "{refusal:?}");
            // Never a condition that is no refusal, whatever it ends with.
            assert!(!ours(&reworded("True", refusal.reason())));
            assert!(!ours(&reworded("Unknown", "Pending")));
            assert!(!ours(&reworded("False", "Invalid")));
        }
    }

    /// With automatic provisioning, the default instance runs Ingress-only and
    /// each Gateway gets a scoped instance, which stops reconciling once its
    /// Gateway is gone and owns no other name. The default instance answers
    /// every ListenerSet of our class and hands each refusal back once its
    /// Gateway is deleted or its `parentRef` moves; a scoped instance never
    /// writes one, so the two never contend. Taken the way `reconcile` takes
    /// them, so the answers must come from the Gateways the scope then drops:
    /// the Ingress-only default keeps none.
    #[test]
    fn with_provisioning_the_default_instance_answers_and_releases() {
        let cfg = BuildConfig::default();
        let provisioned_default = GatewayScope {
            ingress_only: true,
            ..Default::default()
        };
        let worker = GatewayScope {
            gateway_scope: Some("infra/gw".parse().unwrap()),
            ..Default::default()
        };
        // An unscoped default instance that leaves infra/gw to a worker of
        // its own answers its ListenerSets just the same.
        let excluding = GatewayScope {
            exclude_gateway: vec!["infra/gw".parse().unwrap()],
            ..Default::default()
        };
        let mut inputs = Inputs {
            gateway_classes: vec![
                class_object("sozu", CONTROLLER),
                class_object("other", "example.com/other"),
            ],
            gateways: vec![
                gateway_object("infra", "gw", "sozu"),
                gateway_object("infra", "elsewhere", "other"),
            ],
            listener_sets: vec![Arc::new(
                serde_json::from_value(current_listener_set()).unwrap(),
            )],
            ..Default::default()
        };
        // The refusals and releases, and the Gateways left to build from.
        let answered = |inputs: &Inputs, scope: &GatewayScope| {
            let mut inputs = Inputs {
                gateway_classes: inputs.gateway_classes.clone(),
                gateways: inputs.gateways.clone(),
                listener_sets: inputs.listener_sets.clone(),
                ..Default::default()
            };
            let answers = answer_listener_sets_then_scope(&cfg, &mut inputs, scope);
            let refusals: Vec<String> = answers
                .refusals
                .iter()
                .map(|r| format!("{}/{}", r.namespace, r.name))
                .collect();
            let built: Vec<String> = inputs
                .gateways
                .iter()
                .map(|g| g.metadata.name.clone().unwrap_or_default())
                .collect();
            (refusals, names(&answers.releases), built)
        };
        let refused = || vec!["infra/ls".to_string()];
        let built =
            |names: &[&str]| -> Vec<String> { names.iter().map(|n| n.to_string()).collect() };
        assert_eq!(
            answered(&inputs, &provisioned_default),
            (refused(), vec![], built(&[]))
        );
        assert_eq!(
            answered(&inputs, &excluding),
            (refused(), vec![], built(&["elsewhere"]))
        );
        assert_eq!(answered(&inputs, &worker), (vec![], vec![], built(&["gw"])));

        // From now on the ListenerSet reads the refusal the default wrote,
        // which stays as long as the Gateway does.
        inputs.listener_sets = vec![refused_listener_set("infra", "ls", json!({ "name": "gw" }))];
        for scope in [&provisioned_default, &excluding] {
            assert_eq!(answered(&inputs, scope).0, refused());
            assert_eq!(answered(&inputs, scope).1, Vec::<String>::new());
        }
        for (gateways, parent) in [
            // The Gateway deleted (its worker exits on the next pass).
            (vec![], json!({ "name": "gw" })),
            // The parentRef moved to a missing Gateway, to another class's,
            // to no Gateway.
            (inputs.gateways.clone(), json!({ "name": "missing" })),
            (inputs.gateways.clone(), json!({ "name": "elsewhere" })),
            (
                inputs.gateways.clone(),
                json!({ "group": "", "kind": "Service", "name": "gw" }),
            ),
        ] {
            inputs.gateways = gateways;
            inputs.listener_sets = vec![refused_listener_set("infra", "ls", parent.clone())];
            let (refusals, releases, _) = answered(&inputs, &provisioned_default);
            assert_eq!((refusals, releases), (vec![], refused()), "{parent}");
            let (refusals, releases, _) = answered(&inputs, &worker);
            assert_eq!((refusals, releases), (vec![], vec![]), "{parent}");
        }
    }

    /// Released, a ListenerSet reads the CRD's own `Pending` pair again, in
    /// place of our refusal, its listener entries gone and others' conditions
    /// kept where they were, byte for byte; and once released it no longer
    /// reads as ours, so the next pass leaves it alone.
    #[tokio::test]
    async fn a_released_listener_set_reads_pending_once() {
        let cached = refused_listener_set("infra", "ls", json!({ "name": "gw" }));
        let mut object = serde_json::to_value(&*cached).unwrap();
        object["apiVersion"] = json!("gateway.networking.k8s.io/v1");
        object["kind"] = json!("ListenerSet");
        let first = foreign_condition("example.com/First", 1);
        let audited = json!({
            "type": "example.com/Audited", "status": "True", "reason": "Seen", "message": "",
            "lastTransitionTime": "2026-01-01T00:00:00Z"
        });
        let conditions = object["status"]["conditions"].as_array_mut().unwrap();
        conditions.insert(0, first.clone());
        conditions.push(audited.clone());
        let (client, state) = mock_client(object, false, false);
        let listener_sets = vec![cached];
        let releases = listener_set_releases(&[], &listener_sets, CONTROLLER);
        assert_eq!(releases.len(), 1);

        release_listener_set(&client, &releases[0], CONTROLLER)
            .await
            .unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            let status = &state.object["status"];
            assert!(status["listeners"].is_null(), "removed");
            let conditions = status["conditions"].as_array().unwrap();
            assert_eq!(
                summary(conditions),
                triples(&[
                    ("example.com/First", "True", "Seeded"),
                    ("Accepted", "Unknown", "Pending"),
                    ("Programmed", "Unknown", "Pending"),
                    ("example.com/Audited", "True", "Seen"),
                ])
            );
            assert_eq!(conditions[0], first, "kept in place, byte for byte");
            assert_eq!(conditions[3], audited, "kept in place, byte for byte");
            assert_eq!(conditions[1]["message"], "Waiting for controller");
            assert_eq!(conditions[1]["lastTransitionTime"], "1970-01-01T00:00:00Z");
            assert!(conditions[1].get("observedGeneration").is_none());
        }
        release_listener_set(&client, &releases[0], CONTROLLER)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 1, "no longer ours");

        // Chosen at another generation: left to the watch's next decision.
        let mut object = serde_json::to_value(&*listener_sets[0]).unwrap();
        object["apiVersion"] = json!("gateway.networking.k8s.io/v1");
        object["kind"] = json!("ListenerSet");
        let (client, state) = mock_client(object, false, false);
        let mut stale = releases[0].clone();
        stale.generation = Some(1);
        release_listener_set(&client, &stale, CONTROLLER)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 0);

        // Answered by another controller meanwhile: theirs, left alone.
        let mut object = serde_json::to_value(&*refused_by(
            "example.com/another-sozu-gateway",
            "infra",
            "ls",
            json!({ "name": "gw" }),
        ))
        .unwrap();
        object["apiVersion"] = json!("gateway.networking.k8s.io/v1");
        object["kind"] = json!("ListenerSet");
        let (client, state) = mock_client(object, false, false);
        release_listener_set(&client, &releases[0], CONTROLLER)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 0);
    }

    /// The release puts the `Pending` pair in place of ours exactly as
    /// [`build_conditions`] puts ours: a second entry of one of our types is
    /// folded into the first, one missing is appended, foreign ones stay.
    #[test]
    fn released_conditions_follow_the_merge_rules() {
        let foreign = foreign_condition("example.net/Check", 3);
        let refused = json!({ "type": "Accepted", "status": "False", "reason": "NotAllowed",
            "message": "x; refused by sozu.io/gateway-controller",
            "lastTransitionTime": "2026-01-01T00:00:00Z", "observedGeneration": 2 });
        let current = conditions_of(&json!([refused, foreign, refused]));
        let released = released_conditions(Some(&current));
        assert_eq!(
            summary(&released),
            triples(&[
                ("Accepted", "Unknown", "Pending"),
                ("example.net/Check", "True", "Seeded"),
                ("Programmed", "Unknown", "Pending"),
            ])
        );
        assert_eq!(released[1], foreign);
        assert_eq!(
            released_conditions(Some(&released)),
            released,
            "fixed point"
        );
    }

    // ---- BackendTLSPolicy ancestors ----------------------------------------

    const POLICY_CONTROLLER: &str = "sozu.io/gateway-controller";

    fn policy_result(gateways: &[&str]) -> BackendTlsPolicyResult {
        BackendTlsPolicyResult {
            namespace: "demo".to_string(),
            name: "btls".to_string(),
            uid: Some("66666666-6666-6666-6666-666666666666".to_string()),
            ancestors: gateways
                .iter()
                .map(|gateway| PolicyAncestorResult {
                    gateway_namespace: "demo".to_string(),
                    gateway_name: gateway.to_string(),
                    accepted_reason: "NoValidCACertificate",
                    accepted_message: "no caCertificateRefs entry is usable".to_string(),
                    resolved_refs: false,
                    resolved_refs_reason: "InvalidKind",
                    resolved_refs_message: "only a core ConfigMap is supported".to_string(),
                })
                .collect(),
        }
    }

    /// An entry of `status.ancestors` as the apiserver holds it, naming
    /// Gateway `demo/<gateway>` with every default spelled out.
    fn ancestor(controller: &str, gateway: &str, conditions: Vec<RawCondition>) -> Value {
        json!({
            "ancestorRef": { "group": GW_GROUP, "kind": "Gateway", "name": gateway,
                "namespace": "demo" },
            "conditions": conditions,
            "controllerName": controller,
        })
    }

    fn ancestor_name(entry: &Value) -> &str {
        entry["ancestorRef"]["name"].as_str().unwrap()
    }

    fn entry_conditions(entry: &Value) -> &[RawCondition] {
        raw_list(Some(entry), "conditions").unwrap()
    }

    fn entry_types(entry: &Value) -> Vec<&str> {
        entry_conditions(entry)
            .iter()
            .filter_map(condition_type)
            .collect()
    }

    fn policy_ancestors_of(
        gateways: &[&str],
        current: &[Value],
        generation: Option<i64>,
        scope: &GatewayScope,
    ) -> Vec<Value> {
        policy_ancestors(
            POLICY_CONTROLLER,
            &policy_result(gateways),
            current,
            generation,
            scope,
        )
    }

    #[test]
    fn policy_ancestors_keep_what_is_not_ours_and_are_a_fixed_point() {
        // Another controller's entry, written with a timestamp
        // `metav1.Condition` would re-spell and a field this build does not
        // know: it must go back exactly as read.
        let mut theirs = ancestor(
            "example.net/other",
            "gw",
            vec![foreign_condition("Accepted", 1)],
        );
        theirs["ancestorRef"]["example.net/note"] = json!("kept");
        // A condition type someone else set on our own entry, ahead of ours.
        let audited = foreign_condition("example.net/Audited", 1);
        let ours_before = ancestor(
            POLICY_CONTROLLER,
            "gw",
            vec![audited.clone(), foreign_condition("Accepted", 1)],
        );
        let stale = ancestor(
            POLICY_CONTROLLER,
            "gone",
            vec![foreign_condition("Accepted", 1)],
        );
        // An entry naming no controller: nobody's we know, kept as read.
        let unreadable = json!({ "ancestorRef": { "name": "gw" }, "conditions": [] });
        let current = vec![theirs.clone(), ours_before, stale, unreadable.clone()];
        let scope = GatewayScope::default();
        let written = policy_ancestors_of(&["gw"], &current, Some(2), &scope);

        assert_eq!(written.len(), 3, "the stale entry of ours is pruned");
        assert_eq!(
            written[0], theirs,
            "another controller's entry is untouched"
        );
        assert_eq!(written[2], unreadable);
        let ours = &written[1];
        assert_eq!(ours["controllerName"], POLICY_CONTROLLER);
        assert_eq!(
            entry_types(ours),
            vec!["example.net/Audited", "Accepted", "ResolvedRefs"]
        );
        assert_eq!(entry_conditions(ours)[0], audited, "kept byte for byte");
        let accepted = typed(&entry_conditions(ours)[1]);
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("False", "NoValidCACertificate")
        );
        assert_eq!(accepted.observed_generation, Some(2));
        let resolved = typed(&entry_conditions(ours)[2]);
        assert_eq!(
            (resolved.status.as_str(), resolved.reason.as_str()),
            ("False", "InvalidKind")
        );

        assert_eq!(
            policy_ancestors_of(&["gw"], &written, Some(2), &scope),
            written,
            "rewriting our own output changes nothing"
        );
    }

    #[test]
    fn policy_ancestors_leave_other_instances_entries_and_stop_at_sixteen() {
        // Another instance of this controller serves `demo/elsewhere`.
        let scope = GatewayScope {
            exclude_gateway: vec!["demo/elsewhere".parse().unwrap()],
            ..Default::default()
        };
        let sibling = ancestor(
            POLICY_CONTROLLER,
            "elsewhere",
            vec![foreign_condition("Accepted", 1)],
        );
        let mut current = vec![sibling.clone()];
        for i in 0..14 {
            current.push(ancestor(
                "example.net/other",
                &format!("theirs-{i:02}"),
                vec![foreign_condition("Accepted", 1)],
            ));
        }
        let written = policy_ancestors_of(&["a", "b", "c"], &current, Some(1), &scope);
        assert_eq!(written.len(), MAX_POLICY_ANCESTORS);
        assert_eq!(
            written[..15],
            current[..],
            "every entry this instance does not own stays, where it stands"
        );
        assert_eq!(written[0], sibling);
        // The one room left goes to the first of ours.
        assert_eq!(ancestor_name(&written[15]), "a");
    }

    /// Two instances of this controller, each serving its own Gateway, write
    /// one policy in turn, from any starting order: each writes at most once,
    /// then neither moves the other's entry again, nor another controller's.
    /// Putting "ours" last made them swap on every pass.
    #[test]
    fn policy_ancestors_settle_between_alternating_instances() {
        for (a_owns, b_owns) in [("alpha", "zeta"), ("zeta", "alpha")] {
            let a = GatewayScope {
                gateway_scope: Some(format!("demo/{a_owns}").parse().unwrap()),
                ..Default::default()
            };
            let b = GatewayScope {
                exclude_gateway: vec![format!("demo/{a_owns}").parse().unwrap()],
                ..Default::default()
            };
            let theirs = ancestor(
                "example.net/other",
                "gw",
                vec![foreign_condition("Accepted", 1)],
            );
            let ours = |gateway: &str| {
                ancestor(
                    POLICY_CONTROLLER,
                    gateway,
                    vec![foreign_condition("Accepted", 1)],
                )
            };
            let starts = [
                vec![ours("zeta"), theirs.clone(), ours("alpha")],
                vec![ours("alpha"), ours("zeta"), theirs.clone()],
                vec![theirs.clone()],
            ];
            for start in starts {
                let mut current = start;
                let mut writes = 0;
                for round in 0..6 {
                    let (scope, gateway) = if round % 2 == 0 {
                        (&a, a_owns)
                    } else {
                        (&b, b_owns)
                    };
                    let next = policy_ancestors_of(&[gateway], &current, Some(1), scope);
                    if next != current {
                        assert!(round < 2, "round {round} still rewrites: {next:?}");
                        writes += 1;
                    }
                    current = next;
                }
                assert!(writes <= 2);
                assert_eq!(current[position(&current, "gw")], theirs);
                let mut names: Vec<&str> = current.iter().map(ancestor_name).collect();
                names.sort_unstable();
                assert_eq!(names, vec!["alpha", "gw", "zeta"]);
                // Another controller moving its entry elsewhere is not undone.
                let theirs_at = position(&current, "gw");
                let moved = current.remove(theirs_at);
                current.insert(if theirs_at == 0 { 2 } else { 0 }, moved);
                for (scope, gateway) in [(&a, a_owns), (&b, b_owns)] {
                    assert_eq!(
                        policy_ancestors_of(&[gateway], &current, Some(1), scope),
                        current
                    );
                }
            }
        }
    }

    fn position(ancestors: &[Value], name: &str) -> usize {
        ancestors
            .iter()
            .position(|a| ancestor_name(a) == name)
            .unwrap()
    }

    #[test]
    fn an_entry_of_ours_written_without_defaults_keeps_others_conditions() {
        let audited = foreign_condition("example.net/Audited", 1);
        let bare = json!({
            "ancestorRef": { "name": "gw" },
            "conditions": [audited, foreign_condition("Accepted", 1)],
            "controllerName": POLICY_CONTROLLER,
        });
        let scope = GatewayScope::default();
        let written = policy_ancestors_of(&["gw"], std::slice::from_ref(&bare), Some(2), &scope);
        assert_eq!(written.len(), 1, "one ancestor, one entry: {written:?}");
        assert_eq!(written[0]["ancestorRef"]["namespace"], "demo");
        assert_eq!(written[0]["ancestorRef"]["group"], GW_GROUP);
        assert_eq!(
            entry_types(&written[0]),
            vec!["example.net/Audited", "Accepted", "ResolvedRefs"]
        );
        assert_eq!(entry_conditions(&written[0])[0], audited);
        assert_eq!(
            policy_ancestors_of(&["gw"], &written, Some(2), &scope),
            written
        );
    }

    #[test]
    fn a_condition_observed_at_a_later_generation_is_left_alone() {
        let later = foreign_condition("Accepted", 5);
        let current = vec![ancestor(POLICY_CONTROLLER, "gw", vec![later.clone()])];
        let scope = GatewayScope::default();
        let written = policy_ancestors_of(&["gw"], &current, Some(4), &scope);
        assert_eq!(
            entry_conditions(&written[0])[0],
            later,
            "not ours to update yet"
        );
        let resolved = typed(&entry_conditions(&written[0])[1]);
        assert_eq!(resolved.type_, "ResolvedRefs");
        assert_eq!(resolved.observed_generation, Some(4));
        // At the generation it saw, or a later one, it is updated as usual.
        let written = policy_ancestors_of(&["gw"], &current, Some(5), &scope);
        assert_eq!(
            typed(&entry_conditions(&written[0])[0]).reason,
            "NoValidCACertificate"
        );
    }

    /// Our ancestor entry carrying conditions of other controllers past the
    /// CRD's limit: the write is refused with the reason, never sent for the
    /// apiserver to refuse by count, and nothing of theirs is removed.
    #[tokio::test]
    async fn policy_conditions_crowded_out_are_told_not_sent() {
        let foreign: Vec<RawCondition> = (0..7)
            .map(|i| foreign_condition(&format!("example.net/Check{i}"), 1))
            .collect();
        let mut object = current_policy();
        object["status"] = json!({
            "ancestors": [ancestor(POLICY_CONTROLLER, "gw", foreign)]
        });
        let (client, state) = mock_client(object, false, false);
        let update = PolicyStatusUpdate {
            policy: policy_result(&["gw"]),
            generation: Some(1),
        };
        let error = write_policy(
            &client,
            POLICY_CONTROLLER,
            &update,
            &GatewayScope::default(),
        )
        .await
        .expect_err("nine conditions cannot be written");
        assert!(
            error.to_string().contains("ancestor gw") && error.to_string().contains("Check6"),
            "{error}"
        );
        assert_eq!(state.lock().unwrap().patches, 0);
    }

    fn cached_policy(ancestors: Value) -> Arc<BackendTlsPolicy> {
        Arc::new(
            serde_json::from_value(json!({
                "metadata": { "namespace": "demo", "name": "btls", "generation": 1,
                    "uid": "66666666-6666-6666-6666-666666666666", "resourceVersion": "1" },
                "spec": { "targetRefs": [{ "group": "", "kind": "Service", "name": "web" }],
                    "validation": { "hostname": "web.example.com",
                        "wellKnownCACertificates": "System" } },
                "status": { "ancestors": ancestors }
            }))
            .unwrap(),
        )
    }

    #[test]
    fn only_policies_with_something_to_write_cost_a_request() {
        let scope = GatewayScope::default();
        let quiet = Inputs {
            backend_tls_policies: vec![cached_policy(json!([]))],
            ..Default::default()
        };
        assert!(
            policy_updates(&[policy_result(&[])], &quiet, POLICY_CONTROLLER, &scope).is_empty()
        );
        assert_eq!(
            policy_updates(&[policy_result(&["gw"])], &quiet, POLICY_CONTROLLER, &scope).len(),
            1
        );
        // An entry of ours that nothing supports any more is pruned.
        let stale = Inputs {
            backend_tls_policies: vec![cached_policy(json!([ancestor(
                POLICY_CONTROLLER,
                "gone",
                vec![foreign_condition("Accepted", 1)]
            )]))],
            ..Default::default()
        };
        let updates = policy_updates(&[policy_result(&[])], &stale, POLICY_CONTROLLER, &scope);
        assert_eq!(updates.len(), 1);
        assert!(updates[0].policy.ancestors.is_empty());
        // Another instance's entry is not this instance's to prune.
        let elsewhere = GatewayScope {
            exclude_gateway: vec!["demo/gone".parse().unwrap()],
            ..Default::default()
        };
        assert!(
            policy_updates(&[policy_result(&[])], &stale, POLICY_CONTROLLER, &elsewhere).is_empty()
        );
    }

    /// A CA under `binaryData` end to end: through the watcher's trim, the
    /// build and the policy status, it reads as present and judged on its
    /// bytes, never as a ConfigMap without `ca.crt` (GEP-1897 names the key,
    /// not the field); and a refusal of a ConfigMap-sized one fits the
    /// 32768 bytes the apiserver allows a condition message.
    #[test]
    fn a_ca_held_as_binary_data_reaches_the_policy_status() {
        use k8s_openapi::api::core::v1::ConfigMap;
        use k8s_openapi::ByteString;
        const CA: &str = include_str!("../../builder/tests/fixtures/cert_a.pem");
        fn object<T: serde::de::DeserializeOwned>(v: Value) -> T {
            serde_json::from_value(v).unwrap()
        }
        let long_line: Vec<u8> = b"-----BEGIN "
            .iter()
            .copied()
            .chain(std::iter::repeat_n(b'A', 1_000_000))
            .collect();
        for (ca, resolved, reason, accepted) in [
            (CA.as_bytes(), "True", "ResolvedRefs", "Invalid"),
            (
                b"\xff\xfe not a certificate".as_slice(),
                "False",
                "InvalidCACertificateRef",
                "NoValidCACertificate",
            ),
            (
                long_line.as_slice(),
                "False",
                "InvalidCACertificateRef",
                "NoValidCACertificate",
            ),
        ] {
            let mut config_map: ConfigMap = object(json!({
                "metadata": { "name": "ca", "namespace": "demo" },
                "data": { "app.properties": "a=b" }
            }));
            config_map.binary_data = Some(
                [
                    ("ca.crt".to_string(), ByteString(ca.to_vec())),
                    ("blob".to_string(), ByteString(b"x".to_vec())),
                ]
                .into(),
            );
            crate::trim_config_map(&mut config_map);
            let inputs = Inputs {
                gateway_classes: vec![Arc::new(object(json!({
                    "metadata": { "name": "sozu" },
                    "spec": { "controllerName": POLICY_CONTROLLER }
                })))],
                gateways: vec![Arc::new(object(json!({
                    "metadata": { "name": "gw", "namespace": "demo" },
                    "spec": { "gatewayClassName": "sozu",
                        "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
                })))],
                http_routes: vec![Arc::new(object(json!({
                    "metadata": { "name": "web", "namespace": "demo" },
                    "spec": { "parentRefs": [{ "name": "gw" }],
                        "rules": [{ "backendRefs": [{ "name": "web", "port": 443 }] }] }
                })))],
                services: vec![Arc::new(object(json!({
                    "metadata": { "name": "web", "namespace": "demo" },
                    "spec": { "ports": [{ "name": "https", "port": 443, "targetPort": 8443 }] }
                })))],
                endpointslices: vec![Arc::new(object(json!({
                    "metadata": { "name": "web-1", "namespace": "demo",
                        "labels": { "kubernetes.io/service-name": "web" } },
                    "addressType": "IPv4",
                    "ports": [{ "name": "https", "port": 8443 }],
                    "endpoints": [{ "addresses": ["10.244.0.20"],
                        "conditions": { "ready": true } }]
                })))],
                backend_tls_policies: vec![Arc::new(object(json!({
                    "metadata": { "name": "btls", "namespace": "demo", "generation": 1 },
                    "spec": { "targetRefs": [{ "group": "", "kind": "Service", "name": "web" }],
                        "validation": { "hostname": "web.example.com", "caCertificateRefs": [
                            { "group": "", "kind": "ConfigMap", "name": "ca" }] } }
                })))],
                config_maps: vec![Arc::new(config_map)],
                ..Default::default()
            };
            let out = sozu_gw_builder::build(&BuildConfig::default(), &inputs);
            let scope = GatewayScope::default();
            let updates = policy_updates(
                &out.backend_tls_policies,
                &inputs,
                POLICY_CONTROLLER,
                &scope,
            );
            assert_eq!(updates.len(), 1);
            let written = policy_ancestors(
                POLICY_CONTROLLER,
                &updates[0].policy,
                &[],
                updates[0].generation,
                &scope,
            );
            assert_eq!(written.len(), 1);
            let conditions: Vec<Condition> =
                entry_conditions(&written[0]).iter().map(typed).collect();
            assert_eq!(
                (conditions[0].type_.as_str(), conditions[0].status.as_str()),
                ("Accepted", "False")
            );
            assert_eq!(conditions[0].reason, accepted);
            assert_eq!(conditions[1].type_, "ResolvedRefs");
            assert_eq!(
                (conditions[1].status.as_str(), conditions[1].reason.as_str()),
                (resolved, reason),
                "{}",
                conditions[1].message
            );
            assert!(!conditions[1].message.contains("has no ca.crt key"));
            assert!(
                conditions.iter().all(|c| c.message.len() <= 32768),
                "{} bytes",
                conditions[1].message.len()
            );
        }
    }

    fn current_policy() -> Value {
        let mut object = serde_json::to_value(cached_policy(json!([])).as_ref()).unwrap();
        object["apiVersion"] = json!("gateway.networking.k8s.io/v1");
        object["kind"] = json!("BackendTLSPolicy");
        object
    }

    #[tokio::test]
    async fn policy_status_is_written_once_then_left_alone() {
        // Another controller's entry, kept byte for byte by both passes.
        let theirs = ancestor(
            "example.net/other",
            "gw",
            vec![foreign_condition("Accepted", 1)],
        );
        let mut object = current_policy();
        object["status"] = json!({ "ancestors": [theirs.clone()] });
        let (client, state) = mock_client(object, false, false);
        let update = PolicyStatusUpdate {
            policy: policy_result(&["gw"]),
            generation: Some(1),
        };
        let scope = GatewayScope::default();
        write_policy_status(
            &client,
            POLICY_CONTROLLER,
            std::slice::from_ref(&update),
            &scope,
            SEQUENTIAL,
        )
        .await;
        write_policy_status(
            &client,
            POLICY_CONTROLLER,
            std::slice::from_ref(&update),
            &scope,
            SEQUENTIAL,
        )
        .await;
        let state = state.lock().unwrap();
        assert_eq!(state.patches, 1, "the second pass finds nothing to change");
        let ancestors = state.object["status"]["ancestors"].as_array().unwrap();
        assert_eq!(ancestors.len(), 2);
        assert_eq!(ancestors[0], theirs);
        assert_eq!(ancestors[1]["ancestorRef"]["name"], "gw");
        assert_eq!(ancestors[1]["controllerName"], POLICY_CONTROLLER);
        assert_eq!(ancestors[1]["conditions"][0]["status"], "False");
    }

    #[tokio::test]
    async fn concurrent_policy_writers_retry_without_losing_ancestors() {
        let (client, state) = mock_client(current_policy(), true, false);
        // Two instances of this controller, each serving its own Gateway.
        let a = GatewayScope {
            gateway_scope: Some("demo/gw".parse().unwrap()),
            ..Default::default()
        };
        let b = GatewayScope {
            exclude_gateway: vec!["demo/gw".parse().unwrap()],
            ..Default::default()
        };
        let first = PolicyStatusUpdate {
            policy: policy_result(&["gw"]),
            generation: Some(1),
        };
        let second = PolicyStatusUpdate {
            policy: policy_result(&["other"]),
            generation: Some(1),
        };
        let (x, y) = tokio::join!(
            write_policy(&client, POLICY_CONTROLLER, &first, &a),
            write_policy(&client, POLICY_CONTROLLER, &second, &b),
        );
        x.unwrap();
        y.unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 3, "the loser re-reads and merges");
            assert_eq!(state.conflicts, 1);
            let names: Vec<&str> = state.object["status"]["ancestors"]
                .as_array()
                .unwrap()
                .iter()
                .map(ancestor_name)
                .collect();
            assert_eq!(names.len(), 2, "{names:?}");
            assert!(names.contains(&"gw") && names.contains(&"other"));
        }
        write_policy(&client, POLICY_CONTROLLER, &first, &a)
            .await
            .unwrap();
        write_policy(&client, POLICY_CONTROLLER, &second, &b)
            .await
            .unwrap();
        assert_eq!(
            state.lock().unwrap().patches,
            3,
            "each leaves the other's entry where it is"
        );
    }

    #[tokio::test]
    async fn policy_status_conflicts_are_bounded_and_new_specs_are_not_misreported() {
        let scope = GatewayScope::default();
        let update = PolicyStatusUpdate {
            policy: policy_result(&["gw"]),
            generation: Some(1),
        };
        let (client, state) = mock_client(current_policy(), false, true);
        let result = write_policy(&client, POLICY_CONTROLLER, &update, &scope).await;
        assert!(matches!(result, Err(kube::Error::Api(error)) if error.code == 409));
        assert_eq!(state.lock().unwrap().patches, 3, "three attempts, no more");

        // A newer spec than the one built from: its observedGeneration would
        // claim what this result never saw.
        let mut changed = current_policy();
        changed["metadata"]["generation"] = json!(2);
        let (client, state) = mock_client(changed, false, false);
        write_policy(&client, POLICY_CONTROLLER, &update, &scope)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 0);

        // Another object of the same name.
        let mut recreated = current_policy();
        recreated["metadata"]["uid"] = json!("77777777-7777-7777-7777-777777777777");
        let (client, state) = mock_client(recreated, false, false);
        write_policy(&client, POLICY_CONTROLLER, &update, &scope)
            .await
            .unwrap();
        assert_eq!(state.lock().unwrap().patches, 0);
    }

    /// What the reflector cache holds once it has caught up with the mock
    /// apiserver, decoded as the watch decodes it.
    fn caught_up<K: serde::de::DeserializeOwned>(state: &Arc<std::sync::Mutex<MockApi>>) -> Arc<K> {
        Arc::new(serde_json::from_value(state.lock().unwrap().object.clone()).unwrap())
    }

    /// `(GETs, PATCHes)` the mock apiserver has answered so far.
    fn requests(state: &Arc<std::sync::Mutex<MockApi>>) -> (usize, usize) {
        let state = state.lock().unwrap();
        (state.gets, state.patches)
    }

    /// One [`write_status`] pass of the default instance over `inputs`.
    async fn status_pass(
        client: &Client,
        classes: &[GatewayClassResult],
        gateways: &[GatewayResult],
        routes: &[RouteResult],
        features: &[GatewayClassStatusSupportedFeatures],
        inputs: &Inputs,
    ) {
        let scope = GatewayScope::default();
        write_status(
            client,
            CONTROLLER,
            classes,
            gateways,
            &route_updates(routes, inputs, CONTROLLER, &scope),
            &Publication::Ready(vec![GatewayStatusAddresses {
                r#type: Some("IPAddress".into()),
                value: "198.51.100.10".into(),
            }]),
            &scope,
            features,
            true,
            inputs,
            SEQUENTIAL,
        )
        .await;
    }

    #[tokio::test]
    async fn an_unchanged_gatewayclass_costs_no_request() {
        // The other controller's condition carries a transition time the typed
        // cache re-spells, which must not read as a difference.
        let mut object = current_gatewayclass();
        object["status"] = json!({ "conditions": [foreign_condition("example.net/Audited", 1)] });
        let (client, state) = mock_client(object, false, false);
        let name = state.lock().unwrap().object["metadata"]["name"]
            .as_str()
            .unwrap()
            .to_string();
        let classes = [GatewayClassResult {
            name,
            accepted: true,
        }];
        let inputs = || Inputs {
            gateway_classes: vec![caught_up(&state)],
            ..Default::default()
        };
        let features = supported_features(&default_exposure(), false);
        status_pass(&client, &classes, &[], &[], &features, &inputs()).await;
        assert_eq!(requests(&state), (1, 1));
        status_pass(&client, &classes, &[], &[], &features, &inputs()).await;
        assert_eq!(requests(&state), (1, 1), "an unchanged pass");
        // The feature list alone is a difference.
        let features = supported_features(&default_exposure(), true);
        status_pass(&client, &classes, &[], &[], &features, &inputs()).await;
        assert_eq!(requests(&state), (2, 2));
    }

    #[tokio::test]
    async fn an_unchanged_gateway_costs_no_request() {
        let mut object = current_gateway();
        object["status"]["conditions"] = json!([foreign_condition("example.net/Audited", 1)]);
        let (client, state) = mock_client(object, false, false);
        let inputs = || Inputs {
            gateways: vec![caught_up(&state)],
            ..Default::default()
        };
        let mut gateway = gateway_result();
        gateway.listeners = vec![sozu_gw_builder::ListenerStatus {
            name: "http".into(),
            accepted: true,
            accepted_reason: "Accepted",
            programmed: true,
            programmed_reason: "Programmed",
            resolved_refs: true,
            resolved_refs_reason: "ResolvedRefs",
            supported_kinds: vec!["HTTPRoute".into()],
            attached_routes: 1,
        }];
        let built = [gateway.clone()];
        status_pass(&client, &[], &built, &[], &[], &inputs()).await;
        assert_eq!(requests(&state), (1, 1));
        status_pass(&client, &[], &built, &[], &[], &inputs()).await;
        assert_eq!(requests(&state), (1, 1), "an unchanged pass");

        // A listener's count alone is a difference.
        gateway.listeners[0].attached_routes = 2;
        status_pass(&client, &[], &[gateway.clone()], &[], &[], &inputs()).await;
        assert_eq!(requests(&state), (2, 2));

        // A result the cached object is not the source of is never settled by
        // it: the live object decides, which defers it here.
        gateway.uid = Some("gateway-replacement".into());
        status_pass(&client, &[], &[gateway], &[], &[], &inputs()).await;
        assert_eq!(requests(&state), (3, 2));
    }

    /// A listener entry carrying a field of a CRD newer than the generated
    /// types is no reason to write: the cache does not show the field, though
    /// the live comparison would see it and rewrite the entry.
    #[tokio::test]
    async fn a_listener_field_the_types_do_not_know_costs_no_request() {
        let (client, state) = mock_client(current_gateway(), false, false);
        let inputs = || Inputs {
            gateways: vec![caught_up(&state)],
            ..Default::default()
        };
        let mut gateway = gateway_result();
        gateway.listeners = vec![sozu_gw_builder::ListenerStatus {
            name: "http".into(),
            accepted: true,
            accepted_reason: "Accepted",
            programmed: true,
            programmed_reason: "Programmed",
            resolved_refs: true,
            resolved_refs_reason: "ResolvedRefs",
            supported_kinds: vec!["HTTPRoute".into()],
            attached_routes: 1,
        }];
        let built = [gateway];
        status_pass(&client, &[], &built, &[], &[], &inputs()).await;
        assert_eq!(requests(&state), (1, 1));
        state.lock().unwrap().object["status"]["listeners"][0]["later"] = json!("field");
        status_pass(&client, &[], &built, &[], &[], &inputs()).await;
        assert_eq!(requests(&state), (1, 1));
        // The live comparison, reached here through an empty cache.
        status_pass(&client, &[], &built, &[], &[], &Inputs::default()).await;
        assert_eq!(requests(&state), (2, 2));
    }

    /// Every route kind, each with another controller's entry and a foreign
    /// condition in ours beside what we write.
    #[tokio::test]
    async fn an_unchanged_route_costs_no_request() {
        for kind in [
            RouteKind::HttpRoute,
            RouteKind::GrpcRoute,
            RouteKind::TcpRoute,
            RouteKind::UdpRoute,
        ] {
            let mut object = current_route();
            object["kind"] = json!(kind.as_str());
            object["spec"] = json!({ "rules": [] });
            object["status"]["parents"] = json!([
                {
                    "controllerName": "example.net/other",
                    "parentRef": { "name": "other-gw" },
                    "conditions": [foreign_condition("Accepted", 1)]
                },
                {
                    "controllerName": CONTROLLER,
                    "parentRef": { "name": "gw", "namespace": "sozu-system" },
                    "conditions": [foreign_condition("example.net/Policy", 1)]
                }
            ]);
            let (client, state) = mock_client(object, false, false);
            let inputs = || {
                let mut inputs = Inputs::default();
                match kind {
                    RouteKind::HttpRoute => inputs.http_routes = vec![caught_up(&state)],
                    RouteKind::GrpcRoute => inputs.grpc_routes = vec![caught_up(&state)],
                    RouteKind::TcpRoute => inputs.tcp_routes = vec![caught_up(&state)],
                    RouteKind::UdpRoute => inputs.udp_routes = vec![caught_up(&state)],
                }
                inputs
            };
            let mut built = [route(vec![parent(None, true)])];
            built[0].kind = kind;
            status_pass(&client, &[], &[], &built, &[], &inputs()).await;
            assert_eq!(requests(&state), (1, 1), "{kind:?}");
            status_pass(&client, &[], &[], &built, &[], &inputs()).await;
            assert_eq!(requests(&state), (1, 1), "{kind:?}: an unchanged pass");
            // Its last parent gone, the entry we own is still pruned, once.
            for _ in 0..2 {
                status_pass(&client, &[], &[], &[], &[], &inputs()).await;
                assert_eq!(requests(&state), (2, 2), "{kind:?}");
            }
        }
    }

    /// The two ways a lagging cache can be wrong. Missing our own write, it
    /// costs a read and no PATCH, so nothing loops. Showing a status that was
    /// right once, it defers the write to the pass its next event triggers, so
    /// nothing is lost.
    #[tokio::test]
    async fn a_lagging_cache_neither_loops_nor_loses_a_write() {
        let (client, state) = mock_client(current_route(), false, false);
        let holding = |cached: &Arc<HttpRoute>| Inputs {
            http_routes: vec![cached.clone()],
            ..Default::default()
        };
        let accepted = [route(vec![parent(None, true)])];
        let refused = [route(vec![parent(None, false)])];
        let live_status = || {
            let state = state.lock().unwrap();
            state.object["status"]["parents"][0]["conditions"][0]["status"].clone()
        };

        let before_any_write = caught_up(&state);
        let inputs = holding(&before_any_write);
        status_pass(&client, &[], &[], &accepted, &[], &inputs).await;
        assert_eq!(requests(&state), (1, 1));
        for reads in 2..4 {
            status_pass(&client, &[], &[], &accepted, &[], &inputs).await;
            assert_eq!(requests(&state), (reads, 1), "a read, never a PATCH");
        }

        // The route is refused, then accepted again before the cache has seen
        // the refusal it was written: the cache still reads `Accepted`.
        let before_the_refusal = caught_up(&state);
        let inputs = holding(&before_the_refusal);
        status_pass(&client, &[], &[], &refused, &[], &inputs).await;
        assert_eq!(live_status(), "False");
        let written = requests(&state);
        status_pass(&client, &[], &[], &accepted, &[], &inputs).await;
        assert_eq!(requests(&state), written, "deferred");
        assert_eq!(live_status(), "False");
        // The event of that write reaches the cache and wakes the loop.
        status_pass(
            &client,
            &[],
            &[],
            &accepted,
            &[],
            &holding(&caught_up(&state)),
        )
        .await;
        assert_eq!(live_status(), "True", "the deferred write is made");
        let written = requests(&state);
        status_pass(
            &client,
            &[],
            &[],
            &accepted,
            &[],
            &holding(&caught_up(&state)),
        )
        .await;
        assert_eq!(requests(&state), written, "and settles");
    }

    #[tokio::test]
    async fn an_unchanged_listener_set_costs_no_request() {
        for refusal in [
            ListenerSetRefusal::NotAllowed,
            ListenerSetRefusal::ListenersNotValid,
        ] {
            let mut object = current_listener_set();
            object["status"]["conditions"]
                .as_array_mut()
                .unwrap()
                .push(foreign_condition("example.net/Audited", 2));
            let (client, state) = mock_client(object, false, false);
            let mut answers = ListenerSetAnswers {
                refusals: vec![listener_set_result(refusal)],
                releases: vec![],
            };
            write_listener_set_status(
                &client,
                CONTROLLER,
                &answers,
                &[caught_up(&state)],
                SEQUENTIAL,
            )
            .await;
            assert_eq!(requests(&state), (1, 1));
            write_listener_set_status(
                &client,
                CONTROLLER,
                &answers,
                &[caught_up(&state)],
                SEQUENTIAL,
            )
            .await;
            assert_eq!(requests(&state), (1, 1), "an unchanged pass");
            // Another incarnation than the cached one: the live object decides.
            answers.refusals[0].uid = Some("another-uid".into());
            write_listener_set_status(
                &client,
                CONTROLLER,
                &answers,
                &[caught_up(&state)],
                SEQUENTIAL,
            )
            .await;
            assert_eq!(requests(&state), (2, 1));

            // Released once, and then nothing is left to release.
            for _ in 0..2 {
                let cached = [caught_up(&state)];
                let answers = ListenerSetAnswers {
                    refusals: vec![],
                    releases: listener_set_releases(&[], &cached, CONTROLLER),
                };
                write_listener_set_status(&client, CONTROLLER, &answers, &cached, SEQUENTIAL).await;
                assert_eq!(requests(&state), (3, 2));
            }
        }
    }

    #[tokio::test]
    async fn an_unchanged_policy_costs_no_request() {
        let mut object = current_policy();
        object["status"] = json!({ "ancestors": [ancestor(
            "example.net/other",
            "gw",
            vec![foreign_condition("Accepted", 1)],
        )] });
        let (client, state) = mock_client(object, false, false);
        let scope = GatewayScope::default();
        let pass = |gateways: &'static [&'static str]| {
            let inputs = Inputs {
                backend_tls_policies: vec![caught_up(&state)],
                ..Default::default()
            };
            let updates = policy_updates(
                &[policy_result(gateways)],
                &inputs,
                POLICY_CONTROLLER,
                &scope,
            );
            let (client, scope) = (&client, &scope);
            async move {
                write_policy_status(client, POLICY_CONTROLLER, &updates, scope, SEQUENTIAL).await
            }
        };
        pass(&["gw"]).await;
        assert_eq!(requests(&state), (1, 1));
        pass(&["gw"]).await;
        assert_eq!(requests(&state), (1, 1), "an unchanged pass");
        pass(&["gw", "other"]).await;
        assert_eq!(requests(&state), (2, 2));
    }

    #[tokio::test]
    async fn an_unchanged_ingress_costs_no_request() {
        let (client, state) = mock_client(
            json!({
                "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
                "metadata": { "namespace": "demo", "name": "web", "resourceVersion": "1" },
                "spec": {}
            }),
            false,
            false,
        );
        let results = [IngressResult {
            namespace: "demo".into(),
            name: "web".into(),
            uid: None,
            problems: vec![],
        }];
        let point = |ip: &str| {
            [IngressLoadBalancerIngress {
                ip: Some(ip.into()),
                ..Default::default()
            }]
        };
        let first = point("198.51.100.10");
        write_ingress_status(&client, &results, &[caught_up(&state)], &first, SEQUENTIAL).await;
        assert_eq!(requests(&state), (1, 1));
        write_ingress_status(&client, &results, &[caught_up(&state)], &first, SEQUENTIAL).await;
        assert_eq!(requests(&state), (1, 1), "an unchanged pass");
        let moved = point("198.51.100.11");
        write_ingress_status(&client, &results, &[caught_up(&state)], &moved, SEQUENTIAL).await;
        assert_eq!(requests(&state), (2, 2));
    }

    /// No ancestor any more: our entries go, the CRD's required `ancestors`
    /// is written as an empty list, and another controller's entry stays.
    #[tokio::test]
    async fn a_policy_no_longer_reached_drops_only_our_entries() {
        let theirs = ancestor(
            "example.net/other",
            "gw",
            vec![foreign_condition("Accepted", 1)],
        );
        for (current, expected) in [
            (
                vec![
                    ancestor(
                        POLICY_CONTROLLER,
                        "gw",
                        vec![foreign_condition("Accepted", 1)],
                    ),
                    theirs.clone(),
                ],
                json!([theirs.clone()]),
            ),
            (
                vec![ancestor(
                    POLICY_CONTROLLER,
                    "gw",
                    vec![foreign_condition("Accepted", 1)],
                )],
                json!([]),
            ),
        ] {
            let mut object = current_policy();
            object["status"] = json!({ "ancestors": current });
            let (client, state) = mock_client(object, false, false);
            let update = PolicyStatusUpdate {
                policy: policy_result(&[]),
                generation: Some(1),
            };
            write_policy(
                &client,
                POLICY_CONTROLLER,
                &update,
                &GatewayScope::default(),
            )
            .await
            .unwrap();
            let state = state.lock().unwrap();
            assert_eq!(state.patches, 1);
            assert_eq!(
                state.last_patch.as_ref().unwrap()["status"]["ancestors"],
                expected
            );
        }
    }

    // ---- writing several objects at a time --------------------------------

    /// What every request to [`slow_apiserver`] takes, on tokio's paused clock,
    /// so the durations asserted below are exact and cost no real time.
    const REQUEST_DELAY: std::time::Duration = std::time::Duration::from_millis(100);

    /// An apiserver holding several objects, each answering after
    /// [`REQUEST_DELAY`].
    #[derive(Default)]
    struct SlowApi {
        /// By path, without `/status`.
        objects: HashMap<String, Value>,
        /// Refused requests, `(method, path)` to `(code, how many times)`.
        refusals: HashMap<(http::Method, String), (u16, usize)>,
        /// `(method, path)` of every request, in the order they arrived.
        requests: Vec<(http::Method, String)>,
        in_flight: usize,
        most_in_flight: usize,
        /// The most requests in flight about one object.
        by_object: HashMap<String, usize>,
        overlapped: bool,
        /// The kinds (their plural) seen in flight together.
        together: BTreeSet<(String, String)>,
    }

    impl SlowApi {
        /// The methods requested about `path`, in order.
        fn methods(&self, path: &str) -> Vec<&str> {
            self.requests
                .iter()
                .filter(|(_, at)| at == path)
                .map(|(method, _)| method.as_str())
                .collect()
        }

        fn arrive(&mut self, method: &http::Method, path: &str) {
            self.requests.push((method.clone(), path.to_string()));
            for (other, _) in self.by_object.iter().filter(|(_, count)| **count > 0) {
                let (a, b) = (plural(other).to_string(), plural(path).to_string());
                if a != b {
                    self.together.insert((a, b));
                }
            }
            let about = self.by_object.entry(path.to_string()).or_default();
            *about += 1;
            self.overlapped |= *about > 1;
            self.in_flight += 1;
            self.most_in_flight = self.most_in_flight.max(self.in_flight);
        }

        fn answer(&mut self, method: &http::Method, path: &str, body: &[u8]) -> (u16, Value) {
            self.in_flight -= 1;
            *self.by_object.get_mut(path).unwrap() -= 1;
            if let Some((code, left)) = self.refusals.get_mut(&(method.clone(), path.to_string())) {
                if *left > 0 {
                    *left -= 1;
                    let status = json!({ "apiVersion": "v1", "kind": "Status",
                        "status": "Failure", "reason": "Refused", "message": "refused",
                        "code": *code });
                    return (*code, status);
                }
            }
            let object = self.objects.get_mut(path).expect("a known object");
            if method == http::Method::PATCH {
                let patch: Value = serde_json::from_slice(body).unwrap();
                if !object["status"].is_object() {
                    object["status"] = json!({});
                }
                for (key, value) in patch["status"].as_object().unwrap() {
                    object["status"][key] = value.clone();
                }
            }
            (200, object.clone())
        }
    }

    /// The plural of an object path (`…/<plural>/<name>`).
    fn plural(path: &str) -> &str {
        path.rsplit('/').nth(1).unwrap()
    }

    fn slow_apiserver(
        objects: impl IntoIterator<Item = (String, Value)>,
    ) -> (Client, Arc<std::sync::Mutex<SlowApi>>) {
        use http_body_util::BodyExt;
        use kube::client::Body;
        let state = Arc::new(std::sync::Mutex::new(SlowApi {
            objects: objects.into_iter().collect(),
            ..Default::default()
        }));
        let shared = state.clone();
        let service = tower::service_fn(move |request: http::Request<Body>| {
            let shared = shared.clone();
            async move {
                let method = request.method().clone();
                let path = request.uri().path().trim_end_matches("/status").to_string();
                let body = request.into_body().collect().await.unwrap().to_bytes();
                shared.lock().unwrap().arrive(&method, &path);
                tokio::time::sleep(REQUEST_DELAY).await;
                let (code, body) = shared.lock().unwrap().answer(&method, &path, &body);
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(code)
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
            }
        });
        (Client::new(service, "demo"), state)
    }

    /// The path of an object in namespace `demo`.
    fn demo_path(group_version: &str, plural: &str, name: &str) -> String {
        format!("/apis/{group_version}/namespaces/demo/{plural}/{name}")
    }

    fn route_path(name: &str) -> String {
        demo_path("gateway.networking.k8s.io/v1", "httproutes", name)
    }

    /// `current`, named `name`.
    fn named(mut current: Value, name: &str) -> Value {
        current["metadata"]["name"] = json!(name);
        current["metadata"]["namespace"] = json!("demo");
        current
    }

    /// `count` HTTPRoutes without a status, and the update each one needs.
    fn many_routes(count: usize) -> (Vec<(String, Value)>, Vec<RouteStatusUpdate>) {
        (0..count)
            .map(|i| {
                let name = format!("route-{i:03}");
                let mut result = route(vec![parent(None, true)]);
                result.name = name.clone();
                (
                    (route_path(&name), named(current_route(), &name)),
                    RouteStatusUpdate {
                        route: result,
                        generation: Some(1),
                    },
                )
            })
            .unzip()
    }

    fn at_once(concurrency: usize) -> NonZeroUsize {
        NonZeroUsize::new(concurrency).unwrap()
    }

    /// One pass over routes alone; how long it took, in requests.
    async fn write_routes(
        client: &Client,
        routes: &[RouteStatusUpdate],
        concurrency: usize,
    ) -> u32 {
        let started = tokio::time::Instant::now();
        write_status(
            client,
            CONTROLLER,
            &[],
            &[],
            routes,
            &Publication::NotPublished,
            &GatewayScope::default(),
            &[],
            false,
            &Inputs::default(),
            at_once(concurrency),
        )
        .await;
        requests_long(started)
    }

    /// The time since `started`, in [`REQUEST_DELAY`]s, rounded: tokio's timer
    /// ticks in milliseconds, so each request may last one more.
    fn requests_long(started: tokio::time::Instant) -> u32 {
        (started.elapsed().as_secs_f64() / REQUEST_DELAY.as_secs_f64()).round() as u32
    }

    /// The reconcile loop waits for these writes, so many objects must cost
    /// about their number divided by the bound, with the bound respected and
    /// each object still read, then patched.
    #[tokio::test(start_paused = true)]
    async fn distinct_routes_are_written_at_once_within_the_bound() {
        let (objects, updates) = many_routes(64);
        let (client, state) = slow_apiserver(objects);
        assert_eq!(write_routes(&client, &updates, 16).await, 64 * 2 / 16);
        {
            let mut state = state.lock().unwrap();
            assert_eq!(state.most_in_flight, 16);
            assert!(!state.overlapped, "one request at a time per object");
            assert_eq!(state.requests.len(), 128);
            for update in &updates {
                let path = route_path(&update.route.name);
                assert_eq!(state.methods(&path), ["GET", "PATCH"]);
                let parents = &state.objects[&path]["status"]["parents"];
                assert_eq!(parents[0]["controllerName"], CONTROLLER);
            }
            state.requests.clear();
        }
        // The second pass finds nothing to change: one read per route.
        assert_eq!(write_routes(&client, &updates, 16).await, 64 / 16);
        let state = state.lock().unwrap();
        assert_eq!(state.requests.len(), 64);
        assert!(state.requests.iter().all(|(method, _)| method == "GET"));
    }

    /// `1` is the old behaviour: one request in flight, and an object done
    /// before the next is read, in order.
    #[tokio::test(start_paused = true)]
    async fn a_bound_of_one_writes_strictly_in_sequence() {
        let (objects, updates) = many_routes(8);
        let (client, state) = slow_apiserver(objects);
        assert_eq!(write_routes(&client, &updates, 1).await, 8 * 2);
        let state = state.lock().unwrap();
        assert_eq!(state.most_in_flight, 1);
        let expected: Vec<(http::Method, String)> = updates
            .iter()
            .flat_map(|u| {
                let path = route_path(&u.route.name);
                [
                    (http::Method::GET, path.clone()),
                    (http::Method::PATCH, path),
                ]
            })
            .collect();
        assert_eq!(state.requests, expected);
    }

    /// A refused read or write costs its own object's status and nothing else,
    /// and is not tried again; a conflict is merged again from a fresh read, at
    /// most three attempts in all, as when written alone.
    #[tokio::test(start_paused = true)]
    async fn one_objects_failure_leaves_the_others_written() {
        let (objects, updates) = many_routes(12);
        let (client, state) = slow_apiserver(objects);
        let (unreadable, unwritable, contested, hopeless) = (
            route_path("route-000"),
            route_path("route-001"),
            route_path("route-002"),
            route_path("route-003"),
        );
        state.lock().unwrap().refusals = HashMap::from([
            ((http::Method::GET, unreadable.clone()), (403, usize::MAX)),
            ((http::Method::PATCH, unwritable.clone()), (500, usize::MAX)),
            ((http::Method::PATCH, contested.clone()), (409, 1)),
            ((http::Method::PATCH, hopeless.clone()), (409, usize::MAX)),
        ]);
        write_routes(&client, &updates, 4).await;
        let state = state.lock().unwrap();
        assert_eq!(state.methods(&unreadable), ["GET"]);
        assert_eq!(state.methods(&unwritable), ["GET", "PATCH"]);
        assert_eq!(
            state.methods(&contested),
            ["GET", "PATCH", "GET", "PATCH"],
            "merged again from a fresh read"
        );
        assert_eq!(state.methods(&hopeless).len(), 6, "three attempts");
        assert_eq!(state.most_in_flight, 4);
        assert!(!state.overlapped);
        for (path, object) in &state.objects {
            let failed = [&unreadable, &unwritable, &hopeless].contains(&path);
            assert_eq!(
                object["status"]["parents"].as_array().unwrap().is_empty(),
                failed,
                "{path}"
            );
        }
    }

    /// Only the objects of one phase overlap: the Gateways wait for the
    /// GatewayClasses and the routes for the Gateways, whatever the bound; the
    /// route kinds are one phase.
    #[tokio::test(start_paused = true)]
    async fn the_kinds_are_still_written_in_order() {
        const GROUP: &str = "/apis/gateway.networking.k8s.io/v1";
        let (mut objects, mut updates) = many_routes(3);
        let mut grpc = route(vec![parent(None, true)]);
        grpc.kind = RouteKind::GrpcRoute;
        updates.push(RouteStatusUpdate {
            route: grpc,
            generation: Some(1),
        });
        let mut current = current_route();
        current["kind"] = json!("GRPCRoute");
        objects.push((
            demo_path("gateway.networking.k8s.io/v1", "grpcroutes", "web"),
            current,
        ));
        let mut classes = Vec::new();
        let mut gateways = Vec::new();
        for name in ["a", "b"] {
            classes.push(GatewayClassResult {
                name: name.into(),
                accepted: true,
            });
            objects.push((
                format!("{GROUP}/gatewayclasses/{name}"),
                named(current_gatewayclass(), name),
            ));
            let mut gateway = gateway_result();
            gateway.name = name.into();
            gateways.push(gateway);
            objects.push((
                demo_path("gateway.networking.k8s.io/v1", "gateways", name),
                named(current_gateway(), name),
            ));
        }
        let (client, state) = slow_apiserver(objects);
        let started = tokio::time::Instant::now();
        write_status(
            &client,
            CONTROLLER,
            &classes,
            &gateways,
            &updates,
            &Publication::NotPublished,
            &GatewayScope::default(),
            &[],
            false,
            &Inputs::default(),
            at_once(16),
        )
        .await;
        assert_eq!(
            requests_long(started),
            3 * 2,
            "three phases, read and patch"
        );
        let state = state.lock().unwrap();
        let mut phases: Vec<&str> = state
            .requests
            .iter()
            .map(|(_, path)| match plural(path) {
                "grpcroutes" => "httproutes",
                other => other,
            })
            .collect();
        phases.dedup();
        assert_eq!(phases, ["gatewayclasses", "gateways", "httproutes"]);
        for (a, b) in &state.together {
            assert!(
                a.ends_with("routes") && b.ends_with("routes"),
                "{a} and {b} overlapped"
            );
        }
        assert!(!state.together.is_empty(), "the route kinds share a phase");
    }

    /// The other writers, eight objects each, four at a time.
    #[tokio::test(start_paused = true)]
    async fn every_writer_shares_the_bound() {
        let names: Vec<String> = (0..8).map(|i| format!("object-{i}")).collect();
        let check = |writer: &str, started, state: &std::sync::Mutex<SlowApi>| {
            assert_eq!(requests_long(started), 8 * 2 / 4, "{writer}");
            let state = state.lock().unwrap();
            assert_eq!(state.most_in_flight, 4, "{writer}");
            for path in state.objects.keys() {
                assert_eq!(state.methods(path), ["GET", "PATCH"], "{writer} {path}");
            }
        };

        let listener_sets = |current: &dyn Fn(&str) -> Value| {
            slow_apiserver(names.iter().map(|name| {
                (
                    demo_path("gateway.networking.k8s.io/v1", "listenersets", name),
                    named(current(name), name),
                )
            }))
        };
        let (client, state) = listener_sets(&|_| current_listener_set());
        let answers = ListenerSetAnswers {
            refusals: names
                .iter()
                .map(|name| {
                    let mut ls = listener_set_result(ListenerSetRefusal::NotAllowed);
                    ls.namespace = "demo".into();
                    ls.name = name.clone();
                    ls
                })
                .collect(),
            releases: vec![],
        };
        let started = tokio::time::Instant::now();
        write_listener_set_status(&client, CONTROLLER, &answers, &[], at_once(4)).await;
        check("refusals", started, &state);

        let refused: Vec<Arc<ListenerSet>> = names
            .iter()
            .map(|name| refused_listener_set("demo", name, json!({ "name": "gw" })))
            .collect();
        let (client, state) = listener_sets(&|name| {
            let ls = refused
                .iter()
                .find(|ls| ls.metadata.name.as_deref() == Some(name))
                .unwrap();
            let mut object = serde_json::to_value(ls.as_ref()).unwrap();
            object["apiVersion"] = json!("gateway.networking.k8s.io/v1");
            object["kind"] = json!("ListenerSet");
            object["metadata"]["resourceVersion"] = json!("1");
            object
        });
        let answers = ListenerSetAnswers {
            refusals: vec![],
            releases: listener_set_releases(&[], &refused, CONTROLLER),
        };
        let started = tokio::time::Instant::now();
        write_listener_set_status(&client, CONTROLLER, &answers, &[], at_once(4)).await;
        check("releases", started, &state);

        let (client, state) = slow_apiserver(names.iter().map(|name| {
            (
                demo_path("gateway.networking.k8s.io/v1", "backendtlspolicies", name),
                named(current_policy(), name),
            )
        }));
        let updates: Vec<PolicyStatusUpdate> = names
            .iter()
            .map(|name| {
                let mut policy = policy_result(&["gw"]);
                policy.namespace = "demo".into();
                policy.name = name.clone();
                PolicyStatusUpdate {
                    policy,
                    generation: Some(1),
                }
            })
            .collect();
        let started = tokio::time::Instant::now();
        write_policy_status(
            &client,
            CONTROLLER,
            &updates,
            &GatewayScope::default(),
            at_once(4),
        )
        .await;
        check("policies", started, &state);

        let (client, state) = slow_apiserver(names.iter().map(|name| {
            (
                demo_path("networking.k8s.io/v1", "ingresses", name),
                json!({ "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
                    "metadata": { "namespace": "demo", "name": name } }),
            )
        }));
        let ingresses: Vec<IngressResult> = names
            .iter()
            .map(|name| IngressResult {
                namespace: "demo".into(),
                name: name.clone(),
                uid: None,
                problems: vec![],
            })
            .collect();
        let points = lb_points(&svc_with_ips(&["198.51.100.10"]));
        let started = tokio::time::Instant::now();
        write_ingress_status(&client, &ingresses, &[], &points, at_once(4)).await;
        check("ingresses", started, &state);
    }
}
