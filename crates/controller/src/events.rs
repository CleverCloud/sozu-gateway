//! Kubernetes Events for reported problems.
//!
//! The builder's honesty rule reports every feature gap and broken reference
//! as a [`Problem`], but until now those only reached controller logs — which
//! the users who own the Ingress/Route usually cannot read. Events are the
//! self-service channel: `kubectl describe` on the object shows *why* it is
//! not (fully) served, in the owner's namespace, with no cluster access
//! needed.
//!
//! **Spam control:** a global reconcile re-derives every problem on every
//! pass (debounce, resync), so publishing unconditionally would flood etcd.
//! Problems are therefore diffed against the previous pass and only *new*
//! ones publish an Event; an unchanged problem set publishes nothing. (The
//! kube Recorder additionally aggregates identical events into series
//! server-side, but only within a short TTL — the diff is the primary
//! control.) A problem that clears and later reappears re-publishes: that is
//! a new occurrence, users should see it again.
//!
//! **Best-effort:** like status writes, a publish failure is logged and
//! swallowed — events can never break routing.
//!
//! Every problem an *object* owns is published on that object, whatever its
//! kind: the route kinds carry theirs on the route, which is why the owner's
//! kind travels in the build result instead of being a literal here.
//!
//! Every problem now has one: layer-4 routing is a TCPRoute or a UDPRoute, not
//! an entry in a cluster-global map with nobody to describe.

use std::collections::{BTreeMap, BTreeSet};

use k8s_openapi::api::core::v1::ObjectReference;
use kube::runtime::events::{Event, EventType, Recorder, Reporter};
use kube::Client;
use sozu_gw_builder::{BuildOutput, ListenerSetResult, Problem};
use tracing::debug;

const GW_API_VERSION: &str = "gateway.networking.k8s.io/v1";

/// A namespaced object that owns problems (Ingress, Gateway, a route or a
/// ListenerSet).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Owner {
    api_version: &'static str,
    kind: &'static str,
    namespace: String,
    name: String,
    /// The object's `metadata.uid`. `kubectl describe` looks an object's events
    /// up with a field selector that includes `involvedObject.uid`, so an Event
    /// published without it exists and is queryable by name yet never shows up
    /// where its owner would look. `None` only when the source object somehow
    /// carried no uid; the Event is still published, just without it.
    uid: Option<String>,
}

impl Owner {
    fn reference(&self) -> ObjectReference {
        ObjectReference {
            api_version: Some(self.api_version.to_string()),
            kind: Some(self.kind.to_string()),
            namespace: Some(self.namespace.clone()),
            name: Some(self.name.clone()),
            uid: self.uid.clone(),
            ..Default::default()
        }
    }
}

/// One problem, rendered for publication: (Event reason, human message).
type Rendered = (String, String);

/// The most an Event note may hold, in bytes. The apiserver refuses a longer
/// one, and a refused publication is remembered as seen like any other, so it
/// is never retried: a problem quoting a tenant-chosen string whole would be
/// lost for good. Notes are clipped on a character boundary instead.
const EVENT_NOTE_MAX: usize = 1024;

/// The most an Event's `reportingInstance` may hold, in bytes: the apiserver
/// refuses the whole Event past it.
const REPORTING_INSTANCE_MAX: usize = 128;

/// What an Event names as its reporting instance: the Pod's name, so that the
/// Events several replicas publish for one problem can be told apart. A longer
/// name keeps its end, where the replicas of a Deployment differ. Without a
/// name, the recorder repeats the controller's.
fn reporting_instance(pod_name: Option<&str>) -> Option<String> {
    let name = pod_name.filter(|name| !name.is_empty())?;
    let mut start = name.len().saturating_sub(REPORTING_INSTANCE_MAX);
    while !name.is_char_boundary(start) {
        start += 1;
    }
    Some(name[start..].to_string())
}

/// Publisher with the memory of the previous pass (the spam control).
pub struct ProblemEvents {
    recorder: Recorder,
    seen: BTreeMap<Owner, BTreeSet<Rendered>>,
}

impl ProblemEvents {
    pub fn new(client: Client, pod_name: Option<&str>) -> Self {
        let reporter = Reporter {
            controller: "sozu-gateway-controller".into(),
            instance: reporting_instance(pod_name),
        };
        Self {
            recorder: Recorder::new(client, reporter),
            seen: BTreeMap::new(),
        }
    }

    /// Publish a Warning Event for every problem that is new since the
    /// previous pass, then remember the current pass as the baseline. The
    /// ListenerSet refusals are answered apart from the build
    /// (`status::answer_listener_sets_then_scope`).
    pub async fn publish_new(&mut self, out: &BuildOutput, listener_sets: &[ListenerSetResult]) {
        let mut desired = collect_problems(out);
        add_listener_set_problems(&mut desired, listener_sets);
        for (owner, problems) in &desired {
            let previously = self.seen.get(owner);
            for (reason, note) in problems {
                if previously.is_some_and(|seen| seen.contains(&(reason.clone(), note.clone()))) {
                    continue;
                }
                let event = Event {
                    type_: EventType::Warning,
                    reason: reason.clone(),
                    note: Some(note.clone()),
                    action: "Reconcile".into(),
                    secondary: None,
                };
                if let Err(e) = self.recorder.publish(&event, &owner.reference()).await {
                    debug!(
                        kind = owner.kind,
                        namespace = %owner.namespace,
                        name = %owner.name,
                        error = %e,
                        "failed to publish problem event (best-effort; needs events.k8s.io create/patch RBAC)"
                    );
                }
            }
        }
        self.seen = desired;
    }
}

/// The problems to publish, by owner.
type ProblemMap = BTreeMap<Owner, BTreeSet<Rendered>>;

fn add_problems(map: &mut ProblemMap, owner: Owner, problems: &[Problem]) {
    if problems.is_empty() {
        return;
    }
    let rendered = problems.iter().map(|p| {
        let note = sozu_gw_builder::clip(&p.to_string(), EVENT_NOTE_MAX).into_owned();
        (p.reason().to_string(), note)
    });
    map.entry(owner).or_default().extend(rendered);
}

/// The desired (owner → problems) map for one build output. Pure, so the
/// diff-not-flood behaviour is testable without an apiserver.
fn collect_problems(out: &BuildOutput) -> ProblemMap {
    let mut map = ProblemMap::new();
    let mut add = |owner: Owner, problems: &[Problem]| add_problems(&mut map, owner, problems);

    for r in &out.results {
        add(
            Owner {
                api_version: "networking.k8s.io/v1",
                kind: "Ingress",
                namespace: r.namespace.clone(),
                name: r.name.clone(),
                uid: r.uid.clone(),
            },
            &r.problems,
        );
    }
    for gw in &out.gateways {
        add(
            Owner {
                api_version: GW_API_VERSION,
                kind: "Gateway",
                namespace: gw.namespace.clone(),
                name: gw.name.clone(),
                uid: gw.uid.clone(),
            },
            &gw.problems,
        );
    }
    for route in &out.routes {
        for parent in &route.parents {
            add(
                Owner {
                    api_version: GW_API_VERSION,
                    kind: route.kind.as_str(),
                    namespace: route.namespace.clone(),
                    name: route.name.clone(),
                    uid: route.uid.clone(),
                },
                &parent.problems,
            );
        }
    }
    map
}

/// Each refused ListenerSet's problem, on the ListenerSet.
fn add_listener_set_problems(map: &mut ProblemMap, listener_sets: &[ListenerSetResult]) {
    for ls in listener_sets {
        add_problems(
            map,
            Owner {
                api_version: GW_API_VERSION,
                kind: "ListenerSet",
                namespace: ls.namespace.clone(),
                name: ls.name.clone(),
                uid: ls.uid.clone(),
            },
            &ls.problems,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sozu_gw_builder::{ClaimedName, IngressResult};
    use std::sync::Arc;

    fn out_with_ingress_problem(service: &str) -> BuildOutput {
        BuildOutput {
            ir: Default::default(),
            results: vec![IngressResult {
                namespace: "demo".into(),
                name: "web".into(),
                uid: Some("11111111-2222-3333-4444-555555555555".into()),
                problems: vec![Problem::ServiceNotFound {
                    service: service.into(),
                }],
            }],
            gateway_classes: vec![],
            gateways: vec![],
            routes: vec![],
            backend_tls_policies: vec![],
            referenced_services: Default::default(),
        }
    }

    #[test]
    fn problems_map_onto_their_owning_object() {
        let map = collect_problems(&out_with_ingress_problem("demo/web"));
        assert_eq!(map.len(), 1);
        let (owner, problems) = map.first_key_value().expect("one owner");
        assert_eq!(owner.kind, "Ingress");
        assert_eq!(owner.namespace, "demo");
        let (reason, note) = problems.first().expect("one problem");
        assert_eq!(reason, "ServiceNotFound");
        assert!(note.contains("demo/web"), "the note carries the detail");
    }

    /// `kubectl describe` selects an object's events on `involvedObject.uid`
    /// as well as its name, so an Event published without the uid never shows
    /// up on the object it is about.
    #[test]
    fn event_reference_carries_the_object_uid() {
        let map = collect_problems(&out_with_ingress_problem("demo/web"));
        let (owner, _) = map.first_key_value().expect("one owner");
        let reference = owner.reference();

        assert_eq!(
            reference.uid.as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
        assert_eq!(reference.kind.as_deref(), Some("Ingress"));
        assert_eq!(
            reference.api_version.as_deref(),
            Some("networking.k8s.io/v1")
        );
        assert_eq!(reference.namespace.as_deref(), Some("demo"));
        assert_eq!(reference.name.as_deref(), Some("web"));
    }

    /// An object without a uid is unusual but must not stop the Event: the
    /// reference is published without it rather than dropped.
    #[test]
    fn missing_uid_still_publishes_a_reference() {
        let mut out = out_with_ingress_problem("demo/web");
        out.results[0].uid = None;
        let map = collect_problems(&out);
        let (owner, _) = map.first_key_value().expect("one owner");
        let reference = owner.reference();

        assert!(reference.uid.is_none());
        assert_eq!(reference.name.as_deref(), Some("web"));
    }

    /// An Ingress has no status conditions, so a certificate name it lost to
    /// an older object reaches its owner only as this Warning Event.
    #[test]
    fn a_claimed_certificate_name_is_an_event_on_the_losing_ingress() {
        let mut out = out_with_ingress_problem("demo/web");
        out.results[0].problems = vec![Problem::CertificateNameClaimed {
            secret: "attacker-tls".into(),
            listener: None,
            names: vec![ClaimedName {
                name: "api.example.com".into(),
                owner_kind: "Ingress",
                owner: "victim/web".into(),
            }],
        }];
        let map = collect_problems(&out);
        let (owner, problems) = map.first_key_value().expect("one owner");
        assert_eq!((owner.kind, owner.name.as_str()), ("Ingress", "web"));
        let (reason, note) = problems.first().expect("one problem");
        assert_eq!(reason, "CertificateNameClaimed");
        for detail in [
            "\"api.example.com\"",
            "Ingress victim/web",
            "\"attacker-tls\"",
        ] {
            assert!(note.contains(detail), "{note}");
        }
    }

    /// An Ingress to a `kubernetes.io/wss` port stays programmed; the
    /// Warning Event is the only place its owner learns that Sōzu sends
    /// cleartext HTTP/1.1 to it.
    #[test]
    fn an_ingress_to_a_wss_port_gets_a_warning_event() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let inputs = sozu_gw_builder::Inputs {
            ingresses: vec![object(serde_json::json!({
                "metadata": { "name": "ws", "namespace": "demo" },
                "spec": { "ingressClassName": "sozu", "rules": [{ "host": "ws.example.com",
                    "http": { "paths": [{ "path": "/", "pathType": "Prefix",
                        "backend": { "service": { "name": "ws", "port": { "number": 443 } } } }] } }] }
            }))],
            services: vec![object(serde_json::json!({
                "metadata": { "name": "ws", "namespace": "demo" },
                "spec": { "ports": [{ "port": 443, "appProtocol": "kubernetes.io/wss" }] }
            }))],
            ..Default::default()
        };
        let out = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
        assert_eq!(out.ir.frontends.len(), 1, "still programmed");
        let map = collect_problems(&out);
        let (owner, problems) = map.first_key_value().expect("one owner");
        assert_eq!(owner.kind, "Ingress");
        let reasons: Vec<&str> = problems.iter().map(|(r, _)| r.as_str()).collect();
        assert!(reasons.contains(&"UnsupportedAppProtocol"), "{problems:?}");
        let (_, note) = problems
            .iter()
            .find(|(r, _)| r == "UnsupportedAppProtocol")
            .unwrap();
        assert!(note.contains("cleartext HTTP/1.1"), "{note}");
    }

    /// An HTTPRoute to a `kubernetes.io/wss` port, which reads
    /// `ResolvedRefs: False` and stays programmed, gets the same Warning
    /// Event on the route.
    #[test]
    fn an_httproute_to_a_wss_port_gets_a_warning_event() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let inputs = sozu_gw_builder::Inputs {
            gateway_classes: vec![object(serde_json::json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))],
            gateways: vec![object(serde_json::json!({
                "metadata": { "name": "gw", "namespace": "demo" },
                "spec": { "gatewayClassName": "sozu",
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            }))],
            http_routes: vec![object(serde_json::json!({
                "metadata": { "name": "ws", "namespace": "demo" },
                "spec": { "parentRefs": [{ "name": "gw" }],
                    "rules": [{ "backendRefs": [{ "name": "ws", "port": 443 }] }] }
            }))],
            services: vec![object(serde_json::json!({
                "metadata": { "name": "ws", "namespace": "demo" },
                "spec": { "ports": [{ "port": 443, "appProtocol": "kubernetes.io/wss" }] }
            }))],
            ..Default::default()
        };
        let out = sozu_gw_builder::build(&sozu_gw_builder::BuildConfig::default(), &inputs);
        assert_eq!(out.ir.frontends.len(), 1, "still programmed");
        let map = collect_problems(&out);
        let (owner, problems) = map
            .iter()
            .find(|(owner, _)| owner.kind == "HTTPRoute")
            .expect("the route owns a problem");
        assert_eq!(owner.name, "ws");
        let (_, note) = problems
            .iter()
            .find(|(r, _)| r == "UnsupportedAppProtocol")
            .unwrap_or_else(|| panic!("{problems:?}"));
        assert!(note.contains("cleartext HTTP/1.1"), "{note}");
    }

    /// A refused ListenerSet is told on itself, by uid, so `kubectl describe`
    /// on it shows why; the Gateway it names is told only when it asked for
    /// ListenerSets.
    #[test]
    fn a_refused_listener_set_gets_a_warning_event() {
        fn object<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> Arc<T> {
            Arc::new(serde_json::from_value(v).unwrap())
        }
        let inputs = sozu_gw_builder::Inputs {
            gateway_classes: vec![object(serde_json::json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            }))],
            gateways: vec![object(serde_json::json!({
                "metadata": { "name": "gw", "namespace": "infra" },
                "spec": { "gatewayClassName": "sozu",
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            }))],
            listener_sets: vec![object(serde_json::json!({
                "metadata": { "name": "ls", "namespace": "infra", "uid": "ls-uid" },
                "spec": { "parentRef": { "name": "gw" },
                    "listeners": [{ "name": "a", "protocol": "HTTP", "port": 80 }] }
            }))],
            ..Default::default()
        };
        let cfg = sozu_gw_builder::BuildConfig::default();
        let out = sozu_gw_builder::build(&cfg, &inputs);
        let mut map = collect_problems(&out);
        add_listener_set_problems(
            &mut map,
            &sozu_gw_builder::build_listener_sets(&cfg, &inputs),
        );
        assert_eq!(map.len(), 1, "the Gateway asked for nothing: {map:?}");
        let (owner, problems) = map.first_key_value().unwrap();
        assert_eq!(
            (owner.kind, owner.name.as_str(), owner.uid.as_deref()),
            ("ListenerSet", "ls", Some("ls-uid"))
        );
        let (reason, note) = problems.first().unwrap();
        assert_eq!(reason, "ListenerSetNotAllowed");
        assert!(note.contains("Gateway infra/gw"), "{note}");
    }

    /// A note past the apiserver's 1024 bytes would be refused and, being
    /// remembered as seen, never published: it is clipped on a character
    /// boundary instead, the cut marked.
    #[test]
    fn an_oversized_note_is_clipped_to_what_the_apiserver_takes() {
        let mut out = out_with_ingress_problem("demo/web");
        out.results[0].problems = vec![Problem::ServiceNotFound {
            service: format!("demo/{}", "é".repeat(5_000)),
        }];
        let map = collect_problems(&out);
        let (_, problems) = map.first_key_value().unwrap();
        let (reason, note) = problems.first().unwrap();
        assert_eq!(reason, "ServiceNotFound");
        assert!(note.len() <= 1024, "{} bytes", note.len());
        assert!(note.ends_with('…'), "{note}");
        assert!(note.contains("demo/é"), "{note}");
    }

    /// Every replica publishes its own Event for a problem: the reporting
    /// instance is what tells which one did. Without a Pod name the Event is
    /// still valid, the controller's name standing in.
    #[tokio::test]
    async fn an_event_names_the_pod_that_published_it() {
        use http_body_util::BodyExt;
        use kube::client::Body;
        for (pod_name, instance) in [
            (Some("sozu-gateway-7c9-abcde"), "sozu-gateway-7c9-abcde"),
            (Some(""), "sozu-gateway-controller"),
            (None, "sozu-gateway-controller"),
        ] {
            let posted = Arc::new(std::sync::Mutex::new(Vec::new()));
            let sink = posted.clone();
            let service = tower::service_fn(move |request: http::Request<Body>| {
                let sink = sink.clone();
                async move {
                    assert_eq!(request.method(), http::Method::POST);
                    let bytes = request.into_body().collect().await.unwrap().to_bytes();
                    let event: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    sink.lock().unwrap().push(event);
                    Ok::<_, std::convert::Infallible>(
                        http::Response::builder()
                            .status(201)
                            .body(Body::from(bytes))
                            .unwrap(),
                    )
                }
            });
            let mut events = ProblemEvents::new(Client::new(service, "demo"), pod_name);
            events
                .publish_new(&out_with_ingress_problem("demo/web"), &[])
                .await;
            let posted = posted.lock().unwrap();
            assert_eq!(posted.len(), 1);
            assert_eq!(posted[0]["reportingController"], "sozu-gateway-controller");
            assert_eq!(posted[0]["reportingInstance"], instance);
        }
    }

    /// The apiserver refuses an Event whose reporting instance is over 128
    /// bytes, so a longer Pod name is cut, on its common head.
    #[test]
    fn a_long_pod_name_keeps_the_end_that_tells_replicas_apart() {
        let name = format!("{}-abcde", "g".repeat(200));
        let instance = reporting_instance(Some(&name)).unwrap();
        assert_eq!(instance.len(), 128);
        assert!(instance.ends_with("g-abcde"), "{instance}");
        let instance = reporting_instance(Some(&"é€".repeat(60))).unwrap();
        assert!(instance.len() <= 128, "{} bytes", instance.len());
    }

    #[test]
    fn problem_free_objects_produce_no_entries() {
        let mut out = out_with_ingress_problem("demo/web");
        out.results[0].problems.clear();
        assert!(collect_problems(&out).is_empty());
    }

    /// The diff-not-flood contract: an unchanged problem set must publish
    /// nothing on the next pass; a new problem must publish exactly itself.
    /// Exercised through the pure map + the `seen` baseline the way
    /// `publish_new` consumes them.
    #[test]
    fn only_new_problems_survive_the_baseline_diff() {
        let pass1 = collect_problems(&out_with_ingress_problem("demo/web"));
        // Same problems next pass: everything is filtered by the baseline.
        let pass2 = collect_problems(&out_with_ingress_problem("demo/web"));
        for (owner, problems) in &pass2 {
            let seen = pass1.get(owner).expect("same owner");
            assert!(problems.iter().all(|p| seen.contains(p)));
        }
        // A different problem is new against the same baseline.
        let pass3 = collect_problems(&out_with_ingress_problem("demo/other"));
        let (owner, problems) = pass3.first_key_value().expect("one owner");
        let seen = pass1.get(owner).expect("same owner");
        assert!(problems.iter().any(|p| !seen.contains(p)));
    }
}
