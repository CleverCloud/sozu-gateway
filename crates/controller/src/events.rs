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
//! **Off the reconcile path:** a tenant sets how many problems there are and
//! the apiserver how long each publication takes, so a pass only hands its
//! problems over and goes on to Sōzu. A task of its own publishes them, one
//! at a time and each under a deadline. It keeps the latest hand-over only: a
//! newer pass takes the place of one not yet published. At shutdown the task
//! stops where it is; the next start publishes every standing problem again.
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

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use k8s_openapi::api::core::v1::ObjectReference;
use kube::runtime::events::{Event, EventType, Recorder, Reporter};
use kube::Client;
use sozu_gw_builder::{BuildOutput, ListenerSetResult, Problem};
use tokio::sync::watch;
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

/// The longest one publication may take, connecting included. An apiserver
/// slower than this gives the turn to the next Event.
const PUBLICATION_DEADLINE: Duration = Duration::from_secs(5);

/// One problem on its owner: what one Event tells.
type Told = (Owner, Rendered);

/// The reconcile loop's side of the publisher: where a pass leaves its
/// problems.
pub struct ProblemEvents {
    latest: watch::Sender<ProblemMap>,
}

impl ProblemEvents {
    /// Start the publisher task. It ends when this handle is dropped.
    pub fn spawn(client: Client) -> Self {
        let (latest, handed_over) = watch::channel(ProblemMap::new());
        tokio::spawn(Publisher::new(client).run(handed_over));
        Self { latest }
    }

    /// Hand the problems of a pass to the publisher, in place of an earlier
    /// pass it has not taken yet. Never waits, whatever the publisher is
    /// doing. The ListenerSet refusals are answered apart from the build
    /// (`status::answer_listener_sets_then_scope`).
    pub fn hand_over(&self, out: &BuildOutput, listener_sets: &[ListenerSetResult]) {
        let mut problems = collect_problems(out);
        add_listener_set_problems(&mut problems, listener_sets);
        self.latest.send_replace(problems);
    }
}

/// The publisher task, with the memory of what it published (the spam
/// control).
struct Publisher {
    recorder: Recorder,
    /// The problems standing in the last pass taken.
    wanted: BTreeSet<Told>,
    /// Those of them already published.
    shown: BTreeSet<Told>,
    /// Those of them still to publish. A newer pass adds its new problems
    /// behind the ones already waiting, so an object whose problems change on
    /// every pass cannot keep the others from their turn.
    waiting: VecDeque<Told>,
}

impl Publisher {
    fn new(client: Client) -> Self {
        let reporter = Reporter {
            controller: "sozu-gateway-controller".into(),
            instance: None,
        };
        Self {
            recorder: Recorder::new(client, reporter),
            wanted: BTreeSet::new(),
            shown: BTreeSet::new(),
            waiting: VecDeque::new(),
        }
    }

    async fn run(mut self, mut latest: watch::Receiver<ProblemMap>) {
        while latest.changed().await.is_ok() {
            let problems = latest.borrow_and_update().clone();
            self.take_pass(problems);
            self.publish_waiting(&latest).await;
        }
    }

    /// Make `problems` the ones to tell: forget those that cleared, so they
    /// are told again if they come back, and queue the new ones.
    fn take_pass(&mut self, problems: ProblemMap) {
        self.wanted = problems
            .into_iter()
            .flat_map(|(owner, rendered)| {
                rendered
                    .into_iter()
                    .map(move |problem| (owner.clone(), problem))
            })
            .collect();
        self.shown.retain(|told| self.wanted.contains(told));
        self.waiting.retain(|told| self.wanted.contains(told));
        let queued: BTreeSet<&Told> = self.waiting.iter().collect();
        let new: Vec<Told> = self
            .wanted
            .iter()
            .filter(|told| !self.shown.contains(*told) && !queued.contains(told))
            .cloned()
            .collect();
        self.waiting.extend(new);
    }

    /// Publish a Warning Event for each problem waiting, until none is left, a
    /// newer pass was handed over or the controller stops.
    async fn publish_waiting(&mut self, latest: &watch::Receiver<ProblemMap>) {
        while !latest.has_changed().unwrap_or(true) {
            let Some(told) = self.waiting.pop_front() else {
                break;
            };
            if let Err(error) = self.publish(&told).await {
                let (owner, _) = &told;
                debug!(
                    kind = owner.kind,
                    namespace = %owner.namespace,
                    name = %owner.name,
                    error,
                    "failed to publish problem event (best-effort; needs events.k8s.io create/patch RBAC)"
                );
            }
            self.shown.insert(told);
        }
    }

    async fn publish(&self, (owner, (reason, note)): &Told) -> Result<(), String> {
        let event = Event {
            type_: EventType::Warning,
            reason: reason.clone(),
            note: Some(note.clone()),
            action: "Reconcile".into(),
            secondary: None,
        };
        let reference = owner.reference();
        let publication = self.recorder.publish(&event, &reference);
        match tokio::time::timeout(PUBLICATION_DEADLINE, publication).await {
            Ok(published) => published.map_err(|e| e.to_string()),
            Err(_) => Err(format!("no answer within {PUBLICATION_DEADLINE:?}")),
        }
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
    use http_body_util::BodyExt;
    use kube::client::Body;
    use sozu_gw_builder::{ClaimedName, IngressResult};
    use std::sync::Arc;
    use tokio::sync::mpsc;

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

    #[test]
    fn problem_free_objects_produce_no_entries() {
        let mut out = out_with_ingress_problem("demo/web");
        out.results[0].problems.clear();
        assert!(collect_problems(&out).is_empty());
    }

    /// An apiserver answering each Event request as `answer` says: a status, or
    /// `None` to hold it for good. Every request reaches the receiver as its
    /// method, the object it is about and its note, before it is answered.
    fn apiserver(
        answer: impl Fn(&Post) -> Option<u16> + Clone + Send + 'static,
    ) -> (Client, mpsc::UnboundedReceiver<Post>) {
        let (posted, posts) = mpsc::unbounded_channel();
        let service = tower::service_fn(move |request: http::Request<Body>| {
            let (answer, posted) = (answer.clone(), posted.clone());
            async move {
                let method = request.method().to_string();
                let body = request.into_body().collect().await.unwrap().to_bytes();
                let event: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let text = |value: &serde_json::Value| value.as_str().unwrap().to_string();
                let post = Post {
                    method,
                    name: text(&event["regarding"]["name"]),
                    note: text(&event["note"]),
                };
                let code = answer(&post);
                let _ = posted.send(post);
                let Some(code) = code else {
                    return std::future::pending().await;
                };
                let body = if code < 300 {
                    body.to_vec()
                } else {
                    serde_json::to_vec(&serde_json::json!({
                        "apiVersion": "v1", "kind": "Status", "status": "Failure",
                        "code": code, "reason": "Refused", "message": "refused"
                    }))
                    .unwrap()
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(code)
                        .body(Body::from(body))
                        .unwrap(),
                )
            }
        });
        (Client::new(service, "default"), posts)
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Post {
        method: String,
        name: String,
        note: String,
    }

    /// A build where each Ingress of `demo` misses the Services listed.
    fn missing(ingresses: &[(&str, &[&str])]) -> BuildOutput {
        let mut out = out_with_ingress_problem("unused");
        out.results = ingresses
            .iter()
            .map(|(name, services)| IngressResult {
                namespace: "demo".into(),
                name: name.to_string(),
                uid: Some(format!("{name}-uid")),
                problems: services
                    .iter()
                    .map(|service| Problem::ServiceNotFound {
                        service: service.to_string(),
                    })
                    .collect(),
            })
            .collect();
        out
    }

    /// Let the publisher finish everything it can do. The tests calling it run
    /// on a paused clock, which moves only once every task is idle.
    async fn settle() {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }

    fn drain(posts: &mut mpsc::UnboundedReceiver<Post>) -> Vec<String> {
        std::iter::from_fn(|| posts.try_recv().ok())
            .map(|post| format!("{}: {}", post.name, post.note))
            .collect()
    }

    /// The diff-not-flood contract: an unchanged problem set publishes nothing
    /// on the next pass, a new problem publishes itself alone, and one that
    /// comes back after clearing is told again.
    #[tokio::test(start_paused = true)]
    async fn only_new_problems_are_published() {
        let (client, mut posts) = apiserver(|_| Some(201));
        let events = ProblemEvents::spawn(client);
        let web = r#"web: backend Service "demo/a" not found"#;

        events.hand_over(&missing(&[("web", &["demo/a"])]), &[]);
        settle().await;
        assert_eq!(drain(&mut posts), [web]);

        events.hand_over(&missing(&[("web", &["demo/a"])]), &[]);
        settle().await;
        assert_eq!(drain(&mut posts), [""; 0]);

        events.hand_over(&missing(&[("api", &["demo/b"]), ("web", &["demo/a"])]), &[]);
        settle().await;
        assert_eq!(
            drain(&mut posts),
            [r#"api: backend Service "demo/b" not found"#]
        );

        events.hand_over(&missing(&[]), &[]);
        settle().await;
        events.hand_over(&missing(&[("web", &["demo/a"])]), &[]);
        settle().await;
        assert_eq!(drain(&mut posts), [web]);
    }

    /// An apiserver that never answers costs one deadline per Event, and the
    /// next one gets its turn.
    #[tokio::test(start_paused = true)]
    async fn a_held_publication_is_given_up() {
        let (client, mut posts) = apiserver(|post| (post.name != "api").then_some(201));
        let events = ProblemEvents::spawn(client);
        let started = tokio::time::Instant::now();
        events.hand_over(&missing(&[("api", &["demo/a"]), ("web", &["demo/a"])]), &[]);

        assert_eq!(posts.recv().await.unwrap().name, "api");
        assert_eq!(posts.recv().await.unwrap().name, "web");
        assert_eq!(started.elapsed(), PUBLICATION_DEADLINE);
    }

    /// Passes handed over while a publication is held cost nothing: only the
    /// latest is published, and the problems it no longer has are not.
    #[tokio::test(start_paused = true)]
    async fn a_newer_pass_takes_the_place_of_one_not_yet_published() {
        let (client, mut posts) = apiserver(|post| (post.name != "held").then_some(201));
        let events = ProblemEvents::spawn(client);
        events.hand_over(
            &missing(&[
                ("held", &["demo/a"]),
                ("old", &["demo/a"]),
                ("web", &["demo/a"]),
            ]),
            &[],
        );
        assert_eq!(posts.recv().await.unwrap().name, "held");
        for pass in 0..100 {
            let service = format!("demo/{pass}");
            events.hand_over(&missing(&[("a", &[&service]), ("web", &["demo/a"])]), &[]);
        }
        settle().await;
        assert_eq!(
            drain(&mut posts),
            [
                // Waiting since the first pass: ahead of what came later.
                r#"web: backend Service "demo/a" not found"#,
                r#"a: backend Service "demo/99" not found"#,
            ]
        );
    }

    /// Dropping the handle, as the loop does at shutdown, stops the publisher
    /// whatever is left to publish.
    #[tokio::test(start_paused = true)]
    async fn the_publisher_stops_with_the_reconcile_loop() {
        let (client, mut posts) = apiserver(|_| None);
        let events = ProblemEvents::spawn(client);
        events.hand_over(&missing(&[("api", &["demo/a"]), ("web", &["demo/a"])]), &[]);
        assert_eq!(posts.recv().await.unwrap().name, "api");
        drop(events);
        // The sender lives in the client, which the task owned.
        assert!(posts.recv().await.is_none(), "no other Event was tried");
    }
}
