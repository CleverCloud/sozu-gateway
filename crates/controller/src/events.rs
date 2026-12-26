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
//! What an object has to tell is therefore diffed against what was already
//! published, and an unchanged problem set publishes nothing. A problem that
//! clears and later reappears re-publishes: that is a new occurrence, users
//! should see it again.
//!
//! **One Event per object and reason**, its note listing the distinct details
//! of the pass, and a new Event when that note changes. The new one is
//! needed because the apiserver refuses to change the note of an Event; it is
//! also why kube's `Recorder` is not used: it tells Events apart without their
//! note, so for minutes it would publish a second problem of one reason as a
//! repeat of the first, with the first one's text. The Events already there
//! expire on their own, the newest says what still stands.
//!
//! **Off the reconcile path:** a tenant sets how many problems there are and
//! the apiserver how long each publication takes, so a pass only hands its
//! problems over and goes on to Sōzu. A task of its own publishes them, one
//! at a time and each under a deadline. It keeps the latest hand-over only: a
//! newer pass takes the place of one not yet published. At shutdown the task
//! stops where it is; the next start publishes every standing problem again.
//!
//! **Best-effort, not fire-and-forget:** a publish failure never reaches
//! routing, but a problem counts as shown only once the apiserver took its
//! Event. One it refused, or left unanswered, waits for a later pass (the
//! resync brings one on a quiet cluster), and what one pass spends on refusals
//! is bounded: a missing RBAC grant costs a few requests per pass, not one per
//! problem.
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
use k8s_openapi::api::events::v1::Event;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use k8s_openapi::jiff::Timestamp;
use kube::api::PostParams;
use kube::{Api, Client};
use sozu_gw_builder::{BuildOutput, ListenerSetResult, Problem};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::status::{more_suffix, share_out};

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

/// Who the Events say they come from.
const REPORTER: &str = "sozu-gateway-controller";

/// The most an object name may hold, an Event's included, in bytes.
const OBJECT_NAME_MAX: usize = 253;

/// One problem, rendered for publication: (Event reason, human message).
type Rendered = (String, String);

/// The most an Event note may hold, in bytes. The apiserver refuses a longer
/// one, on every retry alike: a problem quoting a tenant-chosen string whole
/// would never be shown. Details are clipped on a character boundary instead.
const EVENT_NOTE_MAX: usize = 1024;

/// The longest one publication may take, connecting included. An apiserver
/// slower than this gives the turn to the next Event.
const PUBLICATION_DEADLINE: Duration = Duration::from_secs(5);

/// After this many failures in one namespace, the rest of its Events wait for
/// a later pass: a quota or a deletion refuses them all, and other namespaces
/// have theirs to publish.
const FAILURES_PER_NAMESPACE: usize = 3;

/// After this many failures with no success in between, the whole pass ends.
/// More than [`FAILURES_PER_NAMESPACE`] allows a few namespaces together, so
/// that it takes an apiserver failing across namespaces, not one namespace.
const FAILURES_IN_A_ROW: usize = 10;

/// What one Event is about: an object and a reason.
type Subject = (Owner, String);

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
    client: Client,
    /// The note of each subject in the last pass taken.
    wanted: BTreeMap<Subject, String>,
    /// The last note the apiserver accepted for each of them.
    shown: BTreeMap<Subject, String>,
    /// Those with a note to publish, not tried yet. A newer pass adds its own
    /// behind the ones already waiting, so an object whose problems change on
    /// every pass cannot keep the others from their turn.
    waiting: VecDeque<Subject>,
    /// Those of them that failed, or that an earlier pass put off with the
    /// failures of their namespace: tried in turn with `waiting`,
    /// longest-waiting first, so neither the ones that never go through nor
    /// new ones on every pass can hide the others.
    retry: VecDeque<Subject>,
    /// The next publication is the turn of `retry`. Kept from pass to pass: one
    /// may be cut short after a single publication.
    retry_next: bool,
    /// Publication is failing and has been reported: set by the first failure,
    /// cleared once nothing is left to publish.
    failing: bool,
}

impl Publisher {
    fn new(client: Client) -> Self {
        Self {
            client,
            wanted: BTreeMap::new(),
            shown: BTreeMap::new(),
            waiting: VecDeque::new(),
            retry: VecDeque::new(),
            retry_next: false,
            failing: false,
        }
    }

    async fn run(mut self, mut latest: watch::Receiver<ProblemMap>) {
        while latest.changed().await.is_ok() {
            let problems = latest.borrow_and_update().clone();
            self.take_pass(problems);
            self.publish_waiting(&latest).await;
        }
    }

    /// Make `problems` the ones to tell: forget the subjects that cleared, so
    /// they are told again if they come back, and queue those whose note is not
    /// the one shown.
    fn take_pass(&mut self, problems: ProblemMap) {
        self.wanted = notes(problems);
        let Self {
            wanted,
            shown,
            waiting,
            retry,
            ..
        } = self;
        shown.retain(|subject, _| wanted.contains_key(subject));
        let due = |subject: &Subject| {
            wanted
                .get(subject)
                .is_some_and(|note| shown.get(subject) != Some(note))
        };
        waiting.retain(due);
        retry.retain(due);
        let queued: BTreeSet<&Subject> = waiting.iter().chain(&*retry).collect();
        let new: Vec<Subject> = wanted
            .keys()
            .filter(|subject| due(subject) && !queued.contains(subject))
            .cloned()
            .collect();
        waiting.extend(new);
    }

    /// Publish a Warning Event for each subject waiting and, every other time,
    /// for one to retry, each once, until none is left, too many failed, a
    /// newer pass was handed over or the controller stops.
    async fn publish_waiting(&mut self, latest: &watch::Receiver<ProblemMap>) {
        let mut retries = self.retry.len();
        let mut failures: BTreeMap<String, usize> = BTreeMap::new();
        let mut in_a_row = 0;
        // Behind the ones put off when the pass ends, which got no try.
        let mut failed = Vec::new();
        while in_a_row < FAILURES_IN_A_ROW && !latest.has_changed().unwrap_or(true) {
            let retrying = retries > 0 && (self.retry_next || self.waiting.is_empty());
            let next = if retrying {
                retries -= 1;
                self.retry.pop_front()
            } else {
                self.waiting.pop_front()
            };
            let Some(subject) = next else {
                break;
            };
            let namespace = &subject.0.namespace;
            if failures.get(namespace).copied().unwrap_or(0) >= FAILURES_PER_NAMESPACE {
                self.retry.push_back(subject);
                continue;
            }
            // Every subject queued is wanted: `take_pass` sees to it.
            let Some(note) = self.wanted.get(&subject).cloned() else {
                continue;
            };
            self.retry_next = !retrying;
            match self.publish(&subject, &note).await {
                Ok(()) => {
                    in_a_row = 0;
                    self.shown.insert(subject, note);
                }
                Err(error) => {
                    in_a_row += 1;
                    *failures.entry(namespace.clone()).or_default() += 1;
                    self.report_failure(&subject.0, &error);
                    failed.push(subject);
                }
            }
        }
        self.retry.extend(failed);
        if self.failing && self.waiting.is_empty() && self.retry.is_empty() {
            self.failing = false;
            info!("no problem Event is waiting to be published any more");
        }
    }

    /// Once per streak at `warn`: the owners of the objects are left without a
    /// signal, but the same failure on every pass is no news.
    fn report_failure(&mut self, owner: &Owner, error: &str) {
        let Owner {
            kind,
            namespace,
            name,
            ..
        } = owner;
        if self.failing {
            debug!(kind, %namespace, %name, error, "failed to publish a problem Event");
            return;
        }
        self.failing = true;
        warn!(
            kind,
            %namespace,
            %name,
            error,
            "failed to publish a problem Event (needs create on events.k8s.io); it is \
             retried on later passes, and further failures are logged at debug until every Event \
             went through"
        );
    }

    async fn publish(&self, (owner, reason): &Subject, note: &str) -> Result<(), String> {
        let events: Api<Event> = Api::namespaced(self.client.clone(), &owner.namespace);
        let event = event(owner, reason, note);
        let params = PostParams::default();
        let creation = events.create(&params, &event);
        match tokio::time::timeout(PUBLICATION_DEADLINE, creation).await {
            Ok(created) => created.map(drop).map_err(|e| e.to_string()),
            Err(_) => Err(format!("no answer within {PUBLICATION_DEADLINE:?}")),
        }
    }
}

/// The Warning Event telling `note` on `owner`.
fn event(owner: &Owner, reason: &str, note: &str) -> Event {
    let now = Timestamp::now();
    // Unique as client-go makes it, by the time in hexadecimal. The object's
    // name can take the whole length by itself, and a cut one must not end on
    // a separator: `.` starts the next label. Such a name is ASCII; `get`
    // rather than a slice all the same.
    let suffix = format!(".{:x}", now.as_nanosecond());
    let object = owner
        .name
        .get(..OBJECT_NAME_MAX - suffix.len())
        .unwrap_or(&owner.name)
        .trim_end_matches(['.', '-']);
    Event {
        metadata: ObjectMeta {
            namespace: Some(owner.namespace.clone()),
            name: Some(format!("{object}{suffix}")),
            ..Default::default()
        },
        action: Some("Reconcile".into()),
        event_time: Some(MicroTime(now)),
        note: Some(note.to_string()),
        reason: Some(reason.to_string()),
        regarding: Some(owner.reference()),
        reporting_controller: Some(REPORTER.into()),
        reporting_instance: Some(REPORTER.into()),
        type_: Some("Warning".into()),
        ..Default::default()
    }
}

/// The note of each (object, reason) having something to tell.
fn notes(problems: ProblemMap) -> BTreeMap<Subject, String> {
    let mut notes = BTreeMap::new();
    for (owner, rendered) in problems {
        let mut by_reason: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (reason, detail) in rendered {
            by_reason.entry(reason).or_default().push(detail);
        }
        for (reason, details) in by_reason {
            notes.insert((owner.clone(), reason), list_note(details));
        }
    }
    notes
}

/// `details` as one note within [`EVENT_NOTE_MAX`]: as many as fit whole, at
/// least five sharing the room when they are long, the others counted. The
/// caller sorts them, so an unchanged list is an unchanged note.
fn list_note(mut details: Vec<String>) -> String {
    const AT_LEAST: usize = 5;
    let all = details.len();
    let mut whole = 0;
    let mut length = 0;
    for detail in &details {
        // Two bytes separate a detail from the next.
        length += detail.len() + if whole > 0 { 2 } else { 0 };
        if length + more_suffix(all - whole - 1).len() > EVENT_NOTE_MAX {
            break;
        }
        whole += 1;
    }
    details.truncate(whole.max(AT_LEAST));
    let suffix = more_suffix(all - details.len());
    share_out(&details, &suffix, EVENT_NOTE_MAX)
}

/// The problems to publish, by owner.
type ProblemMap = BTreeMap<Owner, BTreeSet<Rendered>>;

fn add_problems(map: &mut ProblemMap, owner: Owner, problems: &[Problem]) {
    if problems.is_empty() {
        return;
    }
    let rendered = problems
        .iter()
        .map(|p| (p.reason().to_string(), p.to_string()));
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
    use std::sync::atomic::{AtomicBool, Ordering};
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

    /// A note past the apiserver's 1024 bytes would be refused on every pass:
    /// long details are clipped on a character boundary instead, the cuts
    /// marked, each keeping its head.
    #[test]
    fn an_oversized_note_is_clipped_to_what_the_apiserver_takes() {
        for count in [1, 2, 5, 40] {
            let services: Vec<String> = (0..count)
                .map(|n| format!("demo/{n:02}{}", "é".repeat(5_000)))
                .collect();
            let services: Vec<&str> = services.iter().map(String::as_str).collect();
            let notes = notes(collect_problems(&missing(&[("web", &services)])));
            let ((_, reason), note) = notes.first_key_value().unwrap();
            assert_eq!((notes.len(), reason.as_str()), (1, "ServiceNotFound"));
            assert!(note.len() <= 1024, "{} bytes", note.len());
            let shown = count.min(5);
            assert_eq!(note.matches('…').count(), shown, "{note}");
            for n in 0..shown {
                assert!(note.contains(&format!("demo/{n:02}é")), "{note}");
            }
            assert_eq!(note.ends_with(" (+35 more)"), count == 40, "{note}");
        }
    }

    /// Short details are listed as long as they fit whole, the rest counted.
    #[test]
    fn a_note_lists_the_details_that_fit_and_counts_the_others() {
        let services: Vec<String> = (0..2_000).map(|n| format!("demo/{n:04}")).collect();
        let services: Vec<&str> = services.iter().map(String::as_str).collect();
        let note = |count: usize| {
            notes(collect_problems(&missing(&[("web", &services[..count])])))
                .into_values()
                .next()
                .unwrap()
        };
        let ten = note(10);
        assert_eq!(ten.matches("not found").count(), 10, "{ten}");
        assert!(!ten.contains("more"), "{ten}");

        let many = note(2_000);
        let listed = many.matches("not found").count();
        assert!(many.len() <= 1024 && listed > 10, "{many}");
        assert!(!many.contains('…'), "{many}");
        assert!(
            many.ends_with(&format!(" (+{} more)", 2_000 - listed)),
            "{many}"
        );
    }

    /// An object name can take the 253 bytes an Event's name has: cut, and not
    /// on a separator, which would make the name invalid.
    #[test]
    fn an_event_name_fits_whatever_the_object_name() {
        for name in [
            "w".repeat(253),
            format!("{}w", "w-.".repeat(84)),
            "w".into(),
        ] {
            let map = notes(collect_problems(&missing(&[(&name, &["demo/a"])])));
            let ((owner, reason), note) = map.first_key_value().unwrap();
            let event_name = event(owner, reason, note).metadata.name.unwrap();
            assert!(event_name.len() <= 253, "{event_name}");
            let (object, _) = event_name.rsplit_once('.').unwrap();
            assert!(
                object.ends_with('w') && name.starts_with(object),
                "{object}"
            );
        }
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

    /// Two problems of one reason make one Event naming both, never a repeat of
    /// the first one's text; when the list changes a new Event tells the new
    /// list, without the problem that was fixed.
    #[tokio::test(start_paused = true)]
    async fn problems_of_one_reason_share_an_event_that_follows_their_list() {
        let (client, mut posts) = apiserver(|_| Some(201));
        let events = ProblemEvents::spawn(client);
        for (services, expected) in [
            (
                &["demo/api", "demo/web", "demo/api"] as &[&str],
                r#"backend Service "demo/api" not found; backend Service "demo/web" not found"#,
            ),
            (&["demo/web"], r#"backend Service "demo/web" not found"#),
            (&["demo/typo"], r#"backend Service "demo/typo" not found"#),
        ] {
            for posted in [true, false] {
                events.hand_over(&missing(&[("ing", services)]), &[]);
                settle().await;
                let post = posts.try_recv().ok();
                assert_eq!(post.is_some(), posted, "{services:?}");
                if let Some(post) = post {
                    assert_eq!(
                        (post.method.as_str(), post.note.as_str()),
                        ("POST", expected)
                    );
                }
                assert!(posts.try_recv().is_err(), "one Event: {services:?}");
            }
        }
    }

    /// The Event carries what the apiserver requires of an `events.k8s.io` one
    /// and what `kubectl describe` looks it up by.
    #[test]
    fn a_problem_event_is_a_complete_warning() {
        let map = notes(collect_problems(&missing(&[("web", &["demo/a"])])));
        let ((owner, reason), note) = map.first_key_value().unwrap();
        let event = serde_json::to_value(event(owner, reason, note)).unwrap();
        for (field, expected) in [
            ("/type", "Warning"),
            ("/reason", "ServiceNotFound"),
            ("/action", "Reconcile"),
            ("/note", r#"backend Service "demo/a" not found"#),
            ("/metadata/namespace", "demo"),
            ("/regarding/kind", "Ingress"),
            ("/regarding/uid", "web-uid"),
            ("/reportingController", "sozu-gateway-controller"),
            ("/reportingInstance", "sozu-gateway-controller"),
        ] {
            assert_eq!(event.pointer(field).unwrap(), expected, "{field}");
        }
        assert!(event["eventTime"].is_string());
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

    /// An Event counts as shown once the apiserver accepted it, and only then:
    /// a refused or unanswered one is tried again by the next pass, whose
    /// problems are the same, and by none after it went through.
    #[tokio::test(start_paused = true)]
    async fn a_failed_event_is_retried_by_a_later_pass() {
        for failure in [Some(403), Some(422), Some(429), Some(500), Some(503), None] {
            let healthy = Arc::new(AtomicBool::new(false));
            let up = healthy.clone();
            let (client, mut posts) = apiserver(move |_| {
                if up.load(Ordering::SeqCst) {
                    Some(201)
                } else {
                    failure
                }
            });
            let events = ProblemEvents::spawn(client);
            let mut pass = async |expected: usize| {
                events.hand_over(&missing(&[("web", &["demo/a"])]), &[]);
                settle().await;
                assert_eq!(drain(&mut posts).len(), expected, "{failure:?}");
            };
            pass(1).await;
            pass(1).await;
            healthy.store(true, Ordering::SeqCst);
            pass(1).await;
            pass(0).await;
        }
    }

    /// Refusals are bounded per pass, and neither the objects of the same
    /// namespace that can be told nor those of the others stay behind the ones
    /// that cannot.
    #[tokio::test(start_paused = true)]
    async fn refused_events_neither_flood_nor_hide_the_others() {
        let (client, mut posts) = apiserver(|post| {
            Some(if post.name.starts_with("bad") {
                403
            } else {
                201
            })
        });
        let events = ProblemEvents::spawn(client);
        let names: Vec<String> = (0..20).map(|n| format!("bad-{n:02}")).collect();
        let mut ingresses: Vec<(&str, &[&str])> = names
            .iter()
            .map(|name| (name.as_str(), &["demo/a"] as &[&str]))
            .collect();
        ingresses.push(("good", &["demo/a"]));
        let mut out = missing(&ingresses);
        out.results
            .extend(missing(&[("other", &["demo/a"])]).results);
        out.results.last_mut().unwrap().namespace = "other".into();

        let mut names_of_pass = async || {
            events.hand_over(&out, &[]);
            settle().await;
            std::iter::from_fn(|| posts.try_recv().ok())
                .map(|post| post.name)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names_of_pass().await,
            ["bad-00", "bad-01", "bad-02", "other"]
        );
        assert_eq!(names_of_pass().await, ["bad-03", "bad-04", "bad-05"]);
        let mut later = Vec::new();
        for _ in 0..6 {
            later.extend(names_of_pass().await);
        }
        assert!(later.contains(&"good".to_string()), "{later:?}");
    }

    /// An Event that failed gets another turn however many new problems fail in
    /// the namespaces around it, enough to end every pass.
    #[tokio::test(start_paused = true)]
    async fn new_problems_that_fail_do_not_starve_a_retry() {
        let up = Arc::new(AtomicBool::new(false));
        let healthy = up.clone();
        let (client, mut posts) = apiserver(move |post| {
            let taken = post.name == "victim" && healthy.load(Ordering::SeqCst);
            Some(if taken { 201 } else { 503 })
        });
        let events = ProblemEvents::spawn(client);
        let mut victim_tries = async |refusing: &[String]| {
            let mut out = missing(&[("victim", &["demo/a"])]);
            for namespace in 0..6 {
                for name in refusing {
                    let mut result = missing(&[(name, &["demo/a"])]).results.remove(0);
                    result.namespace = format!("team-{namespace}");
                    out.results.push(result);
                }
            }
            events.hand_over(&out, &[]);
            settle().await;
            let posted: Vec<String> = std::iter::from_fn(|| posts.try_recv().ok())
                .map(|post| post.name)
                .collect();
            assert!(posted.len() <= FAILURES_IN_A_ROW + 1, "{posted:?}");
            posted.iter().filter(|name| *name == "victim").count()
        };
        assert_eq!(victim_tries(&[]).await, 1, "refused once");
        up.store(true, Ordering::SeqCst);
        // Every pass brings names the previous one did not have.
        let mut tries = 0;
        for pass in 0..5 {
            let names: Vec<String> = (0..3).map(|n| format!("new-{pass}-{n}")).collect();
            tries += victim_tries(&names).await;
        }
        assert_eq!(tries, 1, "taken at its next try");
    }

    /// Neither does a new problem on every pass, when each pass is superseded
    /// before its second publication.
    #[tokio::test(start_paused = true)]
    async fn passes_cut_short_do_not_starve_a_retry() {
        let (client, mut posts) = apiserver(|_| None);
        let events = ProblemEvents::spawn(client);
        let mut tried = Vec::new();
        for pass in 0..6 {
            // The previous publication is still held: this pass cuts its own.
            let new = format!("new-{pass}");
            let mut ingresses: Vec<(&str, &[&str])> = vec![("victim", &["demo/a"])];
            if pass > 0 {
                ingresses.push((&new, &["demo/a"]));
            }
            events.hand_over(&missing(&ingresses), &[]);
            tried.push(posts.recv().await.unwrap().name);
        }
        assert!(
            tried[1..].contains(&"victim".to_string()),
            "never retried: {tried:?}"
        );
    }

    /// An apiserver refusing everything ends the pass after a few attempts,
    /// however many namespaces have something to tell.
    #[tokio::test(start_paused = true)]
    async fn an_apiserver_refusing_every_event_ends_the_pass_early() {
        let (client, mut posts) = apiserver(|_| Some(503));
        let events = ProblemEvents::spawn(client);
        let mut out = missing(&[]);
        for n in 0..50 {
            let mut result = missing(&[("web", &["demo/a"])]).results.remove(0);
            result.namespace = format!("team-{n:02}");
            out.results.push(result);
        }
        events.hand_over(&out, &[]);
        settle().await;
        assert_eq!(drain(&mut posts).len(), FAILURES_IN_A_ROW);
    }

    /// The first failure opens a streak, the only one reported at `warn`; it
    /// lasts until everything went through, not until one Event did.
    #[tokio::test(start_paused = true)]
    async fn a_streak_of_failures_lasts_until_everything_went_through() {
        let up = Arc::new(std::sync::Mutex::new(Vec::<&str>::new()));
        let taken = up.clone();
        let (client, _posts) = apiserver(move |post| {
            let taken = taken.lock().unwrap().contains(&post.name.as_str());
            Some(if taken { 201 } else { 503 })
        });
        let (_latest, no_newer_pass) = watch::channel(ProblemMap::new());
        let mut publisher = Publisher::new(client);
        let mut failing_with = async |healthy: &[&'static str], out: BuildOutput| {
            *up.lock().unwrap() = healthy.to_vec();
            publisher.take_pass(collect_problems(&out));
            publisher.publish_waiting(&no_newer_pass).await;
            publisher.failing
        };
        let both = || missing(&[("api", &["demo/a"]), ("web", &["demo/a"])]);
        assert!(!failing_with(&[], missing(&[])).await);
        assert!(failing_with(&[], both()).await);
        assert!(failing_with(&["api"], both()).await);
        assert!(!failing_with(&["api", "web"], both()).await);
        assert!(failing_with(&[], missing(&[("web", &["demo/b"])])).await);
        // The problem cleared before it could be told: nothing is left.
        assert!(!failing_with(&[], missing(&[])).await);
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
