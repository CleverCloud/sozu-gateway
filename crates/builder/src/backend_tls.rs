//! `BackendTLSPolicy`, failed closed.
//!
//! A policy asks the Gateway to open TLS, verified against its CA and
//! hostname, to the Service ports it targets (GEP-1897). Sōzu 2.3.7 cannot:
//! `AddBackend` carries an address and a cluster no TLS setting (sozu#1218),
//! so every backend is dialled in cleartext. Serving such a port anyway sends
//! cleartext where its owner asked for verified TLS, which the policy forbids
//! outright ("MUST NOT fall back to unencrypted (plaintext) connections …
//! the client MUST receive an HTTP 5xx error response"), and which was
//! measured: requests behind a policy reached a TLS backend in plaintext and
//! came back `400`.
//!
//! So the cluster of such a port keeps its frontends and loses its backends:
//! Sōzu answers each request `503` itself, the 5xx the policy asks for, from
//! the data plane. The frontends stay, rather than being dropped like those
//! of a backendRef that does not resolve, so that no other rule (`/` for
//! `/api`) answers the requests in their place.
//!
//! Which ports: every TCP port a target names (`sectionName`, a port name)
//! or, without one, every TCP port of the Service; a policy applies to TCP
//! traffic only. A port is closed when an HTTP(S) frontend, Ingress,
//! HTTPRoute or GRPCRoute, proxies to it: those are the connections the
//! Gateway opens. Closing goes by cluster: each cluster such a frontend names
//! is emptied. A GRPCRoute reaches a port that does not declare
//! `kubernetes.io/h2c` through a cluster of its own over the same pods, the
//! port's `.h2c` variant (`gateway::grpc::cluster_variant`), found by its
//! port (`gateway::grpc::port_cluster`); the port's own cluster is closed only
//! when an Ingress or HTTPRoute (or a GRPCRoute to an h2c port) names it. A
//! TCPRoute forwards the client's bytes, TLS included, and terminates
//! nothing, so a port that only layer-4 routes reach is left alone. A
//! single-backendRef TCPRoute shares the port's own cluster whatever the
//! route kind, though, so it loses its backends too when that cluster is
//! closed, and is told. A weighted TCPRoute or UDPRoute rule forwards through a
//! cluster of its own instead, which pools the endpoints of its Service ports
//! and is no port's cluster: no HTTP(S) frontend shares it, so a policy never
//! closes it, and the rule keeps forwarding, untold, as on a port only
//! layer-4 routes reach. A UDP port is never closed: a policy covers none, and
//! a UDPRoute resolves its Service's UDP entry, a cluster of its own.
//!
//! Every policy closes what it targets, whatever its status: a valid one
//! cannot be honoured, an invalid one must fail, and a conflicted one's
//! target is closed by the policy that wins it. A target that covers no TCP
//! port (a UDP port, or a `sectionName` naming no port) attaches to nothing
//! and closes nothing.
//!
//! Status goes on `status.ancestors`, one entry per Gateway, the ancestor
//! GEP-713 recommends: each Gateway whose routes reach a port the policy
//! closes, and, for a target that attaches to nothing, each Gateway whose
//! routes reach its Service at all (a weighted layer-4 rule's through any
//! reference with a positive weight, [`L4Carrier::port_clusters`]), so that
//! the reason it attaches to nothing is said where it matters. `Accepted` is
//! never `True`. An Ingress has no Gateway to name: its own report is a
//! Warning Event.
//!
//! The policy is read (its CA references resolved) only when it has an
//! ancestor, since only its status reads it, and each ConfigMap it names is
//! parsed once per build however many references name it: a tenant controls
//! how many policies and references there are, and the reconcile loop that
//! rebuilds on every EndpointSlice change is shared.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use k8s_openapi::api::core::v1::ConfigMap;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use serde::Serialize;
use sozu_gw_gateway_api::backendtlspolicy::{
    BackendTlsPolicySpec, BackendTlsPolicyValidationCaCertificateRefs,
};
use sozu_gw_gateway_api::BackendTlsPolicy;
use sozu_gw_ir as ir;

use crate::gateway::{grpc, L4Carrier};
use crate::{
    meta_nn, obj_uid, owner_claim, port_cluster_id, port_protocol, FrontendSource, Index,
    IngressResult, Inputs, Listed, Problem, RouteKind, RouteParentResult, RouteResult,
    SourcedFrontend, APP_PROTOCOL_WSS,
};

/// The ConfigMap key a `caCertificateRefs` entry must hold, as GEP-1897 names
/// it, under `data` or `binaryData`. The only key the controller keeps of a
/// ConfigMap.
pub const CA_CERTIFICATE_KEY: &str = "ca.crt";

/// The status of one `BackendTLSPolicy`, for its `status.ancestors`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BackendTlsPolicyResult {
    pub namespace: String,
    pub name: String,
    /// `metadata.uid` of the policy (see `IngressResult::uid`).
    pub uid: Option<String>,
    /// One per Gateway the policy concerns (see the module documentation),
    /// sorted. Empty when it concerns none.
    pub ancestors: Vec<PolicyAncestorResult>,
}

/// The policy's status towards one Gateway. `Accepted` is always `False`:
/// nothing this controller programs can honour a policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PolicyAncestorResult {
    pub gateway_namespace: String,
    pub gateway_name: String,
    /// `NoValidCACertificate`, `Invalid`, `Conflicted` or `TargetNotFound`.
    pub accepted_reason: &'static str,
    pub accepted_message: String,
    pub resolved_refs: bool,
    /// `ResolvedRefs`, `InvalidKind` or `InvalidCACertificateRef`.
    pub resolved_refs_reason: &'static str,
    pub resolved_refs_message: String,
}

/// Whether `policy` names the ConfigMap `namespace/name` as a CA: what makes a
/// change to that ConfigMap worth a rebuild.
pub fn policy_names_config_map(policy: &BackendTlsPolicy, namespace: &str, name: &str) -> bool {
    policy.metadata.namespace.as_deref().unwrap_or("default") == namespace
        && ca_refs(&policy.spec)
            .iter()
            .any(|r| is_config_map(r) && r.name == name)
}

fn ca_refs(spec: &BackendTlsPolicySpec) -> &[BackendTlsPolicyValidationCaCertificateRefs] {
    spec.validation
        .ca_certificate_refs
        .as_deref()
        .unwrap_or(&[])
}

fn is_config_map(r: &BackendTlsPolicyValidationCaCertificateRefs) -> bool {
    r.group.is_empty() && r.kind == "ConfigMap"
}

/// A condition's reason and message.
type Reason = (&'static str, String);
/// `ResolvedRefs`: status, reason and message.
type Resolution = (bool, &'static str, String);

/// How a targetRef attaches to its Service's ports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attach {
    /// To the TCP ports it covers. `mixed` when it covers others too, which
    /// it leaves alone: GEP-1897 applies a policy to TCP traffic only, and
    /// asks for a warning then.
    Tcp { mixed: bool },
    /// To nothing: every port it covers is UDP (or SCTP). GEP-1897 makes
    /// that `Accepted: False` / `Invalid`.
    NonTcp,
    /// To nothing: its `sectionName` names no port of the Service, and
    /// GEP-713 says such a policy must fail to attach.
    NoSuchSection,
}

/// One targetRef to a Service, and who wins it.
struct Target {
    service: String,
    /// A port name; `None` targets every port.
    section: Option<String>,
    /// `namespace/name` of an older policy holding the same target, which
    /// takes precedence over this one.
    lost_to: Option<String>,
    /// `None` while the Service is not in the cache: no route reaches it.
    attach: Option<Attach>,
}

impl Target {
    fn describe(&self) -> String {
        match &self.section {
            Some(section) => format!("Service {:?} sectionName {section:?}", self.service),
            None => format!("Service {:?}", self.service),
        }
    }
}

/// One policy, its targets resolved; its CA references are read only if it
/// has an ancestor.
struct Policy<'a> {
    namespace: String,
    name: String,
    uid: Option<String>,
    spec: &'a BackendTlsPolicySpec,
    targets: Vec<Target>,
}

impl Policy<'_> {
    fn key(&self) -> String {
        format!("{}/{}", self.namespace, self.name)
    }
}

/// One Service port a policy closes (its cluster's id is the key it is held
/// under), and the (policy, target) pairs closing it, oldest policy first.
struct Closed {
    /// `namespace/name` of the Service.
    service: String,
    port: i32,
    by: Vec<(usize, usize)>,
}

/// What one Gateway's routes reach of a policy's targets.
#[derive(Debug, Default, Clone)]
struct Reach {
    /// Targets whose ports, closed, the Gateway's routes reach.
    closed: BTreeSet<usize>,
    /// Targets that attach to nothing, whose Service the routes reach.
    stray: BTreeSet<usize>,
}

const CLOSED: &str = "the Service ports it targets that this Gateway's routes reach are \
                      programmed with no backends, so Sōzu answers their requests 503 instead of \
                      sending them in cleartext";

/// What a ConfigMap a policy names as its CA holds, read once per build.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CaBundle {
    /// Not in the cache.
    Missing,
    /// No `ca.crt` key, under `data` or `binaryData`.
    NoKey,
    /// A `ca.crt` that is no CA bundle, and why.
    Refused(String),
    Usable,
}

/// Every ConfigMap the policies name, by namespace then name.
type CaBundles = BTreeMap<String, BTreeMap<String, CaBundle>>;

/// Read, once each, the ConfigMaps `policies` name as their CA: one pass over
/// the cached ConfigMaps, whose cost is bounded by the size of those named,
/// never by how many references name them.
fn read_ca_bundles<'p>(
    policies: impl Iterator<Item = &'p Policy<'p>>,
    config_maps: &[Arc<ConfigMap>],
) -> CaBundles {
    let mut bundles = CaBundles::new();
    for policy in policies {
        for r in ca_refs(policy.spec).iter().filter(|r| is_config_map(r)) {
            bundles
                .entry(policy.namespace.clone())
                .or_default()
                .entry(r.name.clone())
                .or_insert(CaBundle::Missing);
        }
    }
    if bundles.is_empty() {
        return bundles;
    }
    for config_map in config_maps {
        let namespace = config_map
            .metadata
            .namespace
            .as_deref()
            .unwrap_or("default");
        let name = config_map.metadata.name.as_deref().unwrap_or_default();
        let Some(slot) = bundles.get_mut(namespace).and_then(|n| n.get_mut(name)) else {
            continue;
        };
        *slot = match ca_bundle_bytes(config_map) {
            None => CaBundle::NoKey,
            Some(bundle) => match ca_bundle_refusal(bundle) {
                Some(why) => CaBundle::Refused(why),
                None => CaBundle::Usable,
            },
        };
    }
    bundles
}

/// A ConfigMap's `ca.crt`, from `data` or, decoded, from `binaryData`:
/// GEP-1897 names the key, not the field, and the apiserver refuses a key
/// present in both.
fn ca_bundle_bytes(config_map: &ConfigMap) -> Option<&[u8]> {
    let text = config_map
        .data
        .as_ref()
        .and_then(|d| d.get(CA_CERTIFICATE_KEY))
        .map(|bundle| bundle.as_bytes());
    text.or_else(|| {
        config_map
            .binary_data
            .as_ref()
            .and_then(|d| d.get(CA_CERTIFICATE_KEY))
            .map(|bundle| bundle.0.as_slice())
    })
}

/// Why a `caCertificateRefs` entry is unusable, with the `ResolvedRefs`
/// reason GEP-1897 assigns it, or `None` when it holds a CA bundle.
fn ca_ref_refusal(
    namespace: &str,
    r: &BackendTlsPolicyValidationCaCertificateRefs,
    bundles: &CaBundles,
) -> Option<Reason> {
    if !is_config_map(r) {
        return Some((
            "InvalidKind",
            format!(
                "caCertificateRefs entry {:?} is a {:?} of group {:?}; only a core ConfigMap is \
                 supported",
                r.name, r.kind, r.group
            ),
        ));
    }
    let bundle = bundles
        .get(namespace)
        .and_then(|n| n.get(&r.name))
        .unwrap_or(&CaBundle::Missing);
    let why = match bundle {
        CaBundle::Usable => return None,
        CaBundle::Missing => format!("ConfigMap {namespace}/{} not found", r.name),
        CaBundle::NoKey => format!(
            "ConfigMap {namespace}/{} has no {CA_CERTIFICATE_KEY} key",
            r.name
        ),
        CaBundle::Refused(why) => format!(
            "ConfigMap {namespace}/{} {CA_CERTIFICATE_KEY} {why}",
            r.name
        ),
    };
    Some(("InvalidCACertificateRef", why))
}

#[cfg(test)]
thread_local! {
    /// How many CA bundles this thread parsed: what the memoisation bounds.
    static BUNDLE_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The most a `ca.crt` refusal takes, in bytes: enough to tell what is wrong.
/// The bundle is tenant input of up to about 1 MiB, and the refusal goes into
/// a condition message, which the apiserver refuses past 32768 bytes, the
/// policy's whole status patch with it, retried on every pass.
const CA_REFUSAL_BUDGET: usize = 300;

/// Why a `ca.crt` value is no CA bundle: no PEM certificate, or one that does
/// not decode or parse as X.509. Its content is never checked further (expiry,
/// CA flag): it is never used.
fn ca_bundle_refusal(bundle: &[u8]) -> Option<String> {
    #[cfg(test)]
    BUNDLE_PARSES.with(|n| n.set(n.get() + 1));
    let mut certificates = 0;
    for (i, der) in CertificateDer::pem_slice_iter(bundle).enumerate() {
        let why = match der {
            Err(e) => format!("is not valid PEM ({})", pem_refusal(&e)),
            Ok(der) => match sozu_command_lib::certificate::parse_x509(&der) {
                Err(e) => format!("certificate #{} is not valid X.509 ({e})", i + 1),
                Ok(_) => {
                    certificates += 1;
                    continue;
                }
            },
        };
        return Some(crate::clip(&why, CA_REFUSAL_BUDGET).into_owned());
    }
    (certificates == 0).then(|| "holds no PEM certificate".to_string())
}

/// A PEM error, quoting at most a few dozen of the bytes it is about: the
/// parser's own text prints the offending line or label whole, as a list of
/// byte values, four bytes of message per byte of input.
fn pem_refusal(e: &rustls::pki_types::pem::Error) -> String {
    use rustls::pki_types::pem::Error;
    let quote = |bytes: &[u8]| {
        const QUOTED: usize = 64;
        // Three bytes past the quote: a longer input then always exceeds
        // it, so the cut is marked, and a character the slice splits lies
        // beyond the cut.
        let head = String::from_utf8_lossy(&bytes[..bytes.len().min(QUOTED + 3)]);
        format!("{:?}", crate::clip(&head, QUOTED))
    };
    match e {
        Error::IllegalSectionStart { line } => {
            format!("BEGIN line {} does not end in five dashes", quote(line))
        }
        Error::MissingSectionEnd { end_marker } => {
            format!("section {} has no END line", quote(end_marker))
        }
        other => other.to_string(),
    }
}

/// What a policy says of itself: whether its references resolve, and whether
/// it is invalid whatever it targets.
fn read_policy(policy: &Policy, bundles: &CaBundles) -> (Option<Reason>, Resolution) {
    let spec = policy.spec;
    let refs = ca_refs(spec);
    let well_known = spec
        .validation
        .well_known_ca_certificates
        .as_deref()
        .filter(|v| !v.is_empty());
    let refusals: Vec<Reason> = refs
        .iter()
        .filter_map(|r| ca_ref_refusal(&policy.namespace, r, bundles))
        .collect();
    let resolved_refs = match refusals.first() {
        None => (
            true,
            "ResolvedRefs",
            if refs.is_empty() {
                "No caCertificateRefs to resolve".to_string()
            } else {
                "All caCertificateRefs resolved".to_string()
            },
        ),
        Some((reason, _)) => (
            false,
            *reason,
            refusals
                .iter()
                .map(|(_, message)| message.as_str())
                .collect::<Vec<_>>()
                .join("; "),
        ),
    };
    let invalid = if !refs.is_empty() && refusals.len() == refs.len() {
        Some((
            "NoValidCACertificate",
            "no caCertificateRefs entry is usable (see ResolvedRefs)".to_string(),
        ))
    } else if refs.is_empty() == well_known.is_none() {
        // Both or neither: the standard channel's CEL refuses either, so
        // only an object that bypassed it gets here.
        Some((
            "Invalid",
            "validation must set exactly one of caCertificateRefs and wellKnownCACertificates"
                .to_string(),
        ))
    } else {
        well_known.map(|value| {
            (
                "Invalid",
                format!(
                    "wellKnownCACertificates {value:?} is not supported: Sōzu cannot open TLS \
                     to a backend"
                ),
            )
        })
    };
    (invalid, resolved_refs)
}

/// The `Accepted` reason and message a policy reads towards a Gateway whose
/// routes reach `reach` of its targets.
///
/// A valid policy reads `Invalid` too: it cannot be honoured, and the
/// specification's one precedent for a policy the implementation cannot
/// carry out (`wellKnownCACertificates` unsupported) is `Invalid`. The
/// message says which.
fn accepted(policy: &Policy, reach: &Reach, invalid: Option<&Reason>) -> Reason {
    let mut notes: Vec<String> = Vec::new();
    for &t in &reach.stray {
        let target = &policy.targets[t];
        match target.attach {
            Some(Attach::NonTcp) => notes.push(format!(
                "targetRef {} covers no TCP port, so it attaches to nothing",
                target.describe()
            )),
            Some(Attach::NoSuchSection) => notes.push(format!(
                "targetRef {} names no port of the Service, so it attaches to nothing",
                target.describe()
            )),
            Some(Attach::Tcp { .. }) | None => {}
        }
    }
    for &t in &reach.closed {
        let target = &policy.targets[t];
        if target.attach == Some(Attach::Tcp { mixed: true }) {
            notes.push(format!(
                "warning: targetRef {} also covers UDP ports, which it leaves alone",
                target.describe()
            ));
        }
    }
    let (reason, mut message) = if let Some(invalid) = invalid {
        invalid.clone()
    } else if !reach.closed.is_empty() {
        let lost: BTreeSet<&str> = reach
            .closed
            .iter()
            .filter_map(|&t| policy.targets[t].lost_to.as_deref())
            .collect();
        if lost.is_empty() {
            (
                "Invalid",
                "Sōzu cannot open TLS to a backend, so this policy cannot be honoured".to_string(),
            )
        } else {
            (
                "Conflicted",
                format!(
                    "BackendTLSPolicy {} targets the same Service port and takes precedence \
                     (older, or first by namespace/name)",
                    lost.into_iter().collect::<Vec<_>>().join(", ")
                ),
            )
        }
    } else if reach
        .stray
        .iter()
        .any(|&t| policy.targets[t].attach == Some(Attach::NonTcp))
    {
        (
            "Invalid",
            "a BackendTLSPolicy applies to TCP traffic only".to_string(),
        )
    } else {
        (
            "TargetNotFound",
            "a sectionName names no port of its Service".to_string(),
        )
    };
    for note in notes {
        message.push_str("; ");
        message.push_str(&note);
    }
    if !reach.closed.is_empty() {
        message.push_str("; ");
        message.push_str(CLOSED);
    }
    (reason, message)
}

/// A backend this route can no longer reach, in the reason GEP-1911 gives a
/// backend whose protocol the implementation cannot speak — as for a
/// `kubernetes.io/wss` port.
fn fail_resolved_refs(parent: &mut RouteParentResult) {
    if parent.resolved_refs {
        parent.resolved_refs_reason = "UnsupportedProtocol";
    }
    parent.resolved_refs = false;
}

/// Drop a `kubernetes.io/wss` report, which says its port is still sent
/// cleartext (HTTP/1.1, or HTTP/2 from a GRPCRoute), where a closing report
/// of the same port contradicts it
/// — unless `still_open(name, port)`: the wss report names the backendRef
/// alone, and one route may reach Services of that name in two namespaces,
/// one closed and one not.
fn supersede_wss(problems: &mut Vec<Problem>, still_open: impl Fn(&str, i32) -> bool) {
    let closed: BTreeSet<(&str, i32)> = problems
        .iter()
        .filter_map(|p| match p {
            Problem::BackendTlsPolicyUnsupported { service, port, .. } => {
                Some((service.rsplit('/').next().unwrap_or_default(), *port))
            }
            _ => None,
        })
        .collect();
    if closed.is_empty() {
        return;
    }
    let superseded: Vec<bool> = problems
        .iter()
        .map(|p| {
            matches!(p, Problem::UnsupportedAppProtocol { service, port, .. }
                | Problem::UnsupportedGrpcAppProtocol { service, port, .. }
                if closed.contains(&(service.as_str(), *port)) && !still_open(service, *port))
        })
        .collect();
    let mut superseded = superseded.into_iter();
    problems.retain(|_| !superseded.next().unwrap_or(false));
}

/// Cluster id -> (Service name, port number) of every `kubernetes.io/wss`
/// port in the cache: which open cluster a wss report may stand for.
fn wss_port_clusters(index: &Index) -> BTreeMap<String, (String, i32)> {
    let mut out = BTreeMap::new();
    for ((namespace, name), service) in &index.services {
        let ports = service
            .spec
            .as_ref()
            .and_then(|s| s.ports.as_deref())
            .unwrap_or_default();
        for port in ports
            .iter()
            .filter(|p| p.app_protocol.as_deref() == Some(APP_PROTOCOL_WSS))
        {
            out.insert(
                port_cluster_id(namespace, name, ports, port),
                (name.clone(), port.port),
            );
        }
    }
    out
}

/// Close every Service port a `BackendTLSPolicy` targets that an HTTP(S)
/// frontend proxies to, tell every route and Ingress reaching it, and work out
/// each policy's status. See the module documentation.
///
/// Runs once routes are arbitrated, as `settle_health_checks` does, for the
/// same reason: the frontends that lost their route key, or a layer-4 socket,
/// open no connection.
#[allow(clippy::too_many_arguments)]
pub(crate) fn settle_backend_tls_policies(
    inputs: &Inputs,
    index: &Index,
    backends: &mut BTreeMap<String, ir::Backend>,
    frontends: &[SourcedFrontend],
    folded: &[SourcedFrontend],
    l4: &[L4Carrier],
    results: &mut [IngressResult],
    routes: &mut [RouteResult],
) -> Vec<BackendTlsPolicyResult> {
    if inputs.backend_tls_policies.is_empty() {
        return Vec::new();
    }

    // Oldest first (`creationTimestamp`, then `namespace/name`), the
    // precedence GEP-1897 sets between policies holding one target.
    let mut sorted: Vec<_> = inputs.backend_tls_policies.iter().collect();
    sorted.sort_by_cached_key(|p| {
        let (namespace, name) = meta_nn(&p.metadata.namespace, &p.metadata.name);
        owner_claim(&namespace, &name, &p.metadata)
    });
    let mut holders: BTreeMap<(String, String, Option<String>), String> = BTreeMap::new();
    let mut policies: Vec<Policy> = Vec::with_capacity(sorted.len());
    for object in sorted {
        let (namespace, name) = meta_nn(&object.metadata.namespace, &object.metadata.name);
        let key = format!("{namespace}/{name}");
        let mut targets = Vec::new();
        for target in &object.spec.target_refs {
            // A Service, the one kind a route connects to. Anything else is
            // nothing this controller dials.
            if !(target.group.is_empty() && target.kind == "Service") {
                continue;
            }
            let section = target.section_name.clone().filter(|s| !s.is_empty());
            let holder = holders
                .entry((namespace.clone(), target.name.clone(), section.clone()))
                .or_insert_with(|| key.clone());
            targets.push(Target {
                service: target.name.clone(),
                section,
                lost_to: (*holder != key).then(|| holder.clone()),
                attach: None,
            });
        }
        policies.push(Policy {
            namespace,
            name,
            uid: obj_uid(&object.metadata),
            spec: &object.spec,
            targets,
        });
    }

    // Cluster id -> the Service port it is and the (policy, target) pairs
    // closing it; and cluster id -> the targets that attach to nothing on
    // that cluster's Service.
    let mut closers: BTreeMap<String, Closed> = BTreeMap::new();
    let mut strays: BTreeMap<String, Vec<(usize, usize)>> = BTreeMap::new();
    for (p, policy) in policies.iter_mut().enumerate() {
        let namespace = &policy.namespace;
        for (t, target) in policy.targets.iter_mut().enumerate() {
            let Some(service) = index
                .services
                .get(&(namespace.clone(), target.service.clone()))
            else {
                continue;
            };
            let service_ports = service
                .spec
                .as_ref()
                .and_then(|s| s.ports.as_deref())
                .unwrap_or_default();
            let covered: Vec<_> = service_ports
                .iter()
                .filter(|port| {
                    target
                        .section
                        .as_ref()
                        .is_none_or(|section| port.name.as_ref() == Some(section))
                })
                .collect();
            let tcp: Vec<_> = covered
                .iter()
                .copied()
                .filter(|port| port_protocol(port) == "TCP")
                .collect();
            let attach = if covered.is_empty() && target.section.is_some() {
                Attach::NoSuchSection
            } else if tcp.is_empty() {
                Attach::NonTcp
            } else {
                Attach::Tcp {
                    mixed: tcp.len() < covered.len(),
                }
            };
            target.attach = Some(attach);
            if let Attach::Tcp { .. } = attach {
                for port in tcp {
                    let cluster_id =
                        port_cluster_id(namespace, &target.service, service_ports, port);
                    closers
                        .entry(cluster_id)
                        .or_insert_with(|| Closed {
                            service: format!("{namespace}/{}", target.service),
                            port: port.port,
                            by: Vec::new(),
                        })
                        .by
                        .push((p, t));
                }
            } else {
                for port in service_ports {
                    strays
                        .entry(port_cluster_id(
                            namespace,
                            &target.service,
                            service_ports,
                            port,
                        ))
                        .or_default()
                        .push((p, t));
                }
            }
        }
    }

    let mut ingress_at: BTreeMap<(String, String), usize> = BTreeMap::new();
    for (i, r) in results.iter().enumerate() {
        ingress_at
            .entry((r.namespace.clone(), r.name.clone()))
            .or_insert(i);
    }
    // Keyed by kind too: an HTTPRoute and a GRPCRoute may share a name.
    let mut route_at: BTreeMap<(RouteKind, String, String), usize> = BTreeMap::new();
    for (i, r) in routes.iter().enumerate() {
        if matches!(r.kind, RouteKind::HttpRoute | RouteKind::GrpcRoute) {
            route_at
                .entry((r.kind, r.namespace.clone(), r.name.clone()))
                .or_insert(i);
        }
    }

    let problem = |closed: &Closed, layer4: bool| Problem::BackendTlsPolicyUnsupported {
        // `by` is never empty: an entry is made by its first closer.
        policy: closed
            .by
            .first()
            .and_then(|&(oldest, _)| policies.get(oldest))
            .map(Policy::key)
            .unwrap_or_default(),
        service: closed.service.clone(),
        port: closed.port,
        layer4,
    };
    // Per policy: Gateway -> what its routes reach of the policy's targets.
    let mut reached: Vec<BTreeMap<(String, String), Reach>> = vec![BTreeMap::new(); policies.len()];
    let mut reach = |by: &[(usize, usize)], gateway: (&str, &str), closed: bool| {
        for &(p, t) in by {
            let entry = reached[p]
                .entry((gateway.0.to_string(), gateway.1.to_string()))
                .or_default();
            if closed {
                entry.closed.insert(t);
            } else {
                entry.stray.insert(t);
            }
        }
    };
    // The clusters closed, as frontends name them: a port's own, or the
    // `.h2c` variant a GRPCRoute reaches it through, each looked up in
    // `closers` by its port (`grpc::port_cluster`), never indexed.
    let mut shut: BTreeSet<String> = BTreeSet::new();
    // (route, parent) -> the Service ports its frontends reach that stay
    // open, by port cluster id.
    let mut open: BTreeMap<(usize, usize), BTreeSet<&str>> = BTreeMap::new();
    let mut listed: BTreeMap<&FrontendSource, Listed> = BTreeMap::new();
    // The kept frontends and the identical ones folded into them: Sōzu holds
    // one route for both, and its connections are each owner's. A redirect
    // opens none.
    for sf in frontends
        .iter()
        .chain(folded)
        .filter(|sf| sf.frontend.filters.redirect.is_none())
    {
        let Some(cluster_id) = sf.frontend.cluster_id.as_deref() else {
            continue;
        };
        // The Service port a GRPCRoute's `.h2c` variant stands for: the
        // maps here are keyed by port, and the variant is closed with it.
        let port_cluster = grpc::port_cluster(cluster_id);
        let closed = closers.get(port_cluster);
        if closed.is_some() {
            shut.insert(cluster_id.to_string());
        }
        match &sf.source {
            FrontendSource::Ingress { namespace, name } => {
                let Some(closed) = closed else {
                    continue;
                };
                if let Some(&i) = ingress_at.get(&(namespace.clone(), name.clone())) {
                    listed
                        .entry(&sf.source)
                        .or_default()
                        .push_once(&mut results[i].problems, problem(closed, false));
                }
            }
            FrontendSource::Route {
                kind,
                namespace,
                name,
                gateway_namespace,
                gateway_name,
                section_name,
                port,
            } => {
                let gateway = (gateway_namespace.as_str(), gateway_name.as_str());
                if let Some(closed) = closed {
                    reach(closed.by.as_slice(), gateway, true);
                }
                if let Some(stray) = strays.get(port_cluster) {
                    reach(stray.as_slice(), gateway, false);
                }
                let Some(&i) = route_at.get(&(*kind, namespace.clone(), name.clone())) else {
                    continue;
                };
                let Some(pi) = routes[i].parents.iter().position(|p| {
                    &p.gateway_namespace == gateway_namespace
                        && &p.gateway_name == gateway_name
                        && &p.section_name == section_name
                        && &p.port == port
                }) else {
                    continue;
                };
                if let Some(closed) = closed {
                    let parent = &mut routes[i].parents[pi];
                    listed
                        .entry(&sf.source)
                        .or_default()
                        .push_once(&mut parent.problems, problem(closed, false));
                    fail_resolved_refs(parent);
                } else {
                    open.entry((i, pi)).or_default().insert(port_cluster);
                }
            }
        }
    }
    // That table's copies of the reports are not needed past its loop.
    drop(listed);
    // Layer 4: a carrier is closed only through the very cluster an HTTP(S)
    // frontend above shut, which a single-backendRef route shares with it; a
    // weighted rule's cluster is its own, never shut, and keeps forwarding.
    // Either reports a stray target on any Service port it reaches.
    let mut listed: BTreeMap<(usize, usize), Listed> = BTreeMap::new();
    for carrier in l4 {
        let Some(parent) = routes
            .get(carrier.route)
            .and_then(|route| route.parents.get(carrier.parent))
        else {
            continue;
        };
        let gateway = (
            parent.gateway_namespace.clone(),
            parent.gateway_name.clone(),
        );
        let gateway = (gateway.0.as_str(), gateway.1.as_str());
        let closed = closers
            .get(&carrier.cluster_id)
            .filter(|_| shut.contains(&carrier.cluster_id));
        if let Some(closed) = closed {
            reach(closed.by.as_slice(), gateway, true);
            if let Some(parent) = routes
                .get_mut(carrier.route)
                .and_then(|route| route.parents.get_mut(carrier.parent))
            {
                listed
                    .entry((carrier.route, carrier.parent))
                    .or_default()
                    .push_once(&mut parent.problems, problem(closed, true));
                fail_resolved_refs(parent);
            }
        }
        for port_cluster in &carrier.port_clusters {
            if let Some(stray) = strays.get(port_cluster) {
                reach(stray.as_slice(), gateway, false);
            }
        }
    }
    drop(listed);
    backends.retain(|_, backend| !shut.contains(&backend.cluster_id));

    // An Ingress reaches Services of its own namespace only, so a wss report
    // by the name and port of a closed one stands for that port alone.
    for result in results.iter_mut() {
        supersede_wss(&mut result.problems, |_, _| false);
    }
    // A route's backendRefs may name Services of one name in two namespaces:
    // the report then stands for a port that stays open too, if the route
    // reaches one by that name and number.
    let mut wss: Option<BTreeMap<String, (String, i32)>> = None;
    for (i, route) in routes.iter_mut().enumerate() {
        for (pi, parent) in route.parents.iter_mut().enumerate() {
            let open = open.get(&(i, pi));
            let both = parent.problems.iter().any(|p| {
                matches!(
                    p,
                    Problem::UnsupportedAppProtocol { .. }
                        | Problem::UnsupportedGrpcAppProtocol { .. }
                )
            }) && parent
                .problems
                .iter()
                .any(|p| matches!(p, Problem::BackendTlsPolicyUnsupported { .. }));
            if !both {
                continue;
            }
            // Built once, for the rare route that has both reports.
            let wss = wss.get_or_insert_with(|| wss_port_clusters(index));
            supersede_wss(&mut parent.problems, |name, port| {
                open.is_some_and(|open| {
                    open.iter().any(|cluster_id| {
                        wss.get(*cluster_id)
                            .is_some_and(|(n, p)| n == name && *p == port)
                    })
                })
            });
        }
    }

    let bundles = read_ca_bundles(
        policies
            .iter()
            .zip(&reached)
            .filter(|(_, reached)| !reached.is_empty())
            .map(|(policy, _)| policy),
        &inputs.config_maps,
    );
    let mut out: Vec<BackendTlsPolicyResult> = policies
        .iter()
        .zip(reached)
        .map(|(policy, reached)| {
            let read = (!reached.is_empty()).then(|| read_policy(policy, &bundles));
            BackendTlsPolicyResult {
                namespace: policy.namespace.clone(),
                name: policy.name.clone(),
                uid: policy.uid.clone(),
                ancestors: reached
                    .into_iter()
                    .filter_map(|((gateway_namespace, gateway_name), reach)| {
                        let (invalid, resolution) = read.as_ref()?;
                        let (accepted_reason, accepted_message) =
                            accepted(policy, &reach, invalid.as_ref());
                        let (resolved_refs, resolved_refs_reason, resolved_refs_message) =
                            resolution.clone();
                        Some(PolicyAncestorResult {
                            gateway_namespace,
                            gateway_name,
                            accepted_reason,
                            accepted_message,
                            resolved_refs,
                            resolved_refs_reason,
                            resolved_refs_message,
                        })
                    })
                    .collect(),
            }
        })
        .collect();
    out.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const CERT: &str = include_str!("../tests/fixtures/cert_a.pem");

    #[test]
    fn a_ca_bundle_needs_one_pem_certificate_that_parses() {
        assert_eq!(ca_bundle_refusal(CERT.as_bytes()), None);
        assert_eq!(ca_bundle_refusal(format!("{CERT}{CERT}").as_bytes()), None);
        assert_eq!(
            ca_bundle_refusal(b""),
            Some("holds no PEM certificate".to_string())
        );
        assert_eq!(
            ca_bundle_refusal(b"not a certificate"),
            Some("holds no PEM certificate".to_string())
        );
        // `binaryData` bytes need not be UTF-8; they are judged all the same.
        assert_eq!(
            ca_bundle_refusal(b"\xff\xfe\x00"),
            Some("holds no PEM certificate".to_string())
        );
        let garbage = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        assert!(ca_bundle_refusal(garbage)
            .is_some_and(|why| why.starts_with("certificate #1 is not valid X.509")));
        let broken = b"-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n";
        assert!(ca_bundle_refusal(broken).is_some_and(|why| why.starts_with("is not valid PEM")));
    }

    #[test]
    fn a_ca_bundle_refusal_stays_short_whatever_the_bundle() {
        // The PEM parser's error carries the offending line, or section
        // label, whole, and prints it as a list of byte values: a ConfigMap
        // of about 1 MiB made a status message of about 4 MB.
        let long = "A".repeat(100_000);
        let cases = [
            format!("-----BEGIN {long}"),
            format!("-----BEGIN {long}-----\nAAAA\n"),
            format!("-----BEGIN {}", "é".repeat(50_000)),
        ];
        for bundle in cases {
            let why = ca_bundle_refusal(bundle.as_bytes()).expect("refused");
            assert!(why.len() <= 300, "{} bytes", why.len());
            assert!(why.starts_with("is not valid PEM ("), "{why}");
            assert!(why.contains('…'), "the cut is marked: {why}");
        }
        // Short enough, nothing is cut, and the label reads as text.
        assert_eq!(
            ca_bundle_refusal(b"-----BEGIN CERTIFICATE-----\nAAAA\n"),
            Some("is not valid PEM (section \"CERTIFICATE\" has no END line)".to_string())
        );
        assert_eq!(
            ca_bundle_refusal(b"-----BEGIN CERTIFICATE\nAAAA\n"),
            Some(
                "is not valid PEM (BEGIN line \"-----BEGIN CERTIFICATE\" does not end in five \
                 dashes)"
                    .to_string()
            )
        );
    }

    fn from_json<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
        serde_json::from_value(v).expect("valid k8s object json")
    }

    /// `policies` policies, each naming the same ConfigMap `refs` times, on a
    /// Service an HTTPRoute reaches when `routed`; and how many CA bundles a
    /// build of them parses.
    fn bundle_parses(policies: usize, refs: usize, routed: bool) -> (usize, crate::BuildOutput) {
        use serde_json::json;
        let bundle: String = std::iter::repeat_n(CERT, 64).collect();
        let ca_refs: Vec<_> = (0..refs)
            .map(|_| json!({ "group": "", "kind": "ConfigMap", "name": "ca" }))
            .collect();
        let inputs = Inputs {
            gateway_classes: vec![Arc::new(from_json(json!({
                "metadata": { "name": "sozu" },
                "spec": { "controllerName": "sozu.io/gateway-controller" }
            })))],
            gateways: vec![Arc::new(from_json(json!({
                "metadata": { "name": "gw", "namespace": "demo" },
                "spec": { "gatewayClassName": "sozu",
                    "listeners": [{ "name": "http", "protocol": "HTTP", "port": 80 }] }
            })))],
            http_routes: if routed {
                vec![Arc::new(from_json(json!({
                    "metadata": { "name": "web", "namespace": "demo" },
                    "spec": { "parentRefs": [{ "name": "gw" }],
                        "hostnames": ["web.example.com"],
                        "rules": [{ "backendRefs": [{ "name": "tls-backend", "port": 443 }] }] }
                })))]
            } else {
                vec![]
            },
            services: vec![Arc::new(from_json(json!({
                "metadata": { "name": "tls-backend", "namespace": "demo" },
                "spec": { "ports": [{ "name": "https", "port": 443, "targetPort": 8443 }] }
            })))],
            endpointslices: vec![Arc::new(from_json(json!({
                "metadata": { "name": "tls-backend-1", "namespace": "demo",
                    "labels": { "kubernetes.io/service-name": "tls-backend" } },
                "addressType": "IPv4",
                "ports": [{ "name": "https", "port": 8443 }],
                "endpoints": [{ "addresses": ["10.244.0.20"], "conditions": { "ready": true } }]
            })))],
            backend_tls_policies: (0..policies)
                .map(|i| {
                    Arc::new(from_json(json!({
                        "metadata": { "name": format!("btls-{i:04}"), "namespace": "demo" },
                        "spec": {
                            "targetRefs": [{ "group": "", "kind": "Service", "name": "tls-backend" }],
                            "validation": { "hostname": "tls-backend.example.com",
                                "caCertificateRefs": ca_refs.clone() } }
                    })))
                })
                .collect(),
            config_maps: vec![Arc::new(from_json(json!({
                "metadata": { "name": "ca", "namespace": "demo" },
                "data": { "ca.crt": bundle }
            })))],
            ..Default::default()
        };
        BUNDLE_PARSES.with(|n| n.set(0));
        let out = crate::build(&crate::BuildConfig::default(), &inputs);
        (BUNDLE_PARSES.with(std::cell::Cell::get), out)
    }

    #[test]
    fn a_bundle_many_policies_name_is_parsed_once_per_build() {
        let (parses, out) = bundle_parses(200, 8, true);
        assert_eq!(parses, 1);
        assert_eq!(out.backend_tls_policies.len(), 200);
        assert!(out
            .backend_tls_policies
            .iter()
            .all(|p| p.ancestors.len() == 1 && p.ancestors[0].resolved_refs));
    }

    #[test]
    fn a_policy_no_route_reaches_parses_nothing() {
        let (parses, out) = bundle_parses(200, 8, false);
        assert_eq!(parses, 0);
        assert!(out
            .backend_tls_policies
            .iter()
            .all(|p| p.ancestors.is_empty()));
    }
}
