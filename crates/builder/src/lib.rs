//! Builder: Kubernetes objects → IR.
//!
//! Pure and I/O-free: it operates on already-fetched typed objects (the
//! controller fills [`Inputs`] from its reflector caches), resolves references
//! (Service → EndpointSlice pod IPs, TLS Secret → certificate), validates, and
//! produces the [`ir::Ir`] plus a per-Ingress [`IngressResult`] for status
//! reporting. No `kube` client, no socket — so it is fully unit-testable.
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use k8s_openapi::api::core::v1::{ConfigMap, Namespace, Secret, Service, ServicePort};
use k8s_openapi::api::discovery::v1::{EndpointPort, EndpointSlice};
use k8s_openapi::api::networking::v1::Ingress;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::PrivateKeyDer;
use serde::Serialize;
use sozu_gw_gateway_api::{
    BackendTlsPolicy, Gateway, GatewayClass, GrpcRoute, HttpRoute, ListenerSet, ReferenceGrant,
    TcpRoute, UdpRoute,
};
use sozu_gw_ir as ir;

mod backend_tls;
mod gateway;
mod listenerset;
mod selector;
pub use backend_tls::{
    policy_names_config_map, BackendTlsPolicyResult, PolicyAncestorResult, CA_CERTIFICATE_KEY,
};
pub use gateway::grpc::MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME;
pub use gateway::{
    AddressType, DroppedRule, GatewayClassResult, GatewayResult, ListenerStatus, RequestedAddress,
    RouteKind, RouteParentResult, RouteResult,
};
pub use listenerset::{build_listener_sets, ListenerSetRefusal, ListenerSetResult};

const SERVICE_NAME_LABEL: &str = "kubernetes.io/service-name";
const LEGACY_CLASS_ANNOTATION: &str = "kubernetes.io/ingress.class";
/// Service annotation selecting the cluster's load-balancing algorithm:
/// `round-robin` (default) | `random` | `least-loaded` | `power-of-two`.
pub(crate) const LB_ANNOTATION: &str = "sozu.io/load-balancing";
/// Service annotation enabling sticky sessions when set to `"true"`.
const STICKY_ANNOTATION: &str = "sozu.io/sticky-sessions";
/// Service annotation capping simultaneous connections per source IP (u64).
pub(crate) const MAX_CONN_PER_IP_ANNOTATION: &str = "sozu.io/max-connections-per-ip";
/// Service annotation setting the `Retry-After` seconds on the cap's `429` (u32).
const RETRY_AFTER_ANNOTATION: &str = "sozu.io/retry-after";
/// Service annotation turning the cluster's active health check on (`tcp`) or
/// off (`off`). Absent, [`BuildConfig::health_check`] decides.
const HEALTH_CHECK_ANNOTATION: &str = "sozu.io/health-check";
/// Service annotations tuning a check that is on, one field each: seconds for
/// the interval and timeout, probe counts for the thresholds, a port number for
/// the port.
const HEALTH_CHECK_INTERVAL_ANNOTATION: &str = "sozu.io/health-check-interval";
const HEALTH_CHECK_TIMEOUT_ANNOTATION: &str = "sozu.io/health-check-timeout";
const HEALTH_CHECK_HEALTHY_ANNOTATION: &str = "sozu.io/health-check-healthy-threshold";
const HEALTH_CHECK_UNHEALTHY_ANNOTATION: &str = "sozu.io/health-check-unhealthy-threshold";
const HEALTH_CHECK_PORT_ANNOTATION: &str = "sozu.io/health-check-port";
/// Every annotation above: what [`HealthCheckDefault::service_annotations`]
/// turns off.
const HEALTH_CHECK_ANNOTATIONS: [&str; 6] = [
    HEALTH_CHECK_ANNOTATION,
    HEALTH_CHECK_INTERVAL_ANNOTATION,
    HEALTH_CHECK_TIMEOUT_ANNOTATION,
    HEALTH_CHECK_HEALTHY_ANNOTATION,
    HEALTH_CHECK_UNHEALTHY_ANNOTATION,
    HEALTH_CHECK_PORT_ANNOTATION,
];
/// Ingress annotation to opt out of the automatic HTTP→HTTPS redirect. The
/// redirect is on by default for any host that has a loaded TLS cert; set this
/// to `"false"` to keep serving plain HTTP.
const SSL_REDIRECT_ANNOTATION: &str = "sozu.io/ssl-redirect";

/// The Gateway API listener protocol one exposed port serves.
///
/// Distinct from the Service port's transport protocol: a Kubernetes Service
/// only knows TCP/UDP/SCTP and the apiserver rejects `protocol: HTTP`, so the
/// chart carries both and this is the one routing cares about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ExposedProtocol {
    Http,
    Https,
    Tcp,
    Udp,
    Tls,
}

/// One port this gateway exposes.
///
/// The two ports are not interchangeable and both have to be written down.
/// `port` is what a `Gateway` listener declares and what a client dials — the
/// Service's client-facing port. `bind` is where Sōzu actually listens inside
/// the Pod, which cannot be a privileged port: both containers run as uid 1000
/// with every capability dropped, so 80 and 443 are unreachable and the chart's
/// default maps them to 8080 and 8443.
///
/// Deriving one from the other was considered and rejected: a fixed offset
/// reads naturally for 80 → 8080 and absurdly for 5432, and the collision check
/// that matters operates on `bind`, so it must be a value the operator can see.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct ExposedPort {
    /// Service port name.
    pub name: String,
    /// Advertised port: what a Gateway listener declares, what clients dial.
    pub port: u16,
    /// Port Sōzu listens on inside the Pod. A port, not an address: the bind
    /// interface is always the unspecified one, and the Service's `targetPort`
    /// needs the bare number anyway.
    pub bind: u16,
    pub protocol: ExposedProtocol,
    /// The Service port's transport protocol. Carried so the chart's values and
    /// this struct are the same shape; routing never reads it — `protocol` is
    /// what decides where a listener attaches.
    #[serde(default)]
    pub transport: Option<String>,
    /// Namespace allowed to claim this port. `None` means shared, which is how
    /// HTTP and HTTPS work — they multiplex on hostname, so any number of
    /// Gateways can serve on one. A layer-4 port carries exactly one route and
    /// has no hostname to arbitrate with, so it names its owner instead of
    /// letting two Gateways race for it.
    #[serde(default)]
    pub owner: Option<String>,
}

/// The exposed ports and class identity the build is parameterised over.
#[derive(Debug, Clone)]
pub struct BuildConfig {
    pub class_name: String,
    pub class_is_default: bool,
    /// An IngressClass named `class_name` exists and its `spec.controller` is
    /// not `controller_name`: another controller implements the class, so no
    /// Ingress is ours. False when no such object exists: some installs have
    /// none, and their Ingresses select us by name alone.
    pub class_is_foreign: bool,
    /// GatewayClass `controllerName` we own (Gateway API), which is also the
    /// `spec.controller` of an IngressClass we own.
    pub controller_name: String,
    /// Every port the gateway exposes, in the operator's declared order.
    ///
    /// This replaces the four scalars that used to encode exactly two ports.
    /// The rule a user meets moves with it: from "your listener's port must be
    /// 80 or 443" to "your `(port, protocol)` must be one this gateway
    /// exposes", which is strictly more permissive.
    pub exposure: Vec<ExposedPort>,
    /// The health check a Service gets when it does not choose one with
    /// `sozu.io/health-check`, and the timing a check starts from.
    pub health_check: HealthCheckDefault,
    /// What Sōzu does to request headers before it routes, which a header
    /// match must not test.
    pub sozu_request_headers: SozuRequestHeaders,
    /// Whether Sōzu's HTTP listeners serve cleartext HTTP/2 to a client that
    /// opens with the HTTP/2 preface (`h2c_prior_knowledge`, Sōzu ≥ 2.3.4):
    /// the chart renders this flag and that listener option from the same
    /// value, `sozu.h2cPriorKnowledge`, and the option is never sent over the
    /// command socket. A gRPC client without TLS speaks nothing else, so an
    /// HTTP listener admits GRPCRoutes only when it is on.
    pub h2c_prior_knowledge: bool,
}

/// The controller-wide health-check settings: the `--default-health-check` and
/// `--health-check-*` flags, rendered by the chart from `sozu.healthCheck`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthCheckDefault {
    /// Whether a Service without `sozu.io/health-check` gets a check.
    pub enabled: bool,
    /// The timing every check starts from, whether the default or the
    /// Service's own annotation turned it on; each `sozu.io/health-check-*`
    /// annotation overrides one field. Never carries a port: a probe port is
    /// a property of one workload, not of the gateway.
    pub check: ir::HealthCheck,
    /// Whether a Service's `sozu.io/health-check*` annotations are honoured.
    /// Off, every Service gets exactly what `enabled` and `check` say, as if
    /// it carried none of them — `off` included — and each object routing to
    /// one that does is told ([`Problem::HealthCheckAnnotationsIgnored`]). A
    /// check opens connections from every worker to a port and at a rate the
    /// annotations choose, which an operator sharing one gateway between
    /// tenants may not want to leave to them.
    pub service_annotations: bool,
}

impl HealthCheckDefault {
    /// The documented default timing. Measured on 2.3.2
    /// (`docs/probes/health-check_sozu-2.3.2_2026-10-19.txt`): in the recorded
    /// runs a backend that stopped answering under a running check was out of
    /// rotation 6.3 to 9.4 s later, depending on where in the probe cycle it
    /// stopped, and one already black-holed when the check was applied 5.2 to
    /// 5.8 s later.
    ///
    /// `timeout < interval` on purpose. Sōzu starts no probe of a backend
    /// while its previous one is in flight, and decides which probes are due
    /// before it reaps the timed-out ones (v2.3.2 `lib/src/health_check.rs`,
    /// `initiate_checks` before `progress_checks`). With the two equal, a dead
    /// backend's timed-out probe is reaped after its next one was due unless
    /// the cluster's interval jitter (a hash of its id, up to a fifth of the
    /// interval) leaves room, and the backend then waits a whole extra
    /// interval: on a cluster whose jitter is 3 ms, 2/2 took a dead backend
    /// down at +4.2 s on one worker and +6.2 s on the other, twice, where 3/2
    /// took it down at +5.2 s on both.
    pub const DEFAULT_CHECK: ir::HealthCheck = ir::HealthCheck {
        interval_secs: 3,
        timeout_secs: 2,
        healthy_threshold: 2,
        unhealthy_threshold: 2,
        port: None,
    };
}

impl Default for HealthCheckDefault {
    /// Off: every TCP probe is a connection each worker of each replica opens
    /// to each backend per interval, and a backend speaking another protocol
    /// may log one line for each (MariaDB logs `Aborted connection`), so the
    /// operator opts in.
    fn default() -> Self {
        Self {
            enabled: false,
            check: Self::DEFAULT_CHECK,
            service_annotations: true,
        }
    }
}

/// The request headers Sōzu sets or rewrites *before* it routes a request.
///
/// Sōzu 2.3 evaluates frontend header predicates after its request editor has
/// run (`HttpContext::on_request_headers`, `lib/src/protocol/kawa_h1/editor.rs`),
/// and reads the first occurrence that is not elided. A predicate on one of
/// these headers therefore tests what Sōzu wrote — an `X-Request-Id` it
/// generated, an `X-Forwarded-For` it extended — not what the client sent, so
/// a header match on one can never mean what its author wrote. Measured on
/// 2.3.2 for the forwarding headers, `X-Request-Id` and the correlation header
/// (`docs/probes/header-matches_sozu-2.3.2_2026-10-19.txt`).
///
/// Two of them depend on listener options the chart renders into Sōzu's
/// config, so the controller is told about them; the forwarding family follows
/// Sōzu's default `forwarded_headers = "both"`, which the chart leaves alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SozuRequestHeaders {
    /// The correlation header Sōzu appends to every request: its
    /// `sozu_id_header` listener option, `Sozu-Id` by default.
    pub correlation_header: String,
    /// Whether Sōzu sets or strips `X-Real-IP`: its `send_x_real_ip` or
    /// `elide_x_real_ip` listener option. With both off (the default) the
    /// header reaches the router as the client sent it.
    pub x_real_ip: bool,
}

impl Default for SozuRequestHeaders {
    fn default() -> Self {
        Self {
            correlation_header: "Sozu-Id".to_string(),
            x_real_ip: false,
        }
    }
}

/// Why Sōzu would refuse `check` on an `AddCluster`, if it would.
///
/// Sōzu 2.3.6's `ConfigState::add_cluster` validates an inline check with
/// `validate_health_check_config` and refuses the whole request on failure
/// (`command/src/state.rs`), and the translator folds every `AddCluster` into a
/// `ConfigState` before anything reaches the socket: one invalid check would
/// fail every reconcile of the shared instance. So the check is validated
/// here, by that same function on the config the translator emits for it
/// (`sozu_gw_translator::health_check_config`, which this crate cannot call;
/// `tests/health_checks.rs` checks that the two agree). Checks enter the IR
/// only through here, and the controller refuses at startup a default this
/// refuses.
pub fn health_check_refusal(check: &ir::HealthCheck) -> Option<&'static str> {
    use sozu_command_lib::proto::command::{HealthCheckConfig, HealthCheckMode};
    let config = HealthCheckConfig {
        uri: "/".to_string(),
        interval: check.interval_secs,
        timeout: check.timeout_secs,
        healthy_threshold: check.healthy_threshold,
        unhealthy_threshold: check.unhealthy_threshold,
        expected_status: 0,
        mode: HealthCheckMode::Tcp as i32,
        accepted_statuses: vec![],
        port: check.port.map(u32::from),
        headers: vec![],
    };
    sozu_command_lib::config::validate_health_check_config(&config).err()
}

impl SozuRequestHeaders {
    /// Why Sōzu's value, not the client's, is what a predicate on `name`
    /// would test — `None` when the header reaches the router as sent.
    pub fn set_before_routing(&self, name: &str) -> Option<&'static str> {
        let lower = name.to_ascii_lowercase();
        match lower.as_str() {
            "x-forwarded-for" | "forwarded" => {
                Some("Sōzu appends the client address to it, or adds it, before routing")
            }
            "x-forwarded-proto" | "x-forwarded-port" | "x-request-id" => {
                Some("Sōzu adds it before routing when the client sent none")
            }
            "x-real-ip" if self.x_real_ip => {
                Some("Sōzu sets or strips it before routing (send_x_real_ip/elide_x_real_ip)")
            }
            _ if lower.eq_ignore_ascii_case(&self.correlation_header) => {
                Some("Sōzu adds its correlation id under this name to every request before routing")
            }
            _ => None,
        }
    }
}

impl BuildConfig {
    /// The bind address serving `protocol`, if any port exposes it.
    pub fn bind_for(&self, protocol: ExposedProtocol) -> Option<SocketAddr> {
        self.exposure
            .iter()
            .find(|e| e.protocol == protocol)
            .map(|e| Self::bind_addr(e.bind))
    }

    /// A bind port as the address Sōzu listens on.
    pub fn bind_addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), port)
    }

    /// The advertised port for `protocol` — what a Gateway listener must
    /// declare to be served on it.
    pub fn advertised_for(&self, protocol: ExposedProtocol) -> Option<u16> {
        self.exposure
            .iter()
            .find(|e| e.protocol == protocol)
            .map(|e| e.port)
    }

    /// The entry serving `(protocol, port)`, i.e. the one a Gateway listener
    /// declaring that pair attaches to.
    pub fn exposed(&self, protocol: ExposedProtocol, port: u16) -> Option<&ExposedPort> {
        self.exposure
            .iter()
            .find(|e| e.protocol == protocol && e.port == port)
    }

    /// The advertised ports on offer for `protocol`, for a message that tells
    /// the user what they could have declared instead.
    pub fn advertised_ports(&self, protocol: ExposedProtocol) -> Vec<u16> {
        self.exposure
            .iter()
            .filter(|e| e.protocol == protocol)
            .map(|e| e.port)
            .collect()
    }

    /// Bind ports already taken by an exposed entry. A layer-4 route may not
    /// land on one: it would resolve to an address Sōzu already listens on,
    /// `AddTcpListener` is rejected, and since the translation is
    /// all-or-nothing the whole reconcile fails with it.
    pub fn reserved_binds(&self) -> BTreeSet<u16> {
        self.exposure.iter().map(|e| e.bind).collect()
    }

    /// Pairs of entries that would land on the same bind address.
    ///
    /// The check that matters is on `bind`, not on the advertised
    /// `(protocol, port)` key: two entries can differ in everything a user
    /// reads and still resolve to one socket. A TCP entry advertising 8080 does
    /// not collide with `(HTTP, 80)` on any key, yet both bind `0.0.0.0:8080`.
    pub fn colliding_binds(&self) -> Vec<(&ExposedPort, &ExposedPort)> {
        let mut out = Vec::new();
        for (i, a) in self.exposure.iter().enumerate() {
            for b in self.exposure.iter().skip(i + 1) {
                if a.bind == b.bind {
                    out.push((a, b));
                }
            }
        }
        out
    }
}

impl Default for BuildConfig {
    fn default() -> Self {
        Self {
            class_name: "sozu".to_string(),
            class_is_default: false,
            class_is_foreign: false,
            controller_name: "sozu.io/gateway-controller".to_string(),
            // The chart's own defaults: 80/443 advertised, bound unprivileged.
            exposure: vec![
                ExposedPort {
                    name: "http".to_string(),
                    port: 80,
                    bind: 80,
                    protocol: ExposedProtocol::Http,
                    transport: None,
                    owner: None,
                },
                ExposedPort {
                    name: "https".to_string(),
                    port: 443,
                    bind: 443,
                    protocol: ExposedProtocol::Https,
                    transport: None,
                    owner: None,
                },
            ],
            health_check: HealthCheckDefault::default(),
            sozu_request_headers: SozuRequestHeaders::default(),
            // Off, as the chart's `sozu.h2cPriorKnowledge` defaults.
            h2c_prior_knowledge: false,
        }
    }
}

/// Already-fetched cluster objects. The controller pushes everything it watches;
/// `build` indexes and resolves. Order-independent.
///
/// The collections hold `Arc`s so the controller can hand its reflector-cache
/// entries straight through (kube-rs stores yield `Arc<K>`): the build only
/// reads them, and deep-cloning every cached object on every reconcile would
/// cost tens of MB per pass on a busy cluster. `Arc` is plain shared memory —
/// the crate stays I/O-free.
#[derive(Default)]
pub struct Inputs {
    pub ingresses: Vec<Arc<Ingress>>,
    /// Watched only for their labels, which is what
    /// `allowedRoutes.namespaces.selector` selects on.
    pub namespaces: Vec<Arc<Namespace>>,
    pub services: Vec<Arc<Service>>,
    pub endpointslices: Vec<Arc<EndpointSlice>>,
    pub secrets: Vec<Arc<Secret>>,
    // Gateway API (Phase 2). Empty when only Ingress is in use.
    pub gateway_classes: Vec<Arc<GatewayClass>>,
    pub gateways: Vec<Arc<Gateway>>,
    pub http_routes: Vec<Arc<HttpRoute>>,
    pub reference_grants: Vec<Arc<ReferenceGrant>>,
    // Layer-4 route kinds. Optional even when the Gateway API is installed:
    // the controller probes for them separately and leaves these empty when
    // their CRDs are absent.
    pub tcp_routes: Vec<Arc<TcpRoute>>,
    pub udp_routes: Vec<Arc<UdpRoute>>,
    /// Optional like the layer-4 kinds, and never routed: [`build`] ignores
    /// them. Read only by [`build_listener_sets`], to answer each ListenerSet
    /// naming one of our Gateways with its refusal.
    pub listener_sets: Vec<Arc<ListenerSet>>,
    /// Optional like the layer-4 kinds. A Service port a policy targets is
    /// closed to the HTTP routes reaching it (`backend_tls`): leaving these
    /// out sends those routes' requests to it in cleartext.
    pub backend_tls_policies: Vec<Arc<BackendTlsPolicy>>,
    /// Read only for the `ca.crt` (under `data` or `binaryData`) a policy's
    /// `caCertificateRefs` names, which decides its `ResolvedRefs` status; the
    /// controller keeps that key alone.
    pub config_maps: Vec<Arc<ConfigMap>>,
    /// Optional like the layer-4 kinds: empty when the GRPCRoute CRD is not
    /// served.
    pub grpc_routes: Vec<Arc<GrpcRoute>>,
}

/// A problem found while building one Ingress. Surfaced for status + logging;
/// non-fatal problems still let the rest of the Ingress translate.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub enum Problem {
    SecretNotFound {
        secret: String,
    },
    TlsEntryWithoutSecret,
    /// An Ingress TLS entry names a Secret but no hosts. SNI names come from
    /// `tls.hosts`, so there is nothing to bind the certificate to and no
    /// rule host would turn HTTPS: loading the cert would be half-applied
    /// material serving nobody. Reported, and the entry is skipped entirely.
    TlsEntryWithoutHosts {
        secret: String,
    },
    InvalidCertificate {
        secret: String,
        reason: String,
    },
    /// Objects created earlier already claim these SNI names at the same
    /// HTTPS listener with other certificates. Sōzu serves a name from
    /// whichever of its certificates expires last, so a tenant could otherwise
    /// take a hostname's TLS identity with a far-future certificate of its
    /// own. The claimant whose *object* is oldest keeps the name
    /// (`creationTimestamp`, then `namespace/name`, as for
    /// [`Problem::RouteCollision`]) — the object's age, not the claim's, so
    /// editing an older object to add a name wins that name. The names are
    /// dropped from the certificate loaded from `secret`, which is not loaded
    /// at all when none is left.
    ///
    /// One report per certificate an object asked for, however many names it
    /// lost: a tenant controls that count, and every report is an Event.
    /// `listener` names the Gateway listener that asked for the certificate;
    /// it is `None` on an Ingress.
    CertificateNameClaimed {
        secret: String,
        listener: Option<String>,
        /// Sorted by name; the rendered message shows the first few.
        names: Vec<ClaimedName>,
    },
    /// The certificate an Ingress `tls` entry names does not cover some of the
    /// hosts the entry lists, by its own DNS names ([`uncovered_hosts`]). The
    /// hosts are what Sōzu selects a certificate by, whatever the certificate
    /// says, so it is loaded for them all the same: HTTPS, and the redirect to
    /// it, work only for a client that does not check the name. Told and not
    /// refused, because some setups rely on exactly that (a self-signed
    /// certificate, a proxy in front that skips the check).
    ///
    /// One report per Secret of an Ingress, however many of its entries name
    /// it: a tenant controls that count.
    CertificateHostMismatch {
        secret: String,
        /// Sorted; the rendered message shows the first few.
        hosts: Vec<String>,
    },
    NonServiceBackend,
    /// `spec.defaultBackend` is not mapped onto Sōzu routing: mapping it onto
    /// Sōzu's catch-all semantics is unverified, so per the honesty rule it
    /// is reported, never approximated. `spec.rules` still translate.
    DefaultBackendUnsupported,
    ServiceNotFound {
        service: String,
    },
    ServicePortNotFound {
        service: String,
        port: String,
    },
    /// A TCPRoute or UDPRoute names a port number its Service exposes, but
    /// only over other protocols. The route forwards its own transport to the
    /// pod port of the entry it resolves, and an entry of another protocol
    /// names another port on the pods: its `targetPort` may differ, and its
    /// pods need not listen for this transport at all. So no such entry is
    /// taken in its place, and the route resolves nothing. Unlike a number the
    /// Service does not expose, a single such reference keeps its claim on its
    /// socket, which then forwards nothing. One of a weighted rule's
    /// references is invalid like any other, which fails the rule closed
    /// ([`Problem::WeightedRuleNotServed`]).
    ServicePortProtocolMismatch {
        service: String,
        port: i32,
        /// What the route forwards: `TCP` or `UDP`.
        protocol: &'static str,
        /// The protocols the Service exposes `port` over, in its listing order.
        exposed: Vec<String>,
    },
    NoReadyEndpoints {
        service: String,
    },
    /// A Service of `type: ExternalName`, a DNS alias Kubernetes gives no
    /// endpoints. The name is never resolved: whoever writes the Service picks
    /// it, and following it would send traffic to any host the gateway can
    /// reach, outside the pods and the ReferenceGrants of the cluster. Told in
    /// place of [`Problem::NoReadyEndpoints`] and
    /// [`Problem::ServicePortNotFound`], neither of which can clear by waiting
    /// for a pod or declaring a port. A report only: what is programmed is
    /// what those two leave.
    ExternalNameServiceUnsupported {
        service: String,
    },
    /// An EndpointSlice with `addressType: FQDN` backs this Service. Backends
    /// are pod `IP:port` (Sōzu dials addresses, not hostnames), so the slice
    /// is skipped and reported — silently dropping its addresses would
    /// surface only as a misleading `NoReadyEndpoints`. IPv4/IPv6 slices for
    /// the same Service keep resolving.
    FqdnEndpointsUnsupported {
        service: String,
    },
    /// The Service's `sozu.io/health-check*` annotations do not describe a
    /// check Sōzu accepts: a mode other than `tcp`/`off`, a value that is not
    /// a whole number, or timing Sōzu refuses (a zero interval, timeout or
    /// threshold, port 0). Its cluster gets **no** check — not the default,
    /// which the Service set out to change — and every object routing to it
    /// is told. The older `sozu.io/*` annotations ignore an unusable value in
    /// silence; this one cannot, since the value never reaches Sōzu and the
    /// author would otherwise believe the backends are being checked.
    InvalidHealthCheck {
        service: String,
        reason: String,
    },
    /// The health check the Service asks for, or the default would give it,
    /// is not applied because its cluster carries UDP. One Service port is one
    /// cluster whatever the route kind, the translator marks a cluster with a
    /// UDP frontend as UDP, and Sōzu's TCP health check is never attached to a
    /// UDP cluster (it has a separate UDP health config). Reported on every
    /// TCPRoute, Ingress and HTTPRoute that loses its check to a UDPRoute on
    /// the same Service port, and on the UDPRoute when the cluster also
    /// carries TCP or HTTP traffic or the Service asks for the check itself.
    /// Also reported on a weighted TCPRoute rule whose Services do not all
    /// resolve to the same check, for each Service that has one: the rule's
    /// one cluster can run a single check, and runs none.
    HealthCheckNotApplied {
        service: String,
        reason: String,
    },
    /// The Service carries `sozu.io/health-check*` annotations and the operator
    /// turned them off ([`HealthCheckDefault::service_annotations`]): none is
    /// read, and the controller-wide default decides as for any other Service.
    /// Reported whatever they say, valid or not, on every object routing to
    /// the Service: its author would otherwise believe they took.
    HealthCheckAnnotationsIgnored {
        service: String,
    },
    /// Another route already holds the key Sōzu would store this one under
    /// (listener + host + path + method, joined with `;`), or that key but for
    /// the regex rule kind (`kind_twin`), with a different match or effect.
    /// This route is dropped — never silently applied on top
    /// — in favour of `winner`, the object that holds the key. Applies to
    /// Ingress and Gateway API routes alike.
    RouteCollision {
        hostname: String,
        path: String,
        winner: RouteHolder,
        /// `true` when the dropped match is *not* the winner's match — it
        /// covers other requests and only Sōzu's `;`-joined key spelling
        /// merges the two (a regex `/x;GET` against `/x` restricted to `GET`),
        /// or it is a [`kind_twin`](Problem::RouteCollision::kind_twin) — so
        /// the requests only it matches are served by nobody rather than by
        /// `winner`.
        key_only: bool,
        /// `true` when the two are not one Sōzu key at all: their keys differ
        /// by the rule kind alone, one read against the path alone
        /// (`REGEX_PATH`, `Q`), the other against the target with its query
        /// (`REGEX`, `R`) — an Ingress `ImplementationSpecific` regex against
        /// an HTTPRoute `RegularExpression` of the same text, or `/x;GET`
        /// against `/x` restricted to `GET`. Sōzu would hold both and rank
        /// them by the order it added them where both match, so arbitration
        /// folds the kinds ([`ir::Frontend::contested_route_key`]) and keeps
        /// the one owner they had when both were `REGEX`. Implies `key_only`.
        kind_twin: bool,
    },
    /// An Ingress path that repeats an earlier path of the same Ingress — same
    /// host, same match once compiled (`/foo/` is `/foo` as a `Prefix`) — but
    /// names another Service or port. The earlier entry (`winner`, its cluster
    /// id) serves the match and `shadowed`, the later one's, gets none of its
    /// requests. Ingress only: the Gateway API itself says that the first
    /// matching rule of a route wins.
    DuplicateMatch {
        hostname: String,
        path: String,
        winner: String,
        shadowed: String,
        /// Whether both paths are a non-root `Prefix`, the one match a
        /// trailing slash may spell in two ways: the message then says so.
        slash_folded: bool,
    },
    /// A user-supplied regex path (Ingress `ImplementationSpecific`, HTTPRoute
    /// `RegularExpression`) that Sōzu cannot compile. Sōzu compiles the
    /// pattern when the frontend is added and rejects the whole request on
    /// failure — translation is all-or-nothing, so one such path would fail
    /// every reconcile of the shared instance, for every tenant, until the
    /// object is removed. The path is skipped (fail closed) and reported; the
    /// rest of the object still programs. Applies to Ingress and Gateway API
    /// routes alike.
    InvalidPathRegex {
        path: String,
        reason: String,
    },
    /// A hostname Sōzu's router cannot parse. Kubernetes validates hostnames
    /// against the RFC 1123 label grammar only, so an A-label that fails IDNA
    /// (UTS #46) processing, such as `xn--a.example.com`, is admitted by the
    /// apiserver and then refused by Sōzu when the frontend is added. Emitting
    /// it would fail every reconcile of the shared instance, as with
    /// [`Problem::InvalidPathRegex`]. The frontends that would carry it are
    /// skipped (fail closed); the rest of the object still programs.
    /// `listener` names the Gateway listener whose own `hostname` it is; it is
    /// `None` on an Ingress rule or an HTTPRoute.
    InvalidHostname {
        hostname: String,
        reason: &'static str,
        listener: Option<String>,
    },
    /// An HTTPRoute hostname more than one label under the wildcard hostname
    /// of the HTTPS listener `listener` (`a.b.example.com`, or
    /// `*.b.example.com`, on `*.example.com`), for which no certificate at
    /// that Sōzu listener is registered. The Gateway API attaches the route by
    /// it, but the listener's certificate is registered under the listener's
    /// hostname, which covers one label in Sōzu's SNI lookup as for a TLS
    /// client, and that override hides any SAN naming the deeper name: Sōzu
    /// would answer the handshake with its built-in default certificate
    /// (measured on 2.3.7, `docs/probes/deep-sni_sozu-2.3.7_2026-12-03.txt`). The
    /// name is not served on that listener, which the route does not count
    /// as attached to by this name; an HTTP listener still serves it. A route
    /// parent left with no name served on any listener it addresses is not
    /// accepted, and this is its reason, not `NoMatchingListenerHostname`:
    /// the hostnames do intersect. It is
    /// served once a certificate at the same Sōzu listener is registered for
    /// it: a listener whose hostname is that name or a `*.` one label above
    /// it, a listener without a hostname whose certificate names it, or an
    /// Ingress `tls.hosts` entry. The problem is the route's, not the
    /// listener's: [`Problem::listener`] is `None`.
    HostnameWithoutCertificate {
        hostname: String,
        listener: String,
    },
    /// HTTPRoute or GRPCRoute hostnames served on the HTTPS listener
    /// `listener`, which declares no `hostname`, that no certificate at that
    /// Sōzu listener is registered for. Such a listener takes any name a route
    /// brings, but its certificates are registered under their own SANs only,
    /// so Sōzu answers the TLS handshake for the others with its built-in
    /// default certificate, which clients refuse. Reported only: the names
    /// stay programmed, unlike [`Problem::HostnameWithoutCertificate`], since
    /// a client that does not verify the certificate is served. One problem
    /// per listener, whatever the number of names. A wildcard hostname is
    /// listed when no certificate is registered for that wildcard, though
    /// names under it may have certificates of their own; a route without
    /// hostnames names nothing to check, and is not told. The problem is the
    /// route's, not the listener's: [`Problem::listener`] is `None`.
    DefaultCertificateServed {
        hostnames: Vec<String>,
        listener: String,
    },
    // Gateway API (Phase 2) — features Sōzu or this phase does not cover yet.
    UnsupportedTlsMode {
        mode: String,
    },
    UnsupportedProtocol {
        protocol: String,
    },
    /// An HTTP route's backend Service port declares an `appProtocol` Sōzu
    /// cannot speak to it (Gateway API GEP-1911): `kubernetes.io/wss`, which
    /// needs TLS to the backend, and Sōzu has none. Reported only: the route is
    /// still programmed as before, cleartext HTTP/1.1 to that port (see
    /// [`HttpBackendProtocol::Unsupported`] for why). An HTTPRoute's parent
    /// reads `ResolvedRefs: False` / `UnsupportedProtocol`; an Ingress, which
    /// has no condition for it, gets the Warning Event alone.
    UnsupportedAppProtocol {
        service: String,
        port: i32,
        app_protocol: String,
    },
    /// A `BackendTLSPolicy` asks for TLS to this route's backend Service port,
    /// and Sōzu cannot open TLS to a backend. The port's cluster is programmed
    /// with no backends, so Sōzu answers its HTTP requests `503` itself (and
    /// closes a layer-4 connection) rather than send them in cleartext; see
    /// `backend_tls`. `layer4` marks a TCPRoute that shares the port with an
    /// HTTP route the policy closes: one Service port is one cluster.
    BackendTlsPolicyUnsupported {
        /// `namespace/name` of the oldest policy targeting the port.
        policy: String,
        /// `namespace/name` of the Service.
        service: String,
        port: i32,
        layer4: bool,
    },
    /// A GRPCRoute's backend Service port declares an `appProtocol` Sōzu
    /// cannot speak gRPC to: `kubernetes.io/wss`, which needs TLS to the
    /// backend, which Sōzu has none of. Reported only, as
    /// [`Problem::UnsupportedAppProtocol`] is for an HTTP route and for the
    /// same reason: the rule stays programmed, cleartext HTTP/2 to that port.
    /// The parent reads `ResolvedRefs: False` / `UnsupportedProtocol`.
    UnsupportedGrpcAppProtocol {
        service: String,
        port: i32,
        app_protocol: String,
    },
    /// An HTTP listener of this gateway would admit GRPCRoutes, but its Sōzu
    /// listener does not serve cleartext HTTP/2 by prior knowledge (the
    /// chart's `sozu.h2cPriorKnowledge`, off by default), and a gRPC client
    /// without TLS speaks nothing else: Sōzu answers its HTTP/2 preface with
    /// a `400`. The listener does not list GRPCRoute among its kinds, so a
    /// GRPCRoute is not attached there (`NotAllowedByListeners`), and is told
    /// so when no other listener of its parent carries it and the route
    /// shares a hostname with this one. A listener whose
    /// `allowedRoutes.kinds` asks for GRPCRoute reads `Accepted: False` /
    /// `UnsupportedProtocol`, as the Gateway API asks of a listener that
    /// cannot serve gRPC without TLS, and `ResolvedRefs: False` /
    /// `InvalidRouteKinds`; it carries no route, whatever else it asks for.
    GrpcNeedsCleartextHttp2 {
        listener: String,
    },
    /// A listener declares a `(port, protocol)` pair this gateway does not
    /// expose. The port is the client-visible one — the Service's port, not the
    /// pod bind — and only the exposed set can carry traffic, because the
    /// Service's ports are fixed by the chart and Sōzu's HTTP(S) listeners are
    /// fixed at boot. The listener is reported and NOT programmed: landing its
    /// routes on some other port would silently serve them somewhere the
    /// Gateway never declared.
    ///
    /// `exposed` carries the ports actually on offer for that protocol, so the
    /// message can say what the author could have written instead.
    PortNotExposed {
        listener: String,
        declared: i32,
        protocol: String,
        exposed: Vec<u16>,
    },
    /// An Ingress needs a protocol no entry of the exposure table carries, so
    /// there is no Sōzu listener to put its frontends (for HTTPS, its
    /// certificates either) on. An Ingress declares no port, hence no
    /// `declared` as in [`Problem::PortNotExposed`]. The chart renders no such
    /// table, but a controller run without it may be given one.
    ProtocolNotExposed {
        protocol: &'static str,
    },
    /// A Gateway declares a layer-4 listener on a port the exposure table
    /// reserves for another namespace. A layer-4 socket carries exactly one
    /// route and has no hostname to arbitrate with, so the table names who may
    /// claim it rather than letting two Gateways race for it.
    ListenerPortNotOwned {
        listener: String,
        port: u16,
        owner: String,
        claimed_by: String,
    },
    /// Two layer-4 routes claim one listen socket for different Services. A
    /// socket carries exactly one route, so the older one (by
    /// `creationTimestamp`, then `namespace/name`) keeps it. This route stays
    /// accepted but does not receive traffic. Settled here rather than in the
    /// translator on purpose: a
    /// translator error fails the whole reconcile, so one tenant's second route
    /// would stop routing for every other tenant.
    L4RouteConflict {
        port: u16,
        protocol: &'static str,
        winner: String,
    },
    /// An HTTPRoute rule with several `backendRefs`. Sōzu selects a backend
    /// per backend connection, not per request, and has no native answer for
    /// an invalid backend's share, so the rule is skipped. A TCPRoute or
    /// UDPRoute rule is split instead: per connection (per flow) is what a
    /// weight means down there.
    WeightedBackendsUnsupported,
    /// A weighted TCPRoute or UDPRoute rule is not served because one of its
    /// `backendRefs` with a positive weight cannot take its share of the
    /// traffic. The Gateway API asks for that share, and only that share, of
    /// the connections (datagrams) to be rejected. Sōzu cannot reject part of
    /// a cluster's traffic — it has no backend that rejects, and a TCP connect
    /// a backend refuses is retried on another backend of the cluster — and
    /// handing the share to the rule's other `backendRefs` would serve them
    /// more than declared, so the whole rule fails closed. `cause` says which
    /// way: a reference that does not resolve (its own problem and
    /// `ResolvedRefs: False` say why) leaves the rule unprogrammed, claiming
    /// no port, as a single invalid reference does (a single reference to a
    /// port only another protocol exposes keeps its socket; a weighted rule
    /// with one does not); a reference whose Service has no ready endpoint
    /// leaves the rule on its port with no backend, so Sōzu turns away every
    /// new connection and new flow until one is ready.
    /// Not reported when no reference with a positive weight has a ready
    /// endpoint and none is invalid: turning everything away is then exactly
    /// what the weights ask.
    WeightedRuleNotServed {
        reference: String,
        weight: i32,
        cause: &'static str,
    },
    /// A Service a weighted TCPRoute or UDPRoute rule splits traffic to sets a
    /// cluster annotation the rule's cluster does not apply. That cluster is
    /// the route's own and serves all of the rule's Services, and a setting of
    /// one Service has no faithful spelling on it: a per-IP cap would bound a
    /// client's connections to every Service of the rule together, and a
    /// load-balancing policy other than a weighted random draw would not keep
    /// the declared proportions.
    WeightedClusterIgnoresAnnotation {
        service: String,
        annotation: &'static str,
        reason: &'static str,
    },
    /// A rule's only `backendRef` has `weight: 0` (the standard drain
    /// pattern), so the rule must forward nothing. On an HTTPRoute the spec
    /// calls for a 500 on matching requests, which Sōzu cannot synthesize. On
    /// a TCPRoute or UDPRoute a lone reference routes to its Service port's
    /// cluster, which every other route to that port shares and which cannot
    /// be emptied for this one; only a rule with several `backendRefs` gets a
    /// cluster of its own that can be left empty (`gateway::weighted`). Either
    /// way the rule is reported and skipped (fail closed) instead of serving
    /// the drained backend 100% of the traffic.
    ZeroWeightBackendUnsupported {
        service: String,
    },
    /// `rule.timeouts` has no Sōzu equivalent; the rule still routes,
    /// without the timeout, and the gap is reported.
    TimeoutsUnsupported,
    /// An HTTPRoute rule's `retry` (Gateway API v1.7.0) asks for something
    /// Sōzu cannot do per route. [`RetryGap`] says which part, and whether
    /// the rule is skipped or served without it.
    RetryUnsupported {
        gap: RetryGap,
    },
    /// An HTTPRoute match with `queryParams`. Sōzu 2.3.6 has no query
    /// predicate, and a path regex cannot express the Gateway API semantics
    /// (first value only, an order-independent AND), so the match is skipped
    /// rather than widened to ignore the parameters.
    QueryMatchUnsupported,
    /// An HTTPRoute match whose `field` (its path `type`, its `method` or a
    /// query match `type`) holds a value this build's generated types do not
    /// know: the cluster's Gateway API CRDs are newer than the controller.
    /// The match is skipped rather than guessed at (an unknown path type read
    /// as `PathPrefix` would widen it), and the route reads `Accepted: False`
    /// / `UnsupportedValue`, as the Gateway API asks for such a value.
    UnknownMatchValue {
        field: &'static str,
    },
    /// An HTTPRoute header match this gateway cannot honour as written: a name
    /// or value Sōzu refuses (which would fail every reconcile of the shared
    /// instance), a header Sōzu itself sets or rewrites before it routes (so
    /// the condition would test Sōzu's value, not the client's), or an exact
    /// value no request can carry. The whole match is skipped — dropping only
    /// the header would widen it — and the route's other matches still
    /// program.
    HeaderMatchRefused {
        header: String,
        reason: String,
    },
    /// A GRPCRoute method match this gateway cannot honour as written: an
    /// `Exact` service or method holding a `/` (which would no longer name one
    /// segment of the `/service/method` path gRPC requests carry), a
    /// `RegularExpression` Sōzu cannot compile, or a match type this build
    /// does not know. The match is dropped — widening it would serve requests
    /// it does not select — and the route's other matches still program, the
    /// match listed in `PartiallyInvalid` ([`DroppedRule`]), but for a type
    /// this build does not know, which rejects the route; on a rule answered
    /// `UNAVAILABLE`, the route is refused instead
    /// ([`Problem::UnavailableMatchRefused`]).
    GrpcMethodMatchRefused {
        /// The match as written: `service/method`, either side possibly empty.
        method: String,
        reason: String,
    },
    /// A GRPCRoute rule nothing can serve as asked: none of its backendRefs
    /// can be served (a missing Service or port, a kind other than Service, a
    /// cross-namespace reference no ReferenceGrant allows, a weighted split
    /// or a drain Sōzu cannot express, none at all), or it carries an
    /// `ExtensionRef` filter, which this controller does not resolve and the
    /// Gateway API forbids skipping. Its matches are kept and sent to a
    /// cluster without backends, which Sōzu answers itself with `503`, read
    /// by a gRPC client as `UNAVAILABLE` — what the GRPCRoute API asks for a
    /// call to an invalid backend — rather than dropped, which would hand
    /// those calls to another rule. The cause is reported beside it. Where
    /// Sōzu could not keep such a match in the GRPCRoute order, the route is
    /// refused on that hostname instead
    /// ([`Problem::UnavailableMatchUnordered`]), and where such a match
    /// cannot be programmed at all, everywhere
    /// ([`Problem::UnavailableMatchRefused`]). Reported once per cause: a
    /// parent left with no match answered `UNAVAILABLE` for this cause (each
    /// refused, or beaten to its key by another route's match) is not told
    /// this.
    AnsweredUnavailable {
        cause: &'static str,
    },
    /// This route and an older one of the other HTTP-family kind (an
    /// HTTPRoute and a GRPCRoute) attach to one Gateway listener, and their
    /// hostnames there intersect at `hostname`. The Gateway API forbids
    /// merging the two kinds' rules, and Sōzu would hold them in one route
    /// table, so it lets an implementation accept one of the two: the older,
    /// by `creationTimestamp`, then `namespace/name`. This route is not
    /// attached to that listener, which `winner` keeps; it stays attached to
    /// the others its parentRef reaches, the parent `Accepted: False` when
    /// none is left.
    RouteKindConflict {
        listener: String,
        hostname: String,
        /// `Kind namespace/name`.
        winner: String,
    },
    /// A plain GRPCRoute match on `hostname` that `route`, a match the
    /// GRPCRoute order ranks higher, can meet on one call, to another backend
    /// or with other filters, and Sōzu would not serve those calls to `route`
    /// in every order it may hold the two (see `grpc::settle_plain_order`).
    /// The match is skipped on that hostname rather than allowed to take
    /// `route`'s calls whenever the order goes its way.
    GrpcMatchUnordered {
        hostname: String,
        method_match: String,
        route: String,
        reason: &'static str,
    },
    /// A GRPCRoute match answered `UNAVAILABLE` ([`Problem::AnsweredUnavailable`])
    /// that Sōzu would not keep in the GRPCRoute order on `hostname`: a match
    /// to a backend would be skipped there (`cause`, what that skip reads).
    /// Skipping this one would hand the calls it answers to a broader match,
    /// which the GRPCRoute API forbids for an invalid backend or an
    /// unresolved filter, so the route is not served on that hostname at all
    /// (`Accepted: False`, `UnsupportedValue`), its other rules there
    /// included.
    UnavailableMatchUnordered {
        hostname: String,
        cause: String,
    },
    /// A match of a GRPCRoute rule answered `UNAVAILABLE`
    /// ([`Problem::AnsweredUnavailable`], `cause`) that cannot be programmed
    /// at all (`refusal`): a header match on a method named alone or a
    /// `RegularExpression`, which Sōzu would serve above the higher matches
    /// of its hostname, or a header or method match Sōzu cannot hold. On a
    /// rule to a backend such a match is skipped and the rule's other matches
    /// program; this one would then hand the calls it answers to a broader
    /// match, of this route or another, which the GRPCRoute API forbids for an
    /// invalid backend or an unresolved filter. So nothing of the route is
    /// programmed on that parent, every rule of it listed as dropped
    /// (`Accepted: False`, `UnsupportedValue`), and it holds no hostname
    /// there.
    UnavailableMatchRefused {
        cause: &'static str,
        /// The match and why it cannot be programmed.
        refusal: String,
    },
    /// More than `limit` GRPCRoute matches compiled to regexes (a method
    /// named alone, a `RegularExpression`) target `hostname` on one listener.
    /// The first `limit` in the arbitration order — oldest route, then
    /// `namespace/name`, then rule order — are weighed and programmed as
    /// usual; this one is past them and skipped on that hostname.
    GrpcRegexMatchLimit {
        hostname: String,
        limit: usize,
    },
    /// Keeping Gateway API precedence for this header match on `hostname`
    /// would take more than `limit` lifted frontends there (see
    /// `lift_header_matches`). Sōzu ranks every frontend whose header
    /// predicates hold above every frontend without any, so the match is
    /// skipped on that hostname rather than allowed to outrank more specific
    /// routes.
    HeaderMatchPrecedenceLimit {
        hostname: String,
        limit: usize,
    },
    /// More than `limit` header matches target `hostname` on one listener
    /// (see `MAX_HEADER_MATCHES_PER_HOSTNAME`). The first `limit` in the
    /// arbitration order — oldest route, then `namespace/name`, then rule
    /// order — are weighed and programmed as usual; this route's match is
    /// past them and skipped on that hostname, so no newcomer can displace an
    /// older route's header match by adding more.
    HeaderMatchLimit {
        hostname: String,
        limit: usize,
    },
    /// `route`, a plain route on `hostname`, outranks `header_match`, a
    /// header match of this route, under Gateway API precedence, and no copy
    /// of it in the predicated tier would win in every order Sōzu may hold the
    /// two (see `lift_header_matches`) — or, with `copy_of`, `header_match`
    /// needs a copy of `copy_of`, another plain route, above it, and Sōzu
    /// would not serve the requests that copy and one of `route` both match
    /// to the latter in every order. The match is skipped on that hostname
    /// rather than allowed to take `route`'s requests whenever the order goes
    /// its way.
    HeaderMatchOutranksRoute {
        hostname: String,
        header_match: String,
        route: String,
        /// Boxed, like [`Problem::HeaderMatchOverlap`]'s: two variants this
        /// size would cost `Problem` its niche, and every `Result` carrying
        /// one a word.
        copy_of: Option<Box<str>>,
        reason: &'static str,
    },
    /// `route`, another header match on `hostname`, outranks `header_match`,
    /// a header match of this route, under Gateway API precedence for requests
    /// both can match — or outranks `copy_of`, a plain route whose copy
    /// `header_match` needs above it (see `lift_header_matches`) — and Sōzu
    /// would not serve those requests to `route` in every order it may hold
    /// the two. The lower match is skipped on that hostname, so they keep
    /// reaching `route`.
    HeaderMatchOverlap {
        hostname: String,
        header_match: String,
        route: String,
        copy_of: Option<Box<str>>,
        reason: &'static str,
    },
    /// Keeping Gateway API precedence for `header_match`, a header match of
    /// this route on `hostname`, takes a copy of the plain route `route` above
    /// it, and `holder` already holds the Sōzu route key that copy needs with
    /// a different match (a regex path can spell any key: Sōzu does not quote
    /// the path in it). The copy cannot be programmed and `holder` is no
    /// stand-in for it, so the match is skipped on that hostname.
    HeaderMatchCopyKeyTaken {
        hostname: String,
        header_match: String,
        route: String,
        holder: String,
    },
    /// A listener's `allowedRoutes.namespaces.selector` cannot be evaluated —
    /// an operator this build does not know, a malformed expression, a key or
    /// value no label can have, or `from: Selector` with no selector at all.
    /// The listener fails CLOSED: it admits no routes, rather than guessing at
    /// a control the Gateway owner set precisely to restrict admission.
    NamespaceSelectorInvalid {
        listener: String,
        reason: String,
    },
    FilterUnsupported {
        kind: String,
    },
    BackendRefNotPermitted {
        reference: String,
    },
    /// A `Gateway` spec field this controller does not honour. Reported rather
    /// than ignored: a field that is silently dropped reads to its author as a
    /// field that was applied.
    GatewaySpecUnsupported {
        field: &'static str,
    },
    /// A listener sets `tls.options`, none of which this controller reads. The
    /// listener is served as without them: the keys are each implementation's
    /// own, so the Gateway API lets one it does not know be ignored, but its
    /// author (a minimum TLS version, say) must not take it for applied.
    ListenerTlsOptionsUnsupported {
        listener: String,
        /// The option names, sorted.
        options: Vec<String>,
    },
    /// An HTTPS listener the Gateway's `spec.tls.frontend` covers with
    /// client-certificate validation (mTLS), which this controller does not
    /// enforce: Sōzu checks client certificates per HTTPS listener, and the
    /// listeners Gateways attach to are static and shared. The listener fails
    /// CLOSED in either mode — it is not served, rather than served without
    /// the handshake asked for. Under `AllowValidOnly` (the default, and how a
    /// mode this build does not know is read) that would admit the clients
    /// its owner shut out; `AllowInsecureFallback` requests a certificate and
    /// admits a client whatever it presents, which Sōzu cannot do (its
    /// optional client authentication refuses a certificate it cannot verify).
    ClientCertificateValidationUnsupported {
        listener: String,
        port: i32,
        insecure_fallback: bool,
    },
    /// A `spec.tls.frontend` `caCertificateRefs` entry invalid on its face,
    /// for the HTTPS `listener` it covers: a kind other than a core
    /// `ConfigMap`, or another namespace no ReferenceGrant opens. `reason` is
    /// the listener `ResolvedRefs` reason the Gateway API names for it.
    CACertificateRefInvalid {
        listener: String,
        reference: String,
        reason: &'static str,
    },
    /// A `spec.tls.frontend` `caCertificateRefs` entry naming a ConfigMap this
    /// controller may read, for the HTTPS `listener` it covers: this
    /// controller validates no client certificate, so it never looks the
    /// ConfigMap up or checks its `ca.crt`.
    /// It is never taken for a valid reference: the listener's `ResolvedRefs`
    /// is `False` / `CACertificateRefNotResolved` (a reason of this
    /// controller's, the Gateway API's own ones each saying the reference is
    /// invalid).
    CACertificateRefNotResolved {
        listener: String,
        reference: String,
    },
    /// Every `caCertificateRefs` entry the HTTPS `listener` would validate
    /// client certificates against is invalid on its face
    /// ([`Problem::CACertificateRefInvalid`]): `Accepted: False` /
    /// `NoValidCACertificate`, as the Gateway API requires, rather than
    /// `UnsupportedValue`.
    NoValidCACertificate {
        listener: String,
    },
    /// No infrastructure parameter kinds are supported. Reject the Gateway
    /// instead of claiming to apply configuration that was never interpreted.
    GatewayParametersUnsupported {
        reference: String,
    },
    /// A Gateway `spec.addresses` entry of a type this controller cannot
    /// serve: anything but `IPAddress` and `Hostname`, the two kinds of
    /// address a Service has. The Gateway API rejects such a Gateway
    /// (`Accepted: False` / `UnsupportedAddress`), and like one with an
    /// unsupported `parametersRef` it programs nothing.
    GatewayAddressUnsupported {
        address_type: String,
        /// `None` when the entry has no value.
        value: Option<String>,
    },
    /// The Gateway's `spec.allowedListeners` asks for ListenerSets, which this
    /// controller never attaches: a Gateway serves only the listeners it
    /// declares itself. Not reported for `from: None` (or no field at all),
    /// which asks for exactly that. `selector_unevaluable` says why a
    /// `from: Selector` admits nothing (fail closed); the ListenerSets it
    /// refuses are not told.
    AllowedListenersUnsupported {
        selector_unevaluable: Option<String>,
    },
    /// A ListenerSet names one of our Gateways, whose `spec.allowedListeners`
    /// does not admit it (`reason` says why, in the Gateway's terms).
    ListenerSetNotAllowed {
        gateway: String,
        reason: String,
    },
    /// A ListenerSet the Gateway admits. It is refused all the same: this
    /// controller attaches no ListenerSet listener, so none of its listeners
    /// would carry traffic.
    ListenerSetUnsupported {
        gateway: String,
    },
}

impl Problem {
    /// Machine-readable CamelCase reason (the variant name) — the shape
    /// Kubernetes wants for Event reasons and condition reasons.
    pub fn reason(&self) -> &'static str {
        match self {
            Problem::SecretNotFound { .. } => "SecretNotFound",
            Problem::TlsEntryWithoutSecret => "TlsEntryWithoutSecret",
            Problem::TlsEntryWithoutHosts { .. } => "TlsEntryWithoutHosts",
            Problem::InvalidCertificate { .. } => "InvalidCertificate",
            Problem::CertificateNameClaimed { .. } => "CertificateNameClaimed",
            Problem::CertificateHostMismatch { .. } => "CertificateHostMismatch",
            Problem::NonServiceBackend => "NonServiceBackend",
            Problem::DefaultBackendUnsupported => "DefaultBackendUnsupported",
            Problem::ServiceNotFound { .. } => "ServiceNotFound",
            Problem::ServicePortNotFound { .. } => "ServicePortNotFound",
            Problem::ServicePortProtocolMismatch { .. } => "ServicePortProtocolMismatch",
            Problem::NoReadyEndpoints { .. } => "NoReadyEndpoints",
            Problem::ExternalNameServiceUnsupported { .. } => "ExternalNameServiceUnsupported",
            Problem::FqdnEndpointsUnsupported { .. } => "FqdnEndpointsUnsupported",
            Problem::InvalidHealthCheck { .. } => "InvalidHealthCheck",
            Problem::HealthCheckNotApplied { .. } => "HealthCheckNotApplied",
            Problem::HealthCheckAnnotationsIgnored { .. } => "HealthCheckAnnotationsIgnored",
            Problem::RouteCollision { .. } => "RouteCollision",
            Problem::DuplicateMatch { .. } => "DuplicateMatch",
            Problem::InvalidPathRegex { .. } => "InvalidPathRegex",
            Problem::InvalidHostname { .. } => "InvalidHostname",
            Problem::HostnameWithoutCertificate { .. } => "HostnameWithoutCertificate",
            Problem::DefaultCertificateServed { .. } => "DefaultCertificateServed",
            Problem::UnsupportedTlsMode { .. } => "UnsupportedTlsMode",
            Problem::UnsupportedProtocol { .. } => "UnsupportedProtocol",
            Problem::UnsupportedAppProtocol { .. } => "UnsupportedAppProtocol",
            Problem::BackendTlsPolicyUnsupported { .. } => "BackendTlsPolicyUnsupported",
            Problem::UnsupportedGrpcAppProtocol { .. } => "UnsupportedAppProtocol",
            Problem::GrpcNeedsCleartextHttp2 { .. } => "GrpcNeedsCleartextHttp2",
            Problem::PortNotExposed { .. } => "PortNotExposed",
            Problem::ProtocolNotExposed { .. } => "ProtocolNotExposed",
            Problem::ListenerPortNotOwned { .. } => "ListenerPortNotOwned",
            Problem::L4RouteConflict { .. } => "L4RouteConflict",
            Problem::WeightedBackendsUnsupported => "WeightedBackendsUnsupported",
            Problem::WeightedRuleNotServed { .. } => "WeightedRuleNotServed",
            Problem::WeightedClusterIgnoresAnnotation { .. } => "WeightedClusterIgnoresAnnotation",
            Problem::ZeroWeightBackendUnsupported { .. } => "ZeroWeightBackendUnsupported",
            Problem::TimeoutsUnsupported => "TimeoutsUnsupported",
            Problem::RetryUnsupported { .. } => "RetryUnsupported",
            Problem::QueryMatchUnsupported => "QueryMatchUnsupported",
            Problem::UnknownMatchValue { .. } => "UnknownMatchValue",
            Problem::HeaderMatchRefused { .. } => "HeaderMatchRefused",
            Problem::GrpcMethodMatchRefused { .. } => "GrpcMethodMatchRefused",
            Problem::AnsweredUnavailable { .. } => "AnsweredUnavailable",
            Problem::RouteKindConflict { .. } => "RouteKindConflict",
            Problem::GrpcMatchUnordered { .. } => "GrpcMatchUnordered",
            Problem::UnavailableMatchUnordered { .. } => "UnavailableMatchUnordered",
            Problem::UnavailableMatchRefused { .. } => "UnavailableMatchRefused",
            Problem::GrpcRegexMatchLimit { .. } => "GrpcRegexMatchLimit",
            Problem::HeaderMatchPrecedenceLimit { .. } => "HeaderMatchPrecedenceLimit",
            Problem::HeaderMatchLimit { .. } => "HeaderMatchLimit",
            Problem::HeaderMatchOutranksRoute { .. } => "HeaderMatchOutranksRoute",
            Problem::HeaderMatchOverlap { .. } => "HeaderMatchOverlap",
            Problem::HeaderMatchCopyKeyTaken { .. } => "HeaderMatchCopyKeyTaken",
            Problem::NamespaceSelectorInvalid { .. } => "NamespaceSelectorInvalid",
            Problem::FilterUnsupported { .. } => "FilterUnsupported",
            Problem::BackendRefNotPermitted { .. } => "BackendRefNotPermitted",
            Problem::GatewaySpecUnsupported { .. } => "GatewaySpecUnsupported",
            Problem::ListenerTlsOptionsUnsupported { .. } => "ListenerTlsOptionsUnsupported",
            Problem::ClientCertificateValidationUnsupported { .. } => {
                "ClientCertificateValidationUnsupported"
            }
            Problem::CACertificateRefInvalid { .. } => "CACertificateRefInvalid",
            Problem::CACertificateRefNotResolved { .. } => "CACertificateRefNotResolved",
            Problem::NoValidCACertificate { .. } => "NoValidCACertificate",
            Problem::GatewayParametersUnsupported { .. } => "GatewayParametersUnsupported",
            Problem::GatewayAddressUnsupported { .. } => "GatewayAddressUnsupported",
            Problem::AllowedListenersUnsupported { .. } => "AllowedListenersUnsupported",
            Problem::ListenerSetNotAllowed { .. } => "ListenerSetNotAllowed",
            Problem::ListenerSetUnsupported { .. } => "ListenerSetUnsupported",
        }
    }

    /// The listener this problem is scoped to, when the variant carries one —
    /// lets per-listener status conditions cite their own problems.
    pub fn listener(&self) -> Option<&str> {
        match self {
            Problem::PortNotExposed { listener, .. }
            | Problem::ListenerPortNotOwned { listener, .. }
            | Problem::NamespaceSelectorInvalid { listener, .. }
            | Problem::ListenerTlsOptionsUnsupported { listener, .. }
            | Problem::ClientCertificateValidationUnsupported { listener, .. }
            | Problem::CACertificateRefInvalid { listener, .. }
            | Problem::CACertificateRefNotResolved { listener, .. }
            | Problem::NoValidCACertificate { listener }
            | Problem::GrpcNeedsCleartextHttp2 { listener } => Some(listener),
            Problem::InvalidHostname { listener, .. }
            | Problem::CertificateNameClaimed { listener, .. } => listener.as_deref(),
            _ => None,
        }
    }
}

/// The part of an HTTPRoute rule's `retry` that Sōzu cannot honour
/// ([`Problem::RetryUnsupported`]).
///
/// Sōzu retries on its own, on every route, whatever the route says: a
/// refused or timed-out backend connection fails over to a backend the
/// request has not tried, and an idempotent request whose idle pooled backend
/// connection was closed before any answer is re-sent. Both happen at once,
/// within `max_connection_attempts` (5 by default, the first attempt
/// included), which the controller does not set. Sōzu never retries on a
/// response status. A rule that forwards nothing (a redirect, or no
/// backendRef) makes no retry, so only [`RetryGap::Backoff`] applies to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum RetryGap {
    /// `backoff` is set. The Gateway API asks an implementation that retries
    /// with no backoff for `Accepted: False` / `UnsupportedValue` on the route
    /// whenever the field is set, its other rules valid or not; the rule is
    /// skipped.
    Backoff,
    /// `attempts` asks for no retries, which the Gateway API says MUST
    /// disable them. Sōzu's own retries cannot be switched off per route, and
    /// serving the rule would do what its author ruled out; the rule is
    /// skipped, a dropped rule like one with a filter that cannot be honoured.
    /// (The v1.7.0 CRD refuses a negative value.)
    Disabled { attempts: i64 },
    /// `codes` is set: no response status is retried. The rule is served
    /// without it, and the backend's answer reaches the client as it is.
    Codes,
    /// `attempts` of at least one is not applied: Sōzu's own budget bounds
    /// the retries of a failed connection. The rule is served without it.
    /// (An unset `attempts` is no gap: see `gateway::retry_gaps`.)
    Attempts { attempts: i64 },
}

impl RetryGap {
    /// Whether this gap takes the rule out (a dropped rule, reported with
    /// `UnsupportedValue`), rather than serving it without the field.
    pub fn skips_rule(self) -> bool {
        matches!(self, RetryGap::Backoff | RetryGap::Disabled { .. })
    }

    /// Whether this gap rejects the whole route (`Accepted: False` /
    /// `UnsupportedValue`), its other rules valid or not, rather than
    /// leaving it accepted with the rule in `PartiallyInvalid`: what the
    /// Gateway API asks on `backoff` alone.
    pub fn rejects_route(self) -> bool {
        matches!(self, RetryGap::Backoff)
    }
}

/// One SNI name a certificate lost ([`Problem::CertificateNameClaimed`]), and
/// the object that keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct ClaimedName {
    /// As this object spelled it.
    pub name: String,
    /// `Ingress` or `Gateway`.
    pub owner_kind: &'static str,
    /// `namespace/name`.
    pub owner: String,
}

/// The object holding a contested route key ([`Problem::RouteCollision`]).
///
/// Its fields identify it fully, for the controller's own log. What the losing
/// object's tenant reads (conditions, Events) is the `Display` form: the kind
/// and `namespace/name` within one namespace, and only the kind of an object
/// in another one, whose names are not that tenant's to learn.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct RouteHolder {
    /// `Ingress`, `HTTPRoute` or `GRPCRoute`.
    pub kind: &'static str,
    /// `namespace/name`. Boxed: a wider variant would cost `Problem` its
    /// niche, as [`Problem::HeaderMatchOutranksRoute`] explains.
    pub object: Box<str>,
    /// Whether it lives in another namespace than the object that lost.
    pub foreign: bool,
}

impl std::fmt::Display for RouteHolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.foreign {
            write!(f, "another namespace's {}", self.kind)
        } else {
            write!(f, "{} {}", self.kind, self.object)
        }
    }
}

/// The most a [`Problem::CertificateNameClaimed`] message takes, in bytes.
///
/// The message is an Event note, which the apiserver refuses past 1 kB
/// (kube-runtime's `Event::note`), and the controller records a refused
/// publication as seen, so it is never retried: an over-long message is a
/// report lost for good. Its pieces are tenant-chosen and long — a name
/// inferred from a certificate takes up to 4096 bytes, an owner's
/// `namespace/name` up to 317, a Secret name up to 253 — so the budget is
/// enforced rather than assumed, with room to spare under the limit.
const CLAIMED_NAMES_MESSAGE_BUDGET: usize = 900;

/// The most a [`Problem::GatewayAddressUnsupported`] message takes, in bytes,
/// for the same reason: it is an Event note too.
const ADDRESS_MESSAGE_BUDGET: usize = 900;

/// `s` cut to at most `max` bytes at a character boundary, `…` marking the
/// cut, so a cut never splits a UTF-8 sequence and is never silent. Public for
/// the controller, which bounds every message it hands the apiserver.
pub fn clip(s: &str, max: usize) -> std::borrow::Cow<'_, str> {
    const MARK: &str = "…";
    if s.len() <= max {
        return std::borrow::Cow::Borrowed(s);
    }
    let mut end = max.saturating_sub(MARK.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!("{}{MARK}", &s[..end]))
}

/// The [`Problem::CertificateNameClaimed`] message, within
/// [`CLAIMED_NAMES_MESSAGE_BUDGET`]: each tenant-chosen piece is clipped so no
/// one of them crowds out the rest, a few names are listed, only while they
/// fit, and the others are counted.
fn claimed_names_message(secret: &str, names: &[ClaimedName]) -> String {
    /// A Secret name, a claimed name or an owner, each; with the fixed text,
    /// the header and one listed name always fit the budget.
    const PIECE: usize = 200;
    /// Names listed at most, the others counted.
    const SHOWN: usize = 3;
    let claimant = |c: &ClaimedName| {
        format!(
            "{:?} ({} {})",
            clip(&c.name, PIECE),
            c.owner_kind,
            clip(&c.owner, PIECE)
        )
    };
    let secret = clip(secret, PIECE);
    let message = match names {
        [one] => format!(
            "SNI name {:?} is claimed at this listener by {} {}, created earlier (or first by \
             namespace/name); the certificate from Secret {secret:?} does not serve it",
            clip(&one.name, PIECE),
            one.owner_kind,
            clip(&one.owner, PIECE)
        ),
        _ => {
            let mut message = format!(
                "{} SNI names are claimed at this listener by objects created earlier (or first \
                 by namespace/name); the certificate from Secret {secret:?} does not serve them: ",
                names.len()
            );
            // Room kept for the count, at its longest.
            let tail = format!(" and {} more", names.len()).len();
            let mut shown = 0;
            for claimed in names.iter().take(SHOWN) {
                let sep = if shown == 0 { "" } else { ", " };
                let item = claimant(claimed);
                if shown > 0
                    && message.len() + sep.len() + item.len() + tail > CLAIMED_NAMES_MESSAGE_BUDGET
                {
                    break;
                }
                message.push_str(sep);
                message.push_str(&item);
                shown += 1;
            }
            if names.len() > shown {
                message.push_str(&format!(" and {} more", names.len() - shown));
            }
            message
        }
    };
    // A no-op with the pieces clipped above, unless escaping one for `{:?}`
    // grew it past its clip: the bound holds whatever the input.
    clip(&message, CLAIMED_NAMES_MESSAGE_BUDGET).into_owned()
}

/// The [`Problem::CertificateHostMismatch`] message, within
/// [`EVENT_NOTE_BUDGET`]: a few hosts are listed, each clipped so that they
/// always fit, and the others are counted.
fn host_mismatch_message(secret: &str, hosts: &[String]) -> String {
    /// The Secret name or a host, each: with the fixed text and the count,
    /// [`SHOWN`] hosts fit the budget at their longest.
    const PIECE: usize = 150;
    /// Hosts listed at most, the others counted.
    const SHOWN: usize = 3;
    let listed: Vec<String> = hosts
        .iter()
        .take(SHOWN)
        .map(|h| format!("{:?}", clip(h, PIECE)))
        .collect();
    let mut message = format!(
        "the certificate in Secret {:?} does not cover every TLS host it is declared for: \
         clients that check the name refuse it for {}",
        clip(secret, PIECE),
        listed.join(", ")
    );
    if hosts.len() > SHOWN {
        message.push_str(&format!(" and {} more", hosts.len() - SHOWN));
    }
    message
}

/// The [`Problem::DefaultCertificateServed`] message: the first few names,
/// the others counted.
fn default_certificate_message(hostnames: &[String], listener: &str) -> String {
    /// A hostname or the listener's name, each, up to 253 bytes long; with
    /// the fixed text, the names listed always fit [`EVENT_NOTE_BUDGET`].
    const PIECE: usize = 120;
    /// Names listed at most.
    const SHOWN: usize = 3;
    let mut names = hostnames
        .iter()
        .take(SHOWN)
        .map(|name| format!("{:?}", clip(name, PIECE)))
        .collect::<Vec<_>>()
        .join(", ");
    if hostnames.len() > SHOWN {
        names.push_str(&format!(" and {} more", hostnames.len() - SHOWN));
    }
    let wildcard = if hostnames.iter().any(|name| name.starts_with("*.")) {
        " (under a wildcard, for every name without a certificate of its own)"
    } else {
        ""
    };
    format!(
        "no certificate at HTTPS listener {}, which declares no hostname, is registered for \
         {names}: still served there, but with Sōzu's default certificate, which TLS clients \
         refuse{wildcard}; add a certificate naming the hostname to the listener",
        clip(listener, PIECE)
    )
}

/// The most any [`Problem`] message takes, in bytes. Every message is an
/// Event note, refused past 1 kB and then never retried (see
/// [`CLAIMED_NAMES_MESSAGE_BUDGET`], the same budget), and many carry
/// tenant-chosen pieces — a GRPCRoute service or method takes up to 1024
/// bytes, a regex as many — so the whole message is bounded, whatever its
/// pieces. Messages built from long pieces clip each first
/// ([`MESSAGE_PIECE`]), so that no one of them crowds out the rest.
const EVENT_NOTE_BUDGET: usize = CLAIMED_NAMES_MESSAGE_BUDGET;

/// The most one tenant-chosen piece of a [`Problem`] message takes, in bytes
/// (a match, a hostname, a route's `Kind namespace/name`).
const MESSAGE_PIECE: usize = 200;

/// A [`Problem::RouteCollision`] message: `before`, the contested host and
/// path, then `after`, which names the holder. The path takes what the rest
/// leaves of [`EVENT_NOTE_BUDGET`], never less than a [`MESSAGE_PIECE`]: a long
/// one cannot push the holder out, and two paths of one object are not cut to
/// one text, hence one Event, any sooner than the budget requires.
fn collision_message(before: &str, hostname: &str, path: &str, after: &str) -> String {
    let hostname = clip(hostname, MESSAGE_PIECE);
    let room = EVENT_NOTE_BUDGET.saturating_sub(before.len() + hostname.len() + after.len());
    let path = clip(path, room.max(MESSAGE_PIECE));
    format!("{before}{hostname}{path}{after}")
}

/// Human one-liner carrying the *detail* (which Secret, which Service, which
/// port) — what status condition messages and Events show to users, so they
/// can self-diagnose without controller log access — within
/// [`EVENT_NOTE_BUDGET`].
impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&clip(
            &Unbounded(self, MESSAGE_PIECE).to_string(),
            EVENT_NOTE_BUDGET,
        ))
    }
}

/// The most the report nested in a [`Problem::UnavailableMatchUnordered`]
/// takes, in bytes: with that message's own text and hostname, within
/// [`EVENT_NOTE_BUDGET`].
const NESTED_REPORT_BUDGET: usize = 3 * MESSAGE_PIECE;

/// `skip`'s message within [`NESTED_REPORT_BUDGET`]: its pieces are cut
/// shorter where it does not fit whole, never the reason after them, which the
/// owner of a refused route reads nowhere else.
fn nested_report(skip: &Problem) -> String {
    let shares = [MESSAGE_PIECE, MESSAGE_PIECE / 2, MESSAGE_PIECE / 4];
    let mut message = String::new();
    for share in shares {
        message = Unbounded(skip, share).to_string();
        if message.len() <= NESTED_REPORT_BUDGET {
            break;
        }
    }
    clip(&message, NESTED_REPORT_BUDGET).into_owned()
}

/// A [`Problem`]'s message before [`EVENT_NOTE_BUDGET`] bounds it, and the
/// share its reports of a skipped match cut their pieces from
/// ([`MESSAGE_PIECE`], less for [`nested_report`]).
struct Unbounded<'a>(&'a Problem, usize);

impl std::fmt::Display for Unbounded<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let piece = self.1;
        match self.0 {
            Problem::SecretNotFound { secret } => write!(f, "TLS Secret {secret:?} not found"),
            Problem::TlsEntryWithoutSecret => {
                write!(f, "Ingress TLS entry has no secretName; its hosts stay plain HTTP")
            }
            Problem::TlsEntryWithoutHosts { secret } => {
                write!(f, "Ingress TLS entry for Secret {secret:?} lists no hosts; the certificate was skipped and the rule hosts stay plain HTTP")
            }
            Problem::InvalidCertificate { secret, reason } => {
                write!(f, "TLS Secret {secret:?} holds unusable material: {reason}")
            }
            Problem::CertificateNameClaimed { secret, names, .. } => {
                f.write_str(&claimed_names_message(secret, names))
            }
            Problem::CertificateHostMismatch { secret, hosts } => {
                f.write_str(&host_mismatch_message(secret, hosts))
            }
            Problem::NonServiceBackend => write!(f, "only Service backends are supported"),
            Problem::DefaultBackendUnsupported => {
                write!(f, "spec.defaultBackend is not supported and was ignored (rules still apply)")
            }
            Problem::ServiceNotFound { service } => {
                write!(f, "backend Service {service:?} not found")
            }
            Problem::ServicePortNotFound { service, port } => {
                write!(f, "port {port:?} not found on Service {service:?}")
            }
            Problem::ServicePortProtocolMismatch {
                service,
                port,
                protocol,
                exposed,
            } => write!(
                f,
                "Service {service:?} exposes port {port} over {} but not over {protocol}, which \
                 this route forwards",
                exposed.join(" and ")
            ),
            Problem::NoReadyEndpoints { service } => {
                write!(f, "Service {service:?} has no ready endpoints")
            }
            Problem::ExternalNameServiceUnsupported { service } => write!(
                f,
                "Service {service:?} is of type ExternalName, which is not supported: its \
                 external name is never resolved, only pod IPs from EndpointSlices are used as \
                 backends"
            ),
            Problem::FqdnEndpointsUnsupported { service } => write!(
                f,
                "Service {service:?} has an EndpointSlice of addressType \"FQDN\", which is not supported (backends must be pod IPs); the slice was ignored"
            ),
            Problem::InvalidHealthCheck { service, reason } => write!(
                f,
                "Service {service:?} asks for a health check Sōzu cannot run ({reason}); its \
                 backends are not health-checked"
            ),
            Problem::HealthCheckNotApplied { service, reason } => write!(
                f,
                "Service {service:?} gets no health check: {reason}"
            ),
            Problem::HealthCheckAnnotationsIgnored { service } => write!(
                f,
                "the sozu.io/health-check* annotations of Service {service:?} are ignored: this \
                 gateway's operator turned them off, and only its own health-check setting counts"
            ),
            // A lost route key and the header matches below name pieces the
            // tenants chose, a header value of up to 4096 characters among
            // them, before the text that says why: each is clipped to a share
            // that leaves room for that text and the longest `reason`, so
            // `EVENT_NOTE_BUDGET` never cuts it off.
            Problem::RouteCollision {
                hostname,
                path,
                winner,
                kind_twin: true,
                ..
            } => f.write_str(&collision_message(
                "the match on host+path ",
                hostname,
                path,
                &format!(
                    " spells the route key of the frontend \
                     of {winner} in the other regex kind (one read against the request path alone, \
                     the other against the target with its query); Sōzu would hold both and rank \
                     them by the order it added them where both match, so this match was dropped"
                ),
            )),
            Problem::RouteCollision {
                hostname,
                path,
                winner,
                key_only: false,
                ..
            } => f.write_str(&collision_message(
                "host+path ",
                hostname,
                path,
                &format!(" is already served by {winner}; this route was dropped"),
            )),
            Problem::RouteCollision {
                hostname,
                path,
                winner,
                key_only: true,
                ..
            } => f.write_str(&collision_message(
                "the match on host+path ",
                hostname,
                path,
                &format!(
                    " shares Sōzu's route key with the \
                     frontend of {winner} and was dropped"
                ),
            )),
            Problem::DuplicateMatch {
                hostname,
                path,
                winner,
                shadowed,
                slash_folded,
            } => write!(
                f,
                "host+path {}{} is listed more than once in this Ingress, with different \
                 backends: {}, listed earlier, serves it and {} gets none of its requests{}",
                clip(hostname, MESSAGE_PIECE),
                clip(path, MESSAGE_PIECE),
                clip(winner, MESSAGE_PIECE),
                clip(shadowed, MESSAGE_PIECE),
                if *slash_folded {
                    " (a trailing slash does not tell two Prefix paths apart)"
                } else {
                    ""
                }
            ),
            Problem::InvalidPathRegex { path, reason } => write!(
                f,
                "path {path:?} is not a regular expression Sōzu can compile ({reason}); no \
                 route was programmed for it"
            ),
            Problem::InvalidHostname {
                hostname,
                reason,
                listener: None,
            } => write!(
                f,
                "hostname {hostname:?} cannot be parsed by Sōzu ({reason}); no route was \
                 programmed for it"
            ),
            Problem::InvalidHostname {
                hostname,
                reason,
                listener: Some(listener),
            } => write!(
                f,
                "listener {listener} hostname {hostname:?} cannot be parsed by Sōzu ({reason}); \
                 the listener serves no routes"
            ),
            Problem::HostnameWithoutCertificate { hostname, listener } => write!(
                f,
                "hostname {hostname:?} is more than one label under the wildcard of HTTPS \
                 listener {listener}, whose certificate covers one label, and no certificate \
                 at that listener is registered for it; it is not served there, rather than \
                 with Sōzu's default certificate"
            ),
            Problem::DefaultCertificateServed {
                hostnames,
                listener,
            } => f.write_str(&default_certificate_message(hostnames, listener)),
            Problem::UnsupportedTlsMode { mode } => {
                write!(f, "TLS mode {mode:?} is not supported (Terminate only)")
            }
            Problem::UnsupportedProtocol { protocol } => write!(
                f,
                "listener protocol {protocol:?} is not supported (HTTP, HTTPS, TCP and UDP are)"
            ),
            Problem::UnsupportedAppProtocol {
                service,
                port,
                app_protocol,
            } => write!(
                f,
                "Service {service:?} port {port} declares appProtocol {app_protocol:?}, which \
                 needs TLS to the backend, and Sōzu cannot open TLS to a backend; the route \
                 still sends it cleartext HTTP/1.1"
            ),
            Problem::BackendTlsPolicyUnsupported {
                policy,
                service,
                port,
                layer4: false,
            } => write!(
                f,
                "BackendTLSPolicy {policy} asks for TLS to Service {service:?} port {port}, and \
                 Sōzu cannot open TLS to a backend; the port is programmed with no backends, so \
                 Sōzu answers its requests 503 rather than send them in cleartext"
            ),
            Problem::BackendTlsPolicyUnsupported {
                policy,
                service,
                port,
                layer4: true,
            } => write!(
                f,
                "BackendTLSPolicy {policy} asks for TLS to Service {service:?} port {port}, which \
                 an HTTP route also reaches, and Sōzu cannot open TLS to a backend; the port is \
                 programmed with no backends rather than sent cleartext HTTP, and this route \
                 shares it, so its connections are closed"
            ),
            Problem::UnsupportedGrpcAppProtocol {
                service,
                port,
                app_protocol,
            } => write!(
                f,
                "Service {service:?} port {port} declares appProtocol {app_protocol:?}, which \
                 needs TLS to the backend, and Sōzu cannot open TLS to a backend; the GRPCRoute \
                 still sends it cleartext HTTP/2"
            ),
            Problem::GrpcNeedsCleartextHttp2 { listener } => write!(
                f,
                "listener {listener} is an HTTP listener, and this gateway does not serve \
                 cleartext HTTP/2 by prior knowledge on it (chart value sozu.h2cPriorKnowledge), \
                 which gRPC without TLS needs; GRPCRoutes are not admitted there"
            ),
            Problem::PortNotExposed {
                listener,
                declared,
                protocol,
                exposed,
            } => write!(
                f,
                "listener {listener} declares port {declared}, which this gateway does not expose \
                 for {protocol}; exposed: {exposed:?}"
            ),
            Problem::ProtocolNotExposed { protocol } => write!(
                f,
                "this gateway exposes no {protocol} port; nothing of the Ingress is served over \
                 {protocol}"
            ),
            Problem::ListenerPortNotOwned {
                listener,
                port,
                owner,
                claimed_by,
            } => write!(
                f,
                "listener {listener} declares L4 port {port}, which is reserved for namespace \
                 {owner}; this Gateway is in {claimed_by}"
            ),
            Problem::L4RouteConflict {
                port,
                protocol,
                winner,
            } => write!(
                f,
                "{protocol} port {port} is already claimed by route {winner} (older, or first by \
                 name); this route remains accepted but does not receive traffic"
            ),
            Problem::WeightedBackendsUnsupported => write!(
                f,
                "multiple backendRefs (weighted split) are not supported"
            ),
            Problem::WeightedRuleNotServed {
                reference,
                weight,
                cause,
            } => write!(f, "backendRef {reference} with weight {weight} {cause}"),
            Problem::WeightedClusterIgnoresAnnotation {
                service,
                annotation,
                reason,
            } => write!(
                f,
                "{annotation} on Service {service} is not applied to this weighted rule: {reason}"
            ),
            Problem::ZeroWeightBackendUnsupported { service } => write!(
                f,
                "backendRef {service:?} with weight 0 is its rule's only backendRef, so the rule \
                 must forward nothing, which Sōzu cannot do as asked (an HTTPRoute would need a \
                 500 Sōzu cannot answer, a GRPCRoute's calls are answered UNAVAILABLE instead; a \
                 TCPRoute or UDPRoute drains only with several backendRefs); the rule does not \
                 route to it"
            ),
            Problem::TimeoutsUnsupported => {
                write!(f, "rule.timeouts has no Sōzu equivalent; the rule routes without it")
            }
            Problem::RetryUnsupported { gap } => match gap {
                RetryGap::Backoff => write!(
                    f,
                    "rule.retry.backoff cannot be honoured: Sōzu retries a failed backend \
                     connection at once, with no backoff between attempts; the rule was skipped"
                ),
                RetryGap::Disabled { attempts } => write!(
                    f,
                    "rule.retry.attempts {attempts} asks for no retries, which Sōzu cannot switch \
                     off per route (it fails a refused or timed-out backend connection over to \
                     another backend, and re-sends an idempotent request whose idle backend \
                     connection was closed); the rule was skipped"
                ),
                RetryGap::Codes => write!(
                    f,
                    "rule.retry.codes cannot be honoured: Sōzu never retries on a response \
                     status, so the backend's answer is returned as it is; the rule routes \
                     without it"
                ),
                RetryGap::Attempts { attempts } => write!(
                    f,
                    "rule.retry.attempts {attempts} is not applied: Sōzu bounds the retries of a \
                     failed backend connection with its own budget, on every route (5 attempts \
                     by default, the first included); the rule routes without it"
                ),
            },
            Problem::QueryMatchUnsupported => write!(
                f,
                "query parameter matches are not supported by Sōzu; the match was skipped"
            ),
            Problem::UnknownMatchValue { field } => write!(
                f,
                "match {field} holds a value this controller build does not know (its Gateway API \
                 CRDs are newer than the types it was generated against); the match was skipped"
            ),
            Problem::HeaderMatchRefused { header, reason } => write!(
                f,
                "header match on {header:?} cannot be honoured ({reason}); the match was skipped"
            ),
            Problem::GrpcMethodMatchRefused { method, reason } => write!(
                f,
                "gRPC method match {:?} cannot be honoured ({}); the match was skipped",
                clip(method, MESSAGE_PIECE),
                clip(reason, 2 * MESSAGE_PIECE)
            ),
            Problem::AnsweredUnavailable { cause } => write!(
                f,
                "the rule cannot be served as asked: {cause}; its matches are answered \
                 UNAVAILABLE (an HTTP 503 from Sōzu) rather than left to another rule"
            ),
            Problem::RouteKindConflict {
                listener,
                hostname,
                winner,
            } => write!(
                f,
                "{}, older, is attached to listener {} for hostnames this route's intersect \
                 ({}); HTTPRoute and GRPCRoute rules are never merged on one listener, so this \
                 route is not attached to it",
                clip(winner, 2 * MESSAGE_PIECE),
                clip(listener, MESSAGE_PIECE),
                clip(hostname, MESSAGE_PIECE)
            ),
            Problem::GrpcMatchUnordered {
                hostname,
                method_match,
                route,
                reason,
            } => write!(
                f,
                "gRPC match {} on {} was skipped: {} ranks higher for calls both match, and \
                 {reason}",
                clip(method_match, piece),
                clip(hostname, piece / 2),
                clip(route, 2 * piece)
            ),
            Problem::UnavailableMatchUnordered { hostname, cause } => write!(
                f,
                "this route is not served on {}: a match it answers UNAVAILABLE cannot be kept \
                 in the GRPCRoute order there, and skipping it would hand its calls to a \
                 broader match ({})",
                clip(hostname, MESSAGE_PIECE / 2),
                clip(cause, NESTED_REPORT_BUDGET)
            ),
            Problem::UnavailableMatchRefused { cause, refusal } => write!(
                f,
                "this route serves nothing here: a rule of it cannot be served as asked ({cause}), \
                 so its matches would be answered UNAVAILABLE, but one of them cannot be \
                 programmed ({}), and skipping it would hand the calls it answers to a broader \
                 match",
                // With the fixed text and the longest cause, within budget.
                clip(refusal, 5 * MESSAGE_PIECE / 2)
            ),
            Problem::GrpcRegexMatchLimit { hostname, limit } => write!(
                f,
                "more than {limit} gRPC method-alone or RegularExpression matches target \
                 {hostname}; this one, past the first {limit} by route age, was skipped there"
            ),
            Problem::HeaderMatchPrecedenceLimit { hostname, limit } => write!(
                f,
                "keeping Gateway API precedence for a header match on {hostname} would take more \
                 than {limit} copies of the more specific routes there; the match was skipped on \
                 that hostname"
            ),
            Problem::HeaderMatchLimit { hostname, limit } => write!(
                f,
                "more than {limit} header matches target {hostname}; past the first {limit} \
                 (oldest route first, then namespace/name, then rule order) they are skipped on \
                 that hostname, and this route's match is among them"
            ),
            Problem::HeaderMatchOutranksRoute {
                hostname,
                header_match,
                route,
                copy_of: None,
                reason,
            } => write!(
                f,
                "the header match {header_match} on {hostname} would outrank the more specific \
                 route {route} ({reason}); the match was skipped on that hostname",
                header_match = clip(header_match, piece),
                hostname = clip(hostname, piece),
                route = clip(route, piece)
            ),
            Problem::HeaderMatchOutranksRoute {
                hostname,
                header_match,
                route,
                copy_of: Some(copied),
                reason,
            } => write!(
                f,
                "the header match {header_match} on {hostname} needs the more specific route \
                 {copied} copied above it, and a request that copy and a copy of the more \
                 specific route {route} can both match goes to the latter under Gateway API \
                 precedence, which Sōzu would not do in every order it may hold the two \
                 ({reason}); the match was skipped on that hostname",
                header_match = clip(header_match, 3 * piece / 4),
                hostname = clip(hostname, piece / 2),
                copied = clip(copied, piece / 2),
                route = clip(route, piece / 2)
            ),
            Problem::HeaderMatchOverlap {
                hostname,
                header_match,
                route,
                copy_of: None,
                reason,
            } => write!(
                f,
                "a request the header match {header_match} and {route} on {hostname} can both \
                 match goes to the latter under Gateway API precedence, and Sōzu would not serve \
                 it there in every order it may hold the two ({reason}); the match was skipped on \
                 that hostname",
                header_match = clip(header_match, piece),
                route = clip(route, piece),
                hostname = clip(hostname, 3 * piece / 4)
            ),
            Problem::HeaderMatchOverlap {
                hostname,
                header_match,
                route,
                copy_of: Some(copied),
                reason,
            } => write!(
                f,
                "the header match {header_match} on {hostname} needs the more specific route \
                 {copied} copied above it, and a request that copy and {route} can both match \
                 goes to the latter under Gateway API precedence, which Sōzu would not do in \
                 every order it may hold the two ({reason}); the match was skipped on that \
                 hostname",
                header_match = clip(header_match, 3 * piece / 4),
                hostname = clip(hostname, piece / 2),
                copied = clip(copied, piece / 2),
                route = clip(route, 3 * piece / 4)
            ),
            Problem::HeaderMatchCopyKeyTaken {
                hostname,
                header_match,
                route,
                holder,
            } => write!(
                f,
                "keeping Gateway API precedence for the header match {header_match} on \
                 {hostname} needs the more specific route {route} copied above it, and {holder} \
                 already holds the Sōzu route key that copy needs with a different match; the \
                 match was skipped on that hostname",
                header_match = clip(header_match, piece),
                hostname = clip(hostname, 3 * piece / 4),
                route = clip(route, piece / 2),
                holder = clip(holder, piece)
            ),
            Problem::NamespaceSelectorInvalid { listener, reason } => write!(
                f,
                "listener {listener:?} has an allowedRoutes.namespaces.selector this controller \
                 cannot evaluate ({reason}); the listener admits no routes (fail closed)"
            ),
            Problem::FilterUnsupported { kind } => write!(f, "unsupported filter: {kind}"),
            Problem::BackendRefNotPermitted { reference } => write!(
                f,
                "cross-namespace reference {reference} is not permitted (no ReferenceGrant covers it)"
            ),
            Problem::GatewaySpecUnsupported { field } => write!(
                f,
                "Gateway field {field} is not honoured by this controller and is ignored"
            ),
            Problem::ListenerTlsOptionsUnsupported { listener, options } => {
                // Up to sixteen names of up to 317 bytes each: a few are
                // listed, each clipped, and the others counted, so the
                // message keeps its end within the budget.
                const SHOWN: usize = 3;
                const NAME: usize = 120;
                let names: Vec<_> = options.iter().take(SHOWN).map(|o| clip(o, NAME)).collect();
                let more = match options.len().saturating_sub(SHOWN) {
                    0 => String::new(),
                    n => format!(" and {n} more"),
                };
                write!(
                    f,
                    "listener {:?} sets tls.options {}{more}, which this controller does not \
                     read: they change nothing about how the listener is served",
                    clip(listener, MESSAGE_PIECE),
                    names.join(", ")
                )
            }
            // The listener name and the reference are tenant-chosen (up to
            // 253 bytes each, a reference four such pieces), and the message
            // is an Event note, refused past 1 kB and never retried (see
            // `CLAIMED_NAMES_MESSAGE_BUDGET`): both are clipped, so every
            // message below stays under 900 bytes.
            Problem::ClientCertificateValidationUnsupported {
                listener,
                port,
                insecure_fallback: false,
            } => write!(
                f,
                "HTTPS listener {:?} (port {port}) is covered by spec.tls.frontend \
                 client-certificate validation, which this controller cannot enforce on Sōzu \
                 yet; the listener is not served rather than served without client \
                 authentication (fail closed)",
                clip(listener, 200)
            ),
            Problem::ClientCertificateValidationUnsupported {
                listener,
                port,
                insecure_fallback: true,
            } => write!(
                f,
                "HTTPS listener {:?} (port {port}) is covered by spec.tls.frontend \
                 client-certificate validation in mode AllowInsecureFallback, which requests \
                 a client certificate and admits a client whatever it presents; Sōzu cannot \
                 request one without refusing one it cannot verify, so the listener is not \
                 served rather than served without that handshake (fail closed)",
                clip(listener, 200)
            ),
            Problem::CACertificateRefInvalid {
                listener,
                reference,
                reason,
            } => {
                let why = match *reason {
                    "InvalidCACertificateKind" => {
                        "is of a kind this controller does not support (only a core ConfigMap is)"
                    }
                    "RefNotPermitted" => "is in another namespace, and no ReferenceGrant permits it",
                    _ => "is invalid",
                };
                write!(
                    f,
                    "spec.tls.frontend caCertificateRef {} of HTTPS listener {:?} {why}",
                    clip(reference, 400),
                    clip(listener, 200)
                )
            }
            Problem::CACertificateRefNotResolved {
                listener,
                reference,
            } => write!(
                f,
                "spec.tls.frontend caCertificateRef {} of HTTPS listener {:?} was not \
                 resolved: this controller validates no client certificate, so it does not look \
                 the ConfigMap up or check its ca.crt",
                clip(reference, 400),
                clip(listener, 200)
            ),
            Problem::NoValidCACertificate { listener } => write!(
                f,
                "HTTPS listener {:?} has no valid spec.tls.frontend caCertificateRef to \
                 validate client certificates against; the listener is not served (fail closed)",
                clip(listener, 200)
            ),
            Problem::GatewayParametersUnsupported { reference } => write!(
                f,
                "Gateway infrastructure.parametersRef {reference} is not supported by this \
                 controller; the Gateway cannot be configured"
            ),
            Problem::GatewayAddressUnsupported {
                address_type,
                value,
            } => {
                // Both pieces are the tenant's, and the value has no grammar
                // for a type the CRD does not know: each is clipped as it is
                // rendered, escapes included, so the note keeps its budget.
                const PIECE: usize = 200;
                let piece = |s: &str| clip(&format!("{s:?}"), PIECE).into_owned();
                let entry = match value {
                    Some(value) => piece(value),
                    None => "with no value".to_string(),
                };
                let message = format!(
                    "Gateway spec.addresses requests an address of type {}, which this \
                     controller cannot assign: a Gateway only has the IPAddress or Hostname \
                     addresses of the Service in front of its proxy, so the Gateway cannot be \
                     accepted (entry {entry})",
                    piece(address_type)
                );
                f.write_str(&clip(&message, ADDRESS_MESSAGE_BUDGET))
            }
            Problem::AllowedListenersUnsupported {
                selector_unevaluable,
            } => {
                write!(
                    f,
                    "spec.allowedListeners.namespaces.from is not None, but this controller \
                     does not support ListenerSets: none is attached to this Gateway, and their \
                     listeners carry no traffic"
                )?;
                match selector_unevaluable {
                    Some(reason) => write!(
                        f,
                        "; its selector cannot be evaluated ({reason}), so every ListenerSet \
                         reads NotAllowed (fail closed)"
                    ),
                    None => Ok(()),
                }
            }
            Problem::ListenerSetNotAllowed { gateway, reason } => write!(
                f,
                "Gateway {gateway} does not allow this ListenerSet: {reason}"
            ),
            Problem::ListenerSetUnsupported { gateway } => write!(
                f,
                "Gateway {gateway} allows this ListenerSet, but this controller does not \
                 support ListenerSets: its listeners are not attached and carry no traffic"
            ),
        }
    }
}

/// Which problems one object's list already holds, so that a report found
/// again is not listed again, without a search of the list per report: an
/// Ingress holds as many distinct problems as it has paths, and `build` runs
/// inline in the global reconcile.
///
/// It reads the list as it grows, whoever appends to it, so between two calls
/// the list may be appended to but nothing in it removed or changed.
#[derive(Default)]
pub(crate) struct Listed {
    seen: HashSet<Problem>,
    /// How many of the list's problems `seen` has taken in.
    read: usize,
}

impl Listed {
    /// Append `problem` to `problems` unless the list holds it.
    pub(crate) fn push_once(&mut self, problems: &mut Vec<Problem>, problem: Problem) {
        self.seen.extend(problems.iter().skip(self.read).cloned());
        if !self.seen.contains(&problem) {
            problems.push(problem.clone());
            self.seen.insert(problem);
        }
        self.read = problems.len();
    }
}

/// Per-Ingress build result for status reporting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IngressResult {
    pub namespace: String,
    pub name: String,
    /// `metadata.uid` of the source object. Kubernetes references an object by
    /// uid as well as by name, so an Event that omits it is not shown by
    /// `kubectl describe` — see [`crate::obj_uid`].
    pub uid: Option<String>,
    pub problems: Vec<Problem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BuildOutput {
    pub ir: ir::Ir,
    /// Per-Ingress results (status/logging).
    pub results: Vec<IngressResult>,
    /// Gateway API results (Phase 2).
    pub gateway_classes: Vec<GatewayClassResult>,
    pub gateways: Vec<GatewayResult>,
    pub routes: Vec<RouteResult>,
    /// One per `BackendTLSPolicy` in the inputs, with an ancestor per Gateway
    /// whose HTTPRoutes reach a Service port the policy closes.
    pub backend_tls_policies: Vec<BackendTlsPolicyResult>,
    /// `namespace/name` of every Service some route referenced — whether or not
    /// it resolved. Failed targets
    /// (`ServiceNotFound`, `NoReadyEndpoints`, …) are included on purpose: an
    /// EndpointSlice appearing later for a still-broken backend must count as
    /// relevant. The controller uses this set to ignore EndpointSlice churn
    /// from workloads no route cares about.
    pub referenced_services: BTreeSet<String>,
}

/// A reference to a Service port from a route's backend: by number or by name.
pub(crate) enum PortRef {
    /// A number, as a TCPRoute or UDPRoute names it: the Service port carrying
    /// it over the route's own protocol, wherever it is listed, and no other.
    /// Without one the reference does not resolve
    /// ([`Problem::ServicePortProtocolMismatch`] when the number is exposed
    /// over another protocol).
    L4Number(i32, ir::L4Protocol),
    /// A number, as an HTTP route (Ingress, HTTPRoute) names it. Sōzu reaches
    /// an HTTP backend over TCP, so when the Service exposes the number over
    /// TCP and over another protocol, the TCP entry is the one meant, wherever
    /// it is listed. Without a TCP entry, the first one carrying the number.
    HttpNumber(i32),
    /// A name, unique within a Service.
    Name(String),
}

// ----------------------------------------------------------------------------

/// `metadata.uid` of an object, when the apiserver has assigned one.
///
/// Carried through the build results so Events can reference their owner the
/// way Kubernetes does. `kubectl describe` looks events up with a field
/// selector that includes `involvedObject.uid`, so a reference without it
/// produces an Event that exists and is queryable by name, yet never appears
/// where the object's owner would look for it.
pub(crate) fn obj_uid(
    meta: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
) -> Option<String> {
    meta.uid.clone()
}

/// `metadata.creationTimestamp` as its RFC 3339 spelling (fixed-width, UTC,
/// `Z`-suffixed), which sorts chronologically as a plain string.
pub(crate) fn creation_key(
    meta: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
) -> Option<String> {
    meta.creation_timestamp.as_ref().map(|t| t.0.to_string())
}

pub(crate) fn meta_nn(namespace: &Option<String>, name: &Option<String>) -> (String, String) {
    (
        namespace.clone().unwrap_or_else(|| "default".to_string()),
        name.clone().unwrap_or_default(),
    )
}

/// Does this Ingress belong to our IngressClass?
pub fn is_ours(ingress: &Ingress, cfg: &BuildConfig) -> bool {
    // Ahead of the name: every way below of selecting the class selects one
    // that another controller implements.
    if cfg.class_is_foreign {
        return false;
    }
    in_class(ingress, &cfg.class_name, cfg.class_is_default)
}

/// Does this Ingress belong to the IngressClass `class_name`, which is the
/// cluster default or not? The controller decides with it which Ingress events
/// need a rebuild, so they are weighed by the rule the build applies.
pub fn in_class(ingress: &Ingress, class_name: &str, class_is_default: bool) -> bool {
    if let Some(spec) = &ingress.spec {
        if let Some(class) = &spec.ingress_class_name {
            return class == class_name;
        }
    }
    if let Some(annotations) = &ingress.metadata.annotations {
        if let Some(class) = annotations.get(LEGACY_CLASS_ANNOTATION) {
            return class == class_name;
        }
    }
    // No class set anywhere: ours only if our IngressClass is the cluster default.
    class_is_default
}

/// Map a Kubernetes `pathType` + `path` to an IR path match. `Err` is a regex
/// path Sōzu would refuse; the caller skips that path.
fn path_match(path_type: &str, path: Option<&str>) -> Result<ir::PathMatch, Problem> {
    let value = match path {
        Some(p) if !p.is_empty() => p.to_string(),
        _ => "/".to_string(),
    };
    admit_path(match path_type {
        "Exact" => ir::PathMatch::Exact(value),
        "ImplementationSpecific" => ir::PathMatch::Regex(value),
        // "Prefix" and anything unknown default to Prefix — element-boundary
        // matching, which is narrower than a raw string prefix and never routes
        // more than the author asked for.
        //
        // The trailing slash is insignificant in Kubernetes (`/foo/` ≡ `/foo`),
        // so it is canonicalised away here rather than in the translator: the IR
        // is what route-collision detection compares, and two Ingresses spelling
        // one path differently are a collision to report, not two routes.
        _ => ir::PathMatch::Prefix(canonical_prefix(&value)),
    })
}

/// Whether a frontend on `path` is [`path_only`](ir::Frontend::path_only):
/// whether Sōzu matches its rule against the request path alone
/// (`REGEX_PATH`, 2.3.4) rather than the target with its query (`REGEX`).
///
/// - A compiled `Prefix` or `Exact` path: yes, unless it is the root `/`
///   (Sōzu's own `Prefix "/"`, which has no such kind; an `Exact` `/` is a
///   regex like any other) or its literal holds a `?`. Its pattern accepts a
///   target exactly when it accepts the target's path, so nothing it routes
///   changes, and on `REGEX_PATH` Sōzu keeps the query of a rewritten path or
///   a redirect target, which `ReplaceFullPath` asks for. A `?` in the
///   literal (an Ingress admits one; the HTTPRoute CRD does not) could never
///   match a path, which has none, so that rule stays `REGEX`.
/// - A user regex: `gateway_regex` says whose. An HTTPRoute
///   `RegularExpression` path is matched against the path alone, as the
///   Gateway API describes path matching. An Ingress `ImplementationSpecific`
///   regex keeps what this controller has always documented for it — the
///   pattern as written, against the target with its query — which
///   Kubernetes leaves to the implementation.
///
/// Every compiled rule of a hostname, Ingress or HTTPRoute, is spelled with
/// one kind, so the order a worker forked again replays them in (route-key
/// order, #80) is the order it was before; only an Ingress
/// `ImplementationSpecific` regex and a literal holding a `?` keep the other
/// kind, and are replayed after them — so where such a rule and a
/// method-less path-only one both match a request on a named host, a
/// re-forked worker now serves the `REGEX` rule, the last it replays. An
/// `ImplementationSpecific` regex used to replay first (its `R/…` key sorted
/// before `R^…`), losing those requests to the compiled rule. On a
/// hostname-less route, Sōzu's first-match `POST` list, it runs the other
/// way: the path-only rule, replayed first, now wins there.
pub(crate) fn path_only(path: &ir::PathMatch, gateway_regex: bool) -> bool {
    match path {
        ir::PathMatch::Regex(_) => gateway_regex,
        ir::PathMatch::Prefix(literal) | ir::PathMatch::Exact(literal) => {
            !literal.contains('?') && matches!(path.sozu_rule(), ir::SozuPathRule::Regex(_))
        }
    }
}

/// Admit a path match into the IR only if the Sōzu rule it compiles to is one
/// Sōzu can load.
///
/// Every variant is checked, not only a user regex: a non-root `Prefix` and an
/// `Exact` compile to anchored regexes too (`ir::PathMatch::sozu_rule`), and
/// the `regex` crate refuses a compiled program above its 10 MiB size limit —
/// reached by a literal path of a few hundred kilobytes, which Kubernetes
/// accepts on an Ingress (no length bound on `path`). The rule reaches Sōzu
/// verbatim and Sōzu 2.3.6 compiles it with `regex::bytes::Regex::new` —
/// default flags, no `RegexBuilder` limits — twice, bare and anchored (below),
/// in the main process before the frontend is dispatched, failing the whole
/// request on error and, since translation is all-or-nothing, every reconcile
/// of the shared instance. These are the same calls against the same `regex`
/// version (pinned, see `tests/sozu_lock_pins.rs`), so what compiles here
/// compiles there; the compiled regexes are discarded. Paths enter the IR only
/// through here, which is why the check lives here and not in the translator.
/// A `REGEX_PATH` rule is compiled the same two ways, and refused with the
/// same message (measured on 2.3.6,
/// `docs/probes/regex-path_sozu-2.3.6_2026-11-23.txt`), so the pattern alone
/// decides, whichever kind the frontend sends it as.
pub(crate) fn admit_path(path: ir::PathMatch) -> Result<ir::PathMatch, Problem> {
    let pattern = match path.sozu_rule() {
        // The root `/` is a plain prefix rule: nothing to compile.
        ir::SozuPathRule::Prefix(_) => return Ok(path),
        ir::SozuPathRule::Regex(pattern) | ir::SozuPathRule::RegexPath(pattern) => pattern,
    };
    match sozu_regex_refusal(&pattern) {
        None => Ok(path),
        Some(reason) => Err(Problem::InvalidPathRegex {
            path: display_path(path_value(&path)),
            reason,
        }),
    }
}

/// Why Sōzu would refuse to compile `pattern` — a `Regex` path rule or a
/// `regex` header predicate value, which share one grammar — if it would.
///
/// Sōzu 2.3.6 compiles both with its `anchored_regex` (`lib/src/router/mod.rs`):
/// as written, then wrapped in `\A(?:…)\z`, with `regex::bytes::Regex::new`,
/// and refuses the frontend if either fails. The wrapper alone can fail: an
/// `(?x)` comment swallows the closing group, the wrapper's two extra nesting
/// levels (a group and a concatenation) push a pattern nested 248 or 249 deep
/// past the parser's limit of 250, and the size limit trips a few bytes
/// earlier. Same calls, same `regex` version (pinned, see
/// `tests/sozu_lock_pins.rs`).
pub(crate) fn sozu_regex_refusal(pattern: &str) -> Option<String> {
    let anchored = format!("\\A(?:{pattern})\\z");
    match regex::bytes::Regex::new(pattern).and_then(|_| regex::bytes::Regex::new(&anchored)) {
        Ok(_) => None,
        // A syntax error renders as a multi-line diagnostic with a caret line;
        // condition messages and Events are single lines joined by `; `, so
        // fold it onto one.
        Err(e) => Some(
            e.to_string()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" "),
        ),
    }
}

/// Sōzu's bound on a frontend hostname (`router::MAX_HOSTNAME_LENGTH`), checked
/// before anything parses it.
const MAX_HOSTNAME_LENGTH: usize = 4096;

/// Admit a frontend hostname into the IR only if Sōzu's router can parse it.
///
/// Every hostname but the bare `*` catch-all goes into the route table's tree,
/// where Sōzu 2.3.6 (like 2.2.1) parses it twice when the frontend is added: as a
/// `DomainRule` (`*` is any host, a `/` makes a regex domain, a `*` is only
/// accepted in front) and through `idna::domain_to_ascii`, whose ASCII form is
/// inserted into a trie that refuses an empty leading label. Any of these
/// failures rejects the whole request ("parsing hostname failed", or "Could
/// not add route" from the trie) and, since translation is all-or-nothing,
/// every reconcile of the shared instance. These are the same
/// checks on the same `idna` version and Unicode data (pinned, see
/// `tests/sozu_lock_pins.rs`), so what passes here parses there; the one
/// deliberate difference is a '/', which is refused rather than compiled. The outcome is not a per-label property: in
/// a domain with a right-to-left label the bidi rule applies to every label,
/// so `a.xn--4gbrim.example.com` parses and `*.xn--4gbrim.example.com` does
/// not. Hostnames enter the IR only through here, which is why the check lives
/// here and not in the translator.
pub(crate) fn admit_hostname(hostname: &str) -> Result<(), Problem> {
    match hostname_refusal(hostname) {
        None => Ok(()),
        Some(reason) => Err(Problem::InvalidHostname {
            hostname: display_path(hostname),
            reason,
            listener: None,
        }),
    }
}

/// Why Sōzu's router would refuse `hostname` as a frontend hostname, if it
/// would. See [`admit_hostname`].
pub(crate) fn hostname_refusal(hostname: &str) -> Option<&'static str> {
    if hostname.len() > MAX_HOSTNAME_LENGTH {
        return Some("longer than the 4096 bytes Sōzu accepts");
    }
    if hostname == "*" {
        return None;
    }
    // Refused outright rather than compiled the way Sōzu would: a host field
    // is never a regex domain, and the apiserver refuses the character anyway.
    if hostname.contains('/') {
        return Some("a '/' makes Sōzu read it as a regular-expression domain");
    }
    if hostname.contains('*') && !hostname.starts_with('*') {
        return Some("a '*' is only accepted as the leading label");
    }
    match idna::domain_to_ascii(hostname) {
        Err(_) => Some("not a valid internationalized domain name under IDNA (UTS #46)"),
        // The trie consumes labels from the right and refuses only an empty
        // leftmost one: measured, `a..b.com` and `example.com.` are added.
        Ok(ascii) if ascii.is_empty() || ascii.starts_with('.') => Some("empty leading label"),
        Ok(_) => None,
    }
}

/// A path as it may appear in a condition message or an Event: the apiserver
/// caps those at about a kilobyte, and the path that trips the size limit is
/// hundreds of kilobytes long. Keep the head, say how long it really was.
fn display_path(path: &str) -> String {
    const KEEP: usize = 64;
    if path.chars().count() <= KEEP {
        return path.to_string();
    }
    let head: String = path.chars().take(KEEP).collect();
    format!("{head}… ({} bytes)", path.len())
}

/// Drop a prefix path's insignificant trailing slash, keeping the root `/`.
fn canonical_prefix(value: &str) -> String {
    let trimmed = value.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Does a set of TLS hosts (possibly wildcards) cover `host`?
///
/// A `*.example.com` wildcard covers exactly one extra label: `a.example.com`
/// but NOT `a.b.example.com` and not the bare apex `example.com`. So the only
/// wildcard that can cover `host` is the one replacing its first label, and
/// two lookups settle it, never a scan of the set: the Gateway side passes
/// every name registered at a Sōzu listener, which tenants set the number of,
/// once per name a route puts on an HTTPS listener.
fn tls_covers(tls_hosts: &BTreeSet<String>, host: &str) -> bool {
    tls_hosts.contains(host)
        || host.split_once('.').is_some_and(|(label, parent)| {
            !label.is_empty() && tls_hosts.contains(&format!("*.{parent}"))
        })
}

/// The declared `hosts` that none of a certificate's own `names` covers, by
/// the one-label wildcard rule of [`tls_covers`], which is also how a client
/// checks the name. ASCII case is ignored: a certificate may spell its names
/// in any.
fn uncovered_hosts(names: &[String], hosts: &[String]) -> Vec<String> {
    let names: BTreeSet<String> = names.iter().map(|n| n.to_ascii_lowercase()).collect();
    hosts
        .iter()
        .filter(|h| !tls_covers(&names, &h.to_ascii_lowercase()))
        .cloned()
        .collect()
}

/// The `(namespace, service)` an EndpointSlice feeds, per its
/// `kubernetes.io/service-name` label — the only linkage the build uses.
/// `None` when the label is absent: such a slice is invisible to the build.
fn slice_service(slice: &EndpointSlice) -> Option<(String, String)> {
    let svc = slice
        .metadata
        .labels
        .as_ref()?
        .get(SERVICE_NAME_LABEL)?
        .clone();
    let ns = slice
        .metadata
        .namespace
        .clone()
        .unwrap_or_else(|| "default".to_string());
    Some((ns, svc))
}

/// The `namespace/name` key of the Service an EndpointSlice feeds, in the
/// spelling of [`BuildOutput::referenced_services`]. `None` when the
/// `kubernetes.io/service-name` label is absent — the build never reads such
/// a slice, so it can never affect the output.
pub fn slice_service_key(slice: &EndpointSlice) -> Option<String> {
    slice_service(slice).map(|(ns, svc)| format!("{ns}/{svc}"))
}

/// Inferred names reach Sōzu's SNI trie directly, including its regex grammar.
/// Validate before merging so an invalid inferred name cannot invalidate a
/// certificate also used by a listener with an explicit hostname — and keep
/// the **normalised** spelling Sōzu's validator returns, which lowercases.
/// rustls lowercases the SNI before the resolver sees it, while Sōzu 2.2.1
/// stored a certificate's names verbatim, so a SAN written `MiXeD.Example.COM`
/// was reachable by no handshake at all and every one for it fell back to the
/// default certificate. Sōzu 2.3.0 lowercases names at load by the same fold
/// (704b60d), but only in the worker's resolver: the main process keeps the
/// `AddCertificate` names as sent, so lowercasing here also keeps that record
/// in the spelling the resolver uses. Explicit names never need this: an
/// Ingress `tls.hosts` entry and a Gateway listener `hostname` are lowercase by
/// apiserver validation.
fn validate_inferred_certificate_names(names: &[String]) -> Result<Vec<String>, String> {
    if names.is_empty() {
        return Err("tls.crt has no DNS SAN or common name to infer for the listener".into());
    }
    let mut normalised = Vec::with_capacity(names.len());
    for name in names {
        // Sōzu's TLS resolver caps names at MAX_HOSTNAME_LENGTH (4096 bytes).
        // Its public SNI validator excludes malformed labels, regex syntax
        // and any `/` (a hostname cannot carry one, and the trie would read
        // `/…/` as a regex segment); the bare wildcard is also supported by
        // certificate name inference.
        if name.len() > 4096 {
            return Err("tls.crt contains an unsupported inferred SNI name".into());
        }
        if name == "*" {
            normalised.push(name.clone());
            continue;
        }
        match sozu_command_lib::config::validate_sni_pattern(name) {
            Ok(valid) => normalised.push(valid),
            Err(_) => return Err("tls.crt contains an unsupported inferred SNI name".into()),
        }
    }
    Ok(normalised)
}

/// Extract **and validate** leaf + chain + key PEM from a TLS Secret
/// (`tls.crt` / `tls.key`). An empty name override uses Sōzu's CN/SAN inference
/// before certificates are merged, so an explicit override on another listener
/// cannot discard the inferred names of a listener without a hostname.
///
/// `split_certificate_chain` is purely textual (it scans for the BEGIN/END
/// markers) and never decodes the base64 body, so everything is parsed here,
/// *before* it enters the IR: a corrupt certificate would otherwise abort the
/// translator's whole diff (freezing convergence for every namespace), and a
/// corrupt key would make Sōzu reject the `AddCertificate` at apply time —
/// certificates tier before frontends, so that blocks every frontend add.
/// The key is therefore parsed and loaded exactly as Sōzu loads it, and then
/// paired with the leaf exactly as Sōzu 2.3.6 pairs it before committing the
/// certificate (2.2.x did not check the pair at all: a key that belonged to
/// another certificate loaded fine and failed every handshake).
pub(crate) fn extract_cert(
    secret: &Secret,
    listener: SocketAddr,
    mut names: Vec<String>,
) -> Result<FingerprintedCert, String> {
    let data = secret
        .data
        .as_ref()
        .ok_or_else(|| "secret has no data".to_string())?;
    let crt = data
        .get("tls.crt")
        .ok_or_else(|| "missing tls.crt".to_string())?;
    let key = data
        .get("tls.key")
        .ok_or_else(|| "missing tls.key".to_string())?;
    let crt = String::from_utf8(crt.0.clone()).map_err(|_| "tls.crt is not UTF-8".to_string())?;
    let key = String::from_utf8(key.0.clone()).map_err(|_| "tls.key is not UTF-8".to_string())?;

    let mut chain = sozu_command_lib::certificate::split_certificate_chain(crt);
    if chain.is_empty() {
        return Err("tls.crt contains no PEM blocks".to_string());
    }
    let leaf = chain.remove(0);

    // Fully parse the leaf — PEM framing, base64 body AND the decoded DER —
    // with the same helpers Sōzu applies to an `AddCertificate` (`parse_pem` +
    // `parse_x509`, its X509 parse for CN/SAN extraction). Hashing the decoded
    // bytes alone would wave through valid-base64 garbage that Sōzu then
    // rejects at apply time, aborting the whole batch on every cycle. The
    // fingerprint is the SHA-256 of the DER, the translator's identity.
    let leaf_pem = sozu_command_lib::certificate::parse_pem(leaf.as_bytes())
        .map_err(|e| format!("invalid certificate in tls.crt: {e}"))?;
    let x509 = sozu_command_lib::certificate::parse_x509(&leaf_pem.contents)
        .map_err(|e| format!("invalid certificate in tls.crt: {e}"))?;
    // The DNS SANs, or the CN of a certificate without any.
    let own_names = sozu_command_lib::certificate::get_cn_and_san_attributes(&x509);
    let uncovered = if names.is_empty() {
        names = validate_inferred_certificate_names(&own_names)?;
        Vec::new()
    } else {
        uncovered_hosts(&own_names, &names)
    };
    let fingerprint =
        sozu_command_lib::certificate::calculate_fingerprint_from_der(&leaf_pem.contents);
    // The intermediates ride in the same AddCertificate, so a corrupt one
    // would equally be rejected by Sōzu at apply time.
    for (i, c) in chain.iter().enumerate() {
        let pem = sozu_command_lib::certificate::parse_pem(c.as_bytes())
            .map_err(|e| format!("invalid chain certificate #{} in tls.crt: {e}", i + 1))?;
        sozu_command_lib::certificate::parse_x509(&pem.contents)
            .map_err(|e| format!("invalid chain certificate #{} in tls.crt: {e}", i + 1))?;
    }
    // The key, the way Sōzu loads it when the AddCertificate is applied:
    // `PrivateKeyDer::from_pem_slice` (PKCS#8, PKCS#1 or SEC1 — any other PEM
    // label is "no key found"), then the ring provider's `load_private_key`
    // (RSA, ECDSA P-256/P-384, Ed25519). A well-framed block whose body is
    // not one of those was measured to pass a label check and be rejected by
    // Sōzu with "failed to parse private key as RSA, ECDSA, or EdDSA".
    //
    // Loading an ECDSA key draws from OS randomness (ring seeds the signer).
    // That is not socket or kube I/O: it stays within this crate's purity
    // boundary, and the outcome is a pure function of the input.
    let key_der = PrivateKeyDer::from_pem_slice(key.as_bytes())
        .map_err(|e| format!("invalid private key in tls.key: {e}"))?;
    let signing_key = rustls::crypto::ring::default_provider()
        .key_provider
        .load_private_key(key_der)
        .map_err(|e| format!("invalid private key in tls.key: {e}"))?;
    // Sōzu 2.3.6 refuses the pair before committing it
    // (`tls::build_validated_certificate`) with `CertifiedKey::keys_match`:
    // webpki parses the leaf, and the SubjectPublicKeyInfo the provider
    // derives from the key must equal the leaf's byte for byte. Only
    // `InconsistentKeys::Unknown` (a provider that cannot expose the public
    // key; ring always can) is let through. Same call on the same rustls,
    // webpki and ring (pinned, see `tests/sozu_lock_pins.rs`).
    let certified = rustls::sign::CertifiedKey::new(
        vec![rustls::pki_types::CertificateDer::from(
            leaf_pem.contents.clone(),
        )],
        signing_key,
    );
    match certified.keys_match() {
        Ok(()) | Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::Unknown)) => {}
        Err(rustls::Error::InconsistentKeys(_)) => {
            return Err("tls.key does not match tls.crt".to_string())
        }
        Err(e) => return Err(format!("tls.crt cannot be paired with tls.key: {e}")),
    }

    Ok(FingerprintedCert {
        fingerprint,
        uncovered,
        cert: ir::Certificate {
            listener,
            certificate: leaf,
            chain,
            key,
            names,
        },
    })
}

// ----------------------------------------------------------------------------

pub(crate) struct Index<'a> {
    pub(crate) services: BTreeMap<(String, String), &'a Service>,
    /// Namespace name -> its labels, for `allowedRoutes.namespaces.selector`.
    /// A namespace absent here cannot be matched, so a selector listener
    /// admits nothing from it — the same fail-closed answer as an unevaluable
    /// selector, and only reachable in the window before the cache syncs.
    pub(crate) namespace_labels: BTreeMap<String, BTreeMap<String, String>>,
    pub(crate) secrets: BTreeMap<(String, String), &'a Secret>,
    /// (namespace, service-name) -> slices
    pub(crate) slices: BTreeMap<(String, String), Vec<&'a EndpointSlice>>,
    /// The controller-wide health-check default, read wherever a Service's
    /// cluster settings are ([`add_service_route`]).
    pub(crate) health_check: &'a HealthCheckDefault,
}

impl<'a> Index<'a> {
    pub(crate) fn build(inputs: &'a Inputs, health_check: &'a HealthCheckDefault) -> Self {
        let mut services = BTreeMap::new();
        for svc in &inputs.services {
            services.insert(
                meta_nn(&svc.metadata.namespace, &svc.metadata.name),
                svc.as_ref(),
            );
        }
        let mut secrets = BTreeMap::new();
        for secret in &inputs.secrets {
            secrets.insert(
                meta_nn(&secret.metadata.namespace, &secret.metadata.name),
                secret.as_ref(),
            );
        }
        let mut namespace_labels = BTreeMap::new();
        for ns in &inputs.namespaces {
            if let Some(name) = ns.metadata.name.clone() {
                namespace_labels.insert(name, ns.metadata.labels.clone().unwrap_or_default());
            }
        }
        let mut slices: BTreeMap<(String, String), Vec<&EndpointSlice>> = BTreeMap::new();
        for slice in &inputs.endpointslices {
            if let Some(key) = slice_service(slice) {
                slices.entry(key).or_default().push(slice.as_ref());
            }
        }
        Self {
            services,
            namespace_labels,
            secrets,
            slices,
            health_check,
        }
    }
}

/// A Service port's protocol, `TCP` when unset (the apiserver's default).
pub(crate) fn port_protocol(port: &ServicePort) -> &str {
    port.protocol.as_deref().unwrap_or("TCP")
}

/// How a Service port spells the transport a layer-4 route forwards.
pub(crate) fn l4_protocol_name(protocol: ir::L4Protocol) -> &'static str {
    match protocol {
        ir::L4Protocol::Tcp => "TCP",
        ir::L4Protocol::Udp => "UDP",
    }
}

/// What a route to `namespace/service` is told when that is an
/// `ExternalName` Service ([`Problem::ExternalNameServiceUnsupported`]),
/// whether or not the port it names resolves.
pub(crate) fn external_name_problem(
    index: &Index,
    namespace: &str,
    service: &str,
) -> Option<Problem> {
    index
        .services
        .get(&(namespace.to_string(), service.to_string()))
        .filter(|svc| is_external_name(svc))
        .map(|_| Problem::ExternalNameServiceUnsupported {
            service: service.to_string(),
        })
}

fn is_external_name(svc: &Service) -> bool {
    svc.spec.as_ref().and_then(|s| s.type_.as_deref()) == Some("ExternalName")
}

/// The Service port a backend reference names, and the id of the cluster it
/// maps to.
///
/// The id is `namespace.service.port` — except that a Service may expose one
/// number twice, over two protocols (`53/UDP` and `53/TCP`), each entry with
/// its own `targetPort` and `appProtocol`. One cluster for both would pool
/// the two target ports' pod addresses into the backends of every route to
/// either, and an HTTP route or a TCPRoute (which take the TCP entry) and a
/// UDPRoute (which takes the UDP one) to one such number would each send part
/// of their traffic to the other's port. So the first entry carrying a number
/// keeps the bare id, which every reference by number resolved to before
/// routes chose an entry by protocol, and a later entry gets its protocol
/// appended: `namespace.service.53.tcp`. The id belongs to the entry, never
/// to the route, so every route resolving one entry shares its cluster.
fn service_port<'a>(
    index: &Index<'a>,
    namespace: &str,
    service: &str,
    port_ref: &PortRef,
) -> Result<(&'a ServicePort, String), Problem> {
    let svc = index
        .services
        .get(&(namespace.to_string(), service.to_string()))
        .ok_or_else(|| Problem::ServiceNotFound {
            service: service.to_string(),
        })?;

    let ports: &'a [ServicePort] = svc
        .spec
        .as_ref()
        .and_then(|s| s.ports.as_deref())
        .unwrap_or_default();
    let first_with = |n: i32| ports.iter().find(|p| p.port == n);
    let over = |n: i32, protocol: &str| {
        ports
            .iter()
            .find(|p| p.port == n && port_protocol(p) == protocol)
    };
    let port = match port_ref {
        PortRef::L4Number(n, protocol) => over(*n, l4_protocol_name(*protocol)),
        PortRef::HttpNumber(n) => over(*n, "TCP").or_else(|| first_with(*n)),
        PortRef::Name(name) => ports
            .iter()
            .find(|p| p.name.as_deref() == Some(name.as_str())),
    };
    let port = port.ok_or_else(|| match port_ref {
        PortRef::L4Number(n, protocol) if first_with(*n).is_some() => {
            Problem::ServicePortProtocolMismatch {
                service: service.to_string(),
                port: *n,
                protocol: l4_protocol_name(*protocol),
                exposed: ports
                    .iter()
                    .filter(|p| p.port == *n)
                    .map(|p| port_protocol(p).to_string())
                    .collect(),
            }
        }
        // Such a Service need not declare a port, and declaring one would not
        // make it work.
        _ if is_external_name(svc) => Problem::ExternalNameServiceUnsupported {
            service: service.to_string(),
        },
        PortRef::L4Number(n, _) | PortRef::HttpNumber(n) => Problem::ServicePortNotFound {
            service: service.to_string(),
            port: n.to_string(),
        },
        PortRef::Name(n) => Problem::ServicePortNotFound {
            service: service.to_string(),
            port: n.clone(),
        },
    })?;
    Ok((port, port_cluster_id(namespace, service, ports, port)))
}

/// The id of the cluster one of a Service's port entries maps to; see
/// [`service_port`].
pub(crate) fn port_cluster_id(
    namespace: &str,
    service: &str,
    ports: &[ServicePort],
    port: &ServicePort,
) -> String {
    let first_with = ports.iter().find(|p| p.port == port.port);
    // `(port, protocol)` is unique within a Service, so comparing protocols
    // tells whether `port` is the first entry carrying its number.
    if first_with.map(port_protocol) == Some(port_protocol(port)) {
        format!("{namespace}.{service}.{}", port.port)
    } else {
        format!(
            "{namespace}.{service}.{}.{}",
            port.port,
            port_protocol(port).to_ascii_lowercase()
        )
    }
}

/// The Kubernetes standard application protocol (KEP-3726) for HTTP/2 over
/// cleartext with prior knowledge.
const APP_PROTOCOL_H2C: &str = "kubernetes.io/h2c";
/// The Kubernetes standard application protocol for WebSocket over TLS.
pub(crate) const APP_PROTOCOL_WSS: &str = "kubernetes.io/wss";

/// What a Service port's `appProtocol` asks of the connection an **HTTP**
/// route (Ingress, HTTPRoute) opens to its backends — Gateway API GEP-1911,
/// which requires the `kubernetes.io/*` constants to be recognised and a
/// backend the route cannot speak to to be reported.
///
/// Only the two constants Sōzu has an answer for are acted on. Every other
/// value — unset, `http`, `kubernetes.io/ws`, and the free-form `grpc`,
/// `http2`, `tcp`, `https` or mesh-specific spellings Services carry in front
/// of backends that also speak HTTP/1.1 — keeps the HTTP/1.1 every route got
/// before; refusing them would un-program routes that work. `https` would need
/// backend TLS too, but it is not a Kubernetes constant and is left alone.
///
/// Deliberately **not** consulted by TCPRoute/UDPRoute: a layer-4 route
/// forwards bytes, so a TLS port behind one is plain passthrough.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HttpBackendProtocol {
    /// HTTP/1.1, Sōzu's default towards a backend.
    Http1,
    /// `kubernetes.io/h2c`: the cluster gets Sōzu's `http2`. On Sōzu 2.3.2 an
    /// HTTP/2 client (HTTPS listener, ALPN h2) and an HTTP/1.1 client alike
    /// then reach the backend as HTTP/2 — measured, see
    /// `docs/probes/h2c-backend_sozu-2.3.2_2026-10-19.txt`.
    H2c,
    /// `kubernetes.io/wss`: WebSocket over TLS. Sōzu 2.3.6 has no TLS towards
    /// a backend (`AddBackend` carries an address, never a TLS setting), so
    /// the route cannot speak the declared protocol.
    ///
    /// Reported ([`Self::problem`]) and still programmed as before: cleartext
    /// HTTP/1.1 to the TLS port, which fails there. Taking the rule out would
    /// let another rule answer its requests instead — `/ws` to such a port
    /// next to `/` to another would send `/ws` to the `/` backend. Nor is it
    /// pointed at an empty cluster for Sōzu's `503`: every other invalid
    /// `backendRef` drops its match today (but a declared port of an
    /// `ExternalName` Service, [`Problem::ExternalNameServiceUnsupported`]),
    /// and an error answer of Sōzu's own, for all of them, is #78.
    Unsupported { port: i32, app_protocol: String },
}

impl HttpBackendProtocol {
    /// Classify the port a backend reference names; an HTTP route names a
    /// number as [`PortRef::HttpNumber`], so this is the TCP entry when the
    /// number is also exposed over UDP or SCTP. A reference that does not resolve is
    /// `Http1` here: [`add_service_route`] reports why.
    pub(crate) fn of(index: &Index, namespace: &str, service: &str, port_ref: &PortRef) -> Self {
        let Ok((port, _)) = service_port(index, namespace, service, port_ref) else {
            return Self::Http1;
        };
        match port.app_protocol.as_deref() {
            Some(APP_PROTOCOL_H2C) => Self::H2c,
            Some(APP_PROTOCOL_WSS) => Self::Unsupported {
                port: port.port,
                app_protocol: APP_PROTOCOL_WSS.to_string(),
            },
            _ => Self::Http1,
        }
    }

    /// What to report about a route to `service`'s port: an `appProtocol`
    /// Sōzu cannot speak. Never a reason to leave the route out.
    pub(crate) fn problem(&self, service: &str) -> Option<Problem> {
        match self {
            Self::Unsupported { port, app_protocol } => Some(Problem::UnsupportedAppProtocol {
                service: service.to_string(),
                port: *port,
                app_protocol: app_protocol.clone(),
            }),
            Self::Http1 | Self::H2c => None,
        }
    }

    /// [`Self::problem`] for a GRPCRoute, which speaks HTTP/2 to the port
    /// whatever it declares: the same refusal, told as what it sends.
    pub(crate) fn grpc_problem(&self, service: &str) -> Option<Problem> {
        match self {
            Self::Unsupported { port, app_protocol } => Some(Problem::UnsupportedGrpcAppProtocol {
                service: service.to_string(),
                port: *port,
                app_protocol: app_protocol.clone(),
            }),
            Self::Http1 | Self::H2c => None,
        }
    }

    /// Apply the protocol to the cluster an HTTP route resolved to.
    ///
    /// Only ever turns `http2` on; [`add_service_route`] creates the cluster
    /// with it off. A cluster is one Service port entry ([`service_port`]
    /// gives a TCP/UDP twin its own id), and `appProtocol` belongs to that
    /// entry, so every HTTP route reaching one cluster classifies it the same
    /// way and the order routes are built in cannot change the outcome. A
    /// layer-4 route resolving to the same entry shares the cluster but never
    /// touches the flag, and Sōzu's TCP and UDP proxies never read it (2.3.2:
    /// `cluster.http2` reaches only the HTTP router and health checks,
    /// `lib/src/server.rs:3289`, and `ConfigState::add_cluster` does not
    /// validate it), so a cluster both kinds share is served correctly by each.
    pub(crate) fn configure(&self, clusters: &mut BTreeMap<String, ir::Cluster>, cluster_id: &str) {
        if *self == Self::H2c {
            if let Some(cluster) = clusters.get_mut(cluster_id) {
                cluster.http2 = true;
            }
        }
    }
}

/// The port of one EndpointSlice that carries `svc_port`'s pods, if any.
///
/// Matched by name, the Service port's: the EndpointSlice controller writes
/// each slice port with its Service port's name and protocol, an unnamed one
/// as `""` where the Service has no name at all, so the two spellings are one.
/// A slice whose only port does not match falls back to it, as long as it
/// could be this port: unnamed, and of this port's protocol. Never `first()`
/// of several, which would route to the wrong container port. And never a
/// sole port named for another Service port or carrying another protocol:
/// the controller groups pods by the ports they resolve, so pods exposing only
/// one port's named `targetPort` get a slice of their own carrying that port
/// alone, and falling back to it would dial it for every Service port — both
/// entries of a TCP/UDP twin ([`service_port`]) included.
fn slice_port<'s>(ports: &'s [EndpointPort], svc_port: &ServicePort) -> Option<&'s EndpointPort> {
    fn name(name: &Option<String>) -> &str {
        name.as_deref().unwrap_or("")
    }
    if let Some(named) = ports.iter().find(|p| name(&p.name) == name(&svc_port.name)) {
        return Some(named);
    }
    match ports {
        // An EndpointSlice port's protocol is `TCP` when unset too.
        [sole]
            if name(&sole.name).is_empty()
                && sole.protocol.as_deref().unwrap_or("TCP") == port_protocol(svc_port) =>
        {
            Some(sole)
        }
        _ => None,
    }
}

/// Resolve an Ingress backend (service + port) to (cluster_id, pod addresses).
/// Non-fatal findings (an ignored FQDN slice) are appended to `problems`;
/// the `Err` variant is reserved for failures that leave nothing to program.
/// The addresses are sorted and free of duplicates.
///
/// They are the port's ready endpoints or, when it has none, the terminating
/// ones that still serve, as kube-proxy picks them: the last pods of a Service
/// stay reachable until they stop passing their readiness probe, instead of
/// from the moment they are deleted. Whoever says "ready endpoints" of what
/// this returns means both.
pub(crate) fn resolve_backends(
    index: &Index,
    namespace: &str,
    service: &str,
    port_ref: &PortRef,
    problems: &mut Vec<Problem>,
) -> Result<(String, i32, Vec<SocketAddr>), Problem> {
    let (svc_port, cluster_id) = service_port(index, namespace, service, port_ref)?;

    let mut addrs = Vec::new();
    // Used only when no slice has a ready endpoint for the port, so it cannot
    // be settled slice by slice.
    let mut draining = Vec::new();
    if let Some(slices) = index
        .slices
        .get(&(namespace.to_string(), service.to_string()))
    {
        for slice in slices {
            // An FQDN-type slice carries hostnames, not IPs: every address
            // would fail the IpAddr parse below and vanish, surfacing only as
            // a misleading NoReadyEndpoints. Report it and skip the slice;
            // IPv4/IPv6 slices for the same Service keep resolving.
            if slice.address_type == "FQDN" {
                let problem = Problem::FqdnEndpointsUnsupported {
                    service: service.to_string(),
                };
                if !problems.contains(&problem) {
                    problems.push(problem);
                }
                continue;
            }
            let pod_port = slice
                .ports
                .as_deref()
                .and_then(|ports| slice_port(ports, svc_port))
                .and_then(|p| p.port);
            // The wire type is i32; a value outside u16 cannot be a real port
            // (API validation forbids it), but truncating with `as` would
            // silently rewrite it into a different port — skip it instead.
            let Some(pod_port) = pod_port.and_then(|p| u16::try_from(p).ok()) else {
                continue;
            };

            for endpoint in slice.endpoints.iter().flatten() {
                // The API reads an unset `ready` or `serving` as true, an unset
                // `terminating` as false.
                let conditions = endpoint.conditions.as_ref();
                let ready = conditions.and_then(|c| c.ready).unwrap_or(true);
                let serving = conditions.and_then(|c| c.serving).unwrap_or(true);
                let terminating = conditions.and_then(|c| c.terminating).unwrap_or(false);
                let usable = if ready {
                    &mut addrs
                } else if serving && terminating {
                    &mut draining
                } else {
                    continue;
                };
                for addr in &endpoint.addresses {
                    if let Ok(ip) = addr.parse::<IpAddr>() {
                        usable.push(SocketAddr::new(ip, pod_port));
                    }
                }
            }
        }
    }

    if addrs.is_empty() {
        addrs = draining;
    }
    addrs.sort();
    addrs.dedup();
    Ok((cluster_id, svc_port.port, addrs))
}

/// Parse the `sozu.io/load-balancing` annotation value. Unknown values (and the
/// absence of the annotation) fall back to round-robin — a missing/typo'd value
/// keeps a valid, predictable default rather than failing the whole Service.
fn parse_lb_algorithm(value: &str) -> ir::LbAlgorithm {
    match value
        .trim()
        .to_ascii_lowercase()
        .replace([' ', '_'], "-")
        .as_str()
    {
        "random" => ir::LbAlgorithm::Random,
        "least-loaded" => ir::LbAlgorithm::LeastLoaded,
        "power-of-two" => ir::LbAlgorithm::PowerOfTwo,
        _ => ir::LbAlgorithm::RoundRobin,
    }
}

/// Cluster-level settings read from the backing Service's annotations. The
/// cluster is 1:1 with a Service, so these live on the Service (not the route) —
/// both Ingress and Gateway refs to one Service then agree on one cluster
/// config, with no cross-route conflict. The exception is a weighted layer-4
/// rule's cluster, which is the route's own and serves several Services
/// (`gateway::weighted`): it reads these for the one health check its
/// Services may agree on, and to report what it does not apply.
pub(crate) struct ClusterSettings {
    pub(crate) load_balancing: ir::LbAlgorithm,
    pub(crate) sticky_session: bool,
    pub(crate) max_connections_per_ip: Option<u64>,
    pub(crate) retry_after: Option<u32>,
    pub(crate) health_check: Option<ir::HealthCheck>,
    /// What to report about the Service's health-check annotations: unusable,
    /// and the cluster runs no check, or ignored, and it runs the default.
    pub(crate) health_check_problem: Option<Problem>,
}

pub(crate) fn cluster_settings(
    namespace: &str,
    service: &str,
    svc: Option<&Service>,
    health_check: &HealthCheckDefault,
) -> ClusterSettings {
    let annotations = svc.and_then(|s| s.metadata.annotations.as_ref());
    let get = |key: &str| annotations.and_then(|a| a.get(key)).map(|v| v.trim());
    let honoured = health_check.service_annotations;
    let (check, unusable) =
        match service_health_check(&|key: &str| get(key).filter(|_| honoured), health_check) {
            Ok(check) => (check, None),
            Err(reason) => (
                None,
                Some(Problem::InvalidHealthCheck {
                    service: format!("{namespace}/{service}"),
                    reason,
                }),
            ),
        };
    let ignored = !honoured
        && HEALTH_CHECK_ANNOTATIONS
            .iter()
            .any(|key| get(key).is_some());
    ClusterSettings {
        load_balancing: get(LB_ANNOTATION)
            .map(parse_lb_algorithm)
            .unwrap_or_default(),
        sticky_session: get(STICKY_ANNOTATION).is_some_and(|v| v.eq_ignore_ascii_case("true")),
        // A non-numeric value is ignored (falls back to the global default)
        // rather than failing the Service.
        max_connections_per_ip: get(MAX_CONN_PER_IP_ANNOTATION).and_then(|v| v.parse().ok()),
        retry_after: get(RETRY_AFTER_ANNOTATION).and_then(|v| v.parse().ok()),
        health_check: check,
        health_check_problem: unusable.or_else(|| {
            ignored.then(|| Problem::HealthCheckAnnotationsIgnored {
                service: format!("{namespace}/{service}"),
            })
        }),
    }
}

/// Whether the Service turns its health check on itself
/// (`sozu.io/health-check: tcp`), as opposed to inheriting the default. It
/// never does where its annotations are not honoured.
pub(crate) fn service_asks_for_health_check(
    svc: Option<&Service>,
    health_check: &HealthCheckDefault,
) -> bool {
    health_check.service_annotations
        && svc
            .and_then(|s| s.metadata.annotations.as_ref())
            .and_then(|a| a.get(HEALTH_CHECK_ANNOTATION))
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("tcp"))
}

/// The health check a Service's cluster runs, from its `sozu.io/health-check`
/// annotation (`tcp` | `off`) or, absent, the controller-wide default. A check
/// that is on starts from the default timing and each
/// `sozu.io/health-check-*` annotation overrides one field; they are read
/// only when it is on, so tuning a check that is off changes nothing.
///
/// `Err` carries why the result is unusable — an unknown mode, a value that
/// is not a whole number, or one Sōzu refuses ([`health_check_refusal`]).
/// The caller then programs **no** check rather than the default: the Service
/// set out to change the default, and silently running something else would
/// read as the change having taken.
fn service_health_check<'v>(
    get: &impl Fn(&str) -> Option<&'v str>,
    default: &HealthCheckDefault,
) -> Result<Option<ir::HealthCheck>, String> {
    let enabled = match get(HEALTH_CHECK_ANNOTATION) {
        None => default.enabled,
        Some(mode) if mode.eq_ignore_ascii_case("tcp") => true,
        Some(mode) if mode.eq_ignore_ascii_case("off") => false,
        Some(mode) => {
            return Err(format!(
                "{HEALTH_CHECK_ANNOTATION} is {:?}; expected \"tcp\" or \"off\"",
                display_path(mode)
            ))
        }
    };
    if !enabled {
        return Ok(None);
    }
    let whole = |key: &str, field: &mut u32| -> Result<(), String> {
        if let Some(value) = get(key) {
            *field = value
                .parse()
                .map_err(|_| format!("{key} is {:?}, not a whole number", display_path(value)))?;
        }
        Ok(())
    };
    let mut check = default.check.clone();
    whole(HEALTH_CHECK_INTERVAL_ANNOTATION, &mut check.interval_secs)?;
    whole(HEALTH_CHECK_TIMEOUT_ANNOTATION, &mut check.timeout_secs)?;
    whole(
        HEALTH_CHECK_HEALTHY_ANNOTATION,
        &mut check.healthy_threshold,
    )?;
    whole(
        HEALTH_CHECK_UNHEALTHY_ANNOTATION,
        &mut check.unhealthy_threshold,
    )?;
    if let Some(value) = get(HEALTH_CHECK_PORT_ANNOTATION) {
        // A number only: the probe dials the backend's IP, and a named port
        // would need the Pod spec, which the controller does not watch.
        check.port = Some(value.parse().map_err(|_| {
            format!(
                "{HEALTH_CHECK_PORT_ANNOTATION} is {:?}, not a port number",
                display_path(value)
            )
        })?);
    }
    match health_check_refusal(&check) {
        None => Ok(Some(check)),
        Some(reason) => Err(format!("Sōzu refuses it: {reason}")),
    }
}

/// Resolve a Service+port and upsert its cluster + pod-IP backends into the
/// shared accumulators. Shared by the Ingress and Gateway API mappers so both
/// feed the *same* IR. Returns `(cluster_id, has_ready_endpoints)`; non-fatal
/// findings (an ignored FQDN slice) are appended to `problems`.
// The two accumulator sets (`referenced`, `problems`) pushed it past the
// lint's limit; bundling them would just move the noise to every call site.
#[allow(clippy::too_many_arguments)]
pub(crate) fn add_service_route(
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    namespace: &str,
    service: &str,
    port_ref: &PortRef,
    problems: &mut Vec<Problem>,
) -> Result<(String, bool), Problem> {
    add_service_route_as(
        index, clusters, backends, referenced, namespace, service, port_ref, None, problems,
    )
}

/// [`add_service_route`], with `variant` appended to the cluster id
/// (`namespace.service.port.variant`) when given: a second cluster over the
/// same Service port and pod addresses, for a route that has to reach them
/// in another protocol than the port's own clusters do (a GRPCRoute's
/// HTTP/2 to a port that does not declare `kubernetes.io/h2c`). Namespace and
/// Service names are DNS labels, without a dot, so a variant id never spells
/// another Service port's.
#[allow(clippy::too_many_arguments)]
pub(crate) fn add_service_route_as(
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    namespace: &str,
    service: &str,
    port_ref: &PortRef,
    variant: Option<&str>,
    problems: &mut Vec<Problem>,
) -> Result<(String, bool), Problem> {
    // Recorded before resolution, success or failure alike: an EndpointSlice
    // appearing later for a still-broken target must read as relevant.
    referenced.insert(format!("{namespace}/{service}"));
    let (cluster_id, _port, addrs) =
        resolve_backends(index, namespace, service, port_ref, problems)?;
    let cluster_id = match variant {
        Some(variant) => format!("{cluster_id}.{variant}"),
        None => cluster_id,
    };
    let svc = index
        .services
        .get(&(namespace.to_string(), service.to_string()))
        .copied();
    let s = cluster_settings(namespace, service, svc, index.health_check);
    // Every object routing to the Service is told, not only the first: each
    // of them is served by a cluster not checked as its annotations say.
    if let Some(problem) = s.health_check_problem {
        if !problems.contains(&problem) {
            problems.push(problem);
        }
    }
    clusters.entry(cluster_id.clone()).or_insert(ir::Cluster {
        id: cluster_id.clone(),
        load_balancing: s.load_balancing,
        sticky_session: s.sticky_session,
        https_redirect: false,
        max_connections_per_ip: s.max_connections_per_ip,
        retry_after: s.retry_after,
        // Set by an HTTP route only (`HttpBackendProtocol::configure`): a
        // layer-4 route ignores `appProtocol`.
        http2: false,
        health_check: s.health_check,
    });
    let backend_ids: Vec<String> = addrs
        .iter()
        .map(|addr| format!("{cluster_id}#{addr}"))
        .collect();
    // Keyed on the cluster's own setting, not this call's: the first reference
    // to a cluster fixes it (`or_insert` above), and a sticky cluster needs a
    // sticky id on every backend.
    let sticky = clusters
        .get(&cluster_id)
        .is_some_and(|cluster| cluster.sticky_session);
    let service_uid = svc.and_then(|s| s.metadata.uid.as_deref()).unwrap_or("");
    let mut sticky_ids = sticky
        .then(|| sticky_ids(service_uid, &backend_ids))
        .map(Vec::into_iter);
    for (addr, backend_id) in addrs.iter().zip(backend_ids) {
        let sticky_id = sticky_ids.as_mut().and_then(Iterator::next);
        backends.entry(backend_id.clone()).or_insert(ir::Backend {
            cluster_id: cluster_id.clone(),
            backend_id,
            address: *addr,
            weight: None,
            sticky_id,
        });
    }
    Ok((cluster_id, !addrs.is_empty()))
}

/// Bytes of the HMAC kept in a sticky id (16 hex characters).
const STICKY_ID_BYTES: usize = 8;

/// Sticky-session cookie values for one cluster's backends, in input order.
///
/// Sōzu hands the value to every client of a sticky cluster, so it must not be
/// the backend id, which spells out namespace, Service and pod IP. It is an
/// HMAC-SHA256 of the backend id keyed by the Service UID: every controller
/// replica and every restart derives the same value from the same objects — a
/// client pinned by one replica stays pinned through another — while a client,
/// who never sees the UID, cannot enumerate pod IPs against it. A recreated
/// Service gets a new UID and so new cookies, which only re-pins its clients
/// once.
///
/// Values are unique within the call: a truncated HMAC can collide, and Sōzu
/// resolves a cookie to the *first* backend carrying it, so a duplicate would
/// silently merge two backends' sessions. On a clash the later backend (input
/// order, which the caller sorts by address) re-derives with a counter. That
/// makes an id depend on its colliding peers: a newcomer sorting first takes an
/// existing backend's id, and removing a backend that won a clash hands its id
/// back to the one that lost it, re-pinning that backend's clients either way.
/// At 64 bits a clash is odds of about n²/2⁶⁵ per cluster, so that cost is
/// theoretical; without a clash, pods joining or leaving move no other id.
fn sticky_ids(service_uid: &str, backend_ids: &[String]) -> Vec<String> {
    unique_truncated_hmacs(service_uid, backend_ids, STICKY_ID_BYTES)
}

/// [`sticky_ids`] at any truncation, so a test can force collisions. `bytes`
/// must leave room for every input: 256^bytes distinct values.
fn unique_truncated_hmacs(key: &str, backend_ids: &[String], bytes: usize) -> Vec<String> {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key.as_bytes());
    let mut taken: BTreeSet<String> = BTreeSet::new();
    backend_ids
        .iter()
        .map(|backend_id| {
            let mut attempt: u32 = 0;
            loop {
                let mut ctx = ring::hmac::Context::with_key(&key);
                ctx.update(backend_id.as_bytes());
                if attempt > 0 {
                    // NUL never occurs in a backend id: no retry input can
                    // spell another backend's first one.
                    ctx.update(&[0]);
                    ctx.update(&attempt.to_be_bytes());
                }
                let tag = ctx.sign();
                let candidate: String = tag
                    .as_ref()
                    .iter()
                    .take(bytes)
                    .map(|b| format!("{b:02x}"))
                    .collect();
                if taken.insert(candidate.clone()) {
                    break candidate;
                }
                attempt += 1;
            }
        })
        .collect()
}

/// Where an HTTP(S) frontend came from, so a route-key collision can be
/// reported on the losing object's own result.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum FrontendSource {
    Ingress {
        namespace: String,
        name: String,
    },
    /// An HTTPRoute or GRPCRoute rule, attributed to one (route, parentRef)
    /// pair — collision problems land on that parent's
    /// [`RouteParentResult`]. The parentRef's `sectionName`/`port` are part of
    /// the identity: a route may carry several parentRefs to the *same*
    /// Gateway, and the collision must land on the one that produced the
    /// losing frontend. The kind is too: an HTTPRoute and a GRPCRoute may
    /// share a namespace and a name.
    Route {
        kind: RouteKind,
        namespace: String,
        name: String,
        gateway_namespace: String,
        gateway_name: String,
        section_name: Option<String>,
        port: Option<i32>,
    },
}

/// An IR frontend paired with its source, carried until collision resolution.
#[derive(Clone)]
pub(crate) struct SourcedFrontend {
    pub(crate) frontend: ir::Frontend,
    pub(crate) source: FrontendSource,
    /// The GRPCRoute method match it compiles, which the GRPCRoute order
    /// weighs; `None` for every other kind.
    pub(crate) grpc: Option<gateway::grpc::MethodShape>,
    /// Why its GRPCRoute rule is answered `UNAVAILABLE`, the `cause` of the
    /// [`Problem::AnsweredUnavailable`] its parent reports; `None` for a
    /// frontend to a backend, and for every other kind.
    pub(crate) unavailable: Option<&'static str>,
}

/// The route identity Sōzu keys on — the exact string its frontend map uses
/// ([`ir::SozuRouteKey`]), built from the *compiled* path rule, its kind
/// included. So an `Exact` and a user regex that spell the same anchored
/// pattern collide here exactly as they do in Sōzu, and so do two routes that
/// differ as tuples but not as Sōzu's unescaped `;`-joined string (a regex
/// `/x;GET` and a regex `/x` with `method: GET`). The target cluster is *not*
/// part of the key. Collision arbitration contends on the coarser
/// [`contested_key`]; this one answers "does Sōzu already hold this key".
type RouteKey = ir::SozuRouteKey;

/// The raw path value of a match, for problem context.
fn path_value(p: &ir::PathMatch) -> &str {
    match p {
        ir::PathMatch::Prefix(v) | ir::PathMatch::Exact(v) | ir::PathMatch::Regex(v) => v,
    }
}

fn route_key(frontend: &ir::Frontend) -> RouteKey {
    frontend.sozu_route_key()
}

/// The key frontends contend for in [`resolve_frontend_collisions`]: the
/// [`RouteKey`] with a `REGEX_PATH` rule spelled as the `REGEX` rule of the
/// same pattern ([`ir::Frontend::contested_route_key`]). Sōzu could hold the
/// two side by side, but ranks them in one class where the one it holds last
/// wins, so a newer object could take an older one's requests with a twin of
/// its rule in the other kind. Contending for one key, they keep the single
/// owner they had when every regex rule was a `REGEX`. The loser is reported
/// rather than left for Sōzu to refuse or to order, which on a refusal would
/// fail every reconcile of the shared instance.
fn contested_key(frontend: &ir::Frontend) -> RouteKey {
    frontend.contested_route_key()
}

/// Whether two frontends sharing a key also *match* the same requests: same
/// listener, hostname, compiled rule (its kind included: a path-only twin
/// reads a request without its query), method and header conditions. Only
/// then is the loser a true duplicate; otherwise it is a different route that
/// Sōzu's key spelling cannot hold alongside the winner (a regex path can
/// spell a method or a header predicate), or one arbitration folds onto it
/// ([`contested_key`]), and dropping it loses traffic.
fn same_match(a: &ir::Frontend, b: &ir::Frontend) -> bool {
    a.tls == b.tls
        && a.listener == b.listener
        && a.hostname == b.hostname
        && a.sozu_rule() == b.sozu_rule()
        && a.method == b.method
        && ir::HeaderMatch::canonical(a.header_matches.iter().cloned())
            == ir::HeaderMatch::canonical(b.header_matches.iter().cloned())
}

/// A source object's claim on a hostname, for arbitrating who wins a contested
/// route key or SNI name: oldest `creationTimestamp` first (absent sorts last),
/// then `namespace/name`. This is the Gateway API's own tie-break, applied
/// uniformly to Ingress and HTTPRoute so no tenant can take a host+path from an
/// older one by having a "smaller" backend name — the previous policy, which
/// sorted on the cluster id (`{ns}.{svc}.{port}`) and so followed the *backend*
/// namespace's spelling. `creationTimestamp` is compared as its fixed-width,
/// UTC, `Z`-suffixed RFC 3339 string, which sorts chronologically. The
/// namespace and name are compared as the single `namespace/name` spelling,
/// not as a `(namespace, name)` tuple: `-` sorts before `/`, so `a-b/z` must
/// beat `a/a`, which a tuple comparison reverses.
type OwnerClaim = (bool, Option<String>, String);

/// The [`OwnerClaim`] of the object `meta` describes.
pub(crate) fn owner_claim(
    namespace: &str,
    name: &str,
    meta: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
) -> OwnerClaim {
    let ts = creation_key(meta);
    (ts.is_none(), ts, format!("{namespace}/{name}"))
}

/// `(kind, namespace, name)` — a source object's identity, kind distinguishing
/// an Ingress from an HTTPRoute, a GRPCRoute or a Gateway so two of different
/// kinds sharing a name are still separate owners. The kind is the last
/// tie-break, after an identical claim.
type OwnerIdent = (u8, String, String);

const INGRESS_OWNER: u8 = 0;
const HTTP_ROUTE_OWNER: u8 = 1;
const GATEWAY_OWNER: u8 = 2;
const GRPC_ROUTE_OWNER: u8 = 3;

/// The Kubernetes kind an [`OwnerIdent`] stands for, as a report names it.
fn owner_kind(ident: &OwnerIdent) -> &'static str {
    match ident.0 {
        INGRESS_OWNER => "Ingress",
        HTTP_ROUTE_OWNER => "HTTPRoute",
        GRPC_ROUTE_OWNER => "GRPCRoute",
        _ => "Gateway",
    }
}

/// The [`OwnerIdent`] tag of a route kind that emits HTTP(S) frontends.
fn route_owner(kind: RouteKind) -> u8 {
    match kind {
        RouteKind::GrpcRoute => GRPC_ROUTE_OWNER,
        // Layer-4 routes emit no HTTP(S) frontend and claim no SNI name.
        RouteKind::HttpRoute | RouteKind::TcpRoute | RouteKind::UdpRoute => HTTP_ROUTE_OWNER,
    }
}

fn owner_ident(source: &FrontendSource) -> OwnerIdent {
    match source {
        FrontendSource::Ingress { namespace, name } => {
            (INGRESS_OWNER, namespace.clone(), name.clone())
        }
        FrontendSource::Route {
            kind,
            namespace,
            name,
            ..
        } => (route_owner(*kind), namespace.clone(), name.clone()),
    }
}

/// The claim recorded for a source, or a last-place fallback (absent timestamp,
/// its own namespace/name) when the caller supplied no map entry — only tests
/// build frontends with no backing object.
fn claim_of(source: &FrontendSource, claims: &BTreeMap<OwnerIdent, OwnerClaim>) -> OwnerClaim {
    claim_for(&owner_ident(source), claims)
}

fn claim_for(ident: &OwnerIdent, claims: &BTreeMap<OwnerIdent, OwnerClaim>) -> OwnerClaim {
    claims
        .get(ident)
        .cloned()
        .unwrap_or_else(|| (true, None, format!("{}/{}", ident.1, ident.2)))
}

/// The report on `repeat`, a match its own object already gave to `winner`:
/// only an Ingress gets one, and only when the two would answer differently.
/// Two redirects answer alike whatever cluster each carries; on a TLS host the
/// HTTPS frontends of the same two paths tell which backend serves.
fn duplicate_match(winner: &ir::Frontend, repeat: &SourcedFrontend) -> Option<Problem> {
    let FrontendSource::Ingress { .. } = repeat.source else {
        return None;
    };
    let (Some(first), Some(shadowed)) = (&winner.cluster_id, &repeat.frontend.cluster_id) else {
        return None;
    };
    if winner.filters.redirect.is_some() || first == shadowed {
        return None;
    }
    let non_root_prefix = |p: &ir::PathMatch| matches!(p, ir::PathMatch::Prefix(v) if v != "/");
    Some(Problem::DuplicateMatch {
        hostname: repeat.frontend.hostname.clone(),
        path: path_value(&repeat.frontend.path).to_string(),
        winner: first.clone(),
        shadowed: shadowed.clone(),
        slash_folded: non_root_prefix(&winner.path) && non_root_prefix(&repeat.frontend.path),
    })
}

/// Keep exactly one frontend per Sōzu route key and report the losers.
///
/// The winner is the **oldest claimant** of the contested key (`creationTimestamp`,
/// then `namespace/name`; see [`OwnerClaim`]), Ingress and HTTPRoute alike, with
/// emission order breaking a tie between two frontends of the *same* object (an
/// HTTPRoute's own rules, in rule order). Backend names, redirects and rejection
/// backends never determine the winner.
///
/// Sōzu's key is the `;`-joined string of listener, hostname, path kind/value
/// and method ([`RouteKey`]), never the target cluster; frontends contend for
/// it with the two regex kinds folded into one ([`contested_key`]). Prefixes
/// must already have their trailing slash canonicalised. A repeated match
/// from the *same* object is legal input and never a collision, the first one
/// serving it: the Gateway API says so of a route's rules, and an Ingress whose
/// later path names another backend is told ([`Problem::DuplicateMatch`], in
/// the third list), since nothing else says that the backend is not reached.
/// An identical match with an identical effect from another object is benign
/// too. Anything else sharing the key is a collision on the losing object's
/// own source and parentRef — including two different matches of one object
/// that only Sōzu's key spelling merges, and two that spell one pattern in the
/// two regex kinds.
///
/// The second list is the frontends folded into a kept one because they match
/// the same requests with the same effect (cluster and filters) from another
/// source — another object, or another parentRef of the same one. Sōzu holds
/// one route for them, but its traffic is theirs too: whatever is said about
/// the cluster it reaches (`settle_health_checks`), or about the kept one (a
/// header match skipped by `lift_header_matches`), concerns their owners as
/// much as the kept one's.
fn resolve_frontend_collisions(
    frontends: Vec<SourcedFrontend>,
    claims: &BTreeMap<OwnerIdent, OwnerClaim>,
) -> (
    Vec<SourcedFrontend>,
    Vec<SourcedFrontend>,
    Vec<(FrontendSource, Problem)>,
) {
    // Sort by the owner's claim, then by emission order so an object's own
    // frontends keep their rule order. The tuple comparator is transitive, so
    // one policy covers every Ingress/HTTPRoute pairing.
    let mut frontends: Vec<_> = frontends.into_iter().enumerate().collect();
    frontends.sort_by(|(a_order, a), (b_order, b)| {
        claim_of(&a.source, claims)
            .cmp(&claim_of(&b.source, claims))
            .then(a_order.cmp(b_order))
    });

    let mut kept: Vec<SourcedFrontend> = Vec::new();
    let mut winners: BTreeMap<RouteKey, usize> = BTreeMap::new();
    for (_, sf) in &frontends {
        let key = contested_key(&sf.frontend);
        if let std::collections::btree_map::Entry::Vacant(entry) = winners.entry(key) {
            entry.insert(kept.len());
            kept.push(SourcedFrontend {
                frontend: sf.frontend.clone(),
                source: sf.source.clone(),
                grpc: sf.grpc.clone(),
                unavailable: sf.unavailable,
            });
        }
    }

    // Resolve all candidates against the final winner. Events must name the
    // object that actually holds the key.
    let mut collisions = Vec::new();
    let mut folded = Vec::new();
    for (_, sf) in frontends {
        let index = winners[&contested_key(&sf.frontend)];
        let winner = &kept[index].frontend;
        // A repeated match from the same object is its own rules/matches,
        // resolved by emission order — legal API input, never a collision. An
        // identical match with an identical effect is benign whoever owns it.
        // A *different* match that only shares Sōzu's key spelling is always
        // reported, even within one object: it is not served.
        let same_match = same_match(winner, &sf.frontend);
        let holder = owner_ident(&kept[index].source);
        let loser = owner_ident(&sf.source);
        let same_effect =
            winner.cluster_id == sf.frontend.cluster_id && winner.filters == sf.frontend.filters;
        if same_match && (holder == loser || same_effect) {
            // The kept frontend itself, and a repeat from its own source, add
            // nothing; a same-object repeat with another effect is shadowed by
            // emission order and serves nothing.
            if same_effect && sf.source != kept[index].source {
                folded.push(sf);
            } else if let Some(problem) = duplicate_match(winner, &sf) {
                collisions.push((sf.source, problem));
            }
            continue;
        }
        collisions.push((
            sf.source,
            Problem::RouteCollision {
                hostname: sf.frontend.hostname.clone(),
                path: path_value(&sf.frontend.path).to_string(),
                winner: RouteHolder {
                    kind: owner_kind(&holder),
                    foreign: holder.1 != loser.1,
                    object: format!("{}/{}", holder.1, holder.2).into(),
                },
                key_only: !same_match,
                // Contested as one key, held by Sōzu as two: the keys differ
                // by the rule kind alone.
                kind_twin: route_key(winner) != route_key(&sf.frontend),
            },
        ));
    }
    (kept, folded, collisions)
}

/// The HTTP(S) frontends once [`arbitrate_frontends`] has settled them.
struct Arbitrated {
    /// The frontends kept, in claim order, with their sources.
    frontends: Vec<SourcedFrontend>,
    /// Identical frontends of other sources folded into a kept one.
    folded: Vec<SourcedFrontend>,
    /// The copies [`lift_header_matches`] adds, to program after them.
    copies: Vec<ir::Frontend>,
    /// What to report on each source, with the `Accepted` reason its parent
    /// reads from then on, when the report takes `Accepted` away.
    reports: Vec<(FrontendSource, Problem, Option<&'static str>)>,
}

/// Rounds of [`arbitrate_frontends`] that refuse exactly the routes whose
/// `UNAVAILABLE` match the round skipped; past them, a hostname where the
/// last round still skipped one has every route answering `UNAVAILABLE` there
/// refused.
const EXACT_REFUSAL_ROUNDS: usize = 3;

/// Whether a frontend is answered by Sōzu itself with `503`, `UNAVAILABLE` to
/// a gRPC client: a GRPCRoute rule nothing can serve as asked
/// ([`gateway::grpc::UNAVAILABLE_CLUSTER`]).
fn answers_unavailable(f: &ir::Frontend) -> bool {
    f.cluster_id.as_deref() == Some(gateway::grpc::UNAVAILABLE_CLUSTER)
}

/// The route parent `source` names, `route_at` indexing `routes` by kind,
/// namespace and name. The parentRef identity includes sectionName/port: a
/// route may hold several parentRefs to one Gateway, and a report must land
/// on the parent that produced the frontend, not the first to that Gateway.
fn route_parent<'a>(
    routes: &'a mut [RouteResult],
    route_at: &BTreeMap<(RouteKind, String, String), usize>,
    source: &FrontendSource,
) -> Option<&'a mut RouteParentResult> {
    let FrontendSource::Route {
        kind,
        namespace,
        name,
        gateway_namespace,
        gateway_name,
        section_name,
        port,
    } = source
    else {
        return None;
    };
    let &i = route_at.get(&(*kind, namespace.clone(), name.clone()))?;
    routes[i].parents.iter_mut().find(|p| {
        p.gateway_namespace == *gateway_namespace
            && p.gateway_name == *gateway_name
            && p.section_name == *section_name
            && p.port == *port
    })
}

/// Settle the HTTP(S) frontends: one owner per Sōzu route key
/// ([`resolve_frontend_collisions`]), then the GRPCRoute order between plain
/// GRPCRoute matches as far as Sōzu keeps it in every order it holds them
/// ([`gateway::grpc::settle_plain_order`]), then Gateway API precedence
/// between header-matched and plain routes, which Sōzu does not apply on its
/// own ([`lift_header_matches`]). A match the last two skip leaves its route
/// Accepted, like every other skipped match: its calls go to whatever else
/// matches them, and it is reported. Only a collision takes `Accepted` away.
///
/// Except for a GRPCRoute match answered `UNAVAILABLE` ([`answers_unavailable`]):
/// the GRPCRoute API forbids handing the calls of an invalid backend or of an
/// unresolved filter to another rule, which skipping it would do. Its route
/// (the parent that produced it) is refused on that hostname instead, every
/// rule of it there (`Accepted: False`, `UnsupportedValue`,
/// [`Problem::UnavailableMatchUnordered`]), and the hostname is settled again
/// without it — from the start, since a refused route's matches may have
/// held a key, skipped a match or stood in for a copy — until no such match
/// is skipped. Each round refuses at least one route more, the routes it
/// skipped for one that is then refused come back, and so a refusal can
/// bring about another: past [`EXACT_REFUSAL_ROUNDS`], a hostname where one
/// still does has every route answering `UNAVAILABLE` there refused, which
/// leaves it none, so one more round settles. Hostnames never affect each
/// other (a Sōzu route key names its listener and hostname), so the others
/// come out of every round as they went in.
fn arbitrate_frontends(
    frontends: Vec<SourcedFrontend>,
    claims: &BTreeMap<OwnerIdent, OwnerClaim>,
) -> Arbitrated {
    if !frontends.iter().any(|sf| answers_unavailable(&sf.frontend)) {
        return arbitration_round(frontends, claims).settled(BTreeMap::new());
    }
    let mut refused: BTreeMap<Group, BTreeMap<FrontendSource, Problem>> = BTreeMap::new();
    let is_refused = |refused: &BTreeMap<Group, BTreeMap<FrontendSource, Problem>>,
                      sf: &SourcedFrontend| {
        refused
            .get(&group_of(&sf.frontend))
            .is_some_and(|sources| sources.contains_key(&sf.source))
    };
    // Each round refuses at least one route more, and they are finitely many.
    let mut round = 0;
    loop {
        round += 1;
        let input = frontends
            .iter()
            .filter(|sf| !is_refused(&refused, sf))
            .cloned()
            .collect();
        let mut outcome = arbitration_round(input, claims);
        let unavailable = std::mem::take(&mut outcome.unavailable);
        if unavailable.is_empty() {
            return outcome.settled(refused);
        }
        let unsettled_groups: BTreeSet<Group> =
            unavailable.iter().map(|(g, _, _)| g.clone()).collect();
        for (group, source, cause) in unavailable {
            let hostname = group.2.clone();
            refused.entry(group).or_default().entry(source).or_insert(
                Problem::UnavailableMatchUnordered {
                    hostname,
                    cause: nested_report(&cause),
                },
            );
        }
        if round >= EXACT_REFUSAL_ROUNDS {
            let mut also: Vec<(Group, FrontendSource)> = Vec::new();
            for sf in &frontends {
                let group = group_of(&sf.frontend);
                if answers_unavailable(&sf.frontend)
                    && unsettled_groups.contains(&group)
                    && !is_refused(&refused, sf)
                {
                    also.push((group, sf.source.clone()));
                }
            }
            for (group, source) in also {
                let hostname = group.2.clone();
                refused.entry(group).or_default().entry(source).or_insert(
                    Problem::UnavailableMatchUnordered {
                        hostname,
                        cause: format!(
                            "the routes answering UNAVAILABLE on this hostname kept unsettling \
                             one another's order as they were refused, {EXACT_REFUSAL_ROUNDS} \
                             rounds over; every one of them is refused there"
                        ),
                    },
                );
            }
        }
    }
}

/// What one round of [`arbitrate_frontends`] leaves.
struct ArbitrationRound {
    kept: Vec<SourcedFrontend>,
    folded: Vec<SourcedFrontend>,
    copies: Vec<ir::Frontend>,
    collisions: Vec<(FrontendSource, Problem)>,
    /// The reports of the matches skipped, on their sources and on the
    /// sources of the identical matches folded into them.
    skips: Vec<(FrontendSource, Problem)>,
    /// Of those, the ones answered `UNAVAILABLE`, on the hostname skipping
    /// them, by source.
    unavailable: Vec<(Group, FrontendSource, Problem)>,
}

fn arbitration_round(
    frontends: Vec<SourcedFrontend>,
    claims: &BTreeMap<OwnerIdent, OwnerClaim>,
) -> ArbitrationRound {
    let (kept, folded, collisions) = resolve_frontend_collisions(frontends, claims);
    let (kept, order_skipped) = gateway::grpc::settle_plain_order(kept);
    let (kept, copies, lift_skipped) = lift_header_matches(kept);
    // An identical match from another source was folded into the one skipped
    // (see `resolve_frontend_collisions`): the skip is theirs too.
    let mut folded_by_key: BTreeMap<RouteKey, Vec<&FrontendSource>> = BTreeMap::new();
    for sf in &folded {
        folded_by_key
            .entry(route_key(&sf.frontend))
            .or_default()
            .push(&sf.source);
    }
    let mut skips = Vec::new();
    let mut unavailable = Vec::new();
    for (sf, problem) in order_skipped.into_iter().chain(lift_skipped) {
        let sources: Vec<&FrontendSource> = folded_by_key
            .get(&route_key(&sf.frontend))
            .into_iter()
            .flatten()
            .copied()
            .chain(std::iter::once(&sf.source))
            .collect();
        if answers_unavailable(&sf.frontend) {
            let group = group_of(&sf.frontend);
            for source in &sources {
                unavailable.push((group.clone(), (*source).clone(), problem.clone()));
            }
        }
        for source in sources {
            skips.push((source.clone(), problem.clone()));
        }
    }
    ArbitrationRound {
        kept,
        folded,
        copies,
        collisions,
        skips,
        unavailable,
    }
}

impl ArbitrationRound {
    /// The last round, with the routes refused on a hostname on the way.
    fn settled(self, refused: BTreeMap<Group, BTreeMap<FrontendSource, Problem>>) -> Arbitrated {
        let reports = self
            .collisions
            .into_iter()
            .map(|(source, problem)| {
                // A shadowed repeat of the object's own match costs it nothing
                // it was accepted for; only a lost key does.
                let lost = matches!(problem, Problem::RouteCollision { .. });
                (source, problem, lost.then_some("RouteCollision"))
            })
            .chain(
                self.skips
                    .into_iter()
                    .map(|(source, problem)| (source, problem, None)),
            )
            .chain(
                refused
                    .into_values()
                    .flatten()
                    .map(|(source, problem)| (source, problem, Some("UnsupportedValue"))),
            )
            .collect();
        Arbitrated {
            frontends: self.kept,
            folded: self.folded,
            copies: self.copies,
            reports,
        }
    }
}

/// Leave a health check only on a cluster Sōzu would run it for: one that a
/// programmed HTTP(S) frontend proxies to or a TCP layer-4 frontend routes
/// to, and that no UDP frontend routes to.
///
/// [`add_service_route`] creates a cluster, check included, as soon as a
/// route resolves its Service — before route-key arbitration and before a
/// layer-4 socket is settled — and every worker on every replica probes the
/// backends of a cluster that carries one, traffic or not. A cluster no
/// frontend names is dropped afterwards ([`drop_unrouted_clusters`]), but one
/// only a redirect names stays: Sōzu sends it nothing, so it is not probed
/// either.
///
/// UDP: the translator marks a cluster UDP as soon as one UDP frontend names
/// it and then leaves the check out (Sōzu does not refuse one there, and has
/// a separate UDP health config for datagrams). One Service port entry is one
/// cluster whatever the route kind, so an Ingress or an HTTPRoute resolving
/// the entry a UDPRoute routes to loses its check: an Ingress naming it by
/// name, or either by a number the Service exposes over no TCP. A TCPRoute
/// never does: it resolves the TCP entry and a UDPRoute the UDP one, so DNS
/// on 53/TCP and 53/UDP is two clusters, and only the UDP one goes unchecked.
/// Dropped here rather than left to the translator so the IR, and the shadow
/// written from it, say what Sōzu runs.
///
/// A check lost to UDP is reported (`HealthCheckNotApplied`) on every
/// Ingress and route parent carrying TCP or HTTP traffic through the shared
/// cluster, once each; and on the UDPRoute when the cluster also carries TCP
/// or HTTP traffic, or when its Service turns the check on itself. "Every"
/// includes the owners of benign duplicates: route-key arbitration keeps one
/// of several identical HTTP(S) frontends (`folded` holds the others) and a
/// layer-4 socket one of several identical claims (each still an
/// [`gateway::L4Carrier`]), yet each of those owners is served through the
/// shared cluster and reads as checked unless told. A UDP-only
/// Service under the controller-wide default is not reported: excluding
/// datagrams is how the default is documented. Nor is a cluster nothing
/// routes to: no traffic goes unchecked, and its owner is already told why
/// its route serves nothing.
fn settle_health_checks(
    clusters: &mut BTreeMap<String, ir::Cluster>,
    frontends: &[SourcedFrontend],
    folded: &[SourcedFrontend],
    l4: &[gateway::L4Carrier],
    results: &mut [IngressResult],
    routes: &mut [RouteResult],
) {
    // Cluster id -> the first UDPRoute (in tie-break order) routing to it,
    // and its Service: one cluster id is one Service port, so every route to
    // that cluster names the same Service.
    let mut udp: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
    let mut tcp: BTreeSet<&str> = BTreeSet::new();
    for carrier in l4 {
        match carrier.protocol {
            ir::L4Protocol::Udp => {
                udp.entry(carrier.cluster_id.as_str())
                    .or_insert((carrier.route_name.as_str(), carrier.service.as_str()));
            }
            ir::L4Protocol::Tcp => {
                tcp.insert(carrier.cluster_id.as_str());
            }
        }
    }
    // A TCPRoute resolves its Service's TCP entry and a UDPRoute the UDP one,
    // each entry its own cluster: the TCP arms below only run if that breaks,
    // and are kept so a release build still reports it.
    debug_assert!(
        tcp.iter().all(|cluster_id| !udp.contains_key(cluster_id)),
        "a TCPRoute and a UDPRoute share a cluster: {tcp:?} / {udp:?}"
    );
    // Every owner an HTTP(S) frontend proxies for: the kept frontends, and
    // the identical ones arbitration folded into them, whose owners Sōzu
    // serves through the same route.
    let proxied: Vec<(&str, &FrontendSource)> = frontends
        .iter()
        .chain(folded)
        .filter(|sf| sf.frontend.filters.redirect.is_none())
        .filter_map(|sf| Some((sf.frontend.cluster_id.as_deref()?, &sf.source)))
        .collect();
    let http: BTreeSet<&str> = proxied.iter().map(|(cluster_id, _)| *cluster_id).collect();

    let has_check = |cluster_id: &str| {
        clusters
            .get(cluster_id)
            .is_some_and(|cluster| cluster.health_check.is_some())
    };
    let lost_to = |udp_route: &str| {
        format!(
            "UDPRoute {udp_route} routes the same Service port over UDP, so Sōzu holds one \
             UDP cluster for both and runs no TCP health check on it"
        )
    };

    let mut listed: BTreeMap<(usize, usize), Listed> = BTreeMap::new();
    for carrier in l4 {
        let cluster_id = carrier.cluster_id.as_str();
        let Some((udp_route, _)) = udp.get(cluster_id) else {
            continue;
        };
        if !has_check(cluster_id) {
            continue;
        }
        let reason = match carrier.protocol {
            ir::L4Protocol::Tcp => lost_to(udp_route),
            ir::L4Protocol::Udp if tcp.contains(cluster_id) || http.contains(cluster_id) => {
                "this route makes the Service port's cluster a UDP one, which runs no TCP \
                 health check, so its TCP or HTTP traffic goes unchecked too"
                    .to_string()
            }
            ir::L4Protocol::Udp if carrier.asks_for_health_check => {
                "Sōzu's TCP health check does not run on UDP traffic".to_string()
            }
            ir::L4Protocol::Udp => continue,
        };
        listed
            .entry((carrier.route, carrier.parent))
            .or_default()
            .push_once(
                &mut routes[carrier.route].parents[carrier.parent].problems,
                Problem::HealthCheckNotApplied {
                    service: carrier.service.clone(),
                    reason,
                },
            );
    }
    let mut listed: BTreeMap<&FrontendSource, Listed> = BTreeMap::new();
    for (cluster_id, source) in &proxied {
        let Some((udp_route, service)) = udp.get(cluster_id) else {
            continue;
        };
        if !has_check(cluster_id) {
            continue;
        }
        let problem = Problem::HealthCheckNotApplied {
            service: service.to_string(),
            reason: lost_to(udp_route),
        };
        // Deduplicated per owner: an Ingress's HTTP and HTTPS frontends, its
        // hosts and paths, all lose the same check.
        let listed = listed.entry(source).or_default();
        match source {
            FrontendSource::Ingress { namespace, name } => {
                if let Some(result) = results
                    .iter_mut()
                    .find(|r| &r.namespace == namespace && &r.name == name)
                {
                    listed.push_once(&mut result.problems, problem);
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
                if let Some(parent) = routes
                    .iter_mut()
                    .filter(|r| r.kind == *kind)
                    .find(|r| &r.namespace == namespace && &r.name == name)
                    .and_then(|r| {
                        r.parents.iter_mut().find(|p| {
                            &p.gateway_namespace == gateway_namespace
                                && &p.gateway_name == gateway_name
                                && &p.section_name == section_name
                                && &p.port == port
                        })
                    })
                {
                    listed.push_once(&mut parent.problems, problem);
                }
            }
        }
    }

    for (id, cluster) in clusters.iter_mut() {
        let carries_tcp = http.contains(id.as_str()) || tcp.contains(id.as_str());
        if !carries_tcp || udp.contains_key(id.as_str()) {
            cluster.health_check = None;
        }
    }
}

/// Drop every cluster no programmed frontend names, and its backends.
///
/// [`add_service_route`] creates a cluster as soon as a route resolves its
/// Service, and only arbitration tells whether anything of the route is
/// programmed: the loser of a route key or of a layer-4 socket, a rule whose
/// every match is dropped or skipped and a refused GRPCRoute would each leave
/// Sōzu a cluster nothing routes to, updated every time its pods change.
///
/// `frontends` are the final ones, the copies of [`lift_header_matches`]
/// included. Naming is what counts, not carrying traffic: a redirect frontend
/// keeps its cluster though Sōzu never reaches it, because the translator
/// refuses a frontend whose cluster is not declared. A weighted rule's cluster
/// is named by its layer-4 frontend, and
/// [`gateway::grpc::UNAVAILABLE_CLUSTER`] by the matches it answers for. The
/// Services stay in [`BuildOutput::referenced_services`]: what their routes
/// are told still follows their endpoints.
fn drop_unrouted_clusters(
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    frontends: &[ir::Frontend],
    l4_frontends: &[ir::L4Frontend],
) {
    let named: BTreeSet<&str> = frontends
        .iter()
        .filter_map(|f| f.cluster_id.as_deref())
        .chain(l4_frontends.iter().map(|f| f.cluster_id.as_str()))
        .collect();
    clusters.retain(|id, _| named.contains(id.as_str()));
    backends.retain(|_, backend| named.contains(backend.cluster_id.as_str()));
}

/// The most frontends [`lift_header_matches`] adds on one (listener,
/// hostname): copies multiply as header-matched routes × the more specific
/// routes beneath them, and every one is a route-table entry in each worker.
/// Only copies actually added count: one a real frontend stands in for (see
/// [`lift_header_matches`]) or another header match already brought is free.
/// It bounds the route table, not the planning: a header match that needs no
/// copy costs none of it, which is what [`MAX_HEADER_MATCHES_PER_HOSTNAME`]
/// is for.
pub const MAX_LIFTED_PER_HOSTNAME: usize = 64;

/// The most header matches [`lift_header_matches`] weighs on one (listener,
/// hostname). The rest are skipped there before any planning
/// ([`Problem::HeaderMatchLimit`]), in the order collision resolution
/// arbitrates by — the oldest route first, then `namespace/name`, then rule
/// order — so the choice never follows input order, and no newcomer can
/// displace an older route's header match by adding more of its own.
///
/// Why a cap: the admission weighs every pair of the predicated class and
/// skips one header match at a time, planning again after each skip.
/// Uncapped, n header matches on one hostname that all overlap unsettled (n
/// root prefixes, each on its own header name and with its own response
/// header filter) take n − 1 skips of a quadratic check, about 10¹⁰ pair
/// checks for n = 4000 from a single tenant, while every reconcile of the
/// shared controller waits. They need no copy, so the copy budget never
/// applies.
///
/// Why 64: it matches [`MAX_LIFTED_PER_HOSTNAME`], so one hostname's
/// predicated class holds at most 128 frontends (8128 pairs) and sees at most
/// 64 skips, each followed by a round that re-checks only what the skip
/// changed; each hostname is planned alone, so the work stays linear in the
/// number of hostnames. It is an order of magnitude above the busiest shape known to
/// need header matches (HTTPRouteHeaderMatching programs seven on one
/// hostname), and Sōzu itself walks every rule of a hostname for each request
/// to it (`select_tree_rule`), so a hostname holding hundreds of header
/// predicates would slow every request it serves anyway.
pub const MAX_HEADER_MATCHES_PER_HOSTNAME: usize = 64;

/// Rebuild Gateway API precedence for header-matched routes, as far as Sōzu
/// holds it in every order it may hold them, and skip the header matches it
/// cannot hold.
///
/// Sōzu 2.3 ranks a frontend whose header predicates hold above *every*
/// frontend without predicates on the same hostname, whatever their paths or
/// methods (`select_tree_rule` / `select_listed_rule`, `lib/src/router/mod.rs`;
/// measured on 2.3.2: a predicated `/` beats a plain Exact `/foo`, a longer
/// prefix and a method match). The Gateway API ranks path first, then method,
/// then the number of header matches, then route age, name and rule order. So
/// for each header-matched frontend P, every plain frontend U on the same
/// listener and hostname that outranks P for a request both can match is
/// **copied into the predicated class** ([`lifted_copy`]), carrying P's header
/// matches, U's own cluster and filters, and P's method where U names none: a
/// request that meets P's conditions on U's path still reaches U, and the copy
/// takes no request P cannot match.
///
/// Inside that class — header matches and copies alike, every one whose
/// conditions hold — Sōzu's historical selection applies, and part of it is
/// insertion order. That order is not ours: a fresh batch, an incremental add
/// and a worker the main process forks again (which replays in route-key
/// order) all differ, and #80 rules out a controller ordering workaround. So
/// every two frontends of the class that one request can match, to different
/// backends or with different filters, must be ordered by Sōzu's own rules in
/// every order, and the way the Gateway API orders them ([`unsettled`]): a
/// regex naming the method over any frontend that is not a regex naming it
/// (the root prefix never reads the method), and a regex that cannot match a
/// target as short as `/` over the root prefix — nothing else, and nothing on
/// a route without hostnames, whose list is first-match. Where they are not,
/// the **lower-precedence header match is skipped** on that hostname and
/// reported — the one a lower copy was made for, if the lower is a copy — so
/// the requests both match keep reaching the higher one; its own requests go
/// to whatever else matches them, a plain route or a header match it
/// outranked. Reported as [`Problem::HeaderMatchOutranksRoute`] when the
/// higher is a copy (a plain route outranks it),
/// [`Problem::HeaderMatchOverlap`] when it is another header match. Measured
/// on 2.3.2
/// (`docs/probes/header-matches_sozu-2.3.2_2026-10-19.txt`): the
/// plain-versus-header-match shapes, and two header matches on a route
/// without hostnames (`version: two` + `color: blue` reached `color: blue`'s
/// backend in every round, against the Gateway API's rule order).
///
/// Two copies are weighed against each other like any pair. They carry the
/// paths and methods of the plain routes they copy, so Sōzu orders them by
/// the same rules as those plain routes, but in an insertion order of their
/// own: under a header-matched root, the copies of a plain Exact `/foo` and a
/// plain prefix `/foo` (two method-less regexes) would send `GET /foo` with
/// the header to either, whichever way the plain routes themselves go. The
/// header match is skipped instead, and those requests reach the plain routes
/// exactly as they would without it — an order that is #80's ground and no
/// header match's doing. Two frontends can meet one request unless their
/// paths cannot match one target, their methods differ, or one header carries
/// values they cannot both accept (two different exact values, or an exact
/// value the other's regex refuses); two regexes on one header are assumed to
/// meet.
///
/// What this does not do, and why:
/// - A `RegularExpression` path is never lifted, nor lifted above: the Gateway
///   API leaves its precedence to the implementation, and there is no order to
///   compute between a regex and a prefix. A header-matched regex route
///   outranks every plain route on its hostname, as Sōzu ranks it, and ranks
///   with the other header matches by method, then header matches, then age.
///   A GRPCRoute's regexes (a method named alone, a `RegularExpression`) do
///   have a GRPCRoute rank: a header match one of them outranks, or may, is
///   skipped ([`grpc_outranked`]).
/// - Hostnames are not crossed: Sōzu tries the exact hostname before a
///   wildcard or the hostname-less list, which is the Gateway API's order too.
///
/// A copy whose key a real frontend already holds is not added. When that
/// frontend has the copy's very match ([`same_match`]: compiled path rule,
/// method and header conditions), it is a header match with U's path and
/// method and more header matches than U, so it outranks U for every request
/// the copy would take and serves them in its place, whatever its backend.
/// Any other holder spelled the key with a regex path (Sōzu does not quote the
/// path in it): the copy cannot be programmed, so P is skipped
/// ([`Problem::HeaderMatchCopyKeyTaken`]). Past [`MAX_LIFTED_PER_HOSTNAME`]
/// copies on one hostname the header match that needs them is skipped and
/// reported, never programmed without its copies.
///
/// Each (listener, hostname) is planned alone, once
/// [`MAX_HEADER_MATCHES_PER_HOSTNAME`] has capped its header matches: a Sōzu
/// route key names its listener and hostname, so nothing on one reaches
/// another, and a skip on one hostname never plans another again. Each skip
/// plans its hostname again, since a skipped header match may have stood in
/// for a copy or held a budget; frontends are visited in the order collision
/// resolution left them (oldest claimant first), so which one is skipped is
/// stable.
///
/// Returns the frontends it keeps, in order and with their sources (what
/// [`settle_health_checks`] weighs), then the copies it adds, to program after
/// them, then the header matches it skipped, with why.
fn lift_header_matches(
    frontends: Vec<SourcedFrontend>,
) -> (
    Vec<SourcedFrontend>,
    Vec<ir::Frontend>,
    Vec<(SourcedFrontend, Problem)>,
) {
    let mut groups: BTreeMap<Group, Vec<usize>> = BTreeMap::new();
    for (index, sf) in frontends.iter().enumerate() {
        groups
            .entry(group_of(&sf.frontend))
            .or_default()
            .push(index);
    }
    let mut regexes = HeaderRegexes::default();
    let mut skips: Vec<Skip> = Vec::new();
    let mut copies: Vec<Brought> = Vec::new();
    for members in groups.values() {
        let (lifted, skipped) = plan_group(&frontends, members, &mut regexes);
        copies.extend(lifted);
        skips.extend(skipped);
    }
    // Each copy after the header match that brought it, in frontend order.
    copies.sort_by_key(|(owner, _)| *owner);
    let copies = copies.into_iter().map(|(_, copy)| copy).collect();
    let (kept, skipped) = take_skipped(frontends, skips);
    (kept, copies, skipped)
}

/// `frontends` without the ones `skips` names (by index, each once), in
/// order, and those, in the order of `skips`, each with its problem.
pub(crate) fn take_skipped(
    frontends: Vec<SourcedFrontend>,
    skips: Vec<(usize, Problem)>,
) -> (Vec<SourcedFrontend>, Vec<(SourcedFrontend, Problem)>) {
    if skips.is_empty() {
        return (frontends, Vec::new());
    }
    let mut slots: Vec<Option<SourcedFrontend>> = frontends.into_iter().map(Some).collect();
    let skipped = skips
        .into_iter()
        .filter_map(|(index, problem)| Some((slots[index].take()?, problem)))
        .collect();
    (slots.into_iter().flatten().collect(), skipped)
}

/// A Sōzu hostname leaf (or the hostname-less list) on one listener.
type Group = (bool, SocketAddr, String);

fn group_of(f: &ir::Frontend) -> Group {
    (f.tls, f.listener, f.hostname.clone())
}

/// A copy [`lift_header_matches`] adds, with the header match that brought
/// it (by frontend index).
type Brought = (usize, ir::Frontend);

/// A header match [`lift_header_matches`] skips (by frontend index), and why.
type Skip = (usize, Problem);

/// [`lift_header_matches`] on the frontends of one [`Group`], `members` in
/// frontend order: the copies it adds and the header matches it skips.
fn plan_group(
    frontends: &[SourcedFrontend],
    members: &[usize],
    regexes: &mut HeaderRegexes,
) -> (Vec<Brought>, Vec<Skip>) {
    let mut skips = Vec::new();
    let mut originals = Vec::new();
    for &index in members {
        let f = &frontends[index].frontend;
        if f.header_matches.is_empty() {
            continue;
        }
        if originals.len() < MAX_HEADER_MATCHES_PER_HOSTNAME {
            originals.push(index);
        } else {
            skips.push((
                index,
                Problem::HeaderMatchLimit {
                    hostname: f.hostname.clone(),
                    limit: MAX_HEADER_MATCHES_PER_HOSTNAME,
                },
            ));
        }
    }
    if originals.is_empty() {
        return (Vec::new(), skips);
    }
    let grpc_regexes: Vec<usize> = members
        .iter()
        .copied()
        .filter(|&index| is_grpc_regex(&frontends[index]))
        .collect();
    if !grpc_regexes.is_empty() {
        for &index in &originals {
            if let Some(problem) = grpc_outranked(frontends, &grpc_regexes, index) {
                skips.push((index, problem));
            }
        }
    }
    let mut skipped: BTreeSet<usize> = skips.iter().map(|(index, _)| *index).collect();
    let mut plan = GroupPlan::new(frontends, members, originals);
    loop {
        match plan.round(&skipped, regexes) {
            Ok(copies) => return (copies, skips),
            Err((index, problem)) => {
                let progress = skipped.insert(index);
                debug_assert!(progress, "a skip must make progress");
                skips.push((index, problem));
            }
        }
    }
}

/// A plain frontend of a GRPCRoute method match compiled to a regex: a
/// method named alone, or a `RegularExpression`.
fn is_grpc_regex(sf: &SourcedFrontend) -> bool {
    sf.frontend.header_matches.is_empty()
        && sf
            .grpc
            .as_ref()
            .is_some_and(gateway::grpc::MethodShape::is_regex)
}

/// Why a plain GRPCRoute method match among `grpc_regexes` ([`is_grpc_regex`])
/// outranks header match `index` of a GRPCRoute under the GRPCRoute order —
/// the one [`gateway::grpc::settle_plain_order`] keeps between plain matches
/// too ([`gateway::grpc::MethodShape::rank`]): an `Exact` service and method,
/// then a service alone, then a method named alone, then a
/// `RegularExpression`, then no method match, before header matches count.
///
/// [`lift_header_matches`] keeps that order between an `Exact` service and
/// method, a service alone and no method match, the shapes it can copy and
/// whose HTTPRoute order is the GRPCRoute one. A method named alone and a
/// `RegularExpression` compile to regexes, which it never copies, and Sōzu
/// serves a header match above them whatever the order it holds them in. That
/// is the GRPCRoute order for a header match naming an `Exact` service, alone
/// or with its method, which outranks them both: it is kept. A header match
/// naming no method ranks below them, and is skipped where one can meet it. A
/// header match on a method alone or a `RegularExpression` never reaches
/// this: the GRPCRoute mapping refuses it.
///
/// Between kinds the HTTPRoute order stays, in which a regex ranks below every
/// header match: an HTTPRoute is never skipped for a GRPCRoute's regex, nor a
/// GRPCRoute for an HTTPRoute's. The two kinds meet on one Sōzu hostname only
/// through Gateways sharing an address: on one Gateway listener, the newer of
/// two routes of different kinds whose hostnames intersect is not attached.
fn grpc_outranked(
    frontends: &[SourcedFrontend],
    grpc_regexes: &[usize],
    index: usize,
) -> Option<Problem> {
    let p = &frontends[index];
    let held = p.grpc.as_ref()?;
    grpc_regexes.iter().find_map(|&u| {
        let (u_shape, u) = (frontends[u].grpc.as_ref()?, &frontends[u].frontend);
        if held.rank() >= u_shape.rank() {
            return None;
        }
        let same_effect = u.cluster_id == p.frontend.cluster_id && u.filters == p.frontend.filters;
        (!same_effect && methods_meet(u, &p.frontend) && paths_meet(&u.path, &p.frontend.path))
            .then(|| Problem::HeaderMatchOutranksRoute {
                hostname: p.frontend.hostname.clone(),
                header_match: clip(&describe_match(&p.frontend), MESSAGE_PIECE).into_owned(),
                route: clip(&describe_route(u), MESSAGE_PIECE).into_owned(),
                copy_of: None,
                reason: "the GRPCRoute order ranks a method named alone or a RegularExpression \
                         above a match naming no method before it counts header matches, and \
                         Sōzu serves a header match above every route without one",
            })
    })
}

/// What [`plan_group`] works out once for a group and reuses in every round.
struct GroupPlan<'a> {
    frontends: &'a [SourcedFrontend],
    /// The group's plain routes, regex paths aside, in frontend order.
    plain: Vec<usize>,
    /// The group's header matches within the cap, in frontend order, each
    /// with how Sōzu offers it ([`tree_offer`]).
    originals: Vec<(usize, TreeOffer)>,
    /// For each of `originals`, the plain routes found so far to outrank it,
    /// in frontend order, and how far into `plain` the search has gone. A
    /// round reads such a list only until the copy budget runs out, so a long
    /// `plain` is searched no further than some round needs.
    candidates: Vec<(Vec<Candidate>, usize)>,
    /// Every Sōzu route key of the group, to the frontend holding it.
    held: BTreeMap<RouteKey, usize>,
    /// The copies' route keys, numbered: two copies with one key are one
    /// Sōzu frontend.
    keys: BTreeMap<RouteKey, usize>,
    admission: Admission,
}

/// A plain route that outranks one header match, with its copy above it.
struct Candidate {
    route: usize,
    rule: ir::Frontend,
    offer: TreeOffer,
    /// The copy's route key, numbered in [`GroupPlan::keys`].
    key: usize,
    /// The frontend of the group already holding that key, and whether it
    /// has the copy's very match ([`same_match`]).
    holder: Option<(usize, bool)>,
}

impl<'a> GroupPlan<'a> {
    fn new(frontends: &'a [SourcedFrontend], members: &[usize], originals: Vec<usize>) -> Self {
        let plain: Vec<usize> = members
            .iter()
            .copied()
            .filter(|&index| {
                let f = &frontends[index].frontend;
                f.header_matches.is_empty() && !matches!(f.path, ir::PathMatch::Regex(_))
            })
            .collect();
        // A regex path is never lifted above: nothing to search.
        let candidates = originals
            .iter()
            .map(|&index| match frontends[index].frontend.path {
                ir::PathMatch::Regex(_) => (Vec::new(), plain.len()),
                _ => (Vec::new(), 0),
            })
            .collect();
        GroupPlan {
            frontends,
            plain,
            originals: originals
                .into_iter()
                .map(|index| (index, tree_offer(&frontends[index].frontend)))
                .collect(),
            candidates,
            held: members
                .iter()
                .map(|&index| (route_key(&frontends[index].frontend), index))
                .collect(),
            keys: BTreeMap::new(),
            admission: Admission::default(),
        }
    }

    /// The `c`-th plain route that outranks header match `slot`, with its
    /// copy, searched for and made on first use; `None` past the last.
    fn candidate(&mut self, slot: usize, c: usize) -> Option<&Candidate> {
        let frontends = self.frontends;
        let p = &frontends[self.originals[slot].0].frontend;
        let (found, searched) = &mut self.candidates[slot];
        while found.len() <= c {
            let &route = self.plain.get(*searched)?;
            *searched += 1;
            let u = &frontends[route].frontend;
            if !outranks(u, p) {
                continue;
            }
            let rule = lifted_copy(u, p);
            let key = route_key(&rule);
            let holder = self
                .held
                .get(&key)
                .map(|&holder| (holder, same_match(&frontends[holder].frontend, &rule)));
            let next = self.keys.len();
            let key = *self.keys.entry(key).or_insert(next);
            found.push(Candidate {
                route,
                offer: tree_offer(&rule),
                rule,
                key,
                holder,
            });
        }
        found.get(c)
    }

    /// The copies that keep Gateway API precedence with the header matches
    /// not in `skipped`, each with the header match that brought it, or the
    /// next header match to skip and why.
    fn round(
        &mut self,
        skipped: &BTreeSet<usize>,
        regexes: &mut HeaderRegexes,
    ) -> Result<Vec<Brought>, Skip> {
        let frontends = self.frontends;
        // The copy keys added so far, and each header match's copies by slot.
        let mut brought: BTreeSet<usize> = BTreeSet::new();
        let mut chosen: Vec<(usize, Vec<usize>)> = Vec::new();
        for slot in 0..self.originals.len() {
            let index = self.originals[slot].0;
            if skipped.contains(&index) {
                continue;
            }
            let p = &frontends[index].frontend;
            // (key, candidate) of each copy this header match adds.
            let mut fresh: Vec<(usize, usize)> = Vec::new();
            for c in 0.. {
                let Some(candidate) = self.candidate(slot, c) else {
                    break;
                };
                let (u, key, holder) = (candidate.route, candidate.key, candidate.holder);
                if let Some((holder, same)) = holder.filter(|(h, _)| !skipped.contains(h)) {
                    if same {
                        // A header match with the copy's very match: it
                        // outranks `u` wherever the copy would, and serves
                        // those requests.
                        continue;
                    }
                    return Err((
                        index,
                        Problem::HeaderMatchCopyKeyTaken {
                            hostname: p.hostname.clone(),
                            header_match: describe_match(p),
                            route: describe_route(&frontends[u].frontend),
                            holder: describe_source(&frontends[holder]),
                        },
                    ));
                }
                // A copy an earlier header match with the same conditions
                // brought is the same frontend, to the same route.
                if brought.contains(&key) {
                    continue;
                }
                // A plain route naming the method this header match names
                // and one naming none, on one path, copy to one Sōzu
                // frontend: it serves the more specific of the two.
                if let Some(entry) = fresh.iter_mut().find(|(k, _)| *k == key) {
                    let other = &self.candidates[slot].0[entry.1];
                    let other = &frontends[other.route].frontend;
                    if gw_precedence(&frontends[u].frontend, other).is_gt() {
                        entry.1 = c;
                    }
                    continue;
                }
                fresh.push((key, c));
                if brought.len() + fresh.len() > MAX_LIFTED_PER_HOSTNAME {
                    return Err((
                        index,
                        Problem::HeaderMatchPrecedenceLimit {
                            hostname: p.hostname.clone(),
                            limit: MAX_LIFTED_PER_HOSTNAME,
                        },
                    ));
                }
            }
            brought.extend(fresh.iter().map(|(key, _)| *key));
            chosen.push((slot, fresh.into_iter().map(|(_, c)| c).collect()));
        }

        let mut tier: Vec<Predicated> = Vec::new();
        for (slot, copies) in &chosen {
            let (index, offer) = self.originals[*slot];
            tier.push(Predicated {
                rule: &frontends[index].frontend,
                offer,
                ranks_as: index,
                owner: index,
                copy: false,
            });
            for candidate in copies
                .iter()
                .filter_map(|&c| self.candidates[*slot].0.get(c))
            {
                tier.push(Predicated {
                    rule: &candidate.rule,
                    offer: candidate.offer,
                    ranks_as: candidate.route,
                    owner: index,
                    copy: true,
                });
            }
        }
        if let Some((high, low, reason)) = self.admission.first_unsettled(frontends, &tier, regexes)
        {
            return Err(overlap_problem(frontends, &tier[high], &tier[low], reason));
        }
        Ok(tier
            .iter()
            .filter(|entry| entry.copy)
            .map(|entry| (entry.owner, entry.rule.clone()))
            .collect())
    }
}

/// The copy of plain route `u` lifted above header match `p` (see
/// [`lift_header_matches`]): `u`'s path (read the way `u` reads it, path-only
/// or not), cluster and filters under `p`'s header conditions, with `p`'s
/// method where `u` names none. A path that
/// outranks `p`'s (an Exact path it covers, a longer prefix, the same path)
/// matches no target `p`'s does not, so the copy takes no request `p` cannot
/// match. One it took would outrank, in Sōzu's predicated class, every plain
/// route for it that outranks `u` without outranking `p`, and none of those is
/// copied: a plain `PUT` Exact `/a` would lose `PUT /a` to the copy of a plain
/// Exact `/a` lifted above a `GET` header match on the root.
fn lifted_copy(u: &ir::Frontend, p: &ir::Frontend) -> ir::Frontend {
    ir::Frontend {
        header_matches: p.header_matches.clone(),
        method: u.method.clone().or_else(|| p.method.clone()),
        ..u.clone()
    }
}

/// One frontend of Sōzu's predicated class on one [`Group`], as
/// [`lift_header_matches`] weighs it.
struct Predicated<'a> {
    /// The frontend Sōzu holds.
    rule: &'a ir::Frontend,
    /// How Sōzu offers it ([`tree_offer`]).
    offer: TreeOffer,
    /// The frontend whose Gateway API precedence it carries: the header match
    /// itself, or the plain route a copy was made from.
    ranks_as: usize,
    /// The header match it stands or falls with: itself, or the one the copy
    /// was made for.
    owner: usize,
    copy: bool,
}

impl Predicated<'_> {
    /// Its identity across the rounds of one group: one header match, or the
    /// copy of one plain route that one header match brought — the same rule
    /// every time.
    fn id(&self) -> (usize, usize) {
        (self.ranks_as, self.owner)
    }
}

/// What the admission of one group established in its earlier rounds, so a
/// round re-checks only what the last skip changed. A skip removes a header
/// match and its copies, and may hand a copy to another header match or let
/// one appear that the skipped match stood in for; it never changes the
/// verdict on two given entries, which depends on their rules and ranks alone.
#[derive(Default)]
struct Admission {
    /// The rounds checked so far.
    round: usize,
    /// Each entry of the last tier checked, with the round from which it has
    /// been in every tier checked.
    present: BTreeMap<(usize, usize), usize>,
    /// The last round in which each entry, as the higher of a pair, was found
    /// ordered the Gateway API's way against every entry of that round's tier.
    settled: BTreeMap<(usize, usize), usize>,
}

impl Admission {
    /// The highest-precedence pair `(high, low)` of `tier`, by position, that
    /// one request can match and Sōzu does not order the Gateway API's way in
    /// every order it may hold them ([`conflict`]), with why — `low` the first
    /// such of `high`'s in tier order. Resolving from the top keeps a header
    /// match whose only rival was itself skipped. An entry found settled is
    /// later checked only against the entries that appeared after.
    fn first_unsettled(
        &mut self,
        frontends: &[SourcedFrontend],
        tier: &[Predicated],
        regexes: &mut HeaderRegexes,
    ) -> Option<(usize, usize, &'static str)> {
        self.round += 1;
        let round = self.round;
        let appeared: Vec<usize> = tier
            .iter()
            .map(|entry| self.present.get(&entry.id()).copied().unwrap_or(round))
            .collect();
        self.present = tier
            .iter()
            .map(Predicated::id)
            .zip(appeared.iter().copied())
            .collect();
        let mut newest: Vec<usize> = (0..tier.len()).collect();
        newest.sort_by_key(|&low| (std::cmp::Reverse(appeared[low]), low));
        let mut order: Vec<usize> = (0..tier.len()).collect();
        order.sort_by_cached_key(|&high| std::cmp::Reverse(precedence_key(frontends, &tier[high])));
        let mut found = None;
        for high in order {
            let lows = match self.settled.get(&tier[high].id()) {
                // Ordered against every entry it met then: only one that
                // appeared since can be out of order with it.
                Some(&since) => newest
                    .iter()
                    .copied()
                    .take_while(|&low| appeared[low] > since)
                    .filter_map(|low| {
                        conflict(frontends, &tier[high], &tier[low], regexes).map(|why| (low, why))
                    })
                    .min_by_key(|(low, _)| *low),
                None => (0..tier.len()).find_map(|low| {
                    conflict(frontends, &tier[high], &tier[low], regexes).map(|why| (low, why))
                }),
            };
            if let Some((low, why)) = lows {
                found = Some((high, low, why));
                break;
            }
            self.settled.insert(tier[high].id(), round);
        }
        // Debug builds check a tier small enough for it against a scan of
        // every pair (the randomized tests build thousands); on a large one
        // the scan would cost what the bookkeeping above saves.
        debug_assert!(
            tier.len() > 32 || found == scan_unsettled(frontends, tier, regexes),
            "the admission must find what a scan of every pair finds"
        );
        found
    }
}

/// [`Admission::first_unsettled`] by a scan of every pair, which debug builds
/// check it against on small tiers.
fn scan_unsettled(
    frontends: &[SourcedFrontend],
    tier: &[Predicated],
    regexes: &mut HeaderRegexes,
) -> Option<(usize, usize, &'static str)> {
    let mut found: Option<(PrecedenceKey, usize, usize, &'static str)> = None;
    for high in 0..tier.len() {
        for low in 0..tier.len() {
            let Some(why) = conflict(frontends, &tier[high], &tier[low], regexes) else {
                continue;
            };
            let key = precedence_key(frontends, &tier[high]);
            if found.as_ref().is_none_or(|(best, ..)| key > *best) {
                found = Some((key, high, low, why));
            }
        }
    }
    found.map(|(_, high, low, why)| (high, low, why))
}

/// Why Sōzu would not serve every request `high` and `low` both match with
/// `high`, as the Gateway API does, in every order it may hold the two —
/// `None` when the Gateway API serves them with `low`, when the two serve
/// alike, when Sōzu's own rules settle it, or when no request matches both.
fn conflict(
    frontends: &[SourcedFrontend],
    high: &Predicated,
    low: &Predicated,
    regexes: &mut HeaderRegexes,
) -> Option<&'static str> {
    if high.rule.cluster_id == low.rule.cluster_id && high.rule.filters == low.rule.filters {
        return None;
    }
    if !serves_first(frontends, high, low) {
        return None;
    }
    let reason = unsettled(&high.rule.hostname, high.offer, low.offer)?;
    can_meet(high.rule, low.rule, regexes).then_some(reason)
}

/// The header match to skip for an unsettled pair of one tier, and why.
fn overlap_problem(
    frontends: &[SourcedFrontend],
    high: &Predicated,
    low: &Predicated,
    reason: &'static str,
) -> Skip {
    let hostname = high.rule.hostname.clone();
    let header_match = describe_match(&frontends[low.owner].frontend);
    let copy_of = low
        .copy
        .then(|| describe_route(&frontends[low.ranks_as].frontend).into_boxed_str());
    let problem = if high.copy {
        Problem::HeaderMatchOutranksRoute {
            hostname,
            header_match,
            route: describe_route(&frontends[high.ranks_as].frontend),
            copy_of,
            reason,
        }
    } else {
        Problem::HeaderMatchOverlap {
            hostname,
            header_match,
            route: describe_source(&frontends[high.ranks_as]),
            copy_of,
            reason,
        }
    };
    (low.owner, problem)
}

/// Whether the Gateway API serves a request both match with `a` rather than
/// `b`: [`gw_precedence`], then the older route, its name and rule order —
/// the order collision resolution left the frontends in.
fn serves_first(frontends: &[SourcedFrontend], a: &Predicated, b: &Predicated) -> bool {
    let (ra, rb) = (
        &frontends[a.ranks_as].frontend,
        &frontends[b.ranks_as].frontend,
    );
    gw_precedence(ra, rb)
        .then_with(|| b.ranks_as.cmp(&a.ranks_as))
        .then_with(|| b.owner.cmp(&a.owner))
        .is_gt()
}

/// A total order that follows [`gw_precedence`], to pick which unsettled pair
/// to resolve first: path kind and length, method, header matches, then the
/// earlier frontend.
type PrecedenceKey = (u8, usize, bool, usize, std::cmp::Reverse<(usize, usize)>);

fn precedence_key(frontends: &[SourcedFrontend], entry: &Predicated) -> PrecedenceKey {
    let f = &frontends[entry.ranks_as].frontend;
    let (kind, length) = match &f.path {
        ir::PathMatch::Exact(path) => (2, path.len()),
        ir::PathMatch::Prefix(prefix) => (1, prefix_body(prefix).len()),
        ir::PathMatch::Regex(_) => (0, 0),
    };
    (
        kind,
        length,
        f.method.is_some(),
        f.header_matches.len(),
        std::cmp::Reverse((entry.ranks_as, entry.owner)),
    )
}

/// Gateway API precedence between two frontends one request can match, short
/// of the route age, name and rule order tie-break: an Exact path, then the
/// longest prefix, then a method, then the most header matches. A
/// `RegularExpression` path's precedence is the implementation's: a
/// header-matched frontend outranks a plain one (as Sōzu ranks them, and
/// [`lift_header_matches`] never copies across a regex), and two header
/// matches rank by method, then header matches.
fn gw_precedence(a: &ir::Frontend, b: &ir::Frontend) -> std::cmp::Ordering {
    use ir::PathMatch::{Exact, Prefix, Regex};
    use std::cmp::Ordering::{Equal, Greater, Less};
    let path = match (&a.path, &b.path) {
        (Regex(_), _) | (_, Regex(_)) => b
            .header_matches
            .is_empty()
            .cmp(&a.header_matches.is_empty()),
        (Exact(_), Prefix(_)) => Greater,
        (Prefix(_), Exact(_)) => Less,
        (Prefix(x), Prefix(y)) => prefix_body(x).len().cmp(&prefix_body(y).len()),
        (Exact(_), Exact(_)) => Equal,
    };
    path.then(a.method.is_some().cmp(&b.method.is_some()))
        .then(a.header_matches.len().cmp(&b.header_matches.len()))
}

/// Whether plain frontend `u` wins over header-matched frontend `p` under the
/// Gateway API's precedence for some request both match: an Exact path over a
/// prefix, a longer prefix over a shorter one it extends, and on the same path
/// a method over none. Header matches come after all three, so `p`'s never
/// enter into it. `false` for a regex path on either side (see
/// [`lift_header_matches`]) and for two methods no request can carry at once.
fn outranks(u: &ir::Frontend, p: &ir::Frontend) -> bool {
    methods_meet(u, p) && paths_meet(&u.path, &p.path) && gw_precedence(u, p).is_gt()
}

fn methods_meet(a: &ir::Frontend, b: &ir::Frontend) -> bool {
    !matches!((&a.method, &b.method), (Some(x), Some(y)) if x != y)
}

/// Whether some request target matches both paths' Sōzu rules. A regex is
/// assumed to; an Exact path also matches itself with a query string. Read
/// path-only or not, a compiled path accepts the same targets ([`path_only`]),
/// so the rule kind does not enter into it. A user regex read path-only
/// accepts other targets than read whole — `^/foo$` gains `/foo?q=1`, and a
/// pattern that reads the query loses every request — which the assumption
/// covers either way.
fn paths_meet(a: &ir::PathMatch, b: &ir::PathMatch) -> bool {
    use ir::PathMatch::{Exact, Prefix, Regex};
    let queried = |target: &str, exact: &str| {
        target
            .strip_prefix(exact)
            .is_some_and(|rest| rest.starts_with('?'))
    };
    match (a, b) {
        (Regex(_), _) | (_, Regex(_)) => true,
        (Prefix(x), Prefix(y)) => {
            prefix_covers(x, prefix_body(y)) || prefix_covers(y, prefix_body(x))
        }
        (Exact(exact), Prefix(prefix)) | (Prefix(prefix), Exact(exact)) => {
            prefix_covers(prefix, exact) || queried(prefix_body(prefix), exact)
        }
        (Exact(x), Exact(y)) => x == y || queried(x, y) || queried(y, x),
    }
}

/// Whether one request can match both frontends of one [`Group`]: their
/// paths, their methods and their header matches. Conservative: `true`
/// wherever this cannot rule it out.
fn can_meet(a: &ir::Frontend, b: &ir::Frontend, regexes: &mut HeaderRegexes) -> bool {
    methods_meet(a, b)
        && paths_meet(&a.path, &b.path)
        && a.header_matches.iter().all(|x| {
            b.header_matches
                .iter()
                .filter(|y| y.name == x.name)
                .all(|y| match (&x.kind, &y.kind) {
                    (ir::HeaderMatchKind::Exact(v), ir::HeaderMatchKind::Exact(w)) => v == w,
                    (ir::HeaderMatchKind::Exact(v), ir::HeaderMatchKind::Regex(r))
                    | (ir::HeaderMatchKind::Regex(r), ir::HeaderMatchKind::Exact(v)) => {
                        regexes.accepts(r, v)
                    }
                    (ir::HeaderMatchKind::Regex(_), ir::HeaderMatchKind::Regex(_)) => true,
                })
        })
}

/// Header match regexes, compiled as Sōzu matches them (`\A(?:…)\z` over the
/// value's bytes), once per pattern.
#[derive(Default)]
struct HeaderRegexes(BTreeMap<String, Option<regex::bytes::Regex>>);

impl HeaderRegexes {
    /// Whether a request value `value` meets regex `pattern`. `true` for a
    /// pattern that does not compile (never admitted anyway): it cannot rule
    /// a meeting out.
    fn accepts(&mut self, pattern: &str, value: &str) -> bool {
        if !self.0.contains_key(pattern) {
            let regex = regex::bytes::Regex::new(&format!("\\A(?:{pattern})\\z")).ok();
            self.0.insert(pattern.to_string(), regex);
        }
        self.0
            .get(pattern)
            .and_then(Option::as_ref)
            .is_none_or(|regex| regex.is_match(value.as_bytes()))
    }
}

/// How Sōzu 2.3.6 weighs one of the rules we emit when it selects among the
/// matching rules of one class in a hostname leaf (`TreeSelection::offer`,
/// `lib/src/router/mod.rs:1071-1115`; offered in the order the leaf holds them).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TreeOffer {
    /// The root `/`, the only Sōzu `Prefix` rule we emit
    /// (`ir::PathMatch::sozu_rule`). A prefix ranks by its length alone and
    /// never reads the method; it replaces what was offered before when it is
    /// at least as long as the bar, so an equal prefix offered later wins.
    RootPrefix,
    /// A regex (every other path) with a method: the first one offered that
    /// matches decides the class at once, whatever comes after it.
    RegexWithMethod,
    /// A method-less regex: it replaces whatever was offered before it and
    /// raises the bar to the request target's length, so a later method-less
    /// regex replaces it, and so does a later prefix as long as the target.
    /// `shortest` is the length of the shortest target it matches.
    Regex { shortest: usize },
}

/// A `REGEX_PATH` rule is offered as a regex: Sōzu tests it against the path
/// alone but files its result in the regex class, and raises the bar to the
/// whole target's length like any regex (`TreeSelection::offer` is handed
/// the target, not the path).
fn tree_offer(f: &ir::Frontend) -> TreeOffer {
    match (f.sozu_rule(), &f.method) {
        (ir::SozuPathRule::Prefix(_), _) => TreeOffer::RootPrefix,
        (ir::SozuPathRule::Regex(_) | ir::SozuPathRule::RegexPath(_), Some(_)) => {
            TreeOffer::RegexWithMethod
        }
        (ir::SozuPathRule::Regex(_) | ir::SozuPathRule::RegexPath(_), None) => TreeOffer::Regex {
            // An Exact or non-root Prefix rule matches its literal path and
            // longer targets only, path-only or not (a target is never
            // shorter than its path); a user regex could match anything.
            shortest: match &f.path {
                ir::PathMatch::Exact(path) => path.len(),
                ir::PathMatch::Prefix(prefix) => prefix_body(prefix).len(),
                ir::PathMatch::Regex(_) => 0,
            },
        },
    }
}

/// Why Sōzu would not serve a frontend Sōzu offers as `high` over one it
/// offers as `low` ([`tree_offer`]), both on `hostname`, in every order it may
/// hold the two of its predicated class, for every request both match —
/// `None` when it does. Both frontends' header conditions hold for such a
/// request, so they meet in one class and its historical rules decide; only
/// the outcomes those rules fix without consulting the order count.
fn unsettled(hostname: &str, high: TreeOffer, low: TreeOffer) -> Option<&'static str> {
    // The catch-all hostname goes to Sōzu's POST list (see the translator),
    // where the first predicated rule that matches wins (`select_listed_rule`).
    if hostname == "*" {
        return Some(
            "on a route without hostnames Sōzu serves the first matching header-matched \
             frontend it holds, in an order this controller does not set",
        );
    }
    match (high, low) {
        (TreeOffer::RegexWithMethod, TreeOffer::RegexWithMethod) => Some(
            "both name the method, and Sōzu serves the first matching path regex that names \
             it, in the order it holds them",
        ),
        // Nothing else decides at once: `high` does, from wherever it stands.
        (TreeOffer::RegexWithMethod, _) => None,
        (_, TreeOffer::RegexWithMethod) => Some(
            "Sōzu serves a matching path regex that names the method ahead of every one that \
             does not, whatever their paths",
        ),
        // `high` raises the bar past the root's length 1 on every target it
        // matches, so the root cannot replace it, before or after.
        (TreeOffer::Regex { shortest }, TreeOffer::RootPrefix) if shortest > 1 => None,
        (TreeOffer::Regex { .. }, TreeOffer::RootPrefix)
        | (TreeOffer::RootPrefix, TreeOffer::Regex { shortest: 0 | 1 }) => Some(
            "on the target `/` Sōzu serves whichever of a path regex and the root prefix it \
             holds last",
        ),
        (TreeOffer::RootPrefix, TreeOffer::Regex { .. }) => Some(
            "Sōzu serves a matching path regex longer than `/` ahead of the root prefix, \
             whatever their header matches",
        ),
        (TreeOffer::RootPrefix, TreeOffer::RootPrefix) => Some(
            "Sōzu ranks the root prefix by its length alone, ignoring the method, and serves \
             whichever of two it holds last",
        ),
        (TreeOffer::Regex { .. }, TreeOffer::Regex { .. }) => {
            Some("Sōzu serves whichever of two method-less path regexes it holds last")
        }
    }
}

/// A plain route as a problem message names it: method, path type and path,
/// in words that fit an Ingress path as well as an HTTPRoute match.
fn describe_route(u: &ir::Frontend) -> String {
    let (kind, path) = match &u.path {
        ir::PathMatch::Exact(path) => ("exact", path),
        ir::PathMatch::Prefix(path) => ("prefix", path),
        ir::PathMatch::Regex(path) => ("regex", path),
    };
    let method = u
        .method
        .as_deref()
        .map(|m| format!("{m} "))
        .unwrap_or_default();
    format!("{method}{kind} {}", display_path(path))
}

/// A frontend's match as a problem message names it, header matches
/// included: `prefix / with x-canary="1"`.
fn describe_match(f: &ir::Frontend) -> String {
    let headers: Vec<String> = f
        .header_matches
        .iter()
        .map(|m| match &m.kind {
            ir::HeaderMatchKind::Exact(value) => format!("{}={value:?}", m.name),
            ir::HeaderMatchKind::Regex(value) => format!("{}=~{value:?}", m.name),
        })
        .collect();
    if headers.is_empty() {
        describe_route(f)
    } else {
        format!("{} with {}", describe_route(f), headers.join(", "))
    }
}

/// A frontend and the object it comes from, as a problem message names them:
/// `HTTPRoute demo/canary (prefix / with x-canary="1")`.
fn describe_source(sf: &SourcedFrontend) -> String {
    let (kind, namespace, name) = match &sf.source {
        FrontendSource::Ingress { namespace, name } => ("Ingress", namespace, name),
        FrontendSource::Route {
            kind,
            namespace,
            name,
            ..
        } => (kind.as_str(), namespace, name),
    };
    format!(
        "{kind} {namespace}/{name} ({})",
        describe_match(&sf.frontend)
    )
}

/// A prefix without its insignificant trailing slash; the root is empty.
fn prefix_body(prefix: &str) -> &str {
    prefix.trim_end_matches('/')
}

/// Whether element-boundary prefix `prefix` matches the request target
/// `target` (see `ir::PathMatch::sozu_rule`): the root covers everything,
/// `/foo` covers `/foo`, `/foo/…` and `/foo?…` but never `/foobar`.
fn prefix_covers(prefix: &str, target: &str) -> bool {
    let prefix = prefix_body(prefix);
    prefix.is_empty()
        || target
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(['/', '?']))
}

/// An IR certificate paired with its leaf fingerprint (SHA-256 of the DER, as
/// computed by [`extract_cert`]) — Sōzu's identity for a loaded certificate.
/// Carried until [`merge_certificates`] so the merge keys on the DER identity,
/// not on PEM bytes.
pub(crate) struct FingerprintedCert {
    pub(crate) fingerprint: Vec<u8>,
    /// The names the certificate was asked for that it does not cover itself
    /// ([`uncovered_hosts`]); reported on an Ingress, never acted on.
    pub(crate) uncovered: Vec<String>,
    pub(crate) cert: ir::Certificate,
}

/// The object that asked for a certificate: the claimant of its SNI names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CertificateSource {
    Ingress {
        namespace: String,
        name: String,
    },
    /// One listener of a Gateway; the Gateway is the claimant, the listener
    /// is where its status reports a lost name.
    Gateway {
        namespace: String,
        name: String,
        listener: String,
    },
}

impl CertificateSource {
    fn owner_ident(&self) -> OwnerIdent {
        match self {
            CertificateSource::Ingress { namespace, name } => {
                (INGRESS_OWNER, namespace.clone(), name.clone())
            }
            CertificateSource::Gateway {
                namespace, name, ..
            } => (GATEWAY_OWNER, namespace.clone(), name.clone()),
        }
    }

    fn listener(&self) -> Option<String> {
        match self {
            CertificateSource::Ingress { .. } => None,
            CertificateSource::Gateway { listener, .. } => Some(listener.clone()),
        }
    }
}

/// A loaded certificate, carried with who asked for it until its names are
/// arbitrated ([`arbitrate_certificate_names`]).
pub(crate) struct ClaimedCert {
    pub(crate) cert: FingerprintedCert,
    /// The Secret it was read from, named in the report of a lost name.
    pub(crate) secret: String,
    pub(crate) source: CertificateSource,
}

/// Give every SNI name at an HTTPS listener to one claimant and drop it from
/// every other claimant's certificate.
///
/// For an SNI several of its certificates carry, Sōzu serves the one that
/// expires last, the most recently inserted on a tie (`lib/src/tls.rs`, the
/// resolver sorts the candidates by expiration and takes the last). Left to that,
/// a tenant in any namespace takes another's hostname by loading a
/// later-expiring certificate that names it — a substitution proven live on
/// 2026-09-21. The claimants of a name are the objects that declared it with
/// a certificate (an Ingress `tls[].hosts` entry, a Gateway listener's
/// `hostname`, or the names inferred for a listener without one), and the
/// oldest wins: the [`OwnerClaim`] that settles a contested route key, so
/// both arbitrations name the same owner.
///
/// Oldest means the *object's* `creationTimestamp`, not when it first named
/// the host: a tenant owning an Ingress or Gateway older than the victim's
/// takes the name by adding it to that object, as it takes a route key. The
/// substitution is closed only against tenants whose objects are all newer
/// than the victim's; by expiry, any tenant could win.
///
/// Ownership is per name, never per certificate. Two objects naming one
/// SNI with the same certificate (same fingerprint) do not conflict, but a
/// newer object sharing an older one's leaf gains no seniority for names the
/// older object never claimed. Every certificate the winning object loaded
/// for the name keeps it (an RSA and an ECDSA certificate, say); every other
/// claim is reported on its object, one report per certificate that object
/// asked for.
///
/// Only names are settled here. Every entry comes back, an entry stripped of
/// all its names included, because the material a leaf is served with is
/// chosen by [`merge_certificates`] among *every* entry carrying that leaf:
/// an object that lost all its names may still hold the fullest chain for a
/// leaf an owner serves, and dropping its entry here would serve the owner's
/// name with a shorter chain. The merge drops a leaf whose entries keep no
/// name at all, rather than emitting `names: []`, which Sōzu reads as "infer
/// them from the CN/SAN" and so would claim the lost names again.
///
/// Every step is a map lookup per name, never a scan: a tenant lists as many
/// hosts as its objects hold, and this runs inline in the global reconcile.
///
/// Stripping a name from a certificate that stays loaded is a
/// same-fingerprint `ReplaceCertificate`, which Sōzu applies only since 2.3.2
/// (0bc160b7, #81); 2.2.1 acknowledged it and kept serving the name.
///
/// Names are compared as Sōzu 2.3.6 stores them, ASCII-lowercased at load. A
/// wildcard and an exact name are different names here, and Sōzu's trie
/// prefers the exact one, so a `*.example.com` owner does not stop a newer
/// `app.example.com` claim; that overlap is not arbitrated.
fn arbitrate_certificate_names(
    certs: Vec<ClaimedCert>,
    claims: &BTreeMap<OwnerIdent, OwnerClaim>,
) -> (Vec<FingerprintedCert>, Vec<(CertificateSource, Problem)>) {
    type NameKey = (SocketAddr, String);
    let key = |c: &ClaimedCert, name: &str| (c.cert.cert.listener, name.to_ascii_lowercase());
    let owners: Vec<OwnerIdent> = certs.iter().map(|c| c.source.owner_ident()).collect();
    let ranks: Vec<OwnerClaim> = owners.iter().map(|o| claim_for(o, claims)).collect();
    // The ident breaks a tie between two kinds sharing a claim, so the winner
    // never follows input order.
    let rank = |i: usize| (&ranks[i], &owners[i]);

    // The oldest claimant of every (listener, name), kept as the index of
    // one of its certificates.
    let mut winners: BTreeMap<NameKey, usize> = BTreeMap::new();
    for (i, c) in certs.iter().enumerate() {
        for name in &c.cert.cert.names {
            let best = winners.entry(key(c, name)).or_insert(i);
            if rank(i) < rank(*best) {
                *best = i;
            }
        }
    }
    // Every certificate the winner loaded for each of its names. Another
    // object's copy of one of them is the same certificate, not a rival.
    let mut winning: BTreeSet<(NameKey, &[u8])> = BTreeSet::new();
    for (i, c) in certs.iter().enumerate() {
        for name in &c.cert.cert.names {
            let k = key(c, name);
            if winners.get(&k).is_some_and(|&w| owners[w] == owners[i]) {
                winning.insert((k, c.cert.fingerprint.as_slice()));
            }
        }
    }

    // What each object lost, grouped per certificate it asked for: one
    // Secret listed twice, or loaded for two entries, is still one report.
    let mut lost: BTreeMap<(&CertificateSource, &str), BTreeSet<ClaimedName>> = BTreeMap::new();
    let mut kept_names: Vec<Vec<String>> = Vec::with_capacity(certs.len());
    for c in &certs {
        let mut names = Vec::with_capacity(c.cert.cert.names.len());
        let mut lost_here = Vec::new();
        for name in &c.cert.cert.names {
            let k = key(c, name);
            let Some(&winner) = winners.get(&k) else {
                names.push(name.clone());
                continue;
            };
            if winning.contains(&(k, c.cert.fingerprint.as_slice())) {
                names.push(name.clone());
                continue;
            }
            lost_here.push(ClaimedName {
                name: name.clone(),
                owner_kind: owner_kind(&owners[winner]),
                owner: ranks[winner].2.clone(),
            });
        }
        if !lost_here.is_empty() {
            lost.entry((&c.source, c.secret.as_str()))
                .or_default()
                .extend(lost_here);
        }
        kept_names.push(names);
    }
    let lost = lost
        .into_iter()
        .map(|((source, secret), names)| {
            let problem = Problem::CertificateNameClaimed {
                secret: secret.to_string(),
                listener: source.listener(),
                names: names.into_iter().collect(),
            };
            (source.clone(), problem)
        })
        .collect();

    let kept = certs
        .into_iter()
        .zip(kept_names)
        .map(|(mut c, names)| {
            c.cert.cert.names = names;
            c.cert
        })
        .collect();
    (kept, lost)
}

/// Merge certificates that share Sōzu's identity at a listener — same leaf
/// `(listener, fingerprint)` — into one entry, unioning their SNI names. The
/// same certificate routinely backs several routes with different hostnames
/// (e.g. an Ingress and a Gateway listener); Sōzu stores exactly one
/// certificate per `(listener, fingerprint)`, so the IR must present one too.
/// Otherwise the translator would emit a `ReplaceCertificate` on every
/// reconcile, forever flipping between the conflicting name sets. Keying on
/// the fingerprint (not the PEM text) matters: two Secrets holding the same
/// DER re-encoded with different line wrapping (cert-manager vs hand-made)
/// are still one certificate to Sōzu. The leaf is the same DER, but the
/// Secrets may disagree on the rest — one carries the intermediates, another
/// not — and Sōzu serves one chain per certificate: the entry with the most
/// chain links wins (an incomplete chain breaks clients that lack the
/// intermediate), then the smallest material, so the order the Secrets are
/// read in never decides what is served (otherwise a changed read order would
/// replace the certificate). Empty overrides are resolved from CN/SAN by
/// [`extract_cert`] before reaching this union, so an empty name set here is
/// one [`arbitrate_certificate_names`] stripped. The material is chosen among
/// every entry for the leaf, those left with no name included, so who keeps
/// the names never decides the chain a name is served with; then a leaf whose
/// entries kept no name at all is dropped, never emitted with `names: []`.
fn merge_certificates(certs: Vec<FingerprintedCert>) -> Vec<ir::Certificate> {
    let mut merged: BTreeMap<(SocketAddr, Vec<u8>), (ir::Certificate, BTreeSet<String>)> =
        BTreeMap::new();
    for FingerprintedCert {
        fingerprint, cert, ..
    } in certs
    {
        match merged.entry((cert.listener, fingerprint)) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let (served, names) = entry.get_mut();
                names.extend(cert.names.iter().cloned());
                if served_first(&cert, served) {
                    *served = cert;
                }
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                let names = cert.names.iter().cloned().collect();
                entry.insert((cert, names));
            }
        }
    }
    merged
        .into_values()
        .filter(|(_, names)| !names.is_empty())
        .map(|(mut cert, names)| {
            cert.names = names.into_iter().collect();
            cert
        })
        .collect()
}

/// Whether `candidate`'s material should be served rather than `current`'s
/// when both carry the same leaf: more chain links first, then the smallest
/// chain, key and PEM, a total order independent of input order.
fn served_first(candidate: &ir::Certificate, current: &ir::Certificate) -> bool {
    let rank = |c: &ir::Certificate| {
        (
            std::cmp::Reverse(c.chain.len()),
            c.chain.clone(),
            c.key.clone(),
            c.certificate.clone(),
        )
    };
    rank(candidate) < rank(current)
}

/// Compile all our-class Ingresses (+ resolved deps) into the IR.
pub fn build(cfg: &BuildConfig, inputs: &Inputs) -> BuildOutput {
    let index = Index::build(inputs, &cfg.health_check);

    let mut clusters: BTreeMap<String, ir::Cluster> = BTreeMap::new();
    let mut backends: BTreeMap<String, ir::Backend> = BTreeMap::new();
    let mut frontends: Vec<SourcedFrontend> = Vec::new();
    let mut certificates: Vec<ClaimedCert> = Vec::new();
    let mut results: Vec<IngressResult> = Vec::new();
    let mut referenced: BTreeSet<String> = BTreeSet::new();
    // Where Sōzu listens for Ingress traffic. Only the chart insists on both:
    // a controller run without it may expose a single protocol, and then what
    // needs the missing listener is reported and skipped.
    let http_listener = cfg.bind_for(ExposedProtocol::Http);
    let https_listener = cfg.bind_for(ExposedProtocol::Https);

    for ingress in &inputs.ingresses {
        if !is_ours(ingress, cfg) {
            continue;
        }
        let (namespace, name) = meta_nn(&ingress.metadata.namespace, &ingress.metadata.name);
        let uid = obj_uid(&ingress.metadata);
        let mut problems: Vec<Problem> = Vec::new();
        let mut listed = Listed::default();
        let Some(spec) = &ingress.spec else {
            results.push(IngressResult {
                namespace,
                name,
                uid,
                problems,
            });
            continue;
        };

        let source = FrontendSource::Ingress {
            namespace: namespace.clone(),
            name: name.clone(),
        };

        // spec.defaultBackend has no verified Sōzu equivalent; an Ingress
        // relying on it would otherwise build to nothing while reading
        // accepted-with-no-problems (its requests just 404). Report it and
        // translate the rules as usual.
        if spec.default_backend.is_some() {
            problems.push(Problem::DefaultBackendUnsupported);
        }

        // Automatic HTTP→HTTPS redirect: on by default, opt out per Ingress.
        let ssl_redirect = ingress
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get(SSL_REDIRECT_ANNOTATION))
            .map(|v| !v.trim().eq_ignore_ascii_case("false"))
            .unwrap_or(true);

        // ---- TLS: load certs; only hosts with a *successfully loaded* cert
        // become HTTPS-enabled (a frontend without a cert can't handshake) ----
        let mut tls_ready_hosts: BTreeSet<String> = BTreeSet::new();
        // Secret -> the hosts its certificate is declared for and does not
        // cover, over every entry naming it: one report per Secret.
        let mut mismatched: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
        for tls in spec.tls.iter().flatten() {
            let hosts: Vec<String> = tls.hosts.clone().unwrap_or_default();
            let Some(secret_name) = &tls.secret_name else {
                problems.push(Problem::TlsEntryWithoutSecret);
                continue;
            };
            // No hosts means nothing to derive SNI names from and no rule
            // host would turn HTTPS: the cert would load with an empty name
            // set while the Ingress keeps serving plain HTTP — half-applied
            // material. Report and skip the entry entirely.
            if hosts.is_empty() {
                problems.push(Problem::TlsEntryWithoutHosts {
                    secret: secret_name.clone(),
                });
                continue;
            }
            // Nowhere to load the certificate: its hosts stay plain HTTP, as
            // with one that does not load.
            let Some(listener) = https_listener else {
                let problem = Problem::ProtocolNotExposed { protocol: "HTTPS" };
                listed.push_once(&mut problems, problem);
                continue;
            };
            match index.secrets.get(&(namespace.clone(), secret_name.clone())) {
                None => problems.push(Problem::SecretNotFound {
                    secret: secret_name.clone(),
                }),
                Some(secret) => match extract_cert(secret, listener, hosts.clone()) {
                    Ok(mut cert) => {
                        let uncovered = std::mem::take(&mut cert.uncovered);
                        if !uncovered.is_empty() {
                            mismatched.entry(secret_name).or_default().extend(uncovered);
                        }
                        // A host whose name goes to an older claimant's
                        // certificate stays HTTPS: the name is served, by
                        // that certificate.
                        for h in &hosts {
                            tls_ready_hosts.insert(h.clone());
                        }
                        certificates.push(ClaimedCert {
                            cert,
                            secret: secret_name.clone(),
                            source: CertificateSource::Ingress {
                                namespace: namespace.clone(),
                                name: name.clone(),
                            },
                        });
                    }
                    Err(reason) => problems.push(Problem::InvalidCertificate {
                        secret: secret_name.clone(),
                        reason,
                    }),
                },
            }
        }

        problems.extend(mismatched.into_iter().map(|(secret, hosts)| {
            Problem::CertificateHostMismatch {
                secret: secret.to_string(),
                hosts: hosts.into_iter().collect(),
            }
        }));

        // ---- Rules: clusters + backends + frontends ----
        for rule in spec.rules.iter().flatten() {
            let Some(http) = &rule.http else { continue };
            // A hostless rule becomes a catch-all (`*`) frontend, which Sōzu
            // routes as DomainRule::Any. `tls_covers` returns false for `*`, so
            // it stays plain-HTTP (no `*`-named cert frontend).
            let host = rule.host.clone().unwrap_or_else(|| "*".to_string());
            // A host Sōzu cannot parse takes out the whole rule before any
            // backend is resolved: every one of its paths would carry it.
            if let Err(problem) = admit_hostname(&host) {
                listed.push_once(&mut problems, problem);
                continue;
            }
            let host_has_tls = tls_covers(&tls_ready_hosts, &host);
            if http_listener.is_none() {
                let problem = Problem::ProtocolNotExposed { protocol: "HTTP" };
                listed.push_once(&mut problems, problem);
                // Without HTTPS either, no frontend would name the clusters.
                if !host_has_tls {
                    continue;
                }
            }
            for path in &http.paths {
                // Settled before the backend is touched: a path Sōzu would
                // refuse programs nothing, so its Service is neither resolved
                // nor recorded as referenced. The sibling paths still are.
                let pm = match path_match(&path.path_type, path.path.as_deref()) {
                    Ok(pm) => pm,
                    Err(problem) => {
                        problems.push(problem);
                        continue;
                    }
                };
                let Some(svc_backend) = &path.backend.service else {
                    problems.push(Problem::NonServiceBackend);
                    continue;
                };
                let port_ref = match &svc_backend.port {
                    Some(p) if p.number.is_some() => {
                        PortRef::HttpNumber(p.number.unwrap_or_default())
                    }
                    Some(p) if p.name.is_some() => {
                        PortRef::Name(p.name.clone().unwrap_or_default())
                    }
                    _ => {
                        problems.push(Problem::ServicePortNotFound {
                            service: svc_backend.name.clone(),
                            port: "<unspecified>".to_string(),
                        });
                        continue;
                    }
                };

                // GEP-1911 is Gateway API; an Ingress has no condition to put
                // it in. A port Sōzu cannot speak to is warned about and
                // still programmed as before (cleartext HTTP/1.1), as on an
                // HTTPRoute: taking the path out would hand its requests to
                // another path, or a 404.
                let protocol =
                    HttpBackendProtocol::of(&index, &namespace, &svc_backend.name, &port_ref);
                if let Some(problem) = protocol.problem(&svc_backend.name) {
                    listed.push_once(&mut problems, problem);
                }

                // What it reports goes to a list of its own first: it would
                // search the Ingress's whole one, once per path.
                let mut found = Vec::new();
                let resolved = add_service_route(
                    &index,
                    &mut clusters,
                    &mut backends,
                    &mut referenced,
                    &namespace,
                    &svc_backend.name,
                    &port_ref,
                    &mut found,
                );
                for problem in found {
                    listed.push_once(&mut problems, problem);
                }
                match resolved {
                    // Once per Service, however many paths name it.
                    Err(problem @ Problem::ExternalNameServiceUnsupported { .. }) => {
                        listed.push_once(&mut problems, problem)
                    }
                    Err(problem) => problems.push(problem),
                    Ok((cluster_id, has_endpoints)) => {
                        protocol.configure(&mut clusters, &cluster_id);
                        if let Some(problem) =
                            external_name_problem(&index, &namespace, &svc_backend.name)
                        {
                            listed.push_once(&mut problems, problem);
                        } else if !has_endpoints {
                            problems.push(Problem::NoReadyEndpoints {
                                service: svc_backend.name.clone(),
                            });
                        }

                        // An `ImplementationSpecific` regex keeps reading the
                        // target with its query; see `path_only`.
                        let path_only = path_only(&pm, false);
                        // The plain-HTTP frontend redirects to HTTPS when the host
                        // has a cert and the redirect isn't opted out; otherwise it
                        // proxies. The redirect wins over the cluster, so keeping
                        // `cluster_id` set is harmless.
                        let http_filters = if host_has_tls && ssl_redirect {
                            ir::FrontendFilters {
                                redirect: Some(ir::Redirect {
                                    scheme: Some(ir::Scheme::Https),
                                    status: ir::RedirectStatus::MovedPermanently,
                                    // The host and path are the request's
                                    // own, which is the point.
                                    hostname: None,
                                    path: None,
                                    // Sōzu names no port of its own, which
                                    // reads as 443: the one clients dial has
                                    // to be given when it is another. That is
                                    // the advertised port of the entry the
                                    // HTTPS frontend below is on, never its
                                    // bind. At 443 the `Location` is already
                                    // right, and the frontend stays the one
                                    // Sōzu holds.
                                    port: cfg
                                        .advertised_for(ExposedProtocol::Https)
                                        .filter(|port| *port != 443),
                                }),
                                ..Default::default()
                            }
                        } else {
                            ir::FrontendFilters::default()
                        };
                        if let Some(listener) = http_listener {
                            frontends.push(SourcedFrontend {
                                frontend: ir::Frontend {
                                    hostname: host.clone(),
                                    path: pm.clone(),
                                    method: None,
                                    cluster_id: Some(cluster_id.clone()),
                                    tls: false,
                                    listener,
                                    filters: http_filters,
                                    header_matches: vec![],
                                    path_only,
                                },
                                source: source.clone(),
                                grpc: None,
                                unavailable: None,
                            });
                        }
                        if let Some(listener) = https_listener.filter(|_| host_has_tls) {
                            frontends.push(SourcedFrontend {
                                frontend: ir::Frontend {
                                    hostname: host.clone(),
                                    path: pm,
                                    method: None,
                                    cluster_id: Some(cluster_id),
                                    tls: true,
                                    listener,
                                    filters: ir::FrontendFilters::default(),
                                    header_matches: vec![],
                                    path_only,
                                },
                                source: source.clone(),
                                grpc: None,
                                unavailable: None,
                            });
                        }
                    }
                }
            }
        }

        results.push(IngressResult {
            namespace,
            name,
            uid,
            problems,
        });
    }

    // Gateway API (Phase 2): same accumulators, same IR.
    let mut gw = gateway::build_gateway(
        cfg,
        inputs,
        &index,
        &mut clusters,
        &mut backends,
        &mut referenced,
        &mut frontends,
        &mut certificates,
    );

    // Deterministic frontend ordering (the Translator re-canonicalises anyway)
    // + one frontend per Sōzu route key: a route-key collision with a
    // different effect is reported on the losing owner's result instead of
    // silently letting the winner steal the traffic.
    //
    // Every object that produced a frontend or a certificate gets a claim
    // (oldest `creationTimestamp`, then `namespace/name`), so arbitration
    // follows who asked first — Ingress, HTTPRoute and Gateway alike — not
    // the backend's spelling or the certificate's expiry.
    let mut owner_claims: BTreeMap<OwnerIdent, OwnerClaim> = BTreeMap::new();
    for ingress in &inputs.ingresses {
        if !is_ours(ingress, cfg) {
            continue;
        }
        let (ns, name) = meta_nn(&ingress.metadata.namespace, &ingress.metadata.name);
        let claim = owner_claim(&ns, &name, &ingress.metadata);
        owner_claims.insert((INGRESS_OWNER, ns, name), claim);
    }
    for route in &inputs.http_routes {
        let (ns, name) = meta_nn(&route.metadata.namespace, &route.metadata.name);
        let claim = owner_claim(&ns, &name, &route.metadata);
        owner_claims.insert((HTTP_ROUTE_OWNER, ns, name), claim);
    }
    for route in &inputs.grpc_routes {
        let (ns, name) = meta_nn(&route.metadata.namespace, &route.metadata.name);
        let claim = owner_claim(&ns, &name, &route.metadata);
        owner_claims.insert((GRPC_ROUTE_OWNER, ns, name), claim);
    }
    for gateway in &inputs.gateways {
        let (ns, name) = meta_nn(&gateway.metadata.namespace, &gateway.metadata.name);
        let claim = owner_claim(&ns, &name, &gateway.metadata);
        owner_claims.insert((GATEWAY_OWNER, ns, name), claim);
    }
    // What each GRPCRoute parent answers `UNAVAILABLE`, by cause, before
    // arbitration may take every match of one away.
    let answering: BTreeSet<(FrontendSource, &'static str)> = frontends
        .iter()
        .filter_map(|sf| Some((sf.source.clone(), sf.unavailable?)))
        .collect();
    // Then the GRPCRoute order and Gateway API precedence, as far as Sōzu
    // keeps them in every order it holds frontends in (`arbitrate_frontends`).
    // A match either has to skip is reported and leaves the route's
    // conditions as they are: it is skipped on one hostname because of the
    // routes around it, not refused for what it says, so it is no dropped
    // rule (`PartiallyInvalid`). Only a collision, or a GRPCRoute refused on
    // a hostname, downgrades `Accepted`.
    let Arbitrated {
        frontends,
        folded,
        copies,
        reports,
    } = arbitrate_frontends(frontends, &owner_claims);
    // Indexed once: a skipped header match is reported per route rule, and
    // past the per-hostname cap one tenant can produce thousands of reports,
    // each of which a scan of every result would make cost the route count.
    // The first entry wins, as a scan from the start would find it.
    let mut ingress_at: BTreeMap<(String, String), usize> = BTreeMap::new();
    for (i, r) in results.iter().enumerate() {
        ingress_at
            .entry((r.namespace.clone(), r.name.clone()))
            .or_insert(i);
    }
    // Keyed by kind too: an HTTPRoute and a GRPCRoute may share a name.
    let mut route_at: BTreeMap<(RouteKind, String, String), usize> = BTreeMap::new();
    for (i, r) in gw.routes.iter().enumerate() {
        route_at
            .entry((r.kind, r.namespace.clone(), r.name.clone()))
            .or_insert(i);
    }
    // The parents arbitration takes `Accepted` away from.
    let mut withdrawn: Vec<FrontendSource> = Vec::new();
    let mut listed: BTreeMap<FrontendSource, Listed> = BTreeMap::new();
    for (source, problem, downgrade) in reports {
        // Dedup: the HTTP and HTTPS frontends of one host+path lose as a pair
        // to the same winner — one problem carries the same information.
        let listed = listed.entry(source.clone()).or_default();
        match source {
            // No Ingress status machinery exists, so a losing Ingress keeps
            // problem-only reporting.
            FrontendSource::Ingress { namespace, name } => {
                if let Some(r) = ingress_at.get(&(namespace, name)).map(|&i| &mut results[i]) {
                    listed.push_once(&mut r.problems, problem);
                }
            }
            FrontendSource::Route { .. } => {
                if let Some(p) = route_parent(&mut gw.routes, &route_at, &source) {
                    // A losing route must not read fully healthy: downgrade
                    // Accepted with an implementation-specific reason so the
                    // condition (not just the log) carries the collision, or
                    // the refusal on a hostname. A parent another rule
                    // already refused keeps that reason: the Gateway API
                    // names it (`UnsupportedValue` for `retry.backoff`), and
                    // the message lists both problems. Only a parent this
                    // takes `Accepted` from stops counting toward its
                    // listeners' `attachedRoutes` (`withdrawn`).
                    if let Some(reason) = downgrade {
                        if p.accepted {
                            withdrawn.push(source);
                            p.accepted_reason = reason;
                        }
                        p.accepted = false;
                    }
                    listed.push_once(&mut p.problems, problem);
                }
            }
        }
    }
    // Reports are taken back below, which `Listed` does not allow for.
    drop(listed);
    // A parent arbitration left no match answered `UNAVAILABLE` for a cause
    // (each refused on its hostname, or beaten to its key) answers nothing
    // with Sōzu's 503 for it any more, and must not say it does: as when the
    // parent's refusal is settled at attachment (`grpc::settle_parent`). Per
    // cause, as it is reported: a rule beaten to its key leaves its calls to
    // the winner, while another rule of the parent may still be answered
    // `UNAVAILABLE` for its own cause.
    if !answering.is_empty() {
        let still: BTreeSet<(&FrontendSource, &str)> = frontends
            .iter()
            .chain(&folded)
            .filter_map(|sf| Some((&sf.source, sf.unavailable?)))
            .collect();
        for (source, cause) in &answering {
            if still.contains(&(source, *cause)) {
                continue;
            }
            if let Some(p) = route_parent(&mut gw.routes, &route_at, source) {
                p.problems.retain(
                    |p| !matches!(p, Problem::AnsweredUnavailable { cause: c } if c == cause),
                );
            }
        }
    }
    // `attachedRoutes` counts the routes Accepted on a listener (Gateway API
    // v1.7.0, `ListenerStatus.AttachedRoutes`): not a parent arbitration took
    // `Accepted` away from. Its hostnames stay held against the other kind
    // (`gateway::attach_http_family_route`).
    if !withdrawn.is_empty() {
        // What each listener stops counting, summed first: one pass over the
        // listeners afterwards, however many parents are withdrawn.
        let mut uncounted: BTreeMap<(&str, &str, &str), i32> = BTreeMap::new();
        for source in &withdrawn {
            let FrontendSource::Route {
                gateway_namespace,
                gateway_name,
                ..
            } = source
            else {
                continue;
            };
            for listener in gw.attachments.get(source).into_iter().flatten() {
                *uncounted
                    .entry((gateway_namespace, gateway_name, listener))
                    .or_insert(0) += 1;
            }
        }
        for g in gw.gateways.iter_mut() {
            for listener in g.listeners.iter_mut() {
                if let Some(n) = uncounted.get(&(
                    g.namespace.as_str(),
                    g.name.as_str(),
                    listener.name.as_str(),
                )) {
                    listener.attached_routes -= n;
                }
            }
        }
    }

    // One claimant per SNI name and listener, settled before the merge so a
    // name is attributed to the object that asked for it, never to whichever
    // object shares its certificate.
    let (certificates, lost_names) = arbitrate_certificate_names(certificates, &owner_claims);
    // Grouped per object, then attached in one pass over the results: a
    // search of every result per report would grow with their product. The
    // reports are distinct already (one per certificate an object asked for).
    let mut ingress_lost: BTreeMap<(String, String), Vec<Problem>> = BTreeMap::new();
    let mut gateway_lost: BTreeMap<(String, String), Vec<Problem>> = BTreeMap::new();
    for (source, problem) in lost_names {
        match source {
            CertificateSource::Ingress { namespace, name } => {
                ingress_lost
                    .entry((namespace, name))
                    .or_default()
                    .push(problem);
            }
            CertificateSource::Gateway {
                namespace, name, ..
            } => gateway_lost
                .entry((namespace, name))
                .or_default()
                .push(problem),
        }
    }
    // An Ingress has no status conditions: the Warning Event is its only
    // report.
    for r in results.iter_mut() {
        if ingress_lost.is_empty() {
            break;
        }
        if let Some(lost) = ingress_lost.remove(&(r.namespace.clone(), r.name.clone())) {
            r.problems.extend(lost);
        }
    }
    // Listener-scoped through `Problem::listener`, so the listener's own
    // status cites it.
    for g in gw.gateways.iter_mut() {
        if gateway_lost.is_empty() {
            break;
        }
        if let Some(lost) = gateway_lost.remove(&(g.namespace.clone(), g.name.clone())) {
            g.problems.extend(lost);
        }
    }
    // Only now is it known which clusters carry traffic, and of which kind.
    // A frontend folded into one that `lift_header_matches` then skipped is
    // not served either: Sōzu holds one route for both, and it is gone. The
    // copies it added carry the cluster and filters of a plain route that is
    // kept, for that route's owner, so they change nothing here.
    let folded: Vec<SourcedFrontend> = if folded.is_empty() {
        folded
    } else {
        let served: BTreeSet<RouteKey> =
            frontends.iter().map(|sf| route_key(&sf.frontend)).collect();
        folded
            .into_iter()
            .filter(|sf| served.contains(&route_key(&sf.frontend)))
            .collect()
    };
    // Told only now, of the names a parent still has a frontend for: one it
    // is refused on, or loses every match of to another route, is not served
    // with any certificate by it.
    if !gw.default_certificate.is_empty() {
        let served: BTreeSet<(&FrontendSource, SocketAddr, &str)> = frontends
            .iter()
            .chain(&folded)
            .filter(|sf| sf.frontend.tls)
            .map(|sf| {
                (
                    &sf.source,
                    sf.frontend.listener,
                    sf.frontend.hostname.as_str(),
                )
            })
            .collect();
        for mut names in std::mem::take(&mut gw.default_certificate) {
            names
                .hostnames
                .retain(|h| served.contains(&(&names.source, names.bind, h.as_str())));
            if names.hostnames.is_empty() {
                continue;
            }
            let problem = Problem::DefaultCertificateServed {
                hostnames: names.hostnames,
                listener: names.listener,
            };
            if let Some(p) = route_parent(&mut gw.routes, &route_at, &names.source) {
                if !p.problems.contains(&problem) {
                    p.problems.push(problem);
                }
            }
        }
    }
    settle_health_checks(
        &mut clusters,
        &frontends,
        &folded,
        &gw.l4_carriers,
        &mut results,
        &mut gw.routes,
    );
    // Same moment, same reason: which Service ports a programmed HTTP(S)
    // frontend proxies to is known only now.
    let backend_tls_policies = backend_tls::settle_backend_tls_policies(
        inputs,
        &index,
        &mut backends,
        &frontends,
        &folded,
        &gw.l4_carriers,
        &mut results,
        &mut gw.routes,
    );
    let frontends: Vec<ir::Frontend> = frontends
        .into_iter()
        .map(|sf| sf.frontend)
        .chain(copies)
        .collect();
    // Last, once nothing adds or takes a frontend any more. The settlements
    // above read the clusters by the frontends naming them, so none of them
    // misses one dropped here.
    drop_unrouted_clusters(&mut clusters, &mut backends, &frontends, &gw.l4_frontends);

    // Merge certs that share Sōzu's (listener, fingerprint) identity, unioning
    // their names, then order deterministically. This subsumes exact-duplicate
    // dedup and prevents a perpetual ReplaceCertificate diff.
    let mut certificates = merge_certificates(certificates);
    certificates.sort_by(|a, b| {
        (&a.listener, &a.names, &a.certificate).cmp(&(&b.listener, &b.names, &b.certificate))
    });

    BuildOutput {
        ir: ir::Ir {
            clusters: clusters.into_values().collect(),
            backends: backends.into_values().collect(),
            frontends,
            certificates,
            // Layer 4 has one source now: TCPRoute/UDPRoute, with their port
            // conflicts already settled per route.
            l4_frontends: gw.l4_frontends,
        },
        results,
        gateway_classes: gw.classes,
        gateways: gw.gateways,
        routes: gw.routes,
        backend_tls_policies,
        referenced_services: referenced,
    }
}

#[cfg(test)]
mod sticky_id_tests {
    use super::{sticky_ids, unique_truncated_hmacs};
    use std::collections::BTreeSet;

    fn backend_ids(n: usize) -> Vec<String> {
        (0..n)
            .map(|i| format!("demo.web.80#10.244.{}.{}:8080", i / 256, i % 256))
            .collect()
    }

    #[test]
    fn colliding_truncations_are_redrawn_until_unique() {
        // One byte leaves 256 values, so 200 backends collide many times over:
        // every clash must be re-derived, never handed out twice.
        let ids = unique_truncated_hmacs("uid", &backend_ids(200), 1);
        assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), 200);
        assert!(ids.iter().all(|id| id.len() == 2));
        // ...and deterministically, so every replica redraws alike.
        assert_eq!(ids, unique_truncated_hmacs("uid", &backend_ids(200), 1));
    }

    /// `10.244.<a>.<b>` in the backend-id format, so a test can order by
    /// address exactly as `add_service_route` sorts its input.
    fn backend_id(a: u8, b: u8) -> String {
        format!("demo.web.80#10.244.{a}.{b}:8080")
    }

    /// The id a backend draws when nothing else in the cluster holds it.
    fn first_draw(backend_id: &str, bytes: usize) -> String {
        unique_truncated_hmacs("uid", &[backend_id.to_owned()], bytes).remove(0)
    }

    /// A backend and one sorting before it whose first draws clash at one
    /// byte. The HMAC is fixed, so the search always finds the same pair.
    fn colliding_pair() -> (String, String) {
        let later = backend_id(200, 0);
        let taken = first_draw(&later, 1);
        let earlier = (0..200u8)
            .flat_map(|a| (0..=255u8).map(move |b| backend_id(a, b)))
            .find(|id| first_draw(id, 1) == taken)
            .expect("256 values cannot dodge 51200 draws");
        (earlier, later)
    }

    #[test]
    fn a_colliding_newcomer_that_sorts_first_takes_the_existing_id() {
        // Characterises the uniqueness rule under membership change: the
        // input order decides who keeps a clashing value, not seniority.
        let (earlier, later) = colliding_pair();
        let alone = unique_truncated_hmacs("uid", std::slice::from_ref(&later), 1);
        let both = unique_truncated_hmacs("uid", &[earlier.clone(), later.clone()], 1);
        assert_eq!(both[0], alone[0], "the newcomer draws the clashing value");
        assert_ne!(both[1], alone[0], "the existing backend is redrawn");
        // Removing the winner hands the value back to the backend it displaced.
        assert_eq!(unique_truncated_hmacs("uid", &[later], 1), alone);
    }

    #[test]
    fn a_colliding_newcomer_that_sorts_last_is_the_one_redrawn() {
        let (earlier, later) = colliding_pair();
        let alone = unique_truncated_hmacs("uid", std::slice::from_ref(&earlier), 1);
        let both = unique_truncated_hmacs("uid", &[earlier.clone(), later.clone()], 1);
        assert_eq!(both[0], alone[0], "the existing backend keeps its id");
        assert_ne!(both[1], alone[0]);
        assert_eq!(unique_truncated_hmacs("uid", &[earlier], 1), alone);
    }

    #[test]
    fn without_a_clash_membership_and_order_move_no_id() {
        let ids = backend_ids(20);
        let by_backend = |input: &[String]| {
            input
                .iter()
                .cloned()
                .zip(sticky_ids("uid", input))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let base = by_backend(&ids);
        // An earlier address joins, the earliest leaves, the input is permuted.
        let mut joined = vec!["demo.web.80#10.243.0.1:8080".to_owned()];
        joined.extend(ids.iter().cloned());
        let left = ids[1..].to_vec();
        let reversed: Vec<String> = ids.iter().rev().cloned().collect();
        for variant in [&joined, &left, &reversed] {
            for (backend, id) in by_backend(variant) {
                if let Some(before) = base.get(&backend) {
                    assert_eq!(&id, before, "{backend} was re-pinned");
                }
            }
        }
    }

    #[test]
    fn production_ids_are_sixteen_hex_characters() {
        let ids = sticky_ids("uid", &backend_ids(3));
        assert!(ids
            .iter()
            .all(|id| id.len() == 16 && id.bytes().all(|c| c.is_ascii_hexdigit())));
    }
}

#[cfg(test)]
mod tls_coverage_tests {
    use super::tls_covers;
    use std::collections::BTreeSet;

    /// What the lookups must answer: a scan of every pattern for an exact
    /// name or a `*.` wildcard exactly one non-empty label above `host`.
    fn scanned(tls_hosts: &BTreeSet<String>, host: &str) -> bool {
        tls_hosts.contains(host)
            || tls_hosts.iter().any(|pattern| {
                pattern.strip_prefix("*.").is_some_and(|suffix| {
                    host.strip_suffix(suffix)
                        .and_then(|prefix| prefix.strip_suffix('.'))
                        .is_some_and(|label| !label.is_empty() && !label.contains('.'))
                })
            })
    }

    #[test]
    fn two_lookups_answer_what_a_scan_of_the_patterns_does() {
        let patterns = [
            "*.example.com",
            "*.b.example.com",
            "*.*.example.com",
            "*..example.com",
            "*.com",
            "*.",
            "*",
            "example.com",
            "a.example.com",
            "*.notexample.com",
        ];
        let hosts = [
            "a.example.com",
            "a.b.example.com",
            "x.a.b.example.com",
            "example.com",
            ".example.com",
            "a..example.com",
            "*.example.com",
            "*.b.example.com",
            "a.*.example.com",
            "a.notexample.com",
            "a.com",
            "a.",
            "a",
            ".",
            "",
            "*",
        ];
        let mut sets: Vec<BTreeSet<String>> = patterns
            .iter()
            .map(|p| BTreeSet::from([p.to_string()]))
            .collect();
        sets.push(patterns.iter().map(|p| p.to_string()).collect());
        sets.push(BTreeSet::new());
        for set in &sets {
            for host in hosts {
                assert_eq!(
                    tls_covers(set, host),
                    scanned(set, host),
                    "{host} / {set:?}"
                );
            }
        }
        let wildcard = BTreeSet::from(["*.example.com".to_string()]);
        assert!(tls_covers(&wildcard, "a.example.com"));
        assert!(!tls_covers(&wildcard, "a.b.example.com"));
        assert!(!tls_covers(&wildcard, "example.com"));
        assert!(!tls_covers(&wildcard, "a.notexample.com"));
    }
}

#[cfg(test)]
mod certificate_name_tests {
    use super::validate_inferred_certificate_names;

    #[test]
    fn inferred_names_reject_trie_syntax_and_unusable_identities() {
        for name in [
            "",
            ".example.org",
            "example..org",
            "example.org/",
            "/example.*/",
            "a/b.example.org",
            "*.",
            "a.*.org",
            "éxample.org",
        ] {
            assert!(
                validate_inferred_certificate_names(&["valid.example.org".into(), name.into()])
                    .is_err(),
                "invalid inferred name {name:?} must not poison a shared certificate"
            );
        }
        assert!(validate_inferred_certificate_names(&[]).is_err());
        assert!(validate_inferred_certificate_names(&["a".repeat(4097)]).is_err());
    }

    #[test]
    fn inferred_names_keep_certificate_wildcards_and_the_resolver_length_bound() {
        let names = [
            "*",
            "*.org",
            "*.wildcard.org",
            "cn-only.example.org",
            "xn--xample-9ua.org",
        ]
        .map(String::from);
        assert!(validate_inferred_certificate_names(&names).is_ok());
        assert!(validate_inferred_certificate_names(&["a".repeat(4096)]).is_ok());
    }

    #[test]
    fn inferred_names_are_lowercased_the_way_a_handshake_presents_them() {
        // rustls lowercases the SNI before Sōzu's resolver sees it; a name
        // stored as the certificate spells it would never be selected.
        let names = ["MiXeD.Example.COM", "*.Wild.ORG", "*", "plain.example.org"].map(String::from);
        assert_eq!(
            validate_inferred_certificate_names(&names).unwrap(),
            ["mixed.example.com", "*.wild.org", "*", "plain.example.org"].map(String::from)
        );
    }
}

#[cfg(test)]
mod hostname_tests {
    use super::hostname_refusal;

    /// Each shape was added to (or refused by) a live Sōzu 2.2.1 with
    /// `AddHttpFrontend`. Most of them never reach the builder, because the
    /// apiserver refuses them first, but none may be refused here while Sōzu
    /// adds it — with one deliberate exception: Sōzu reads a `/` as a regex
    /// domain (`/a+/.example.com` is added), which a host field never means.
    #[test]
    fn hostnames_are_refused_exactly_where_sozu_refuses_them() {
        assert!(hostname_refusal("/a+/.example.com").is_some());
        for refused in [
            "xn--a.example.com",
            "xn--.example.com",
            "*.xn--a.example.com",
            "0.xn--4gbrim.example.com",
            "*.xn--4gbrim.example.com",
            // Unicode 18 data only (Sōzu ≥ 2.3.4): U+05D0 U+1B3A, whose
            // Balinese sign turned Bidi_Class L inside a right-to-left label.
            "xn--4db870i.example.com",
            "",
            ".",
            ".example.com",
            "..a.com",
            "a.com/",
            "x.*",
        ] {
            assert!(hostname_refusal(refused).is_some(), "{refused:?}");
        }
        for accepted in [
            "*",
            "*.example.com",
            "good.example.com",
            "xn--bcher-kva.example.com",
            "a.xn--4gbrim.example.com",
            // Unicode 18 data only (Sōzu ≥ 2.3.4): U+18E00, newly assigned.
            "xn--pc7f.example.com",
            "a..b.com",
            "a...b.com",
            "example.com.",
            "com..",
            "*.",
            "**.foo",
        ] {
            assert_eq!(hostname_refusal(accepted), None, "{accepted:?}");
        }
        assert!(hostname_refusal(&"a".repeat(4097)).is_some());
        assert_eq!(hostname_refusal(&"a".repeat(4096)), None);
    }
}

#[cfg(test)]
mod listed {
    use super::*;

    fn not_found(secret: &str) -> Problem {
        Problem::SecretNotFound {
            secret: secret.into(),
        }
    }

    /// The list is read as it grows: what it held before the first call, and
    /// what was appended to it directly between two calls, is listed already.
    #[test]
    fn what_the_list_gained_by_itself_is_not_listed_again() {
        let mut problems = vec![not_found("a")];
        let mut listed = Listed::default();
        listed.push_once(&mut problems, not_found("b"));
        problems.push(not_found("c"));
        for secret in ["a", "b", "c"] {
            listed.push_once(&mut problems, not_found(secret));
        }
        listed.push_once(&mut problems, not_found("d"));
        assert_eq!(problems, ["a", "b", "c", "d"].map(not_found));
    }
}

#[cfg(test)]
mod header_match_precedence {
    use super::*;

    fn frontend(path: ir::PathMatch, method: Option<&str>) -> ir::Frontend {
        ir::Frontend {
            hostname: "app.example.com".into(),
            path_only: path_only(&path, true),
            path,
            method: method.map(str::to_string),
            cluster_id: Some("c".into()),
            tls: false,
            listener: "0.0.0.0:8080".parse().unwrap(),
            filters: Default::default(),
            header_matches: vec![],
        }
    }

    #[test]
    fn a_plain_route_outranks_a_header_match_on_path_then_method_only() {
        use ir::PathMatch::{Exact, Prefix, Regex};
        let p = |s: &str| Prefix(s.to_string());
        let e = |s: &str| Exact(s.to_string());
        let r = |s: &str| Regex(s.to_string());
        // (plain U, its method, header-matched P, its method, U outranks P)
        let cases = [
            (e("/foo"), None, p("/"), None, true),
            (e("/foo"), None, p("/foo"), None, true),
            (e("/foo/"), None, p("/foo/"), None, true),
            (e("/foobar"), None, p("/foo"), None, false),
            (p("/foo/bar"), None, p("/foo"), None, true),
            (p("/foo/bar"), None, p("/foo"), Some("POST"), true),
            (p("/foobar"), None, p("/foo"), None, false),
            (p("/foo"), None, p("/foo/"), None, false),
            (p("/foo"), Some("GET"), p("/foo/"), None, true),
            (p("/foo"), Some("GET"), p("/foo"), Some("GET"), false),
            (p("/foo/bar"), Some("GET"), p("/foo"), Some("POST"), false),
            (p("/"), None, e("/"), None, false),
            (p("/foo/bar"), None, e("/foo"), None, false),
            (e("/"), Some("GET"), e("/"), None, true),
            (e("/a"), None, e("/b"), None, false),
            (r("/foo/.*"), None, p("/"), None, false),
            (e("/foo"), None, r("/.*"), None, false),
        ];
        for (u_path, u_method, p_path, p_method, expected) in cases {
            let u = frontend(u_path, u_method);
            let mut p = frontend(p_path, p_method);
            p.header_matches = vec![ir::HeaderMatch {
                name: "x".into(),
                kind: ir::HeaderMatchKind::Exact("1".into()),
            }];
            assert_eq!(
                outranks(&u, &p),
                expected,
                "{:?} {u_method:?} over {:?} {p_method:?}",
                u.path,
                p.path
            );
        }
    }

    /// Which copies win against their header match in every order Sōzu 2.3.6
    /// may hold the two (`TreeSelection::offer`; measured for the root shapes
    /// and the longer prefix in `header_match_probe`).
    #[test]
    fn a_copy_is_kept_only_where_sozus_selection_does_not_consult_the_order() {
        use ir::PathMatch::{Exact, Prefix};
        let p = |s: &str| Prefix(s.to_string());
        let e = |s: &str| Exact(s.to_string());
        const HOST: &str = "app.example.com";
        // (plain U, its method, header-matched P, its method, hostname, a
        // copy of U wins in any order)
        let cases = [
            // A regex longer than `/` raises the bar past the root prefix.
            (e("/foo"), None, p("/"), None, HOST, true),
            (p("/foo"), None, p("/"), None, HOST, true),
            (p("/foo"), None, p("/"), Some("PUT"), HOST, true),
            // A regex naming the method decides at once, wherever it stands.
            (p("/foo"), Some("GET"), p("/"), None, HOST, true),
            (e("/"), Some("GET"), p("/"), None, HOST, true),
            (p("/api"), Some("GET"), p("/api"), None, HOST, true),
            (e("/api/x"), Some("GET"), p("/api"), None, HOST, true),
            (e("/x"), Some("GET"), e("/x"), None, HOST, true),
            // On the target `/` the root prefix meets the bar an Exact `/`
            // sets, and the later of the two wins.
            (e("/"), None, p("/"), None, HOST, false),
            // Unless the header match names a method: its copy names it too.
            (e("/"), None, p("/"), Some("POST"), HOST, true),
            // Two root prefixes, the method unread: the later wins.
            (p("/"), Some("GET"), p("/"), None, HOST, false),
            // Two method-less regexes: the later wins.
            (p("/api/v2"), None, p("/api"), None, HOST, false),
            (e("/api"), None, p("/api"), None, HOST, false),
            // A header match naming a method lends it to the copy, and two
            // regexes naming the method go to the first held.
            (p("/api/v2"), None, p("/api"), Some("POST"), HOST, false),
            (
                p("/api/v2"),
                Some("POST"),
                p("/api"),
                Some("POST"),
                HOST,
                false,
            ),
            // A hostname-less list is first-match: no copy is safe.
            (p("/foo"), None, p("/"), None, "*", false),
            (e("/x"), Some("GET"), e("/x"), None, "*", false),
        ];
        for (u_path, u_method, p_path, p_method, hostname, expected) in cases {
            let mut u = frontend(u_path, u_method);
            u.hostname = hostname.to_string();
            let mut p = frontend(p_path, p_method);
            p.hostname = hostname.to_string();
            p.header_matches = vec![ir::HeaderMatch {
                name: "x".into(),
                kind: ir::HeaderMatchKind::Exact("1".into()),
            }];
            let shown = format!(
                "{:?} {u_method:?} over {:?} {p_method:?} on {hostname}",
                u.path, p.path
            );
            assert!(outranks(&u, &p), "{shown}: the case needs a copy");
            let copy = lifted_copy(&u, &p);
            assert_eq!(copy.header_matches, p.header_matches, "{shown}");
            assert_eq!(
                copy.method,
                u.method.clone().or(p.method.clone()),
                "{shown}"
            );
            let settled = unsettled(hostname, tree_offer(&copy), tree_offer(&p)).is_none();
            assert_eq!(settled, expected, "{shown}");
        }
    }

    /// Two header matches compete only when one request can meet both:
    /// paths with a common target, compatible methods, and on every header
    /// they share values one request value can satisfy at once.
    #[test]
    fn two_frontends_meet_unless_path_method_or_a_shared_header_rules_it_out() {
        use ir::HeaderMatchKind::{Exact as Is, Regex as Re};
        use ir::PathMatch::{Exact, Prefix};
        let with =
            |path: ir::PathMatch, method: Option<&str>, headers: &[(&str, ir::HeaderMatchKind)]| {
                let mut f = frontend(path, method);
                f.header_matches = headers
                    .iter()
                    .map(|(name, kind)| ir::HeaderMatch {
                        name: name.to_string(),
                        kind: kind.clone(),
                    })
                    .collect();
                f
            };
        let p = |s: &str| Prefix(s.to_string());
        let e = |s: &str| Exact(s.to_string());
        let is = |v: &str| Is(v.to_string());
        let re = |v: &str| Re(v.to_string());
        let cases = [
            // Paths: a common target, element boundaries, a query string.
            (with(p("/"), None, &[]), with(e("/x"), None, &[]), true),
            (with(p("/a"), None, &[]), with(p("/a/b"), None, &[]), true),
            (with(p("/a"), None, &[]), with(p("/ab"), None, &[]), false),
            (with(e("/a"), None, &[]), with(p("/a"), None, &[]), true),
            (with(e("/a"), None, &[]), with(p("/a/b"), None, &[]), false),
            (with(e("/a"), None, &[]), with(e("/a/"), None, &[]), false),
            (with(e("/a"), None, &[]), with(p("/a?x"), None, &[]), true),
            (with(e("/a"), None, &[]), with(e("/a?x"), None, &[]), true),
            // Methods.
            (
                with(p("/"), Some("GET"), &[]),
                with(p("/"), None, &[]),
                true,
            ),
            (
                with(p("/"), Some("GET"), &[]),
                with(p("/"), Some("POST"), &[]),
                false,
            ),
            // Header values on a shared name; different names always meet.
            (
                with(p("/"), None, &[("a", is("1"))]),
                with(p("/"), None, &[("b", is("1"))]),
                true,
            ),
            (
                with(p("/"), None, &[("a", is("1"))]),
                with(p("/"), None, &[("a", is("1"))]),
                true,
            ),
            (
                with(p("/"), None, &[("a", is("1"))]),
                with(p("/"), None, &[("a", is("2"))]),
                false,
            ),
            (
                with(p("/"), None, &[("a", is("13"))]),
                with(p("/"), None, &[("a", re("1.*"))]),
                true,
            ),
            (
                with(p("/"), None, &[("a", is("2"))]),
                with(p("/"), None, &[("a", re("1.*"))]),
                false,
            ),
            // Anchored as Sōzu anchors it: `1` does not accept `21`.
            (
                with(p("/"), None, &[("a", is("21"))]),
                with(p("/"), None, &[("a", re("1"))]),
                false,
            ),
            (
                with(p("/"), None, &[("a", re("1"))]),
                with(p("/"), None, &[("a", re("2"))]),
                true,
            ),
            (
                with(p("/"), None, &[("a", is("1")), ("b", is("1"))]),
                with(p("/"), None, &[("b", is("2"))]),
                false,
            ),
        ];
        let mut regexes = HeaderRegexes::default();
        for (a, b, expected) in cases {
            assert_eq!(can_meet(&a, &b, &mut regexes), expected, "{a:?} and {b:?}");
            assert_eq!(can_meet(&b, &a, &mut regexes), expected, "{b:?} and {a:?}");
        }
    }
}

#[cfg(test)]
mod skipped_match_messages {
    use super::*;

    const HOST: &str = "app.example.com";

    fn sourced(grpc: Option<gateway::grpc::MethodShape>, cluster: &str) -> SourcedFrontend {
        SourcedFrontend {
            frontend: ir::Frontend {
                hostname: HOST.into(),
                path: ir::PathMatch::Prefix("/".into()),
                method: None,
                cluster_id: Some(cluster.into()),
                tls: false,
                listener: "0.0.0.0:8080".parse().unwrap(),
                filters: Default::default(),
                header_matches: vec![],
                path_only: false,
            },
            source: FrontendSource::Ingress {
                namespace: "demo".into(),
                name: "web".into(),
            },
            grpc,
            unavailable: None,
        }
    }

    /// Every reason [`unsettled`] gives on `hostname`.
    fn unsettled_reasons(hostname: &str) -> BTreeSet<&'static str> {
        let offers = [
            TreeOffer::RootPrefix,
            TreeOffer::RegexWithMethod,
            TreeOffer::Regex { shortest: 0 },
            TreeOffer::Regex { shortest: 5 },
        ];
        offers
            .iter()
            .flat_map(|&high| offers.map(|low| unsettled(hostname, high, low)))
            .flatten()
            .collect()
    }

    /// `problem`'s message names every one of `pieces` by its head, and its
    /// fixed text is whole: `fixed` is in it, and it fits the budget before
    /// the cut that would take its end.
    fn assert_whole(problem: &Problem, pieces: &[&str], fixed: &[&str]) {
        let message = Unbounded(problem, MESSAGE_PIECE).to_string();
        let shown = format!("{} bytes: {message}", message.len());
        assert!(message.len() <= EVENT_NOTE_BUDGET, "{shown}");
        assert_eq!(message, problem.to_string());
        for piece in pieces {
            // Every piece below differs from the others in its first word.
            let head = piece.split('|').next().unwrap();
            assert!(message.contains(head), "{head} in {shown}");
        }
        for text in fixed {
            assert!(message.contains(text), "{text:?} in {shown}");
        }
    }

    /// [`assert_whole`] for the report of a skipped match, on its own and
    /// nested in the refusal of a route answered `UNAVAILABLE`.
    fn assert_whole_nested_too(problem: &Problem, pieces: &[&str], fixed: &[&str]) {
        assert_whole(problem, pieces, fixed);
        let refused = Problem::UnavailableMatchUnordered {
            hostname: format!("refused.example.com|{}", "x".repeat(4096)),
            cause: nested_report(problem),
        };
        let mut pieces = pieces.to_vec();
        pieces.push("refused.example.com|");
        assert_whole(&refused, &pieces, fixed);
    }

    /// Whatever the length of what the tenants wrote (a header value takes up
    /// to 4096 characters), the report of a skipped match still names the
    /// match, the route it lost to, and why.
    #[test]
    fn oversized_pieces_never_push_the_reason_out() {
        for filler in ["x", "日"] {
            let long = |head: &str| format!("{head}|{}", filler.repeat(4096));
            let hostname = long("host.example.com");
            let header_match = long("skipped-match");
            let route = long("HTTPRoute demo/winner");
            let copied = long("copied-route");
            let tail = "the match was skipped on that hostname";

            let mut cases: Vec<(String, &str)> = unsettled_reasons(HOST)
                .into_iter()
                .map(|reason| (hostname.clone(), reason))
                .collect();
            cases.extend(
                unsettled_reasons("*")
                    .into_iter()
                    .map(|r| ("*".to_string(), r)),
            );
            assert!(cases.len() > 5, "{cases:?}");
            for (hostname, reason) in &cases {
                assert_whole_nested_too(
                    &Problem::GrpcMatchUnordered {
                        hostname: hostname.clone(),
                        method_match: header_match.clone(),
                        route: route.clone(),
                        reason,
                    },
                    &[hostname, &header_match, &route],
                    &["was skipped", reason],
                );
                for copy_of in [None, Some(copied.clone().into_boxed_str())] {
                    let mut pieces = vec![&hostname[..], &header_match, &route];
                    pieces.extend(copy_of.as_deref());
                    for problem in [
                        Problem::HeaderMatchOutranksRoute {
                            hostname: hostname.clone(),
                            header_match: header_match.clone(),
                            route: route.clone(),
                            copy_of: copy_of.clone(),
                            reason,
                        },
                        Problem::HeaderMatchOverlap {
                            hostname: hostname.clone(),
                            header_match: header_match.clone(),
                            route: route.clone(),
                            copy_of: copy_of.clone(),
                            reason,
                        },
                    ] {
                        assert_whole_nested_too(&problem, &pieces, &[reason, tail]);
                    }
                }
            }

            let holder = long("HTTPRoute demo/holder");
            assert_whole_nested_too(
                &Problem::HeaderMatchCopyKeyTaken {
                    hostname: hostname.clone(),
                    header_match: header_match.clone(),
                    route: route.clone(),
                    holder: holder.clone(),
                },
                &[&hostname, &header_match, &route, &holder],
                &["already holds the Sōzu route key", tail],
            );
        }
    }

    /// The same for the longest reason of all, the GRPCRoute order's.
    #[test]
    fn oversized_pieces_never_push_the_grpcroute_order_out() {
        let mut held = sourced(Some(gateway::grpc::MethodShape::Any), "a");
        held.frontend.header_matches = vec![ir::HeaderMatch {
            name: "x-canary".into(),
            kind: ir::HeaderMatchKind::Exact("1".into()),
        }];
        let alone = gateway::grpc::MethodShape::MethodAlone("Echo".into());
        let mut problem = grpc_outranked(&[held, sourced(Some(alone), "b")], &[1], 0)
            .expect("a method alone outranks a match naming none");
        let long = |head: &str| format!("{head}|{}", "x".repeat(4096));
        let pieces = [long("host.example.com"), long("skipped-match"), long("won")];
        let Problem::HeaderMatchOutranksRoute {
            hostname,
            header_match,
            route,
            reason,
            ..
        } = &mut problem
        else {
            panic!("{problem:?}");
        };
        let reason = *reason;
        [*hostname, *header_match, *route] = pieces.clone();
        assert_whole_nested_too(
            &problem,
            &pieces.each_ref().map(String::as_str),
            &[reason, "the match was skipped on that hostname"],
        );
    }

    /// A path takes up to 1024 characters on an HTTPRoute and has no bound on
    /// an Ingress: the report of a lost route key still names the winner and
    /// says the route was dropped.
    #[test]
    fn an_oversized_path_never_pushes_the_winner_out_of_a_collision() {
        for filler in ["x", "日"] {
            let long = |head: &str| format!("{head}|{}", filler.repeat(4096));
            let (hostname, path) = (long("host.example.com"), long("/lost"));
            let winner = RouteHolder {
                kind: "HTTPRoute",
                object: "demo/winner".into(),
                foreign: false,
            };
            for (key_only, kind_twin, fixed) in [
                (false, false, "is already served by"),
                (true, false, "shares Sōzu's route key"),
                (true, true, "rank them by the order it added them"),
            ] {
                assert_whole(
                    &Problem::RouteCollision {
                        hostname: hostname.clone(),
                        path: path.clone(),
                        winner: winner.clone(),
                        key_only,
                        kind_twin,
                    },
                    &[&hostname, &path, "HTTPRoute demo/winner"],
                    &[fixed, "was dropped"],
                );
            }
        }
    }
}

#[cfg(test)]
mod http_route_collisions {
    use super::*;

    fn route(name: &str, cluster: &str) -> SourcedFrontend {
        SourcedFrontend {
            frontend: ir::Frontend {
                hostname: "app.example.com".into(),
                path: ir::PathMatch::Prefix("/".into()),
                method: None,
                cluster_id: Some(cluster.into()),
                tls: false,
                listener: "0.0.0.0:8080".parse().unwrap(),
                filters: Default::default(),
                header_matches: vec![],
                path_only: false,
            },
            source: FrontendSource::Route {
                kind: RouteKind::HttpRoute,
                namespace: "demo".into(),
                name: name.into(),
                gateway_namespace: "demo".into(),
                gateway_name: "gw".into(),
                section_name: Some("http".into()),
                port: Some(80),
            },
            grpc: None,
            unavailable: None,
        }
    }

    /// A claims map with explicit ages, so a test states who is older rather
    /// than relying on emission order. `(kind, namespace, name, timestamp)`;
    /// kind 0 = Ingress, 1 = HTTPRoute.
    fn claims(entries: &[(u8, &str, &str, &str)]) -> BTreeMap<OwnerIdent, OwnerClaim> {
        entries
            .iter()
            .map(|(kind, ns, name, ts)| {
                (
                    (*kind, ns.to_string(), name.to_string()),
                    (false, Some(ts.to_string()), format!("{ns}/{name}")),
                )
            })
            .collect()
    }

    #[test]
    fn a_rejection_backend_has_no_special_collision_priority() {
        // Gateway emission order already encodes route/rule precedence. A
        // future invalid-backend frontend must obey exactly the same order.
        for (older, newer) in [
            ("zzzz", "sozu-gateway/http-error"),
            ("sozu-gateway/http-error", "aaaa"),
        ] {
            let first = route("older", older);
            let second = route("newer", newer);
            let loser = second.source.clone();
            // "older" is the older object; the backend string never decides.
            let claims = claims(&[
                (1, "demo", "older", "2020-01-01T00:00:00Z"),
                (1, "demo", "newer", "2021-01-01T00:00:00Z"),
            ]);
            let (kept, _, collisions) = resolve_frontend_collisions(vec![first, second], &claims);
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].frontend.cluster_id.as_deref(), Some(older));
            assert_eq!(collisions.len(), 1);
            assert_eq!(collisions[0].0, loser);
            assert!(
                matches!(&collisions[0].1, Problem::RouteCollision { winner, .. } if &*winner.object == "demo/older")
            );
        }
    }

    #[test]
    fn ingress_competes_with_the_selected_http_route_and_events_name_the_final_winner() {
        let mut ingress = route("unused", "middle");
        ingress.source = FrontendSource::Ingress {
            namespace: "demo".into(),
            name: "ingress".into(),
        };
        // The Ingress is the oldest claimant, so it wins over both HTTPRoutes
        // regardless of their (smaller) backend cluster ids.
        let claims = claims(&[
            (0, "demo", "ingress", "2019-01-01T00:00:00Z"),
            (1, "demo", "older", "2020-01-01T00:00:00Z"),
            (1, "demo", "newer", "2021-01-01T00:00:00Z"),
        ]);
        let (kept, _, collisions) = resolve_frontend_collisions(
            vec![ingress, route("older", "zzzz"), route("newer", "aaaa")],
            &claims,
        );
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].frontend.cluster_id.as_deref(), Some("middle"));
        assert_eq!(collisions.len(), 2);
        assert!(collisions.iter().all(|(source, problem)| {
            matches!(source, FrontendSource::Route { .. })
                && matches!(problem, Problem::RouteCollision { winner, .. }
                    if winner.to_string() == "Ingress demo/ingress")
        }));
    }

    #[test]
    fn only_an_ingress_is_told_of_its_own_shadowed_match_and_never_for_a_redirect() {
        let ingress = |cluster: &str, redirect: bool| {
            let mut sf = route("unused", cluster);
            sf.source = FrontendSource::Ingress {
                namespace: "demo".into(),
                name: "ingress".into(),
            };
            sf.frontend.filters.redirect = redirect.then_some(ir::Redirect {
                scheme: Some(ir::Scheme::Https),
                status: ir::RedirectStatus::MovedPermanently,
                hostname: None,
                path: None,
                port: None,
            });
            sf
        };
        for (case, pair, reported) in [
            (
                "Ingress backends",
                vec![ingress("a", false), ingress("b", false)],
                true,
            ),
            (
                "Ingress redirects",
                vec![ingress("a", true), ingress("b", true)],
                false,
            ),
            (
                "HTTPRoute rules, first one wins by specification",
                vec![route("r", "a"), route("r", "b")],
                false,
            ),
        ] {
            let (kept, folded, reports) = resolve_frontend_collisions(pair, &BTreeMap::new());
            assert_eq!(kept.len(), 1, "{case}");
            assert_eq!(
                kept[0].frontend.cluster_id.as_deref(),
                Some("a"),
                "{case}: the first wins"
            );
            assert!(folded.is_empty(), "{case}");
            let expected: &[Problem] = &[Problem::DuplicateMatch {
                hostname: "app.example.com".into(),
                path: "/".into(),
                winner: "a".into(),
                shadowed: "b".into(),
                slash_folded: false,
            }];
            let reports: Vec<Problem> = reports.into_iter().map(|(_, p)| p).collect();
            assert_eq!(reports, if reported { expected } else { &[] }, "{case}");
        }
    }

    #[test]
    fn independent_protocol_address_method_and_path_matches_remain_programmed() {
        let mut frontends = vec![route("root", "root")];
        let mut tls = route("tls", "tls");
        tls.frontend.tls = true;
        frontends.push(tls);
        let mut address = route("address", "address");
        address.frontend.listener = "127.0.0.1:8080".parse().unwrap();
        frontends.push(address);
        for method in ["GET", "POST"] {
            let mut frontend = route(method, method);
            frontend.frontend.method = Some(method.into());
            frontends.push(frontend);
        }
        let mut exact = route("exact", "exact");
        exact.frontend.path = ir::PathMatch::Exact("/".into());
        frontends.push(exact);
        let (kept, _, collisions) = resolve_frontend_collisions(frontends, &BTreeMap::new());
        assert_eq!(kept.len(), 6);
        assert!(collisions.is_empty());
    }
}
