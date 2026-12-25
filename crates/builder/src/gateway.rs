//! Gateway API (`gateway.networking.k8s.io`) → IR mapping (Phase 2).
//!
//! Gateway API objects compile into the **same** IR as Ingress, reusing the
//! shared cluster/backend resolver, so both APIs converge on one Sōzu state.
//!
//! Scope (anything else is reported as a [`Problem`] and skipped, so a feature
//! gap never silently mis-routes):
//!  - `GatewayClass` selected by `controllerName`;
//!  - `Gateway` HTTP/HTTPS listeners mapped to the static `:80`/`:443` listeners
//!    by protocol (`listener.port` must match the *advertised* gateway port for
//!    the protocol — the Service-exposed port, not the pod bind); HTTPS loads
//!    its `certificateRefs` (Terminate only);
//!  - `HTTPRoute` attached by `parentRef` (optional `sectionName`), with path
//!    (`PathPrefix`/`Exact`/`RegularExpression`), method and header
//!    (`Exact`/`RegularExpression`, Sōzu ≥ 2.3 header predicates) matches, and
//!    either one Service `backendRef` or a redirect-only rule (no backend);
//!  - filters (Phase 3): RequestHeaderModifier / ResponseHeaderModifier (the
//!    latter never beside a redirect, whose answer Sōzu sends without it),
//!    RequestRedirect (scheme, status, hostname/path/port targets), and
//!    URLRewrite `hostname` (Sōzu's `rewrite_host`, faithful since 2.3.4) and
//!    `path` of type `ReplaceFullPath` (`rewrite_path`), on the rule or on its
//!    single backendRef, whose filters run after the rule's;
//!  - `GRPCRoute` on the same listeners and into the same frontends: a method
//!    match becomes a path rule on `/service/method`, headers and header
//!    filters go through the HTTPRoute code, and the backend is spoken to in
//!    HTTP/2 (see [`grpc`]);
//!  - cross-namespace `backendRefs`/`certificateRefs` honour `ReferenceGrant`.
//!
//! Every path match but the root `/` is matched against the request path
//! alone, query string excluded: Sōzu 2.3.4's `REGEX_PATH` rule
//! (`crate::path_only`), which also carries the request's query over to a
//! `ReplaceFullPath` target — a redirect's `Location` or a rewritten path.
//!
//! TCPRoute and UDPRoute rules may name several weighted `backendRefs`
//! ([`weighted`]): a backend is selected per connection and per flow, which is
//! what a weight means there.
//!
//! Not yet: query matches, weighted multi-backend split on an HTTPRoute (incl.
//! a single weight-0 drain, on every route kind, and the filters of one
//! backendRef among several), rule timeouts and retries (`retry_gaps`), TLS
//! Passthrough, RequestMirror, `ReplacePrefixMatch` (redirect and URLRewrite),
//! and the Gateway's `spec.tls`: an HTTPS listener asked to validate client
//! certificates is refused rather than served without the check
//! (`refuse_client_validation`), and the backend client certificate, which
//! only a BackendTLSPolicy would use, is reported. Header matches are
//! programmed, but Sōzu ranks them above path and method, so the builder lifts
//! the routes that outrank them (`lift_header_matches`).
//! Query match and weighted HTTP split are Sōzu limits (weights are honoured,
//! since 2.3.2 by every policy, but a backend is selected per connection, not
//! per request, and there is no native 500). `ReplacePrefixMatch` needs the
//! matched prefix's remainder, which the path rules emitted here do not
//! capture (PROTOCOL.md §13). The root `/` is Sōzu's own `Prefix "/"`, on
//! which a literal path target drops the request's query (measured for a
//! rewrite on Sōzu 2.2.0 and re-measured unchanged on 2.2.1, 2.3.2 and 2.3.6;
//! a redirect `Location` is built from the same rewritten path, and drops it
//! on a `REGEX` rule, measured): a redirect there is programmed as before and
//! loses the query, a URLRewrite `path` is reported and its rule served
//! without the rewrite, hostname included. A
//! literal `$` in a rewrite value makes Sōzu reject the frontend outright
//! (and translation is all-or-nothing), so path and host targets are admitted
//! only as literals (`path_target_refusal`). The `hostname` rewrite became
//! faithful in 2.3.4: through 2.3.3 `rewrite_host` sent an HTTP/1 backend two
//! `Host` lines, which Go's `net/http` answers 400; 2.3.4 sends one.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use serde::Serialize;
use sozu_command_lib::config::validate_header_predicate;
use sozu_command_lib::proto::command::{HeaderMatchKind, HeaderPredicate};
use sozu_gw_gateway_api::gateway::{
    GatewayListenersAllowedRoutesNamespacesFrom as ApiAllowedFrom, GatewayListenersTlsMode,
    GatewayTlsFrontend, GatewayTlsFrontendDefaultValidationMode as DefaultValidationMode,
    GatewayTlsFrontendPerPortTlsValidationMode as PerPortValidationMode,
};
use sozu_gw_gateway_api::httproute::{
    HttpRouteRules, HttpRouteRulesFilters, HttpRouteRulesFiltersRequestRedirectPathType,
    HttpRouteRulesFiltersRequestRedirectScheme, HttpRouteRulesFiltersType,
    HttpRouteRulesFiltersUrlRewritePathType, HttpRouteRulesMatches, HttpRouteRulesMatchesHeaders,
    HttpRouteRulesMatchesHeadersType, HttpRouteRulesMatchesMethod, HttpRouteRulesMatchesPath,
    HttpRouteRulesMatchesPathType, HttpRouteRulesMatchesQueryParams,
    HttpRouteRulesMatchesQueryParamsType, HttpRouteRulesRetry,
};
use sozu_gw_gateway_api::{Gateway, TcpRoute, UdpRoute};
use sozu_gw_ir as ir;

use crate::selector::NamespaceSelector;
use crate::{
    add_service_route, add_service_route_as, admit_path, extract_cert, l4_protocol_name, meta_nn,
    BuildConfig, CertificateSource, ClaimedCert, ExposedProtocol, FrontendSource,
    HttpBackendProtocol, Index, Inputs, PortRef, Problem, RetryGap, SourcedFrontend,
    SozuRequestHeaders,
};

pub(crate) mod grpc;
mod weighted;

const GW_GROUP: &str = "gateway.networking.k8s.io";

/// Acceptance of one of our `GatewayClass`es.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GatewayClassResult {
    pub name: String,
    pub accepted: bool,
}

/// Status of one `Gateway` we own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GatewayResult {
    pub namespace: String,
    pub name: String,
    /// `metadata.uid` of the source Gateway (see `IngressResult::uid`).
    pub uid: Option<String>,
    /// `metadata.generation` of the source Gateway this result was built
    /// from: the only generation its status may claim to have observed.
    pub generation: Option<i64>,
    pub accepted: bool,
    /// Gateway API `Accepted` condition reason, including partial listener acceptance.
    pub accepted_reason: &'static str,
    pub programmed: bool,
    /// `spec.tls.frontend` selects `AllowInsecureFallback`, by default or for
    /// a port: the Gateway API's `InsecureFrontendValidationMode` condition,
    /// which tells the configuration. The listeners it covers are refused all
    /// the same (`refuse_client_validation`).
    pub insecure_frontend_validation: bool,
    pub problems: Vec<Problem>,
    /// Per-listener status (one entry per declared listener, in spec order).
    pub listeners: Vec<ListenerStatus>,
    /// The `spec.addresses` entries of a type this controller can serve, in
    /// spec order. Whether each is one the gateway actually serves depends on
    /// the publish Service, which only the controller reads: it checks them
    /// against that Service's addresses when it writes `Programmed`.
    pub requested_addresses: Vec<RequestedAddress>,
}

/// The `spec.addresses` types a Gateway may request: the two a Service's
/// addresses come as. `NamedAddress` and implementation-specific types name
/// nothing this controller could look up or assign.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum AddressType {
    IpAddress,
    Hostname,
}

impl AddressType {
    /// Unset reads as `IPAddress`, the CRD's default.
    fn parse(address_type: Option<&str>) -> Option<Self> {
        match address_type.unwrap_or("IPAddress") {
            "IPAddress" => Some(AddressType::IpAddress),
            "Hostname" => Some(AddressType::Hostname),
            _ => None,
        }
    }

    /// The type's Gateway API spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            AddressType::IpAddress => "IPAddress",
            AddressType::Hostname => "Hostname",
        }
    }
}

/// One `spec.addresses` entry of a type this controller can serve.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RequestedAddress {
    pub address_type: AddressType,
    /// `None` (or an empty value) asks for whichever address of the type the
    /// gateway has.
    pub value: Option<String>,
}

/// Status of one listener, written to `Gateway.status.listeners[]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ListenerStatus {
    pub name: String,
    /// Route kinds this listener admits (e.g. `["HTTPRoute"]`); empty if none.
    pub supported_kinds: Vec<String>,
    /// Number of routes attached to this listener: the parents `Accepted` on
    /// it, not one that arbitrating the HTTP(S) frontends then refuses
    /// (`RouteCollision`, `UnavailableMatchUnordered`).
    pub attached_routes: i32,
    pub accepted: bool,
    pub accepted_reason: &'static str,
    pub programmed: bool,
    pub programmed_reason: &'static str,
    pub resolved_refs: bool,
    pub resolved_refs_reason: &'static str,
}

/// Status of one `HTTPRoute` for a single parentRef. The parentRef's
/// `sectionName`/`port` are part of its identity — a route may carry several
/// parentRefs to the same Gateway, each with its own result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RouteParentResult {
    pub gateway_namespace: String,
    pub gateway_name: String,
    pub section_name: Option<String>,
    pub port: Option<i32>,
    pub accepted: bool,
    /// Gateway API `Accepted` condition reason (e.g. `Accepted`, `NoMatchingParent`).
    pub accepted_reason: &'static str,
    pub resolved_refs: bool,
    /// Gateway API `ResolvedRefs` condition reason (e.g. `ResolvedRefs`,
    /// `BackendNotFound`, `InvalidKind`, `RefNotPermitted`).
    pub resolved_refs_reason: &'static str,
    pub problems: Vec<Problem>,
    /// The rules, or matches of a rule, not programmed because of what they
    /// ask for, in rule order: what `PartiallyInvalid` reports while another
    /// rule keeps the parent `Accepted`. What backend references resolve to
    /// never puts a rule here: the Gateway API keeps a rule whose reference
    /// cannot be resolved (an HTTPRoute's answering `500`, a GRPCRoute's
    /// `UNAVAILABLE`), and a weighted split or a
    /// `weight: 0`, which Sōzu cannot serve, stays reported in `ResolvedRefs`
    /// alone, as before. The filters of a rule's single backendRef do, as the
    /// rule's own filters would. Always
    /// empty for a TCPRoute or a UDPRoute, whose rules carry nothing but
    /// backend references.
    pub dropped_rules: Vec<DroppedRule>,
}

/// One HTTPRoute or GRPCRoute rule, or some of its matches, that the builder
/// did not program because of what the rule asks for: a filter it cannot
/// honour, a `retry` it cannot honour (`backoff`, `attempts: 0`), a match
/// Sōzu cannot serve (a refused header or GRPCRoute method match, a query
/// match, a regular expression Sōzu cannot compile), or a value this build
/// does not know. A GRPCRoute rule dropped while its backend cannot be served
/// still has its matches answered `UNAVAILABLE`; one whose such match cannot
/// be programmed takes every rule of its parent with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DroppedRule {
    /// The rule's index in `spec.rules`.
    pub index: usize,
    /// The rule's `name`, when it has one.
    pub name: Option<String>,
    /// `None` when the whole rule is dropped, its matches all refused
    /// included; otherwise the indexes in `matches` of the ones dropped, the
    /// rule's other matches kept (later, route-wide stages can still skip
    /// them: a hostname Sōzu cannot parse, a lost route key).
    pub matches: Option<Vec<usize>>,
    /// Why, in the order found. They are among the parent's `problems` too,
    /// which carry them to the Warning Events.
    pub problems: Vec<Problem>,
    /// One of the reasons is a value of a Gateway API enum this build's
    /// generated types do not know (the cluster's CRDs are newer): a filter
    /// `type`, a match's path `type`, `method`, header or query `type`, a
    /// redirect's `scheme`, `statusCode` or path `type`, a rewrite's path
    /// `type`. The Gateway API spells that case out on each of those fields:
    /// the route reads `Accepted: False` / `UnsupportedValue`, its other rules
    /// valid or not, so such a drop rejects the parent instead of making it
    /// `PartiallyInvalid` ([`DroppedRule::rejects_route`]).
    pub unknown_value: bool,
}

impl DroppedRule {
    /// Whether this drop rejects the whole route (`Accepted: False` /
    /// `UnsupportedValue`, no `PartiallyInvalid`), its other rules valid or
    /// not, rather than leaving it accepted with this rule listed. The two
    /// cases the Gateway API spells out on the route: a value this build does
    /// not know ([`DroppedRule::unknown_value`]), and a `retry.backoff`, which
    /// an implementation that retries with no backoff MUST answer with that
    /// status whenever the field is set ([`RetryGap::Backoff`]).
    pub fn rejects_route(&self) -> bool {
        self.unknown_value
            || self.problems.iter().any(|problem| {
                matches!(problem, Problem::RetryUnsupported { gap } if gap.rejects_route())
            })
    }
}

/// Which Gateway API route kind a [`RouteResult`] describes.
///
/// Status conditions and Events are written back onto the *object*, so the
/// kind has to travel with the result: the controller reads it to pick the
/// `Api<K>` to patch and the Event's `involvedObject.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum RouteKind {
    HttpRoute,
    TcpRoute,
    UdpRoute,
    GrpcRoute,
}

impl RouteKind {
    /// The kind's Kubernetes spelling (`kind:` in the manifest).
    pub fn as_str(self) -> &'static str {
        match self {
            RouteKind::HttpRoute => "HTTPRoute",
            RouteKind::TcpRoute => "TCPRoute",
            RouteKind::UdpRoute => "UDPRoute",
            RouteKind::GrpcRoute => "GRPCRoute",
        }
    }
}

/// Status of one route object across all of its parents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RouteResult {
    pub kind: RouteKind,
    pub namespace: String,
    pub name: String,
    /// `metadata.uid` of the source route (see `IngressResult::uid`).
    pub uid: Option<String>,
    pub parents: Vec<RouteParentResult>,
}

pub(crate) struct GatewayBuildResults {
    pub classes: Vec<GatewayClassResult>,
    pub gateways: Vec<GatewayResult>,
    pub routes: Vec<RouteResult>,
    /// Layer-4 frontends from TCPRoute/UDPRoute, port conflicts already settled.
    pub l4_frontends: Vec<ir::L4Frontend>,
    /// The layer-4 route parents those frontends come from, in tie-break
    /// order: what the health-check settlement reads once the HTTP(S)
    /// frontends are arbitrated too (`settle_health_checks`).
    pub l4_carriers: Vec<L4Carrier>,
    /// The listeners each HTTP-family parent Accepted at attachment counts
    /// toward in `attachedRoutes`, by name, once per count: what it stops
    /// counting toward when arbitrating the frontends takes `Accepted` away.
    pub attachments: BTreeMap<FrontendSource, Vec<String>>,
    /// The names route parents attach without a certificate for them, told on
    /// each parent once arbitrating the frontends settles which it serves.
    pub default_certificate: Vec<DefaultCertificateNames>,
}

/// The hostnames of one route parent that one HTTPS listener without a
/// hostname takes though no certificate is registered for them
/// ([`default_certificate_hostnames`]).
pub(crate) struct DefaultCertificateNames {
    pub source: FrontendSource,
    pub listener: String,
    pub bind: SocketAddr,
    pub hostnames: Vec<String>,
}

/// A listener protocol this controller serves, and the route kinds that bind
/// to it.
///
/// `TLS` is deliberately absent: SNI-routed passthrough is a separate piece of
/// work, and a listener protocol we half-understand is exactly the kind of
/// silent approximation the honesty rule forbids. It falls through to
/// [`Problem::UnsupportedProtocol`] with everything else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListenerProtocol {
    Http,
    Https,
    Tcp,
    Udp,
}

impl ListenerProtocol {
    fn parse(protocol: &str) -> Option<Self> {
        match protocol {
            "HTTP" => Some(ListenerProtocol::Http),
            "HTTPS" => Some(ListenerProtocol::Https),
            "TCP" => Some(ListenerProtocol::Tcp),
            "UDP" => Some(ListenerProtocol::Udp),
            _ => None,
        }
    }

    /// The exposure-table protocol a listener of this kind attaches to.
    fn exposed(self) -> ExposedProtocol {
        match self {
            ListenerProtocol::Http => ExposedProtocol::Http,
            ListenerProtocol::Https => ExposedProtocol::Https,
            ListenerProtocol::Tcp => ExposedProtocol::Tcp,
            ListenerProtocol::Udp => ExposedProtocol::Udp,
        }
    }

    /// The route kinds a listener of this protocol admits, in the order its
    /// `supportedKinds` lists them.
    ///
    /// GRPCRoute rides on the HTTP listeners. An HTTPS one serves HTTP/2
    /// through ALPN (Sōzu offers `h2` by default, and the chart sets no
    /// `alpn_protocols`), which is how a gRPC client with TLS speaks. An HTTP
    /// one serves it only with `h2c_prior_knowledge`, which the chart renders
    /// from the value `h2c` mirrors: without it Sōzu answers a gRPC client's
    /// HTTP/2 preface with a `400`, so the listener must not claim the kind.
    fn route_kinds(self, h2c: bool) -> &'static [RouteKind] {
        match self {
            ListenerProtocol::Http if h2c => &[RouteKind::HttpRoute, RouteKind::GrpcRoute],
            ListenerProtocol::Http => &[RouteKind::HttpRoute],
            ListenerProtocol::Https => &[RouteKind::HttpRoute, RouteKind::GrpcRoute],
            ListenerProtocol::Tcp => &[RouteKind::TcpRoute],
            ListenerProtocol::Udp => &[RouteKind::UdpRoute],
        }
    }

    /// The layer-4 transport, for the protocols that have one. `None` for
    /// HTTP/HTTPS, whose listeners are static and never enter the IR.
    fn l4(self) -> Option<ir::L4Protocol> {
        match self {
            ListenerProtocol::Tcp => Some(ir::L4Protocol::Tcp),
            ListenerProtocol::Udp => Some(ir::L4Protocol::Udp),
            ListenerProtocol::Http | ListenerProtocol::Https => None,
        }
    }
}

/// A listener we accepted on one of our Gateways.
struct ListenerInfo {
    name: String,
    hostname: Option<String>,
    /// `None` for a protocol we do not serve (the listener is then not routable).
    protocol: Option<ListenerProtocol>,
    /// The listener's declared port, matched against a parentRef's optional port.
    port: i32,
    /// Where Sōzu listens for this listener: the bind of the exposure entry
    /// serving its `(protocol, port)`. Resolved once, here, rather than looked
    /// up per route — the table may expose several ports for one protocol, and
    /// picking the first would land a listener's routes on a port its Gateway
    /// never declared.
    bind: Option<SocketAddr>,
    /// Which namespaces this listener admits routes from (`allowedRoutes.namespaces`).
    allow_from: AllowedFrom,
    /// Can a route bind here at all? Routes attach to a routable listener for
    /// status/counting even when it is not `programmed`.
    routable: bool,
    /// Successfully programmed into Sōzu (HTTP, HTTPS with a loaded cert, or a
    /// layer-4 listener whose port the gateway exposes). Frontends are only
    /// emitted for programmed listeners.
    programmed: bool,
    programmed_reason: &'static str,
    accepted: bool,
    accepted_reason: &'static str,
    resolved_refs: bool,
    resolved_refs_reason: &'static str,
    /// Route kinds this listener admits (its protocol's kinds, or the subset
    /// `allowedRoutes.kinds` asks for).
    supported_kinds: Vec<String>,
    /// An HTTP listener that would admit GRPCRoute, by its
    /// `allowedRoutes.kinds`, if the gateway served cleartext HTTP/2 by prior
    /// knowledge, which it does not: what a GRPCRoute addressing it is told.
    grpc_needs_h2c: bool,
}

impl ListenerInfo {
    /// Does this listener admit `kind`? A listener serves its protocol's route
    /// kinds, minus whatever `allowedRoutes.kinds` filtered out.
    fn admits_kind(&self, kind: RouteKind) -> bool {
        self.supported_kinds.iter().any(|k| k == kind.as_str())
    }
}

/// Does an `allowedRoutes.kinds` entry name `wanted`?
fn is_wanted_kind(
    k: &sozu_gw_gateway_api::gateway::GatewayListenersAllowedRoutesKinds,
    wanted: RouteKind,
) -> bool {
    k.group.as_deref().unwrap_or(GW_GROUP) == GW_GROUP && k.kind == wanted.as_str()
}

/// The route kinds a listener admits, and whether every requested kind is
/// supported. `allowedRoutes.kinds` unset → every kind of the listener's
/// protocol; a requested kind it does not serve → dropped from the set and
/// flagged (→ `InvalidRouteKinds`).
fn listener_supported_kinds(
    l: &sozu_gw_gateway_api::gateway::GatewayListeners,
    wanted: &[RouteKind],
) -> (Vec<String>, bool) {
    match l.allowed_routes.as_ref().and_then(|ar| ar.kinds.as_ref()) {
        Some(kinds) if !kinds.is_empty() => {
            let set = wanted
                .iter()
                .filter(|w| kinds.iter().any(|k| is_wanted_kind(k, **w)))
                .map(|w| w.as_str().to_string())
                .collect();
            let all_ok = kinds
                .iter()
                .all(|k| wanted.iter().any(|w| is_wanted_kind(k, *w)));
            (set, all_ok)
        }
        _ => (
            wanted.iter().map(|w| w.as_str().to_string()).collect(),
            true,
        ),
    }
}

/// Build the status of one declared listener (whether or not we can program it).
#[allow(clippy::too_many_arguments)]
fn build_listener(
    cfg: &BuildConfig,
    inputs: &Inputs,
    index: &Index,
    gw_ns: &str,
    gw_name: &str,
    l: &sozu_gw_gateway_api::gateway::GatewayListeners,
    frontend_tls: Option<&GatewayTlsFrontend>,
    certificates: &mut Vec<ClaimedCert>,
    problems: &mut Vec<Problem>,
) -> ListenerInfo {
    let protocol = ListenerProtocol::parse(&l.protocol);
    let routable = protocol.is_some();
    let mut info = ListenerInfo {
        name: l.name.clone(),
        hostname: l.hostname.clone(),
        protocol,
        port: l.port,
        bind: None,
        allow_from: AllowedFrom::of(l),
        routable,
        programmed: false,
        programmed_reason: "Programmed",
        accepted: true,
        accepted_reason: "Accepted",
        resolved_refs: true,
        resolved_refs_reason: "ResolvedRefs",
        supported_kinds: vec![],
        grpc_needs_h2c: false,
    };

    // Told whatever becomes of the listener, so that one refused for another
    // reason has both fixed in one round.
    if let Some(options) = l
        .tls
        .as_ref()
        .and_then(|tls| tls.options.as_ref())
        .filter(|options| !options.is_empty())
    {
        problems.push(Problem::ListenerTlsOptionsUnsupported {
            listener: l.name.clone(),
            options: options.keys().cloned().collect(),
        });
    }

    // A selector that *parses* is just another admission policy and changes
    // nothing about programming the listener. One we cannot evaluate fails
    // closed exactly like the other fail-closed paths: the listener admits no
    // routes (see `AllowedFrom::admits`), must not read cleanly Programmed,
    // and — like the port-mismatch path — loads none of its certificates into
    // Sōzu, since material for a listener that serves nothing has no business
    // there.
    let selector_unevaluable = match &info.allow_from {
        AllowedFrom::Selector(s) if routable => s.unevaluable().map(str::to_string),
        _ => None,
    };
    let selector_unevaluable = match selector_unevaluable {
        Some(reason) => {
            info.programmed = false;
            info.programmed_reason = "Invalid";
            problems.push(Problem::NamespaceSelectorInvalid {
                listener: l.name.clone(),
                reason,
            });
            true
        }
        None => false,
    };

    let Some(protocol) = protocol else {
        info.accepted = false;
        info.accepted_reason = "UnsupportedProtocol";
        info.programmed = false;
        info.programmed_reason = "Invalid";
        problems.push(Problem::UnsupportedProtocol {
            protocol: l.protocol.clone(),
        });
        return info;
    };

    // Client-certificate validation is asked of the HTTPS listeners on a port,
    // never of the others (an HTTP listener on a port a `perPort` entry names
    // is untouched). A listener it covers is refused below, and loads none of
    // its certificates, like the other refusals. Every refusal returns through
    // `refused`, so a listener refused first for its port or its hostname
    // still tells its CA references, which never read resolved.
    let validation = match protocol {
        ListenerProtocol::Https => {
            frontend_tls.and_then(|frontend| client_validation(frontend, l.port))
        }
        _ => None,
    };
    let refused = |mut info: ListenerInfo, problems: &mut Vec<Problem>| {
        if let Some(validation) = &validation {
            refuse_client_validation(inputs, gw_ns, l, validation, &mut info, problems);
        }
        listener_kinds(info, l, protocol, cfg.h2c_prior_knowledge, problems)
    };

    // `listener.port` declares the externally advertised port — what clients
    // connect to on the LoadBalancer Service — NOT the pod-level bind (under
    // the chart defaults the Service maps 80 → 8080 / 443 → 8443, so
    // comparing against the bind would reject every standard port-80/443
    // Gateway). The gateway only serves the ports its exposure table carries;
    // a mismatch fails closed: programming its routes anyway would silently
    // serve them on a port the Gateway never declared.
    //
    // The set can hold several entries per protocol, so this is a membership
    // test — and the *matched* entry is what the listener binds to, not the
    // first entry of that protocol.
    let wanted = protocol.exposed();
    let entry = u16::try_from(l.port)
        .ok()
        .and_then(|p| cfg.exposed(wanted, p));
    let Some(entry) = entry else {
        info.accepted = false;
        info.accepted_reason = "PortUnavailable";
        info.programmed = false;
        info.programmed_reason = "Invalid";
        problems.push(Problem::PortNotExposed {
            listener: l.name.clone(),
            declared: l.port,
            protocol: l.protocol.clone(),
            exposed: cfg.advertised_ports(wanted),
        });
        return refused(info, problems);
    };
    info.bind = Some(BuildConfig::bind_addr(entry.bind));

    // A layer-4 port may be reserved for one namespace. There is no hostname to
    // arbitrate with down here — the port carries exactly one route — so the
    // table names who may claim it, and a Gateway from elsewhere is refused
    // rather than allowed to race for it.
    if protocol.l4().is_some() {
        if let Some(owner) = entry.owner.as_deref().filter(|o| *o != gw_ns) {
            info.accepted = false;
            info.accepted_reason = "PortUnavailable";
            info.programmed = false;
            info.programmed_reason = "Invalid";
            problems.push(Problem::ListenerPortNotOwned {
                listener: l.name.clone(),
                port: entry.port,
                owner: owner.to_string(),
                claimed_by: gw_ns.to_string(),
            });
            return refused(info, problems);
        }
    }

    // A listener hostname Sōzu cannot parse leaves nothing to serve: every
    // frontend on the listener carries that name or one beneath it, and a name
    // beneath an unparseable one is unparseable too. The leading `*.` of a
    // wildcard is left out of this test, because in a right-to-left domain the
    // `*` label alone is what fails and the names beneath it still parse; those
    // frontends stay, and the ones carrying the wildcard itself are refused on
    // the route that would emit them. A layer-4 listener ignores `hostname`.
    if protocol.l4().is_none() {
        if let Some(hostname) = l.hostname.as_deref() {
            let suffix = hostname.strip_prefix("*.").unwrap_or(hostname);
            if let Some(reason) = crate::hostname_refusal(suffix) {
                info.accepted = false;
                info.accepted_reason = "UnsupportedValue";
                info.programmed = false;
                info.programmed_reason = "Invalid";
                problems.push(Problem::InvalidHostname {
                    hostname: hostname.to_string(),
                    reason,
                    listener: Some(l.name.clone()),
                });
                return refused(info, problems);
            }
        }
    }

    if validation.is_some() {
        return refused(info, problems);
    }

    if !selector_unevaluable {
        match protocol {
            ListenerProtocol::Http => info.programmed = true,
            ListenerProtocol::Https => {
                let (loaded, reason) = load_listener_certs(
                    inputs,
                    index,
                    gw_ns,
                    gw_name,
                    l,
                    info.bind.expect("bind resolved above"),
                    certificates,
                    problems,
                );
                if loaded {
                    info.programmed = true;
                } else {
                    info.programmed = false;
                    info.programmed_reason = "Invalid";
                    info.resolved_refs = false;
                    info.resolved_refs_reason = reason;
                }
            }
            // A layer-4 listener needs nothing loaded: the exposure entry
            // reserves the socket for it, and Sōzu binds that socket the moment
            // a route attaches (the L4 listener is created from the IR, unlike
            // the static HTTP/HTTPS ones). Programmed therefore reports what it
            // is meant to — the data plane is configured up to the point where
            // it can serve traffic — and a listener with no routes yet is in
            // exactly the same state as an HTTP one with no routes yet.
            ListenerProtocol::Tcp | ListenerProtocol::Udp => info.programmed = true,
        }
    }

    listener_kinds(info, l, protocol, cfg.h2c_prior_knowledge, problems)
}

/// Fill in the listener's admitted route kinds (and flag a requested kind it
/// cannot serve). Applied on every return path, including the refusals: a
/// listener that admits no routes still has to say which kind it *would* have.
///
/// An HTTP listener without cleartext HTTP/2 (`h2c` off) does not admit
/// GRPCRoute ([`ListenerProtocol::route_kinds`]). Left to its defaults it
/// says nothing about it: that is how the chart ships, and every HTTP
/// listener would warn otherwise; a GRPCRoute addressing it is told instead.
/// One whose `allowedRoutes.kinds` asks for GRPCRoute is reported
/// ([`Problem::GrpcNeedsCleartextHttp2`]) on top of `InvalidRouteKinds`, and
/// reads `Accepted: False` / `UnsupportedProtocol`, which the GRPCRoute API
/// requires of an HTTP listener that cannot take HTTP/2 by prior knowledge;
/// it is then not programmed, and carries no route, even of another kind it
/// asks for.
fn listener_kinds(
    mut info: ListenerInfo,
    l: &sozu_gw_gateway_api::gateway::GatewayListeners,
    protocol: ListenerProtocol,
    h2c: bool,
    problems: &mut Vec<Problem>,
) -> ListenerInfo {
    let (kinds, all_ok) = listener_supported_kinds(l, protocol.route_kinds(h2c));
    info.supported_kinds = kinds;
    if !all_ok {
        info.resolved_refs = false;
        info.resolved_refs_reason = "InvalidRouteKinds";
    }
    if protocol == ListenerProtocol::Http && !h2c {
        let requested = l
            .allowed_routes
            .as_ref()
            .and_then(|ar| ar.kinds.as_deref())
            .filter(|kinds| !kinds.is_empty());
        match requested {
            None => info.grpc_needs_h2c = true,
            Some(kinds)
                if kinds
                    .iter()
                    .any(|k| is_wanted_kind(k, RouteKind::GrpcRoute)) =>
            {
                info.grpc_needs_h2c = true;
                problems.push(Problem::GrpcNeedsCleartextHttp2 {
                    listener: l.name.clone(),
                });
                if info.accepted {
                    info.accepted = false;
                    info.accepted_reason = "UnsupportedProtocol";
                    info.programmed = false;
                    info.programmed_reason = "Invalid";
                }
            }
            Some(_) => {}
        }
    }
    info
}

/// A listener's `allowedRoutes.namespaces.from` policy.
///
/// `Selector` is evaluated against the Namespace cache's labels. A selector
/// this build cannot evaluate — an unknown operator, a malformed expression, a
/// key or value no label can have, `from: Selector` with no selector — still
/// fails CLOSED and is reported ([`Problem::NamespaceSelectorInvalid`]):
/// guessing at a control the Gateway owner set precisely to *restrict*
/// admission is the one outcome to avoid.
///
/// A member of `from` this build does not know falls back to `Same`, the
/// narrowest policy, for the same reason.
#[derive(Clone)]
enum AllowedFrom {
    Same,
    All,
    Selector(NamespaceSelector),
}

impl AllowedFrom {
    fn of(l: &sozu_gw_gateway_api::gateway::GatewayListeners) -> Self {
        let namespaces = l
            .allowed_routes
            .as_ref()
            .and_then(|ar| ar.namespaces.as_ref());
        match namespaces.and_then(|ns| ns.from.as_ref()) {
            Some(ApiAllowedFrom::All) => AllowedFrom::All,
            Some(ApiAllowedFrom::Selector) => AllowedFrom::Selector(NamespaceSelector::parse(
                namespaces.and_then(|ns| ns.selector.as_ref()),
            )),
            // Unset defaults to Same; so does a member this build cannot name.
            _ => AllowedFrom::Same,
        }
    }

    /// Does this listener admit a route from `route_ns` (gateway in `gw_ns`)?
    ///
    /// `Selector` *replaces* `Same` rather than extending it: the Gateway's own
    /// namespace is admitted only if its labels match, like any other.
    fn admits(&self, route_ns: &str, gw_ns: &str, index: &Index) -> bool {
        match self {
            AllowedFrom::All => true,
            AllowedFrom::Same => route_ns == gw_ns,
            AllowedFrom::Selector(selector) => index
                .namespace_labels
                .get(route_ns)
                .is_some_and(|labels| selector.matches(labels)),
        }
    }
}

/// Split a Gateway's `spec.addresses` into the entries this controller can
/// serve and one [`Problem::GatewayAddressUnsupported`] per entry it cannot.
///
/// A Gateway is served on the addresses of the Service in front of its Sōzu
/// (the shared publish Service, or a provisioned instance's own), so the only
/// addresses it can have are the two kinds a Service carries: an IP address
/// or a load-balancer hostname. Any other type (`NamedAddress`, or a
/// domain-prefixed one) is a request nothing here can look up, which the
/// Gateway API answers with `Accepted: False` / `UnsupportedAddress`. An entry
/// with no value stays a supported request, for whichever address of its type
/// the gateway has (`GatewayAddressEmpty`).
fn requested_addresses(gw: &Gateway) -> (Vec<RequestedAddress>, Vec<Problem>) {
    let mut requested = Vec::new();
    let mut unsupported = Vec::new();
    for address in gw.spec.addresses.iter().flatten() {
        let value = address.value.clone().filter(|v| !v.is_empty());
        match AddressType::parse(address.r#type.as_deref()) {
            Some(address_type) => requested.push(RequestedAddress {
                address_type,
                value,
            }),
            None => unsupported.push(Problem::GatewayAddressUnsupported {
                address_type: address.r#type.clone().unwrap_or_default(),
                value,
            }),
        }
    }
    (requested, unsupported)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_gateway(
    cfg: &BuildConfig,
    inputs: &Inputs,
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    frontends: &mut Vec<SourcedFrontend>,
    certificates: &mut Vec<ClaimedCert>,
) -> GatewayBuildResults {
    // 1. GatewayClasses we own (controllerName matches). A `parametersRef`,
    // which is not read, does not count: refusing the class for it would take
    // every Gateway of the class out of service. The class's status says it
    // is ignored instead.
    let mut classes = Vec::new();
    let mut our_classes: BTreeSet<String> = BTreeSet::new();
    for gc in &inputs.gateway_classes {
        let Some(name) = gc.metadata.name.clone() else {
            continue;
        };
        let accepted = gc.spec.controller_name == cfg.controller_name;
        if accepted {
            our_classes.insert(name.clone());
        }
        classes.push(GatewayClassResult { name, accepted });
    }

    // 2. Gateways of our class -> accepted listeners + loaded certificates.
    let mut gateways = Vec::new();
    let mut gw_listeners: BTreeMap<(String, String), Vec<ListenerInfo>> = BTreeMap::new();
    for gw in &inputs.gateways {
        if !our_classes.contains(&gw.spec.gateway_class_name) {
            continue;
        }
        let (ns, name) = meta_nn(&gw.metadata.namespace, &gw.metadata.name);
        let mut problems = Vec::new();
        // Gateway API v1.6.1 added `tls` and `allowedListeners` to the Gateway
        // spec, and neither is enforced. `tls.frontend` asks HTTPS listeners
        // for client-certificate validation, which is settled per listener
        // (`refuse_client_validation`): a listener it covers is refused, in
        // either mode, rather than served without the handshake it asks for.
        // `tls.backend` names the client certificate the Gateway presents
        // when it opens TLS to a backend, which only a BackendTLSPolicy asks
        // of it and Sōzu never does: it changes nothing about what is served,
        // so it is reported, and the Gateway stays accepted, as the API keeps
        // it on an invalid one. `allowedListeners` is read to answer each
        // ListenerSet (`listenerset.rs`), but none is ever attached, so a
        // Gateway asking for some is told so.
        let frontend_tls = gw.spec.tls.as_ref().and_then(|tls| tls.frontend.as_ref());
        if gw
            .spec
            .tls
            .as_ref()
            .is_some_and(|tls| tls.backend.is_some())
        {
            problems.push(Problem::GatewaySpecUnsupported {
                field: "spec.tls.backend",
            });
        }
        problems.extend(crate::listenerset::gateway_problem(gw));
        // Every declared listener gets a status entry, even unsupported / cert-less
        // ones (a route can still attach to them; they just aren't programmed).
        let mut gateway_certificates = Vec::new();
        let mut listeners: Vec<ListenerInfo> = gw
            .spec
            .listeners
            .iter()
            .map(|l| {
                build_listener(
                    cfg,
                    inputs,
                    index,
                    &ns,
                    &name,
                    l,
                    frontend_tls,
                    &mut gateway_certificates,
                    &mut problems,
                )
            })
            .collect();

        let parameters = gw
            .spec
            .infrastructure
            .as_ref()
            .and_then(|infrastructure| infrastructure.parameters_ref.as_ref());
        let mut rejection = None;
        if let Some(parameters) = parameters {
            problems.push(Problem::GatewayParametersUnsupported {
                reference: format!(
                    "{}/{} {}/{}",
                    if parameters.group.is_empty() {
                        "core"
                    } else {
                        &parameters.group
                    },
                    parameters.kind,
                    ns,
                    parameters.name
                ),
            });
            rejection = Some("InvalidParameters");
        }
        let (requested_addresses, unsupported_addresses) = requested_addresses(gw);
        if !unsupported_addresses.is_empty() {
            problems.extend(unsupported_addresses);
            rejection = rejection.or(Some("UnsupportedAddress"));
        }
        let (accepted, accepted_reason) = if let Some(reason) = rejection {
            // A rejected Gateway cannot contribute routes or certificates to
            // the shared proxy, even when its listeners validate on their own.
            for listener in &mut listeners {
                if listener.accepted {
                    listener.accepted = false;
                    listener.accepted_reason = "Invalid";
                }
                listener.programmed = false;
                listener.programmed_reason = "Invalid";
            }
            (false, reason)
        } else {
            certificates.extend(gateway_certificates);
            let accepted = listeners.iter().any(|l| l.accepted);
            let reason = if accepted && listeners.iter().all(|l| l.accepted) {
                "Accepted"
            } else {
                "ListenersNotValid"
            };
            (accepted, reason)
        };
        let programmed = listeners.iter().any(|l| l.programmed);
        gw_listeners.insert((ns.clone(), name.clone()), listeners);
        gateways.push(GatewayResult {
            namespace: ns,
            name,
            uid: crate::obj_uid(&gw.metadata),
            generation: gw.metadata.generation,
            accepted,
            accepted_reason,
            programmed,
            insecure_frontend_validation: frontend_tls.is_some_and(selects_insecure_fallback),
            problems,
            // Filled after route attachment, once attachedRoutes is known.
            listeners: Vec::new(),
            requested_addresses,
        });
    }

    // 3. HTTPRoutes and GRPCRoutes attached to our Gateways, oldest first
    // (`claim_order`, an HTTPRoute before a GRPCRoute of the same claim):
    // when two of different kinds share a listener and a hostname, the older
    // one is attached and the other is not, so it must be seen first.
    // `attached` counts, per listener, the routes bound to it
    // (`Gateway.status.listeners[].attachedRoutes`).
    let mut routes = Vec::new();
    let mut attached: BTreeMap<(String, String, String), i32> = BTreeMap::new();
    let mut attachments: BTreeMap<FrontendSource, Vec<String>> = BTreeMap::new();
    let mut default_certificate = Vec::new();
    let mut holds = ListenerHolds::new();
    // Every certificate is loaded by now, the Ingresses' included.
    let registered = registered_sni_names(certificates);
    // Gateway API breaks otherwise identical matches by oldest creation time,
    // then the alphabetical namespace/name, then the first rule in that route.
    // Keep this emission order through collision resolution: backend identity
    // (including a rejection backend) must never determine the winning route.
    enum Family<'a> {
        Http(&'a sozu_gw_gateway_api::HttpRoute),
        Grpc(&'a sozu_gw_gateway_api::GrpcRoute),
    }
    let mut family: Vec<Family> = inputs
        .http_routes
        .iter()
        .map(|route| Family::Http(route))
        .chain(inputs.grpc_routes.iter().map(|route| Family::Grpc(route)))
        .collect();
    family.sort_by_cached_key(|route| match route {
        Family::Http(route) => (claim_order(&route.metadata), RouteKind::HttpRoute),
        Family::Grpc(route) => (claim_order(&route.metadata), RouteKind::GrpcRoute),
    });
    for route in family {
        let result = match route {
            Family::Http(route) => {
                let rules = route.spec.rules.as_deref().unwrap_or_default();
                let view = HttpFamilyRoute {
                    kind: RouteKind::HttpRoute,
                    identity: meta_nn(&route.metadata.namespace, &route.metadata.name),
                    uid: crate::obj_uid(&route.metadata),
                    // `hostnames: []` specifies no hostname, exactly like an
                    // absent field: the Gateway API defines attachment for
                    // routes that "have not specified any hostnames", and the
                    // apiserver keeps an explicit empty array. Read once
                    // here, so the binding decision and the frontends every
                    // rule emits can never disagree on it.
                    hostnames: route.spec.hostnames.as_deref().filter(|h| !h.is_empty()),
                    parent_refs: route
                        .spec
                        .parent_refs
                        .iter()
                        .flatten()
                        .map(|p| ParentRefView {
                            group: p.group.clone(),
                            kind: p.kind.clone(),
                            name: p.name.clone(),
                            namespace: p.namespace.clone(),
                            port: p.port,
                            section_name: p.section_name.clone(),
                        })
                        .collect(),
                    rule_count: rules.len(),
                };
                attach_http_family_route(
                    &view,
                    index,
                    &gw_listeners,
                    &registered,
                    &mut attached,
                    &mut attachments,
                    &mut default_certificate,
                    &mut holds,
                    |matching, source, outcome| {
                        let before = frontends.len();
                        for (rule_index, rule) in rules.iter().enumerate() {
                            attach_rule(
                                inputs,
                                index,
                                clusters,
                                backends,
                                referenced,
                                frontends,
                                &view.identity.0,
                                matching,
                                rule_index,
                                rule,
                                source,
                                &cfg.sozu_request_headers,
                                &mut outcome.problems,
                                &mut outcome.resolved_refs,
                                &mut outcome.resolved_refs_reason,
                                &mut outcome.dropped_rules,
                            );
                        }
                        frontends.len() > before
                    },
                )
            }
            Family::Grpc(route) => {
                let rules = route.spec.rules.as_deref().unwrap_or_default();
                let view = HttpFamilyRoute {
                    kind: RouteKind::GrpcRoute,
                    identity: meta_nn(&route.metadata.namespace, &route.metadata.name),
                    uid: crate::obj_uid(&route.metadata),
                    // `hostnames: []` specifies no hostname, as on an
                    // HTTPRoute.
                    hostnames: route.spec.hostnames.as_deref().filter(|h| !h.is_empty()),
                    parent_refs: route
                        .spec
                        .parent_refs
                        .iter()
                        .flatten()
                        .map(|p| ParentRefView {
                            group: p.group.clone(),
                            kind: p.kind.clone(),
                            name: p.name.clone(),
                            namespace: p.namespace.clone(),
                            port: p.port,
                            section_name: p.section_name.clone(),
                        })
                        .collect(),
                    rule_count: rules.len(),
                };
                attach_http_family_route(
                    &view,
                    index,
                    &gw_listeners,
                    &registered,
                    &mut attached,
                    &mut attachments,
                    &mut default_certificate,
                    &mut holds,
                    |matching, source, outcome| {
                        let before = frontends.len();
                        for (rule_index, rule) in rules.iter().enumerate() {
                            grpc::attach_rule(
                                inputs,
                                index,
                                clusters,
                                backends,
                                referenced,
                                frontends,
                                &view.identity.0,
                                matching,
                                rule_index,
                                rule,
                                source,
                                &cfg.sozu_request_headers,
                                outcome,
                            );
                        }
                        grpc::settle_parent(frontends, before, rules, outcome);
                        frontends.len() > before
                    },
                )
            }
        };
        routes.extend(result);
    }

    // 4. TCPRoutes / UDPRoutes on the layer-4 listeners. Same Service→pod-IP
    // resolver, same Gateway admission rules; the port conflicts they can
    // create are settled inside, never left to the translator.
    let (l4_frontends, l4_carriers) = attach_l4_routes(
        inputs,
        index,
        clusters,
        backends,
        referenced,
        &gw_listeners,
        &mut routes,
        &mut attached,
    );

    // Assemble per-listener status now that attachedRoutes is known.
    for g in &mut gateways {
        let Some(listeners) = gw_listeners.get(&(g.namespace.clone(), g.name.clone())) else {
            continue;
        };
        g.listeners = listeners
            .iter()
            .map(|l| ListenerStatus {
                name: l.name.clone(),
                supported_kinds: l.supported_kinds.clone(),
                attached_routes: attached
                    .get(&(g.namespace.clone(), g.name.clone(), l.name.clone()))
                    .copied()
                    .unwrap_or(0),
                accepted: l.accepted,
                accepted_reason: l.accepted_reason,
                programmed: l.programmed,
                programmed_reason: l.programmed_reason,
                resolved_refs: l.resolved_refs,
                resolved_refs_reason: l.resolved_refs_reason,
            })
            .collect();
    }

    GatewayBuildResults {
        classes,
        gateways,
        routes,
        l4_frontends,
        l4_carriers,
        attachments,
        default_certificate,
    }
}

/// `(no creationTimestamp, creationTimestamp, namespace/name)`: the order the
/// Gateway API breaks ties between routes in, oldest first (an object the
/// apiserver never stamped last), then alphabetical.
fn claim_order(
    meta: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
) -> (
    bool,
    Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::Time>,
    String,
) {
    let (namespace, name) = meta_nn(&meta.namespace, &meta.name);
    (
        meta.creation_timestamp.is_none(),
        meta.creation_timestamp.clone(),
        format!("{namespace}/{name}"),
    )
}

/// One route of the HTTP family (HTTPRoute, GRPCRoute) as their shared
/// attachment reads it: which object, which hostnames, which parents. The
/// rules stay typed, and the caller attaches them
/// ([`attach_http_family_route`]).
struct HttpFamilyRoute<'a> {
    kind: RouteKind,
    /// `(namespace, name)`.
    identity: (String, String),
    uid: Option<String>,
    /// `None` for an absent list and an empty one alike.
    hostnames: Option<&'a [String]>,
    parent_refs: Vec<ParentRefView>,
    /// How many rules the route has: a parent whose every rule is dropped
    /// whole reads `Accepted: False`.
    rule_count: usize,
}

/// The HTTP-family names served on each Gateway listener so far, by
/// `(gateway namespace, gateway name, listener)` and route kind: what a route
/// of the other kind is arbitrated against ([`kind_conflict`]). A route holds
/// a listener's names as soon as one of its rules is programmed there, even
/// one it reads `Accepted: False` on for another rule.
type ListenerHolds = BTreeMap<(String, String, String), BTreeMap<RouteKind, KindHolds>>;

/// The hostnames the routes of one kind serve on one listener
/// ([`listener_hostnames`]), each with the oldest route holding it
/// (`Kind namespace/name`), indexed so that every lookup is a few map
/// searches: a tenant can attach as many hostnames as it likes, and a scan of
/// the other kind's names per name would make arbitration quadratic in them.
#[derive(Default)]
struct KindHolds {
    exact: BTreeMap<String, String>,
    /// The exact names, by what a one-label wildcard covering them would
    /// name after its `*.` (`example.com` for `a.example.com`).
    under: BTreeSet<(String, String)>,
    /// Wildcards, and `*` for a route and listener without hostnames.
    patterns: BTreeMap<String, String>,
}

impl KindHolds {
    fn hold(&mut self, hostname: String, route: &str) {
        if hostname.contains('*') {
            self.patterns
                .entry(hostname)
                .or_insert_with(|| route.to_string());
            return;
        }
        if let Some(parent) = wildcard_parent(&hostname) {
            self.under.insert((parent.to_string(), hostname.clone()));
        }
        self.exact
            .entry(hostname)
            .or_insert_with(|| route.to_string());
    }

    /// The name `hostname` shares with one of these in Sōzu, and the route
    /// holding it: what a scan of every held name, exact names first, would
    /// find first. Two hostnames served on one listener share a name in Sōzu
    /// when they are the same, when one is `*` (it shares the other), and
    /// when one is a wildcard covering the other, the covered name. Sōzu's
    /// `*.` covers exactly one label (#82), so this is not the Gateway API's
    /// intersection ([`host_intersection`], one or more labels): it is what
    /// Sōzu would merge the two kinds' rules on. Two different wildcards
    /// therefore never meet, and the names a wildcard and a name meet on are
    /// found by that label's parent ([`wildcard_parent`]).
    fn meets(&self, hostname: &str) -> Option<(String, &str)> {
        let pattern = |name: &str| {
            self.patterns
                .get(name)
                .map(|route| (hostname.to_string(), route.as_str()))
        };
        if hostname == "*" {
            return self
                .exact
                .iter()
                .chain(&self.patterns)
                .next()
                .map(|(held, route)| (held.clone(), route.as_str()));
        }
        if let Some(parent) = hostname.strip_prefix("*.") {
            let covered = self
                .under
                .range((parent.to_string(), String::new())..)
                .next()
                .filter(|(under, _)| under == parent)
                .and_then(|(_, name)| self.exact.get_key_value(name))
                .map(|(name, route)| (name.clone(), route.as_str()));
            return covered
                .or_else(|| pattern("*"))
                .or_else(|| pattern(hostname));
        }
        if let Some(route) = self.exact.get(hostname) {
            return Some((hostname.to_string(), route));
        }
        pattern("*").or_else(|| {
            let parent = wildcard_parent(hostname)?;
            pattern(&format!("*.{parent}"))
        })
    }
}

/// What a wildcard covering `hostname` in Sōzu names after its `*.`: all but
/// its first label, `None` when it has one. Sōzu's `*.` covers exactly one
/// label (#82), unlike a Gateway API wildcard ([`wildcard_covers`]).
fn wildcard_parent(hostname: &str) -> Option<&str> {
    hostname
        .split_once('.')
        .filter(|(label, _)| !label.is_empty())
        .map(|(_, parent)| parent)
}

/// Why a route of `kind`, serving `hosts` on `listener` of `gateway`, must
/// not be attached to that listener: an older route of the other HTTP-family
/// kind holds it for a hostname Sōzu would serve for both
/// ([`KindHolds::meets`]). It says nothing of the Gateway's other listeners:
/// the Gateway API states the conflict per listener, and a route one listener
/// accepts is attached. The GRPCRoute API forbids merging an HTTPRoute's
/// rules with a GRPCRoute's, which Sōzu would hold in one route table and
/// rank together, and lets an implementation accept the older of the two
/// instead (`creationTimestamp`, then `namespace/name`), which `holds` keeps
/// since routes attach oldest first. Kinds outside the pair never conflict.
fn kind_conflict(
    kind: RouteKind,
    gateway: (&str, &str),
    listener: &str,
    hosts: &[String],
    holds: &ListenerHolds,
) -> Option<Problem> {
    let other = match kind {
        RouteKind::HttpRoute => RouteKind::GrpcRoute,
        RouteKind::GrpcRoute => RouteKind::HttpRoute,
        RouteKind::TcpRoute | RouteKind::UdpRoute => return None,
    };
    let held = holds
        .get(&(
            gateway.0.to_string(),
            gateway.1.to_string(),
            listener.to_string(),
        ))?
        .get(&other)?;
    hosts
        .iter()
        .find_map(|hostname| held.meets(hostname))
        .map(|(hostname, winner)| Problem::RouteKindConflict {
            listener: listener.to_string(),
            hostname,
            winner: winner.to_string(),
        })
}

/// What attaching one route's rules to one parent leaves for its status.
struct ParentOutcome {
    problems: Vec<Problem>,
    resolved_refs: bool,
    /// The first `ResolvedRefs` failure across the rules (see [`fail_ref`]).
    resolved_refs_reason: &'static str,
    /// The rules, or matches, not programmed for what they ask for
    /// ([`RouteParentResult::dropped_rules`]).
    dropped_rules: Vec<DroppedRule>,
    /// Set when a rule leaves the parent nothing it may serve: none of the
    /// frontends its rules emitted is programmed, and every rule is listed
    /// as dropped ([`Problem::UnavailableMatchRefused`], `grpc::settle_parent`).
    refused: bool,
}

/// Bind one HTTP-family route to the listeners its parentRefs address, and
/// have `attach_rules` emit its rules' frontends on those that admit it, with
/// the names each serves there; it says whether it emitted any.
///
/// Returns the route's result, `None` when no parentRef names one of our
/// Gateways. `attached` counts the route once per listener it binds to, and
/// `attachments` records which, per parent ([`GatewayBuildResults::attachments`]);
/// `default_certificate` gathers the names no certificate covers
/// ([`GatewayBuildResults::default_certificate`]).
#[allow(clippy::too_many_arguments)]
fn attach_http_family_route(
    route: &HttpFamilyRoute,
    index: &Index,
    gw_listeners: &BTreeMap<(String, String), Vec<ListenerInfo>>,
    registered: &BTreeMap<SocketAddr, BTreeSet<String>>,
    attached: &mut BTreeMap<(String, String, String), i32>,
    attachments: &mut BTreeMap<FrontendSource, Vec<String>>,
    default_certificate: &mut Vec<DefaultCertificateNames>,
    holds: &mut ListenerHolds,
    mut attach_rules: impl FnMut(
        &[(&ListenerInfo, Vec<String>)],
        &FrontendSource,
        &mut ParentOutcome,
    ) -> bool,
) -> Option<RouteResult> {
    let (rns, rname) = &route.identity;
    let mut parents = Vec::new();

    for pref in &route.parent_refs {
        let is_gateway = pref.group.as_deref().unwrap_or(GW_GROUP) == GW_GROUP
            && pref.kind.as_deref().unwrap_or("Gateway") == "Gateway";
        if !is_gateway {
            continue;
        }
        let gw_ns = pref.namespace.clone().unwrap_or_else(|| rns.clone());
        let Some(listeners) = gw_listeners.get(&(gw_ns.clone(), pref.name.clone())) else {
            continue; // not one of our Gateways
        };
        // Listeners the parentRef addresses (by sectionName + port), then
        // narrowed to those that admit the route's namespace.
        let addressable: Vec<&ListenerInfo> = listeners
            .iter()
            .filter(|l| l.routable)
            .filter(|l| pref.section_name.as_ref().is_none_or(|sn| sn == &l.name))
            .filter(|l| pref.port.is_none_or(|p| p == l.port))
            .collect();
        // A non-accepted listener (port-mismatched) can never serve the
        // route, so it is no more of a binding target than one that
        // rejects the namespace: excluding it here keeps the route from
        // reading healthy — and from counting toward attachedRoutes —
        // on a listener that will not carry its traffic.
        let candidates: Vec<&ListenerInfo> = addressable
            .iter()
            .copied()
            .filter(|l| l.accepted)
            // A listener serves its protocol's route kinds, minus whatever
            // `allowedRoutes.kinds` filtered out. Failing here rather than
            // in `addressable` is what makes the reason right: the Gateway
            // API spells a kind refusal `NotAllowedByListeners`, and
            // `NoMatchingParent` means the parentRef addressed nothing.
            .filter(|l| l.admits_kind(route.kind))
            .filter(|l| l.allow_from.admits(rns, &gw_ns, index))
            .collect();

        let mut outcome = ParentOutcome {
            problems: Vec::new(),
            resolved_refs: true,
            resolved_refs_reason: "ResolvedRefs",
            dropped_rules: Vec::new(),
            refused: false,
        };
        // Of the admitting listeners, those whose hostname the route's
        // hostnames actually intersect, with the names served on each. A
        // route bound to a listener it shares no hostname with is attached
        // to nothing: it must not read Accepted, and must not count toward
        // that listener's attachedRoutes. Nor does a name an HTTPS listener
        // could serve only with Sōzu's default certificate attach the route
        // there: it is withheld and reported. The intersection depends only
        // on the route and the listener, never on a rule, so it is settled
        // once here.
        let mut any_withheld = false;
        let mut matching: Vec<(&ListenerInfo, Vec<String>)> = candidates
            .iter()
            .copied()
            .filter_map(|l| {
                let (served, withheld) = listener_hostnames(route.hostnames, l, registered);
                any_withheld |= !withheld.is_empty();
                // Each name once per listener already, so no search of
                // `problems`: a route can withhold its 16 names on every
                // listener of a Gateway.
                outcome
                    .problems
                    .extend(withheld.into_iter().map(|hostname| {
                        Problem::HostnameWithoutCertificate {
                            hostname,
                            listener: l.name.clone(),
                        }
                    }));
                (!served.is_empty()).then_some((l, served))
            })
            .collect();

        // An HTTP listener that would take this GRPCRoute but for cleartext
        // HTTP/2, when no listener of the parent carries it: said on the
        // route, so a route attached nowhere tells why. One the parent
        // carries elsewhere (over TLS, the chart's default) is not told: it
        // is served, and a listener not admitting a kind is no fault of the
        // route. Only a listener sharing a hostname with the route counts;
        // that includes one refused for asking for GRPCRoute alone
        // (`listener_kinds`), but no listener refused for anything else.
        if route.kind == RouteKind::GrpcRoute && matching.is_empty() {
            for l in addressable.iter().filter(|l| {
                (l.accepted || l.accepted_reason == "UnsupportedProtocol")
                    && l.grpc_needs_h2c
                    && l.allow_from.admits(rns, &gw_ns, index)
                    && !effective_hostnames(route.hostnames, l.hostname.as_deref()).is_empty()
            }) {
                outcome.problems.push(Problem::GrpcNeedsCleartextHttp2 {
                    listener: l.name.clone(),
                });
            }
        }
        // A listener an older route of the other kind holds is lost to this
        // route, and only that one: on the others it is attached, counted and
        // holds its hostnames as if the parentRef had named them alone.
        let mut any_conflict = false;
        matching.retain(|(l, hosts)| {
            match kind_conflict(route.kind, (&gw_ns, &pref.name), &l.name, hosts, holds) {
                Some(problem) => {
                    outcome.problems.push(problem);
                    any_conflict = true;
                    false
                }
                None => true,
            }
        });
        // Attribute this parent's frontends to the (route, parent) pair so a
        // route-key collision can be reported on its result.
        let source = FrontendSource::Route {
            kind: route.kind,
            namespace: rns.clone(),
            name: rname.clone(),
            gateway_namespace: gw_ns.clone(),
            gateway_name: pref.name.clone(),
            section_name: pref.section_name.clone(),
            port: pref.port,
        };
        // No addressable listener -> NoMatchingParent; addressable but none
        // admits this namespace -> NotAllowedByListeners; admitted but no
        // shared hostname -> NoMatchingListenerHostname; shared hostnames,
        // every one withheld for want of a certificate ->
        // HostnameWithoutCertificate, the cause: the hostnames do intersect,
        // and adding or removing a certificate must not read as a hostname
        // mismatch. (The Gateway API lets a controller raise `Accepted` with
        // reasons of its own.) Every listener that would serve the route held
        // by an older route of the other kind -> RouteKindConflict.
        let mut serves = false;
        let (accepted, accepted_reason) = if addressable.is_empty() {
            (false, "NoMatchingParent")
        } else if candidates.is_empty() {
            (false, "NotAllowedByListeners")
        } else if matching.is_empty() && any_conflict {
            (false, "RouteKindConflict")
        } else if matching.is_empty() && any_withheld {
            (false, "HostnameWithoutCertificate")
        } else if matching.is_empty() {
            (false, "NoMatchingListenerHostname")
        } else {
            serves = attach_rules(&matching, &source, &mut outcome);
            for (l, hosts) in &matching {
                let Some(bind) = l.bind else { continue };
                let hostnames = default_certificate_hostnames(l, hosts, registered);
                if !hostnames.is_empty() {
                    default_certificate.push(DefaultCertificateNames {
                        source: source.clone(),
                        listener: l.name.clone(),
                        bind,
                        hostnames,
                    });
                }
            }
            // The Gateway API accepts a route as soon as one of its rules
            // is implemented, and reports the rules it drops in
            // `PartiallyInvalid` (written from `dropped_rules`); only a
            // route left with no rule at all reads `Accepted: False`.
            // Rejecting the whole parent for one dropped rule told users
            // the rest was not served while it was, and took the route
            // out of its listeners' `attachedRoutes`. The exception is a
            // value this build does not know, and a `retry.backoff`: the
            // fields that can carry them ask for `Accepted: False` /
            // `UnsupportedValue` on the route, whatever its other rules
            // are, so the route reads rejected (`PartiallyInvalid` is
            // never written beside that) while its other rules stay
            // programmed, as before (`DroppedRule::rejects_route`).
            let wholly_dropped = outcome
                .dropped_rules
                .iter()
                .filter(|dropped| dropped.matches.is_none())
                .count();
            let rejected = outcome.dropped_rules.iter().any(DroppedRule::rejects_route);
            if rejected || (route.rule_count > 0 && wholly_dropped == route.rule_count) {
                (false, "UnsupportedValue")
            } else {
                (true, "Accepted")
            }
        };

        // An accepted route binds to each listener left (programmed or
        // not) — count it toward that listener's attachedRoutes, until
        // arbitrating the frontends takes `Accepted` away (`attachments`).
        // A route whose rules are served there holds its hostnames against a
        // newer route of the other kind, accepted or not, and keeps them
        // whatever arbitration does: a route rejected for one rule (a value
        // this build does not know) leaves its other rules programmed, which
        // a route of the other kind must not be merged with either.
        if accepted || serves {
            let holder = format!("{} {rns}/{rname}", route.kind.as_str());
            let mut counted = Vec::new();
            for (c, hosts) in &matching {
                let key = (gw_ns.clone(), pref.name.clone(), c.name.clone());
                if accepted {
                    *attached.entry(key.clone()).or_insert(0) += 1;
                    counted.push(c.name.clone());
                }
                let held = holds.entry(key).or_default().entry(route.kind).or_default();
                for hostname in hosts {
                    held.hold(hostname.clone(), &holder);
                }
            }
            if accepted {
                // The first of identical parentRefs, which the API forbids:
                // the one arbitration reports on.
                attachments.entry(source).or_insert(counted);
            }
        }

        parents.push(RouteParentResult {
            gateway_namespace: gw_ns,
            gateway_name: pref.name.clone(),
            section_name: pref.section_name.clone(),
            port: pref.port,
            accepted,
            accepted_reason,
            resolved_refs: outcome.resolved_refs,
            resolved_refs_reason: outcome.resolved_refs_reason,
            problems: outcome.problems,
            dropped_rules: outcome.dropped_rules,
        });
    }

    (!parents.is_empty()).then(|| RouteResult {
        kind: route.kind,
        namespace: rns.clone(),
        name: rname.clone(),
        uid: route.uid.clone(),
        parents,
    })
}

/// Load an HTTPS listener's `certificateRefs` (Terminate only). Returns whether
/// at least one certificate was loaded (so the listener can serve TLS).
#[allow(clippy::too_many_arguments)]
fn load_listener_certs(
    inputs: &Inputs,
    index: &Index,
    gateway_ns: &str,
    gateway_name: &str,
    listener: &sozu_gw_gateway_api::gateway::GatewayListeners,
    bind: SocketAddr,
    certificates: &mut Vec<ClaimedCert>,
    problems: &mut Vec<Problem>,
) -> (bool, &'static str) {
    let Some(tls) = &listener.tls else {
        problems.push(Problem::TlsEntryWithoutSecret);
        return (false, "InvalidCertificateRef");
    };
    if !matches!(tls.mode, None | Some(GatewayListenersTlsMode::Terminate)) {
        problems.push(Problem::UnsupportedTlsMode {
            mode: "Passthrough".to_string(),
        });
        return (false, "InvalidCertificateRef");
    }

    let names = listener
        .hostname
        .clone()
        .map(|h| vec![h])
        .unwrap_or_default();
    let mut loaded = false;
    let mut ref_not_permitted = false;
    for cref in tls.certificate_refs.iter().flatten() {
        let is_secret = cref.group.as_deref().unwrap_or("").is_empty()
            && cref.kind.as_deref().unwrap_or("Secret") == "Secret";
        if !is_secret {
            problems.push(Problem::InvalidCertificate {
                secret: cref.name.clone(),
                reason: "unsupported certificateRef kind".to_string(),
            });
            continue;
        }
        let secret_ns = cref
            .namespace
            .clone()
            .unwrap_or_else(|| gateway_ns.to_string());
        if secret_ns != gateway_ns
            && !reference_granted(
                inputs, &secret_ns, "", "Secret", &cref.name, gateway_ns, GW_GROUP, "Gateway",
            )
        {
            problems.push(Problem::BackendRefNotPermitted {
                reference: format!("Secret {secret_ns}/{}", cref.name),
            });
            ref_not_permitted = true;
            continue;
        }
        match index.secrets.get(&(secret_ns, cref.name.clone())) {
            None => problems.push(Problem::SecretNotFound {
                secret: cref.name.clone(),
            }),
            // Keep the listener's own bind: the same certificate may be
            // exposed at several addresses with different name overrides.
            // The Gateway claims the names, hostname or inferred alike; a
            // name an older object claims is settled after every object has
            // loaded (`arbitrate_certificate_names`), and the listener stays
            // programmed: its routes are served under that object's
            // certificate.
            Some(secret) => match extract_cert(secret, bind, names.clone()) {
                Ok(cert) => {
                    certificates.push(ClaimedCert {
                        cert,
                        secret: cref.name.clone(),
                        source: CertificateSource::Gateway {
                            namespace: gateway_ns.to_string(),
                            name: gateway_name.to_string(),
                            listener: listener.name.clone(),
                        },
                    });
                    loaded = true;
                }
                Err(reason) => problems.push(Problem::InvalidCertificate {
                    secret: cref.name.clone(),
                    reason,
                }),
            },
        }
    }
    let reason = if loaded {
        "ResolvedRefs"
    } else if ref_not_permitted {
        // A forbidden cross-namespace certificateRef is the listener's headline
        // failure (Gateway API ListenerReasonRefNotPermitted).
        "RefNotPermitted"
    } else {
        "InvalidCertificateRef"
    };
    (loaded, reason)
}

/// One `spec.tls.frontend` validation block, from `default` or a `perPort`
/// entry alike (kopium generates a type per position).
struct ClientValidation<'a> {
    refs: Vec<CaRef<'a>>,
    insecure_fallback: bool,
}

/// One `caCertificateRefs` entry.
struct CaRef<'a> {
    group: &'a str,
    kind: &'a str,
    name: &'a str,
    namespace: Option<&'a str>,
}

impl CaRef<'_> {
    /// `group/kind namespace/name`, the core group spelled `core`.
    fn describe(&self, gw_ns: &str) -> String {
        let group = if self.group.is_empty() {
            "core"
        } else {
            self.group
        };
        let ns = self.namespace.unwrap_or(gw_ns);
        format!("{group}/{} {ns}/{}", self.kind, self.name)
    }

    /// Why this reference is invalid on its face, as the listener
    /// `ResolvedRefs` reason the Gateway API names for it; `None` when it may
    /// resolve. The Gateway API's core support is a ConfigMap (`ca.crt`);
    /// anything else, a ClusterTrustBundle included, is a kind this build does
    /// not read. Whether the ConfigMap exists is not known here: `None` is
    /// never a resolved reference (`CACertificateRefNotResolved`).
    fn fault(&self, inputs: &Inputs, gw_ns: &str) -> Option<&'static str> {
        if !self.group.is_empty() || self.kind != "ConfigMap" {
            return Some("InvalidCACertificateKind");
        }
        let ns = self.namespace.unwrap_or(gw_ns);
        if ns != gw_ns
            && !reference_granted(
                inputs,
                ns,
                "",
                "ConfigMap",
                self.name,
                gw_ns,
                GW_GROUP,
                "Gateway",
            )
        {
            return Some("RefNotPermitted");
        }
        None
    }
}

/// The client-certificate validation `spec.tls.frontend` asks of the HTTPS
/// listeners on `port`: the `perPort` entry naming that port replaces
/// `default` whole, so one whose own `validation` is unset asks for none.
///
/// A mode this build does not know reads as `AllowValidOnly`, the one that
/// refuses: what a newer mode relaxes is unknown, what this one requires is not.
fn client_validation(frontend: &GatewayTlsFrontend, port: i32) -> Option<ClientValidation<'_>> {
    if let Some(entry) = frontend.per_port.iter().flatten().find(|p| p.port == port) {
        let validation = entry.tls.validation.as_ref()?;
        return Some(ClientValidation {
            refs: validation
                .ca_certificate_refs
                .iter()
                .map(|r| CaRef {
                    group: &r.group,
                    kind: &r.kind,
                    name: &r.name,
                    namespace: r.namespace.as_deref(),
                })
                .collect(),
            insecure_fallback: matches!(
                validation.mode,
                Some(PerPortValidationMode::AllowInsecureFallback)
            ),
        });
    }
    let validation = frontend.default.validation.as_ref()?;
    Some(ClientValidation {
        refs: validation
            .ca_certificate_refs
            .iter()
            .map(|r| CaRef {
                group: &r.group,
                kind: &r.kind,
                name: &r.name,
                namespace: r.namespace.as_deref(),
            })
            .collect(),
        insecure_fallback: matches!(
            validation.mode,
            Some(DefaultValidationMode::AllowInsecureFallback)
        ),
    })
}

/// Does `spec.tls.frontend` select `AllowInsecureFallback` anywhere, by
/// default or for a port? The Gateway API sets `InsecureFrontendValidationMode`
/// on such a Gateway, whatever listeners it has.
fn selects_insecure_fallback(frontend: &GatewayTlsFrontend) -> bool {
    let default = frontend
        .default
        .validation
        .as_ref()
        .is_some_and(|v| matches!(v.mode, Some(DefaultValidationMode::AllowInsecureFallback)));
    default
        || frontend.per_port.iter().flatten().any(|p| {
            p.tls.validation.as_ref().is_some_and(|v| {
                matches!(v.mode, Some(PerPortValidationMode::AllowInsecureFallback))
            })
        })
}

/// Refuse an HTTPS listener `spec.tls.frontend` covers with client-certificate
/// validation, in either mode, and say why.
///
/// Sōzu 2.3 validates client certificates per HTTPS listener — not per SNI
/// name, nor per Gateway — and the HTTPS listeners Gateways attach to are
/// static, outside the IR, the first one shared by every Gateway and Ingress
/// of the instance. So this build enforces no validation, and serving the
/// listener without it would approximate what its owner asked for:
///  - `AllowValidOnly` would admit the clients its owner shut out;
///  - `AllowInsecureFallback` asks for a client certificate and admits a
///    client whatever it presents. Served without the request, that is not the
///    handshake the mode describes, and Sōzu's `OPTIONAL` client
///    authentication cannot stand in for it: it refuses a certificate it
///    cannot verify, which this mode admits.
///
/// Both fail closed: `Accepted: False` / `UnsupportedValue`, its routes no
/// longer attach to it and its certificates are not loaded; the Gateway's
/// other listeners are served as before. The CA references fail
/// `ResolvedRefs`, never `True`: one invalid on its face with the reason the
/// Gateway API names (`InvalidCACertificateKind`, `RefNotPermitted`; when every
/// one is, the listener is refused `NoValidCACertificate` instead, as the API
/// requires), and a ConfigMap that may resolve with `CACertificateRefNotResolved`:
/// this controller validates no client certificate, so it never looks the
/// ConfigMap up, and never takes it for a valid one.
///
/// A listener already refused for its port or its hostname goes through here
/// too: its references are told all the same, and it keeps its own `Accepted`
/// reason but for `NoValidCACertificate`, which the API requires whatever else
/// refuses the listener.
fn refuse_client_validation(
    inputs: &Inputs,
    gw_ns: &str,
    l: &sozu_gw_gateway_api::gateway::GatewayListeners,
    validation: &ClientValidation<'_>,
    info: &mut ListenerInfo,
    problems: &mut Vec<Problem>,
) {
    let mut invalid_reason = None;
    let mut invalid = 0usize;
    for r in &validation.refs {
        let reference = r.describe(gw_ns);
        match r.fault(inputs, gw_ns) {
            Some(reason) => {
                invalid += 1;
                invalid_reason.get_or_insert(reason);
                problems.push(Problem::CACertificateRefInvalid {
                    listener: l.name.clone(),
                    reference,
                    reason,
                });
            }
            None => problems.push(Problem::CACertificateRefNotResolved {
                listener: l.name.clone(),
                reference,
            }),
        }
    }
    // The Gateway API's own reasons first: the one this build adds only says
    // a reference was not read.
    if !validation.refs.is_empty() {
        fail_ref(
            &mut info.resolved_refs,
            &mut info.resolved_refs_reason,
            invalid_reason.unwrap_or("CACertificateRefNotResolved"),
        );
    }
    problems.push(Problem::ClientCertificateValidationUnsupported {
        listener: l.name.clone(),
        port: l.port,
        insecure_fallback: validation.insecure_fallback,
    });
    // The CRD requires one reference at least; none at all leaves nothing to
    // validate against either. The Gateway API requires `NoValidCACertificate`
    // whatever else refuses the listener; the reason this build adds yields to
    // a refusal made before validation was looked at (its port, its hostname).
    if invalid == validation.refs.len() {
        problems.push(Problem::NoValidCACertificate {
            listener: l.name.clone(),
        });
        info.accepted_reason = "NoValidCACertificate";
    } else if info.accepted {
        info.accepted_reason = "UnsupportedValue";
    }
    info.accepted = false;
    info.programmed = false;
    info.programmed_reason = "Invalid";
}

/// Record a `ResolvedRefs` failure, keeping the first reason seen across a route's
/// rules (the Gateway API reports a single reason per parent).
fn fail_ref(resolved: &mut bool, reason: &mut &'static str, new_reason: &'static str) {
    if *resolved {
        *reason = new_reason;
    }
    *resolved = false;
}

/// The `ResolvedRefs` reason of a backendRef whose Service or port does not
/// resolve for `problem`. The Gateway API leaves an `ExternalName` Service to
/// each implementation, as a kind of backend it may not support.
fn unresolved_reason(problem: &Problem) -> &'static str {
    match problem {
        Problem::ExternalNameServiceUnsupported { .. } => "InvalidKind",
        _ => "BackendNotFound",
    }
}

/// Resolve one HTTPRoute rule into frontends on the candidate listeners.
#[allow(clippy::too_many_arguments)]
fn attach_rule(
    inputs: &Inputs,
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    frontends: &mut Vec<SourcedFrontend>,
    route_ns: &str,
    candidates: &[(&ListenerInfo, Vec<String>)],
    rule_index: usize,
    rule: &sozu_gw_gateway_api::httproute::HttpRouteRules,
    source: &FrontendSource,
    sozu_headers: &SozuRequestHeaders,
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
    dropped: &mut Vec<DroppedRule>,
) {
    // backendRefs: exactly one Service backend (Sōzu cannot weight-split).
    let refs: Vec<_> = rule.backend_refs.iter().flatten().collect();
    // Parse the route filters into IR filters (Phase 3). Unsupported filters /
    // sub-fields are reported and skipped, never silently mis-applied.
    let filter_problems = problems.len();
    // A backendRef's filters run "if and only if the request is being
    // forwarded to the backend defined here" (Gateway API v1.7.0,
    // `httproute_types.go:1896`). A rule's only backendRef is sent every
    // request the rule matches, so its filters apply to all of them, as a
    // frontend's do, after the rule's own: those process the request before
    // it is forwarded (`:146-148`). The filters of one backendRef among
    // several are refused below, with the split.
    let mut unreadable = false;
    let backend_ref_filters = match refs.as_slice() {
        [br] if br.filters.as_ref().is_some_and(|f| !f.is_empty()) => {
            match as_rule_filters(br.filters.as_deref().unwrap_or(&[])) {
                Some(filters) => Some((br.name.as_str(), filters)),
                None => {
                    problems.push(Problem::FilterUnsupported {
                        kind: format!(
                            "on backendRef {}, a filter this controller build cannot read as a \
                             rule filter",
                            shown_backend_ref(&br.name)
                        ),
                    });
                    unreadable = true;
                    None
                }
            }
        }
        _ => None,
    };
    let ParsedFilters {
        filters,
        unprogrammable,
        unknown_value,
    } = parse_filters(
        rule.filters.as_deref().unwrap_or(&[]),
        backend_ref_filters
            .as_ref()
            .map(|(name, filters)| (*name, filters.as_slice())),
        keeps_query_on_rewrite(rule),
        problems,
    );
    // `rule.retry` (v1.7.0). What Sōzu cannot do either takes the rule out,
    // where serving it would contradict the field, or is reported and dropped
    // like a timeout below (`retry_gaps`). A skipped rule reports only what
    // skipped it: "the rule routes without it" would be false of the rest.
    // A rule that forwards nothing (a redirect Sōzu answers before choosing
    // a backend, or no backendRef at all) never retries.
    let forwards = filters.redirect.is_none()
        && rule
            .backend_refs
            .as_ref()
            .is_some_and(|refs| !refs.is_empty());
    let gaps = rule
        .retry
        .as_ref()
        .map(|retry| retry_gaps(retry, forwards))
        .unwrap_or_default();

    // A filter we cannot honour takes the whole rule out: the alternative is
    // serving a response the author never asked for. The gap must show in the
    // status too, not only in the problem list, so the route never reads
    // fully valid while this rule is not programmed: `PartiallyInvalid` names
    // it, or `Accepted` turns `False` when no other rule is left. What
    // rejects the route whatever the rule's other refusals, a `backoff`
    // beside the filter included, is reported too. The rule's backendRefs
    // are still checked below, so that `ResolvedRefs` says what they resolve
    // to whatever happens to the filters ("In all cases", v1.7.0
    // `httproute_types.go:1855-1858`); nothing is programmed.
    let unprogrammable = unprogrammable || unreadable;
    let reported: Vec<Problem> = if unprogrammable {
        let reasons = problems[filter_problems..].to_vec();
        let rejecting = gaps.into_iter().filter(|gap| gap.rejects_route());
        drop_whole_rule(
            rule_index,
            rule,
            reasons
                .into_iter()
                .chain(rejecting.map(|gap| Problem::RetryUnsupported { gap }))
                .collect(),
            unknown_value,
            problems,
            dropped,
        );
        Vec::new()
    } else {
        let skip = gaps.iter().any(|gap| gap.skips_rule());
        let reported: Vec<Problem> = gaps
            .into_iter()
            .filter(|gap| !skip || gap.skips_rule())
            .map(|gap| Problem::RetryUnsupported { gap })
            .collect();
        if skip {
            drop_whole_rule(rule_index, rule, reported, false, problems, dropped);
            return;
        }
        reported
    };

    // Reduce the rule's matches to (path, method, header matches) triples. No
    // `matches` means "match everything" → prefix "/". Query matches are
    // skipped. Done before the backend is resolved, whose failures return
    // early: what a rule's matches ask for decides whether it is dropped,
    // so a refused match must count whether or not its Service exists yet,
    // or creating that Service would flip the route's `Accepted` and its
    // listeners' `attachedRoutes` without the route changing. A rule dropped
    // whole for its filters is listed once, its unknown match values
    // included (`drop_whole_rule`), so its matches are not reduced.
    let mut route_matches: Vec<RouteMatch> = Vec::new();
    match rule.matches.as_ref() {
        _ if unprogrammable => {}
        None => route_matches.push(RouteMatch::root()),
        Some(ms) if ms.is_empty() => route_matches.push(RouteMatch::root()),
        Some(ms) => {
            // A match dimension we cannot serve — a query match, a header
            // match or a regex Sōzu would refuse, or a value this build does
            // not know — skips *this match* and is reported, rather than
            // taking the whole route out or widening the match. Emitting the
            // frontend would fail the whole reconcile (translation is
            // all-or-nothing); dropping the match keeps the route's other
            // matches and rules programmable. The `Problem` surfaces as a
            // Warning Event on the route, and the match is listed in
            // `PartiallyInvalid` (an unknown value rejects the route
            // instead); a rule left with no match at all is a dropped rule.
            let mut refused_matches = Vec::new();
            let mut refusals = Vec::new();
            let mut unknown_value = false;
            for (match_index, m) in ms.iter().enumerate() {
                let problem = match reduce_match(m, sozu_headers) {
                    Ok(reduced) => {
                        route_matches.push(reduced);
                        continue;
                    }
                    Err(MatchRefusal::Unsupported(problem)) => problem,
                    Err(MatchRefusal::UnknownValue(problem)) => {
                        unknown_value = true;
                        problem
                    }
                };
                if !problems.contains(&problem) {
                    problems.push(problem.clone());
                }
                refused_matches.push(match_index);
                refusals.push(problem);
            }
            if !refused_matches.is_empty() {
                dropped.push(DroppedRule {
                    index: rule_index,
                    name: rule.name.clone(),
                    matches: (!route_matches.is_empty()).then_some(refused_matches),
                    problems: refusals,
                    unknown_value,
                });
            }
        }
    }

    // What the rule is served without is told only for a rule that is still
    // served: one whose every match was refused is a dropped rule, listed in
    // `PartiallyInvalid`, which "routes without it" would contradict.
    if !route_matches.is_empty() {
        for problem in reported {
            if !problems.contains(&problem) {
                problems.push(problem);
            }
        }

        // `rule.timeouts` has no Sōzu equivalent. RequestMirror precedent: the
        // unsupported piece is reported and dropped — the rule still routes,
        // just without the timeout, and the gap is visible instead of silent.
        if rule
            .timeouts
            .as_ref()
            .is_some_and(|t| t.request.is_some() || t.backend_request.is_some())
        {
            problems.push(Problem::TimeoutsUnsupported);
        }
    }

    // Resolve the backend. A redirect-only rule has no backendRefs (the Gateway
    // API even forbids combining RequestRedirect with backendRefs), so it yields
    // a frontend with no cluster; otherwise exactly one Service backendRef is
    // required (Sōzu cannot weight-split across clusters). Every refusal
    // below, a weighted split and a single `weight: 0` included, is reported
    // in `ResolvedRefs` only, never as a dropped rule: the Gateway API keeps
    // a rule with invalid backends (answering `500`) and the route accepted.
    // A redirect on that backendRef keeps its cluster: Sōzu answers a
    // frontend's redirect before it looks at the cluster, the shape every
    // redirect case of the `rewrite_redirect_probe` record carries.
    let cluster_id: Option<String> = if refs.is_empty() {
        if filters.redirect.is_some() || unprogrammable {
            None
        } else {
            problems.push(Problem::NoReadyEndpoints {
                service: "<none>".to_string(),
            });
            fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
            return;
        }
    } else {
        let refs: Vec<BackendRefView> = refs
            .iter()
            .map(|br| BackendRefView {
                group: br.group.clone(),
                kind: br.kind.clone(),
                name: br.name.clone(),
                namespace: br.namespace.clone(),
                port: br.port,
                weight: br.weight,
                has_filters: br.filters.as_ref().is_some_and(|f| !f.is_empty()),
            })
            .collect();
        // A rule refused for its filters programs nothing, so its Service
        // gets no cluster: the backendRef is only looked up, for the status,
        // and recorded nowhere, since nothing of the rule reads its pods.
        if unprogrammable {
            rule_backend_servable(
                inputs,
                index,
                &mut BTreeSet::new(),
                RouteKind::HttpRoute,
                route_ns,
                &refs,
                problems,
                resolved_refs,
                resolved_refs_reason,
            );
            return;
        }
        let Some(cluster_id) = resolve_rule_backend(
            inputs,
            index,
            clusters,
            backends,
            referenced,
            RouteKind::HttpRoute,
            route_ns,
            &refs,
            problems,
            resolved_refs,
            resolved_refs_reason,
        ) else {
            return;
        };
        Some(cluster_id)
    };
    // A refused rule with no backendRef, a redirect rule: nothing to check.
    if unprogrammable {
        return;
    }

    emit_frontends(
        frontends,
        candidates,
        &route_matches,
        cluster_id.as_deref(),
        None,
        &filters,
        source,
        problems,
    );
}

/// The Service port the one `backendRef` of an HTTP-family rule names, once
/// [`check_rule_backend`] admits it.
struct RuleBackend<'r> {
    namespace: String,
    name: &'r str,
    port_ref: PortRef,
}

/// What [`resolve_rule_backend`] refuses before it reads the Service: more
/// than one backendRef, another kind than a Service, a `weight: 0` drain, a
/// cross-namespace reference no ReferenceGrant allows, no port. `None` when
/// it refuses, with the reason reported and `ResolvedRefs` failed.
///
/// Sōzu routes a frontend to one cluster and picks a backend per connection,
/// so a weighted split across several refs cannot be expressed, nor a single
/// `weight: 0` drain; a GRPCRoute is refused both exactly as an HTTPRoute is.
/// Every refusal here is reported in `ResolvedRefs` only, never as a dropped
/// rule: the Gateway API keeps a rule with invalid backends (an HTTPRoute
/// answering `500`, a GRPCRoute `UNAVAILABLE`) and the route accepted.
fn check_rule_backend<'r>(
    inputs: &Inputs,
    kind: RouteKind,
    route_ns: &str,
    refs: &'r [BackendRefView],
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) -> Option<RuleBackend<'r>> {
    if refs.len() > 1 {
        // The filters of one backendRef among several run only on the
        // requests forwarded to it, and Sōzu's live on the frontend, which
        // runs them on every request it matches whichever backend serves it.
        // Reported on their own, so that a rule with them stays refused
        // should several backendRefs ever be served.
        for br in refs.iter().filter(|br| br.has_filters) {
            problems.push(Problem::FilterUnsupported {
                kind: format!(
                    "on backendRef {}, filters of one backendRef among several (Sōzu applies a \
                     frontend's filters to every request it forwards, whichever backend serves \
                     it)",
                    shown_backend_ref(&br.name)
                ),
            });
        }
        problems.push(Problem::WeightedBackendsUnsupported);
        fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
        return None;
    }
    let br = refs.first()?;
    let is_service = br.group.as_deref().unwrap_or("").is_empty()
        && br.kind.as_deref().unwrap_or("Service") == "Service";
    if !is_service {
        problems.push(Problem::NonServiceBackend);
        fail_ref(resolved_refs, resolved_refs_reason, "InvalidKind");
        return None;
    }
    // A single backendRef with `weight: 0` (the standard drain pattern)
    // must receive NO traffic; with every weight zero the spec calls for
    // a 500 on matching requests. Sōzu can neither weight nor synthesize
    // that 500, so fail closed — report and skip the rule — instead of
    // serving the drained backend 100% of the traffic. Any positive
    // weight on a single ref *is* 100% and keeps working. Like every
    // other skipped rule, the skip must show in the status, not only in
    // the problem list: downgrade ResolvedRefs the same way the
    // weighted-split path does, so the route never reads fully healthy
    // while nothing is programmed.
    if br.weight == Some(0) {
        problems.push(Problem::ZeroWeightBackendUnsupported {
            service: br.name.clone(),
        });
        fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
        return None;
    }
    let backend_ns = br.namespace.clone().unwrap_or_else(|| route_ns.to_string());
    if backend_ns != route_ns
        && !reference_granted(
            inputs,
            &backend_ns,
            "",
            "Service",
            &br.name,
            route_ns,
            GW_GROUP,
            kind.as_str(),
        )
    {
        problems.push(Problem::BackendRefNotPermitted {
            reference: format!("Service {backend_ns}/{}", br.name),
        });
        fail_ref(resolved_refs, resolved_refs_reason, "RefNotPermitted");
        return None;
    }
    let Some(port) = br.port else {
        problems.push(Problem::ServicePortNotFound {
            service: br.name.clone(),
            port: "<unspecified>".to_string(),
        });
        fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
        return None;
    };
    Some(RuleBackend {
        namespace: backend_ns,
        name: &br.name,
        // The TCP entry when the Service also exposes this number over UDP:
        // an HTTP route reaches its backend over TCP.
        port_ref: PortRef::HttpNumber(port),
    })
}

/// The one Service `backendRef` of an HTTP-family rule, resolved to the id of
/// the cluster it routes to, with its pods as backends — `None` when it
/// cannot be ([`check_rule_backend`], or no such Service port), with the
/// reason reported and `ResolvedRefs` failed. A Service port without a ready
/// pod still resolves, reported ([`Problem::NoReadyEndpoints`]).
#[allow(clippy::too_many_arguments)]
fn resolve_rule_backend(
    inputs: &Inputs,
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    kind: RouteKind,
    route_ns: &str,
    refs: &[BackendRefView],
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) -> Option<String> {
    let RuleBackend {
        namespace: backend_ns,
        name,
        port_ref,
    } = check_rule_backend(
        inputs,
        kind,
        route_ns,
        refs,
        problems,
        resolved_refs,
        resolved_refs_reason,
    )?;
    // Read here and not in `add_service_route`, which TCPRoute/UDPRoute
    // share: a layer-4 route to a TLS port is passthrough.
    let protocol = HttpBackendProtocol::of(index, &backend_ns, name, &port_ref);
    // A GRPCRoute speaks HTTP/2 to its backend whatever the port declares
    // (`grpc::cluster_variant`), on a cluster of its own when the port's
    // clusters speak HTTP/1.1.
    let variant = match kind {
        RouteKind::GrpcRoute => grpc::cluster_variant(&protocol),
        _ => None,
    };
    match add_service_route_as(
        index,
        clusters,
        backends,
        referenced,
        &backend_ns,
        name,
        &port_ref,
        variant,
        problems,
    ) {
        Err(problem) => {
            fail_ref(
                resolved_refs,
                resolved_refs_reason,
                unresolved_reason(&problem),
            );
            problems.push(problem);
            None
        }
        Ok((cid, has_endpoints)) => {
            if variant.is_some() {
                // Only GRPCRoutes reach a variant cluster, and all of them
                // speak HTTP/2 to it.
                if let Some(cluster) = clusters.get_mut(&cid) {
                    cluster.http2 = true;
                }
            } else {
                protocol.configure(clusters, &cid);
            }
            // GEP-1911: a backend the route cannot speak the declared
            // protocol to reads `ResolvedRefs: False` /
            // `UnsupportedProtocol`. Unlike every other refused backend but
            // the one below, the rule stays programmed, as it was before
            // this check existed: dropping its match would let another rule
            // answer its requests (`HttpBackendProtocol::Unsupported`).
            if let Some(problem) = protocol_problem(kind, &protocol, name) {
                if !problems.contains(&problem) {
                    problems.push(problem);
                }
                fail_ref(resolved_refs, resolved_refs_reason, "UnsupportedProtocol");
            }
            // Kept programmed too, as it was when it read as a Service
            // without a ready pod: Sōzu answers `503`.
            if let Some(problem) = crate::external_name_problem(index, &backend_ns, name) {
                fail_ref(
                    resolved_refs,
                    resolved_refs_reason,
                    unresolved_reason(&problem),
                );
                problems.push(problem);
            } else if !has_endpoints {
                problems.push(Problem::NoReadyEndpoints {
                    service: name.to_string(),
                });
            }
            Some(cid)
        }
    }
}

/// What a route of `kind` is told of a backend port declaring a protocol it
/// cannot speak ([`HttpBackendProtocol::problem`]): a GRPCRoute speaks HTTP/2
/// to it whatever it declares, and is told so.
fn protocol_problem(
    kind: RouteKind,
    protocol: &HttpBackendProtocol,
    service: &str,
) -> Option<Problem> {
    match kind {
        RouteKind::GrpcRoute => protocol.grpc_problem(service),
        _ => protocol.problem(service),
    }
}

/// Whether [`resolve_rule_backend`] would resolve the backendRefs to a
/// cluster, reported as it reports it when it would not, without reading the
/// pods behind the Service port or declaring anything: a rule that reaches
/// no backend, whatever this says, must cost no more than the reference and
/// the Service it names. A Service port counts whether or not a pod is ready
/// behind it, as it does there; a protocol the route cannot speak to it is
/// reported as it is there, and still counts.
#[allow(clippy::too_many_arguments)]
fn rule_backend_servable(
    inputs: &Inputs,
    index: &Index,
    referenced: &mut BTreeSet<String>,
    kind: RouteKind,
    route_ns: &str,
    refs: &[BackendRefView],
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) -> bool {
    let Some(RuleBackend {
        namespace,
        name,
        port_ref,
    }) = check_rule_backend(
        inputs,
        kind,
        route_ns,
        refs,
        problems,
        resolved_refs,
        resolved_refs_reason,
    )
    else {
        return false;
    };
    // Where `add_service_route_as` records it: before the Service is read.
    referenced.insert(format!("{namespace}/{name}"));
    // All that `add_service_route_as` refuses: no such Service, no such
    // port. Past it, the pods are read and nothing more is refused.
    match crate::service_port(index, &namespace, name, &port_ref) {
        Ok(_) => {
            let protocol = HttpBackendProtocol::of(index, &namespace, name, &port_ref);
            if let Some(problem) = protocol_problem(kind, &protocol, name) {
                if !problems.contains(&problem) {
                    problems.push(problem);
                }
                fail_ref(resolved_refs, resolved_refs_reason, "UnsupportedProtocol");
            }
            if let Some(problem) = crate::external_name_problem(index, &namespace, name) {
                fail_ref(
                    resolved_refs,
                    resolved_refs_reason,
                    unresolved_reason(&problem),
                );
                problems.push(problem);
            }
            true
        }
        Err(problem) => {
            fail_ref(
                resolved_refs,
                resolved_refs_reason,
                unresolved_reason(&problem),
            );
            problems.push(problem);
            false
        }
    }
}

/// One match of an HTTP-family rule, compiled.
struct RouteMatch {
    path: ir::PathMatch,
    method: Option<String>,
    headers: Vec<ir::HeaderMatch>,
    /// The GRPCRoute method match it compiles; `None` on an HTTPRoute.
    grpc: Option<grpc::MethodShape>,
}

impl RouteMatch {
    /// An HTTPRoute rule without matches: every request.
    fn root() -> Self {
        RouteMatch {
            path: ir::PathMatch::Prefix("/".to_string()),
            method: None,
            headers: vec![],
            grpc: None,
        }
    }
}

/// Emit one frontend per (match, programmed candidate listener, hostname
/// served there) of an HTTP-family rule. A hostname Sōzu cannot parse is
/// reported and left out; the rest of the rule still programs. `unavailable`
/// is why a GRPCRoute rule is answered `UNAVAILABLE`
/// ([`SourcedFrontend::unavailable`]).
#[allow(clippy::too_many_arguments)]
fn emit_frontends(
    frontends: &mut Vec<SourcedFrontend>,
    candidates: &[(&ListenerInfo, Vec<String>)],
    route_matches: &[RouteMatch],
    cluster_id: Option<&str>,
    unavailable: Option<&'static str>,
    filters: &ir::FrontendFilters,
    source: &FrontendSource,
    problems: &mut Vec<Problem>,
) {
    for RouteMatch {
        path,
        method,
        headers: header_matches,
        grpc,
    } in route_matches
    {
        for (l, hosts) in candidates {
            // A bound-but-unprogrammed listener (e.g. a cert-less HTTPS listener)
            // counts toward attachedRoutes but carries no frontend.
            if !l.programmed {
                continue;
            }
            let (Some(bind), Some(protocol), Ok(port)) =
                (l.bind, l.protocol, u16::try_from(l.port))
            else {
                // unreachable: a programmed listener resolved its bind and
                // protocol from the exposure entry its port matched
                continue;
            };
            let tls = protocol == ListenerProtocol::Https;
            let listener_filters = filters_on_listener(filters, tls, port);
            for hostname in hosts {
                // Checked on the name actually emitted, not on the route's
                // spelling: the intersection with a wildcard listener can be
                // the listener's narrower name, which may parse when the
                // route's wildcard does not (see `admit_hostname`).
                if let Err(problem) = crate::admit_hostname(hostname) {
                    if !problems.contains(&problem) {
                        problems.push(problem);
                    }
                    continue;
                }
                frontends.push(SourcedFrontend {
                    frontend: ir::Frontend {
                        hostname: hostname.clone(),
                        path: path.clone(),
                        method: method.clone(),
                        cluster_id: cluster_id.map(str::to_string),
                        tls,
                        filters: listener_filters.clone(),
                        listener: bind,
                        header_matches: header_matches.clone(),
                        // The Gateway API matches a path, never its query.
                        path_only: crate::path_only(path, true),
                    },
                    source: source.clone(),
                    grpc: grpc.clone(),
                    unavailable,
                });
            }
        }
    }
}

/// Record `rule` as dropped whole, for `reasons` (each also among
/// `problems`, once, for the Warning Events). A value this build does not
/// know in one of the rule's matches still rejects the route, whatever else
/// took the rule out, so it is looked for, and reported, here too.
fn drop_whole_rule(
    rule_index: usize,
    rule: &HttpRouteRules,
    reasons: Vec<Problem>,
    unknown_value: bool,
    problems: &mut Vec<Problem>,
    dropped: &mut Vec<DroppedRule>,
) {
    record_whole_drop(
        rule_index,
        rule.name.clone(),
        reasons,
        unknown_value,
        rule.matches
            .iter()
            .flatten()
            .filter_map(unknown_match_value),
        problems,
        dropped,
    );
}

/// Record the rule at `rule_index` as dropped whole, for `reasons`, whatever
/// its route kind: `unknown_in_matches` are the values this build does not
/// know in its matches, each also a reason, any of which rejects the route.
/// Every reason goes among `problems` too, once, for the Warning Events.
fn record_whole_drop(
    rule_index: usize,
    name: Option<String>,
    mut reasons: Vec<Problem>,
    mut unknown_value: bool,
    unknown_in_matches: impl IntoIterator<Item = Problem>,
    problems: &mut Vec<Problem>,
    dropped: &mut Vec<DroppedRule>,
) {
    for problem in unknown_in_matches {
        unknown_value = true;
        if !reasons.contains(&problem) {
            reasons.push(problem);
        }
    }
    for problem in &reasons {
        if !problems.contains(problem) {
            problems.push(problem.clone());
        }
    }
    dropped.push(DroppedRule {
        index: rule_index,
        name,
        matches: None,
        problems: reasons,
        unknown_value,
    });
}

/// Why an HTTPRoute match is not programmed.
enum MatchRefusal {
    /// It asks for what Sōzu cannot serve (or the builder will not).
    Unsupported(Problem),
    /// It carries a value this build does not know ([`unknown_match_value`]),
    /// which also rejects the route ([`DroppedRule::unknown_value`]).
    UnknownValue(Problem),
}

/// An HTTPRoute match as the (path, method, header matches) one frontend per
/// listener and hostname is built from, or why it is not programmed. A value
/// this build does not know is looked for first, so the reason given for the
/// route's rejection names it whatever else the match asks for.
fn reduce_match(
    m: &HttpRouteRulesMatches,
    sozu_headers: &SozuRequestHeaders,
) -> Result<RouteMatch, MatchRefusal> {
    if let Some(problem) = unknown_match_value(m) {
        return Err(MatchRefusal::UnknownValue(problem));
    }
    if m.query_params.as_ref().is_some_and(|q| !q.is_empty()) {
        return Err(MatchRefusal::Unsupported(Problem::QueryMatchUnsupported));
    }
    let headers = header_matches(
        &HeaderMatchSpec::http(m.headers.as_deref().unwrap_or(&[])),
        sozu_headers,
    )
    .map_err(MatchRefusal::Unsupported)?;
    let path = path_match(m.path.as_ref()).map_err(MatchRefusal::Unsupported)?;
    Ok(RouteMatch {
        path,
        method: m.method.as_ref().and_then(method_string),
        headers,
        grpc: None,
    })
}

/// The first value of `m` this build's generated types do not know, as the
/// problem that reports it: a path match `type` (it would otherwise be read
/// as `PathPrefix`, widening the match), a `method` (sent as the word
/// `Unknown`), a header match `type` or a query match `type`. The Gateway API
/// asks for `Accepted: False` / `UnsupportedValue` on the route for each, and
/// the match is never guessed at. A header or query entry the API says to
/// ignore ([`effective_headers`], [`effective_query_params`]) is not looked
/// at: its type is ignored with it.
fn unknown_match_value(m: &HttpRouteRulesMatches) -> Option<Problem> {
    if matches!(
        m.path.as_ref().and_then(|p| p.r#type.as_ref()),
        Some(HttpRouteRulesMatchesPathType::Unknown)
    ) {
        return Some(Problem::UnknownMatchValue { field: "path.type" });
    }
    if matches!(m.method, Some(HttpRouteRulesMatchesMethod::Unknown)) {
        return Some(Problem::UnknownMatchValue { field: "method" });
    }
    if let Some(problem) =
        unknown_header_type(&HeaderMatchSpec::http(m.headers.as_deref().unwrap_or(&[])))
    {
        return Some(problem);
    }
    if effective_query_params(m.query_params.as_deref().unwrap_or(&[])).any(|q| {
        matches!(
            q.r#type,
            Some(HttpRouteRulesMatchesQueryParamsType::Unknown)
        )
    }) {
        return Some(Problem::UnknownMatchValue {
            field: "queryParams[].type",
        });
    }
    None
}

/// The header entries of a match that count. Names are case-insensitive, and
/// of several entries naming one header the API says only the first MUST be
/// considered and the later ones MUST be ignored, whatever they ask for — on
/// an HTTPRoute and on a GRPCRoute alike.
fn effective_headers<'s, 'a>(
    headers: &'s [HeaderMatchSpec<'a>],
) -> impl Iterator<Item = &'s HeaderMatchSpec<'a>> {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    headers
        .iter()
        .filter(move |header| seen.insert(header.name.to_ascii_lowercase()))
}

/// The query param entries of a match that count: the API matches a name
/// exactly, and only the first of several entries naming it MUST be
/// considered, the later ones ignored.
fn effective_query_params(
    params: &[HttpRouteRulesMatchesQueryParams],
) -> impl Iterator<Item = &HttpRouteRulesMatchesQueryParams> {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    params
        .iter()
        .filter(move |param| seen.insert(param.name.as_str()))
}

/// The refusal of the first header match counted ([`effective_headers`])
/// whose `type` this build does not know: entries the API says to ignore are
/// ignored before their type is looked at.
fn unknown_header_type(headers: &[HeaderMatchSpec]) -> Option<Problem> {
    effective_headers(headers)
        .find(|h| matches!(h.r#type, HeaderMatchType::Unknown))
        .map(|h| unknown_header_match_type(h.name))
}

/// The refusal of a header match whose `type` this build does not know.
fn unknown_header_match_type(header: &str) -> Problem {
    Problem::HeaderMatchRefused {
        header: header.to_string(),
        reason: "the match type is not supported (Exact and RegularExpression are)".to_string(),
    }
}

/// Map an HTTPRoute path match to an IR path match. `Err` is a regex Sōzu
/// would refuse; the caller skips the rule.
fn path_match(path: Option<&HttpRouteRulesMatchesPath>) -> Result<ir::PathMatch, Problem> {
    admit_path(unadmitted_path_match(path))
}

/// [`path_match`] before Sōzu's compilation is checked.
fn unadmitted_path_match(path: Option<&HttpRouteRulesMatchesPath>) -> ir::PathMatch {
    let Some(path) = path else {
        return ir::PathMatch::Prefix("/".to_string());
    };
    let value = path
        .value
        .clone()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "/".to_string());
    match path.r#type {
        Some(HttpRouteRulesMatchesPathType::Exact) => ir::PathMatch::Exact(value),
        Some(HttpRouteRulesMatchesPathType::RegularExpression) => ir::PathMatch::Regex(value),
        // PathPrefix (the default) or unset. An unknown type never gets this
        // far as a programmed match: `unknown_match_value` refuses it first.
        Some(
            HttpRouteRulesMatchesPathType::PathPrefix | HttpRouteRulesMatchesPathType::Unknown,
        )
        | None => ir::PathMatch::Prefix(crate::canonical_prefix(&value)),
    }
}

/// Whether Sōzu keeps the request's query on a path the rule rewrites:
/// whether every match of `rule` that can be programmed (a query match never
/// is, nor one with a value this build does not know) compiles to a
/// path-only rule. Sōzu appends the original query to a rewritten path only
/// on a `REGEX_PATH` rule (2.3.4, measured on 2.3.6,
/// `docs/probes/regex-path_sozu-2.3.6_2026-11-23.txt`), and the root `/` is
/// its own `Prefix "/"`, on which a literal `rewrite_path` drops the query
/// (PROTOCOL.md §13). A rule with no match matches the root.
fn keeps_query_on_rewrite(rule: &HttpRouteRules) -> bool {
    match rule.matches.as_deref() {
        None | Some([]) => false,
        Some(matches) => matches
            .iter()
            .filter(|m| m.query_params.as_ref().is_none_or(|q| q.is_empty()))
            .filter(|m| unknown_match_value(m).is_none())
            .all(|m| crate::path_only(&unadmitted_path_match(m.path.as_ref()), true)),
    }
}

/// What of an HTTPRoute rule's `retry` Sōzu cannot honour, per field
/// ([`RetryGap`]; nothing for a field that is unset).
///
/// Sōzu retries on every route, the same way whatever the route says: at
/// once, a failed backend connection only, within a budget the controller
/// does not set (`max_connection_attempts`, not wired per cluster). So:
/// - `backoff` cannot be honoured, and the Gateway API spells out the answer
///   for an implementation that retries with no backoff: `Accepted: False` /
///   `UnsupportedValue` on the route whenever the field is set, its other
///   rules valid or not ([`RetryGap::rejects_route`]); the rule is skipped;
/// - `attempts: 0` MUST disable retries, and Sōzu would still retry: serving
///   the rule would do the very thing its author ruled out (including
///   re-sending an idempotent request the backend may have processed), so the
///   rule is skipped like one with a filter that cannot be honoured, a
///   dropped rule (`PartiallyInvalid` while another rule is served);
/// - `codes` asks for retries Sōzu never makes, and `attempts` of one or more
///   for a budget it does not read: the rule is served as it would be without
///   them, which is no worse than no `retry` at all, and the gap is reported.
///   Refusing these would drop a route's traffic for a resilience setting:
///   the CRD defaults `attempts` to 1, so every `retry` carries one.
///
/// An unset `attempts` reports nothing. The v1.7.0 CRD defaults it, so it is
/// unset only under the experimental channel's v1.2 to v1.6 CRDs, which leave
/// the number of retries to the implementation: Sōzu's own budget is that.
///
/// A rule that does not `forward` (a `RequestRedirect`, which Sōzu answers
/// before it picks a cluster, or no backendRef) sends nothing to a backend,
/// so it makes no retry whatever `attempts` and `codes` say: they are met as
/// written, `attempts: 0` included, and only `backoff` is left, whose status
/// the Gateway API requires whenever the field is set.
fn retry_gaps(retry: &HttpRouteRulesRetry, forwards: bool) -> Vec<RetryGap> {
    let mut gaps = Vec::new();
    if retry.backoff.is_some() {
        gaps.push(RetryGap::Backoff);
    }
    if !forwards {
        return gaps;
    }
    if let Some(attempts) = retry.attempts.filter(|attempts| *attempts < 1) {
        gaps.push(RetryGap::Disabled { attempts });
    }
    if retry.codes.as_ref().is_some_and(|codes| !codes.is_empty()) {
        gaps.push(RetryGap::Codes);
    }
    if let Some(attempts) = retry.attempts.filter(|attempts| *attempts >= 1) {
        gaps.push(RetryGap::Attempts { attempts });
    }
    gaps
}

/// One header condition of an HTTPRoute or GRPCRoute match, as
/// [`header_matches`] reads it: the two kinds spell it with types of their
/// own, and mean the same by it.
struct HeaderMatchSpec<'a> {
    name: &'a str,
    r#type: HeaderMatchType,
    value: &'a str,
}

impl<'a> HeaderMatchSpec<'a> {
    /// An HTTPRoute match's `headers`.
    fn http(headers: &'a [HttpRouteRulesMatchesHeaders]) -> Vec<Self> {
        headers
            .iter()
            .map(|h| HeaderMatchSpec {
                name: &h.name,
                r#type: match h.r#type {
                    None | Some(HttpRouteRulesMatchesHeadersType::Exact) => HeaderMatchType::Exact,
                    Some(HttpRouteRulesMatchesHeadersType::RegularExpression) => {
                        HeaderMatchType::RegularExpression
                    }
                    Some(HttpRouteRulesMatchesHeadersType::Unknown) => HeaderMatchType::Unknown,
                },
                value: &h.value,
            })
            .collect()
    }
}

/// A header match's `type`; unset is `Exact`.
enum HeaderMatchType {
    Exact,
    RegularExpression,
    /// A member the generated types do not name.
    Unknown,
}

/// Map an HTTPRoute match's `headers` onto Sōzu header predicates
/// ([`ir::HeaderMatch`], canonical order), or refuse the whole match with the
/// [`Problem::HeaderMatchRefused`] that says why.
///
/// `Exact` (the default) maps to Sōzu's `exact` and `RegularExpression` to its
/// `regex`; measured on 2.3.2, one predicate then means what one Gateway API
/// header match means (case-insensitive name, byte-equal or whole-value regex,
/// first occurrence, a missing header never matches). Entries naming one
/// header in different cases count once, the first ([`effective_headers`]):
/// the API says later ones MUST be ignored.
///
/// Refused, so the match is skipped and reported rather than programmed:
/// - what Sōzu itself refuses, with Sōzu's own check
///   (`sozu_command_lib::config::validate_header_predicate`, which the main
///   process runs before accepting a frontend): a name that is not a token,
///   `Host` and `Cookie`, an exact value carrying a control byte. Programmed,
///   it would fail every reconcile of the shared instance;
/// - a regex Sōzu cannot compile, by the calls it makes
///   ([`crate::sozu_regex_refusal`]);
/// - a header Sōzu sets or rewrites before it routes
///   ([`SozuRequestHeaders::set_before_routing`]): the condition would test
///   Sōzu's value, not the client's;
/// - an exact value that is empty, or starts or ends with a space or a tab:
///   Sōzu trims a request value's surrounding whitespace, so it could never
///   match, and the match would silently serve nothing;
/// - a match type this build does not know, which [`unknown_match_value`]
///   refuses first, since it also rejects the route.
fn header_matches(
    headers: &[HeaderMatchSpec],
    sozu_headers: &SozuRequestHeaders,
) -> Result<Vec<ir::HeaderMatch>, Problem> {
    let refuse = |header: &str, reason: String| Problem::HeaderMatchRefused {
        header: header.to_string(),
        reason,
    };
    let mut out = Vec::new();
    for header in effective_headers(headers) {
        let name = header.name.to_ascii_lowercase();
        let value = header.value.to_string();
        let (kind, sozu_kind) = match header.r#type {
            HeaderMatchType::Exact => (ir::HeaderMatchKind::Exact(value), HeaderMatchKind::Exact),
            HeaderMatchType::RegularExpression => {
                (ir::HeaderMatchKind::Regex(value), HeaderMatchKind::Regex)
            }
            // Refused before, by `unknown_match_value`, which rejects the
            // route for it; refused here too should that ever change.
            HeaderMatchType::Unknown => {
                return Err(unknown_header_match_type(header.name));
            }
        };
        let predicate = HeaderPredicate {
            name: header.name.to_string(),
            kind: sozu_kind as i32,
            value: Some(header.value.to_string()),
        };
        if let Err(reason) = validate_header_predicate(&predicate) {
            return Err(refuse(header.name, format!("Sōzu refuses it: {reason}")));
        }
        if let Some(reason) = sozu_headers.set_before_routing(&name) {
            return Err(refuse(header.name, reason.to_string()));
        }
        match &kind {
            ir::HeaderMatchKind::Exact(value) if value.is_empty() => {
                return Err(refuse(
                    header.name,
                    "an exact value cannot be empty".to_string(),
                ));
            }
            ir::HeaderMatchKind::Exact(value)
                if value.starts_with([' ', '\t']) || value.ends_with([' ', '\t']) =>
            {
                return Err(refuse(
                    header.name,
                    "Sōzu trims the surrounding whitespace of a request value, so an exact value \
                     starting or ending with a space or a tab never matches"
                        .to_string(),
                ));
            }
            ir::HeaderMatchKind::Regex(pattern) => {
                if let Some(reason) = crate::sozu_regex_refusal(pattern) {
                    return Err(refuse(
                        header.name,
                        format!("not a regular expression Sōzu can compile: {reason}"),
                    ));
                }
            }
            ir::HeaderMatchKind::Exact(_) => {}
        }
        out.push(ir::HeaderMatch { name, kind });
    }
    Ok(ir::HeaderMatch::canonical(out))
}

/// A rule's parsed filters, plus whether one of them makes the rule
/// unprogrammable.
struct ParsedFilters {
    /// The rule's filters before a listener is known: a redirect's `port` is
    /// the one the rule names, if any, but for the well-known port of its own
    /// `scheme`. A frontend carries [`filters_on_listener`] of these.
    filters: ir::FrontendFilters,
    /// A filter that determines the *response* could not be honoured. Dropping
    /// just that sub-field and programming the rest would answer requests with
    /// something the route author never asked for, so the whole rule is skipped
    /// (a [`DroppedRule`], reported with `UnsupportedValue`) instead.
    unprogrammable: bool,
    /// One of the filters carries a value this build does not know
    /// ([`unknown_filter_value`]); `unprogrammable` is set too.
    unknown_value: bool,
}

/// `filters` as a frontend on one listener carries them. A redirect naming
/// neither `scheme` nor `port` keeps the request's scheme and, as the Gateway
/// API derives it (`HTTPRequestRedirectFilter.port`), the port of the listener
/// the request came in on. Sōzu derives neither: it strips the port from the
/// request's authority and writes back `rewrite_port` alone, leaving out the
/// well-known port of the `Location`'s scheme (measured on 2.3.7, PROTOCOL.md
/// §13), so a redirect on a listener at 8080 sent clients to port 80. That
/// port is set here, `port` being the one the listener's Gateway declared —
/// the exposure entry's advertised port, never the bind Sōzu listens on in the
/// Pod — and only off the well-known port of the listener's scheme (80 for
/// HTTP, 443 for HTTPS): there the `Location` was already right, and the
/// frontend stays the one Sōzu holds, its place in Sōzu's rule order
/// included (#80). Every other redirect's port is the rule's own, or the
/// well-known one of its `scheme`, as [`parse_filters`] settled it.
fn filters_on_listener(filters: &ir::FrontendFilters, tls: bool, port: u16) -> ir::FrontendFilters {
    let mut filters = filters.clone();
    if let Some(redirect) = filters.redirect.as_mut() {
        let well_known = if tls { 443 } else { 80 };
        if redirect.scheme.is_none() && redirect.port.is_none() && port != well_known {
            redirect.port = Some(port);
        }
    }
    filters
}

/// The header fields a route may not edit, lowercase: those that frame an
/// HTTP message or govern the connection it travels on, which are Sōzu's to
/// write on each of its two connections.
///
/// - `Content-Length` and `Transfer-Encoding` delimit the body (RFC 9112
///   §6), and `Trailer` announces the trailer section, which exists only
///   where that framing provides one (RFC 9110 §6.5.1, §6.6.2);
/// - `Connection` and the fields RFC 9110 §7.6.1 has an intermediary remove
///   before forwarding: `Proxy-Connection`, `Keep-Alive`, `TE`,
///   `Transfer-Encoding` and `Upgrade`.
///
/// Sōzu writes such an edit as given and frames the body as it received it
/// (measured on 2.3.7, `docs/probes/framing-headers_sozu-2.3.7_2026-12-03.txt`):
/// after a response `set Content-Length: 5` it still sends the whole body, so
/// the client reads its rest as the answer to its next request; after a
/// request `set Content-Length: 0` or `remove Content-Length` the backend
/// reads the body as a request of its own; an added `Transfer-Encoding:
/// chunked` goes out beside the `Content-Length` of an unchunked body. With
/// [`EXPECT`], the list is Sōzu's own `HEALTH_CHECK_FORBIDDEN_HEADERS`
/// (sozu-command-lib 2.3.7: the names that "would change the connection
/// framing") without `Host`, whose request edit Sōzu ≥ 2.3.4 turns into the
/// authority it forwards.
const FRAMING_HEADERS: [&str; 8] = [
    "content-length",
    "transfer-encoding",
    "trailer",
    "connection",
    "proxy-connection",
    "keep-alive",
    "te",
    "upgrade",
];

/// `Expect`, refused in a request `set` or `add` only. Its `100-continue`
/// tells the backend the content waits for an interim answer (RFC 9110
/// §10.1.1), while Sōzu forwards the content as it arrives, so a backend that
/// answers a final status before reading the content and keeps the
/// connection would read that content as the next request. Not measured (the
/// recorded probe's backend ignores `Expect` and reads the body): refused
/// fail-closed, as Sōzu's own health-check list refuses it. A removal stays
/// admitted, a common workaround for a backend that mishandles
/// `100-continue`: Sōzu never writes the name it deletes, and a client that
/// sent the expectation only waits out its own delay before sending the
/// content. On a response the field has no meaning (RFC 9110 §10.1.1 defines
/// it for requests) and frames nothing.
const EXPECT: &str = "expect";

/// Whether `name` is an RFC 9110 field name: a non-empty `token`.
fn is_header_token(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// Admit the header name of an edit on side `on`, or report it under `label`
/// (`RequestHeaderModifier.set`, …) and return false. `removal` tells a
/// `remove`, whose name Sōzu only compares, lowercased, with the names it
/// parsed, from a `set` or `add`, whose name it writes into the message.
/// Refused: one of [`FRAMING_HEADERS`], in any case, whatever the edit; and,
/// where the name is written, a name that is not an RFC 9110 field name and,
/// on a request, [`EXPECT`]. The CRD's `HeaderName` pattern already holds a
/// `set` or `add` name to a `token`; it is checked here anyway, since Sōzu
/// writes the name unchecked and a CR/LF in it would write header lines of
/// its own. A `remove` name has no pattern in the CRD (a plain string list)
/// and is not held to one here either: Sōzu never writes the name of a
/// removal, so one that is no token writes no header line, and it stays
/// programmed as it was.
fn admit_header_name(
    label: &str,
    on: ir::HeaderTarget,
    removal: bool,
    key: &str,
    problems: &mut Vec<Problem>,
) -> bool {
    let why = if !removal && !is_header_token(key) {
        ": not an RFC 9110 header name (Sōzu would write it unchecked into the message)"
    } else if FRAMING_HEADERS
        .iter()
        .any(|framing| key.eq_ignore_ascii_case(framing))
    {
        ": a header that frames the message or governs the connection, which only Sōzu may \
         write (an edit would desynchronise the connection from the body it carries)"
    } else if !removal && on == ir::HeaderTarget::Request && key.eq_ignore_ascii_case(EXPECT) {
        ": an expectation Sōzu does not hold the request body back for (a backend answering \
         before reading the body would read it as the next request)"
    } else {
        return true;
    };
    refuse_header_edit(label, key, why, problems);
    false
}

/// The most bytes of a header name a refusal quotes. A `set` or `add` name is
/// held to 256 bytes by the CRD, but a `remove` name, or any name past an
/// older or hand-edited CRD, is not, and quoting a control character escaped
/// takes several bytes for one.
const HEADER_NAME_SHOWN: usize = 200;

/// The most bytes a header-edit refusal takes. It is published as a Warning
/// Event note, which the apiserver refuses past 1 kB (kube-runtime's
/// `Event::note`) and the controller never retries, and as one of at most
/// five lines of a condition message, which the apiserver refuses past
/// 32 768 bytes, leaving the route's previous status standing. With the
/// Event's `unsupported filter: ` prefix, this fits both.
const HEADER_EDIT_MESSAGE_BUDGET: usize = 900;

/// Report a refused edit of header `key` under `label`: the name, then `why`,
/// within [`HEADER_EDIT_MESSAGE_BUDGET`]. A name that is a token is quoted as
/// it is; any other is escaped (`{:?}`), so a CR/LF in it cannot break the
/// line, and cut to [`HEADER_NAME_SHOWN`] once escaped, so escaping cannot
/// grow it past the cut. Cuts fall on a character boundary and are marked.
fn refuse_header_edit(label: &str, key: &str, why: &str, problems: &mut Vec<Problem>) {
    let quoted = if is_header_token(key) {
        key.to_string()
    } else {
        format!("{key:?}")
    };
    let kind = format!("{label} {}{why}", crate::clip(&quoted, HEADER_NAME_SHOWN));
    problems.push(Problem::FilterUnsupported {
        kind: crate::clip(&kind, HEADER_EDIT_MESSAGE_BUDGET).into_owned(),
    });
}

/// The filter and operation a header edit is reported under.
fn header_edit_label(on: ir::HeaderTarget, operation: &str) -> String {
    let filter = match on {
        ir::HeaderTarget::Request => "RequestHeaderModifier",
        ir::HeaderTarget::Response => "ResponseHeaderModifier",
    };
    format!("{filter}.{operation}")
}

/// Delete every occurrence of a header. Returns false when the name is
/// refused ([`admit_header_name`]).
fn push_header_removal(
    mods: &mut Vec<ir::HeaderMod>,
    on: ir::HeaderTarget,
    key: &str,
    problems: &mut Vec<Problem>,
) -> bool {
    if !admit_header_name(&header_edit_label(on, "remove"), on, true, key, problems) {
        return false;
    }
    mods.push(ir::HeaderMod {
        on,
        key: key.to_string(),
        value: None,
    });
    true
}

/// Append a non-empty header value, removing previous occurrences for `set`.
/// Returns false when the requested edit cannot be represented.
fn push_header_value(
    mods: &mut Vec<ir::HeaderMod>,
    on: ir::HeaderTarget,
    key: &str,
    value: &str,
    replace: bool,
    problems: &mut Vec<Problem>,
) -> bool {
    let label = header_edit_label(on, if replace { "set" } else { "add" });
    if !admit_header_name(&label, on, false, key, problems) {
        return false;
    }
    if value.is_empty() {
        refuse_header_edit(&label, key, " with an empty value", problems);
        return false;
    }
    // Sōzu writes the value unchecked into the request or response, where a
    // CR/LF writes header lines of its own (measured for a request edit on
    // 2.3.6, `docs/probes/rewrite-redirect_sozu-2.3.6_2026-11-23.txt`), and
    // the v1.6.1 CRD sets no pattern on it. Refused: every control character
    // RFC 9110 keeps out of a field value, the bytes Sōzu itself refuses in a
    // header predicate's exact value (HTAB stays allowed).
    if value
        .bytes()
        .any(|b| matches!(b, 0x00..=0x08 | 0x0A..=0x1F | 0x7F))
    {
        refuse_header_edit(
            &label,
            key,
            " with a control character in its value (Sōzu would write it unchecked into the \
             header)",
            problems,
        );
        return false;
    }
    // Sōzu's legacy Header encoding appends non-empty values and deletes on
    // empty values. Both request and response paths delete every existing
    // occurrence (case-insensitively) before inserting the non-empty values.
    // Keep both entries on the same frontend: this is one request-time edit,
    // not two configuration updates with an intermediate missing header.
    if replace {
        mods.push(ir::HeaderMod {
            on,
            key: key.to_string(),
            value: None,
        });
    }
    mods.push(ir::HeaderMod {
        on,
        key: key.to_string(),
        value: Some(value.to_string()),
    });
    true
}

/// Whether `hostname` is a Gateway API `PreciseHostname`, the type the CRD
/// gives a `URLRewrite` hostname: 1 to 253 bytes of lowercase RFC 1123 labels,
/// `^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`.
pub(crate) fn is_precise_hostname(hostname: &str) -> bool {
    !hostname.is_empty()
        && hostname.len() <= 253
        && hostname.split('.').all(|label| {
            let bytes = label.as_bytes();
            bytes.first().is_some_and(u8::is_ascii_alphanumeric)
                && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
                && bytes
                    .iter()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        })
}

/// Why a literal path target cannot become Sōzu's `rewrite_path`, if it
/// cannot: a `ReplaceFullPath` of a `RequestRedirect` (the `Location`'s
/// path) or of a `URLRewrite` (the forwarded request's). The CRD bounds the
/// value's length alone, so it is checked here:
///
/// - not an absolute path (empty, or not starting with `/`): Sōzu writes it
///   where the path goes as it is;
/// - a `$`: it opens Sōzu's `$HOST[n]`/`$PATH[n]` template grammar, and a
///   value Sōzu cannot parse makes it reject the frontend (measured, `$$` is
///   no escape); translation is all-or-nothing, so one such route would fail
///   every reconcile of the shared instance;
/// - a `?`: Sōzu then keeps the value's own query and drops the request's
///   (measured on 2.3.6), where `ReplaceFullPath` replaces the path alone;
/// - a `#`: the request's query, which Sōzu appends, would land in the
///   fragment;
/// - an ASCII control character or whitespace: Sōzu copies the value
///   unchecked into the forwarded request line or the `Location` header,
///   where a CR/LF writes header lines of its own (measured for a redirect,
///   `docs/probes/rewrite-redirect_sozu-2.3.6_2026-11-23.txt`);
/// - anything else a path carries only percent-encoded ([`is_plain_path`]):
///   a non-ASCII byte, `"`, `<`, `>`, `\`, `^`, `` ` ``, `{`, `|`, `}`, a `%`
///   not followed by two hex digits. Sōzu writes it as it is, into a request
///   line or a `Location` that is then no valid URI reference; its own
///   parser answers a client `400` for a target holding a non-ASCII byte
///   (measured, `docs/probes/regex-path_sozu-2.3.6_2026-11-23.txt`), as a
///   strict backend would the rewritten request.
///
/// `?` and `#` are refused on every rule, the root prefix included, where
/// Sōzu drops the request's query whatever the value: one value then means
/// one thing on every match of its rule.
fn path_target_refusal(path: &str) -> Option<&'static str> {
    if !path.starts_with('/') {
        return Some("that is not an absolute path starting with '/'");
    }
    if path.contains('?') {
        return Some(
            "containing '?' (Sōzu would keep that query and drop the request's, which \
             ReplaceFullPath keeps)",
        );
    }
    if path.contains('#') {
        return Some(
            "containing '#' (the request's query Sōzu appends would land in the fragment)",
        );
    }
    if let Some(reason) = host_target_refusal(path) {
        return Some(reason);
    }
    if !is_plain_path(path) {
        return Some(
            "containing a character a path carries only percent-encoded (outside the \
             Gateway API's path character set, RFC 3986's)",
        );
    }
    None
}

/// Whether `path` holds only what the Gateway API admits in an `Exact` or
/// `PathPrefix` match value, the v1.6.1 CRD's
/// `^(?:[-A-Za-z0-9/._~!$&'()*+,;=:@]|[%][0-9a-fA-F]{2})+$`: RFC 3986's
/// `pchar` and `/`, a `%` only as a percent-encoding. The CRD sets no
/// pattern on a `ReplaceFullPath` value, so one is checked here.
fn is_plain_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'%' => {
                let hex = |offset: usize| bytes.get(at + offset).is_some_and(u8::is_ascii_hexdigit);
                if !(hex(1) && hex(2)) {
                    return false;
                }
                at += 3;
            }
            b if b.is_ascii_alphanumeric() || b"-/._~!$&'()*+,;=:@".contains(&b) => at += 1,
            _ => return false,
        }
    }
    !bytes.is_empty()
}

/// Why a literal target — a redirect hostname, or a path past
/// [`path_target_refusal`]'s own checks — cannot be sent to Sōzu, if it
/// cannot: a `$`, or an ASCII control character or whitespace (see
/// [`path_target_refusal`]). A hostname target's CRD pattern already excludes
/// all three; refused here anyway, for a CRD that did not.
fn host_target_refusal(target: &str) -> Option<&'static str> {
    if target.contains('$') {
        return Some(
            "containing '$' (Sōzu reads it as a rewrite template and rejects the frontend)",
        );
    }
    if target
        .bytes()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Some(
            "containing an ASCII control character or whitespace (Sōzu writes it unchecked \
             into the request line or the Location header)",
        );
    }
    None
}

/// A backendRef's filters as rule filters. The Gateway API declares both
/// lists as `[]HTTPRouteFilter` (v1.7.0 `httproute_types.go:271` and `:1911`);
/// kopium names the two schemas apart, so the conversion goes through the JSON
/// form they share. A GRPCRoute's filters, on the rule or on a backendRef, are
/// read the same way: each `GRPCRouteFilter` is an `HTTPRouteFilter` of the
/// same type and fields (`grpc::parse_filters`). `None` when a filter does not
/// come back whole, which only a drift between the generated types can cause:
/// a field the rule type lacks would be dropped, and the rule must not be
/// served without it.
fn as_rule_filters<F: Serialize>(filters: &[F]) -> Option<Vec<HttpRouteRulesFilters>> {
    filters
        .iter()
        .map(|filter| {
            let json = serde_json::to_value(filter).ok()?;
            let converted: HttpRouteRulesFilters = serde_json::from_value(json.clone()).ok()?;
            (serde_json::to_value(&converted).ok()? == json).then_some(converted)
        })
        .collect()
}

/// The entries of one header modifier list (`set`, `add` or `remove`) that
/// count, `name` giving the header each names. Names are case-insensitive, and
/// of several `set` or `add` entries naming one header the API says the first
/// MUST be used and the later ones ignored, whatever they carry, as
/// [`effective_headers`] reads a match. The CRD keys those lists on the name
/// as written, so it admits `X-User` beside `x-user`, and Sōzu, which deletes
/// before it appends, would send both values. A repeated `remove` asks for
/// nothing more. Each list is read on its own: an `add` of a header the same
/// filter `set`s, or another filter adds, still appends to it.
fn effective_header_edits<'a, T>(
    entries: Option<&'a [T]>,
    name: impl Fn(&T) -> &str + 'a,
) -> impl Iterator<Item = &'a T> {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    entries
        .into_iter()
        .flatten()
        .filter(move |entry| seen.insert(name(entry).to_ascii_lowercase()))
}

/// Drop the values earlier filters append to a header that a later filter on
/// the same side deletes (its `set` and `remove` names), before that filter's
/// own edits go in. Filters run in order, the rule's then its backendRef's, so
/// such a value is gone once the later filter has run; but Sōzu applies a
/// frontend's edits in two passes, every deletion on the headers as they
/// arrived, then every appended value (`apply_request_rewrites_and_headers`
/// and `apply_response_header_edits` in the 2.3.7 source), where it would
/// survive. Header names compare case-insensitively. A request's `Host` is
/// the exception, which [`parse_filters`] settles: Sōzu forwards its last
/// `Host` value as the authority, below a hostname rewrite, and a deletion
/// never removes it, so a `remove` of `Host` is left out of `deleted`.
fn drop_overwritten_values<'a>(
    mods: &mut Vec<ir::HeaderMod>,
    on: ir::HeaderTarget,
    deleted: impl IntoIterator<Item = &'a str>,
) {
    let deleted: Vec<&str> = deleted.into_iter().collect();
    mods.retain(|m| {
        m.on != on
            || m.value.is_none()
            || !deleted.iter().any(|name| name.eq_ignore_ascii_case(&m.key))
    });
}

/// How a refusal that weighs filters against one another names where they
/// sit, one entry per filter, `true` for the backendRef's: nothing when all
/// are the rule's own, as before backendRef filters were read, the backendRef
/// when all are its, and both otherwise.
fn filters_origin(on_backend_ref: &[bool], backend_ref: Option<&str>) -> String {
    match backend_ref {
        Some(name) if on_backend_ref.iter().all(|on| *on) => {
            format!("on backendRef {}, ", shown_backend_ref(name))
        }
        Some(name) if on_backend_ref.iter().any(|on| *on) => {
            format!(
                "across the rule and backendRef {}, ",
                shown_backend_ref(name)
            )
        }
        _ => String::new(),
    }
}

/// A backendRef's name as a filter report quotes it, cut to
/// [`HEADER_NAME_SHOWN`]: the CRD holds it to 253 bytes, an older or
/// hand-edited one to nothing, and the report is an Event note.
fn shown_backend_ref(name: &str) -> std::borrow::Cow<'_, str> {
    crate::clip(name, HEADER_NAME_SHOWN)
}

/// Parse HTTPRoute filters into neutral IR filters. Supported: header modifiers
/// (set→delete+append, add→append, remove→delete), RequestRedirect (scheme,
/// status, hostname/path/port targets) and URLRewrite (`hostname`, and a
/// `ReplaceFullPath` `path` where `keeps_query`, see
/// [`keeps_query_on_rewrite`]). Unsupported filters/sub-fields (incl. a
/// URLRewrite `ReplacePrefixMatch`) are reported, and so are the combinations
/// Sōzu cannot serve as asked: a RequestRedirect beside a URLRewrite or beside
/// a ResponseHeaderModifier.
///
/// `backend_ref` carries the name and the filters of the rule's single
/// backendRef. They run after the rule's and are checked like them, the pair
/// included: one URLRewrite per rule ("At most one of these filters may be
/// used on a Route rule", v1.7.0 `httproute_types.go:999`), never beside a
/// RequestRedirect, and a header a later filter deletes loses the values an
/// earlier one appended ([`drop_overwritten_values`]). What its filters report
/// names the backendRef, and what weighs filters of both levels against one
/// another says so.
fn parse_filters(
    rule_filters: &[HttpRouteRulesFilters],
    backend_ref: Option<(&str, &[HttpRouteRulesFilters])>,
    keeps_query: bool,
    problems: &mut Vec<Problem>,
) -> ParsedFilters {
    let mut ff = ir::FrontendFilters::default();
    let mut unprogrammable = false;
    let mut unknown_value = false;
    let backend_name = backend_ref.map(|(name, _)| name);
    // Every filter in the order they run, with whether it is the backendRef's.
    let filters: Vec<(bool, &HttpRouteRulesFilters)> = rule_filters
        .iter()
        .map(|filter| (false, filter))
        .chain(
            backend_ref
                .map_or(&[][..], |(_, filters)| filters)
                .iter()
                .map(|filter| (true, filter)),
        )
        .collect();
    // The refusals that weigh two filters against each other, worded with
    // where those sit ([`filters_origin`]) and kept apart from the prefixing
    // of the backendRef's own reports below.
    let mut pair_problems: Vec<Problem> = Vec::new();
    // A RequestRedirect beside a URLRewrite, and a second URLRewrite, are both
    // refused by the CRD within one list (CEL rules on `rules[].filters` and
    // `backendRefs[].filters`, v1.7.0 `httproute_types.go:265-270` and
    // `:1905-1910`), so they reach here across a rule and its backendRef, or
    // past an older or hand-edited CRD. They are refused whatever the order:
    // the two filters write the same Sōzu fields, and letting the order pick a
    // winner would serve something nobody asked for. So is a second
    // RequestRedirect, which the CRD refuses beside any backendRef (`:150`).
    let redirects_on: Vec<bool> = filters
        .iter()
        .filter(|(_, f)| matches!(f.r#type, HttpRouteRulesFiltersType::RequestRedirect))
        .map(|(on, _)| *on)
        .collect();
    let has_redirect = !redirects_on.is_empty();
    // Where the first URLRewrite and RequestRedirect sit, `true` on the
    // backendRef.
    let mut rewrite_seen: Option<bool> = None;
    let mut redirect_seen: Option<bool> = None;
    // Where a programmed hostname rewrite sits.
    let mut host_rewrite: Option<bool> = None;
    // Where the request edits of `Host` (`set`, `add` or `remove`) seen so
    // far sit.
    let mut host_edits_on: Vec<bool> = Vec::new();
    // Where the edits that delete `X-Forwarded-Host` sit.
    let mut xfh_deleted_on: Vec<bool> = Vec::new();
    // Where the problems of the backendRef's own filters start.
    let mut backend_problems = None;
    for (at, &(on_backend_ref, filter)) in filters.iter().enumerate() {
        if at == rule_filters.len() {
            backend_problems = Some(problems.len());
        }
        // Before anything else the filter asks for, so the reason given for
        // the route's rejection names the value whatever else is refused.
        if let Some(kind) = unknown_filter_value(filter) {
            problems.push(Problem::FilterUnsupported { kind });
            unprogrammable = true;
            unknown_value = true;
            continue;
        }
        match &filter.r#type {
            HttpRouteRulesFiltersType::RequestHeaderModifier => {
                if let Some(m) = &filter.request_header_modifier {
                    let is_host = |name: &str| name.eq_ignore_ascii_case("host");
                    let writes_host = m.set.iter().flatten().any(|s| is_host(&s.name))
                        || m.add.iter().flatten().any(|a| is_host(&a.name));
                    if writes_host || m.remove.iter().flatten().any(|name| is_host(name)) {
                        host_edits_on.push(on_backend_ref);
                    }
                    // Sōzu forwards a hostname rewrite as the request's
                    // authority whatever `Host` edit the frontend carries, so
                    // one that runs after the rewrite cannot take effect:
                    // the backend would get the rewritten host, not the
                    // later value (2.3.7 `apply_request_rewrites_and_headers`,
                    // measured on 2.3.6, PROTOCOL.md §13).
                    if let (true, Some(rewrite_on)) = (writes_host, host_rewrite) {
                        pair_problems.push(Problem::FilterUnsupported {
                            kind: format!(
                                "{}RequestHeaderModifier setting Host after a URLRewrite \
                                 hostname (Sōzu forwards the rewritten host over any Host edit)",
                                filters_origin(&[rewrite_on, on_backend_ref], backend_name)
                            ),
                        });
                        unprogrammable = true;
                    }
                    if m.set
                        .iter()
                        .flatten()
                        .map(|s| s.name.as_str())
                        .chain(m.remove.iter().flatten().map(String::as_str))
                        .any(|name| name.eq_ignore_ascii_case("x-forwarded-host"))
                    {
                        xfh_deleted_on.push(on_backend_ref);
                    }
                    // A deletion of `Host` never removes the authority Sōzu
                    // forwards (2.3.7 `apply_request_rewrites_and_headers`,
                    // measured on 2.3.7): it does nothing, so it takes away
                    // no value an earlier filter gave `Host` either, which
                    // the backend then gets, as a lone one leaves it the
                    // client's.
                    drop_overwritten_values(
                        &mut ff.header_mods,
                        ir::HeaderTarget::Request,
                        m.set.iter().flatten().map(|s| s.name.as_str()).chain(
                            m.remove
                                .iter()
                                .flatten()
                                .map(String::as_str)
                                .filter(|name| !is_host(name)),
                        ),
                    );
                    for s in effective_header_edits(m.set.as_deref(), |s| &s.name) {
                        unprogrammable |= !push_header_value(
                            &mut ff.header_mods,
                            ir::HeaderTarget::Request,
                            &s.name,
                            &s.value,
                            true,
                            problems,
                        );
                    }
                    for a in effective_header_edits(m.add.as_deref(), |a| &a.name) {
                        unprogrammable |= !push_header_value(
                            &mut ff.header_mods,
                            ir::HeaderTarget::Request,
                            &a.name,
                            &a.value,
                            false,
                            problems,
                        );
                    }
                    for r in effective_header_edits(m.remove.as_deref(), |r| r) {
                        unprogrammable |= !push_header_removal(
                            &mut ff.header_mods,
                            ir::HeaderTarget::Request,
                            r,
                            problems,
                        );
                    }
                }
            }
            HttpRouteRulesFiltersType::ResponseHeaderModifier => {
                if let Some(m) = &filter.response_header_modifier {
                    drop_overwritten_values(
                        &mut ff.header_mods,
                        ir::HeaderTarget::Response,
                        m.set
                            .iter()
                            .flatten()
                            .map(|s| s.name.as_str())
                            .chain(m.remove.iter().flatten().map(String::as_str)),
                    );
                    for s in effective_header_edits(m.set.as_deref(), |s| &s.name) {
                        unprogrammable |= !push_header_value(
                            &mut ff.header_mods,
                            ir::HeaderTarget::Response,
                            &s.name,
                            &s.value,
                            true,
                            problems,
                        );
                    }
                    for a in effective_header_edits(m.add.as_deref(), |a| &a.name) {
                        unprogrammable |= !push_header_value(
                            &mut ff.header_mods,
                            ir::HeaderTarget::Response,
                            &a.name,
                            &a.value,
                            false,
                            problems,
                        );
                    }
                    for r in effective_header_edits(m.remove.as_deref(), |r| r) {
                        unprogrammable |= !push_header_removal(
                            &mut ff.header_mods,
                            ir::HeaderTarget::Response,
                            r,
                            problems,
                        );
                    }
                }
            }
            HttpRouteRulesFiltersType::RequestRedirect if redirect_seen.is_some() => {
                pair_problems.push(Problem::FilterUnsupported {
                    kind: format!(
                        "{}RequestRedirect repeated in one rule",
                        filters_origin(
                            &[redirect_seen.unwrap_or(on_backend_ref), on_backend_ref],
                            backend_name
                        )
                    ),
                });
                unprogrammable = true;
            }
            HttpRouteRulesFiltersType::RequestRedirect => {
                redirect_seen = Some(on_backend_ref);
                if let Some(r) = &filter.request_redirect {
                    let scheme = match r.scheme.as_ref() {
                        None => None,
                        Some(HttpRouteRulesFiltersRequestRedirectScheme::Http) => {
                            Some(ir::Scheme::Http)
                        }
                        Some(HttpRouteRulesFiltersRequestRedirectScheme::Https) => {
                            Some(ir::Scheme::Https)
                        }
                        // Refused before, by `unknown_filter_value`: never
                        // folded into an unset scheme, which is the request's
                        // own, a redirect the author did not ask for.
                        Some(HttpRouteRulesFiltersRequestRedirectScheme::Unknown) => {
                            unprogrammable = true;
                            continue;
                        }
                    };
                    // Exhaustive on purpose. The catch-all this replaces turned
                    // every status Sōzu cannot emit into a 302: a route asking
                    // for 303 or 307 was served as something else entirely, and
                    // the author had no way to find out. v1.6.1 widened the
                    // allowed set from {301,302} to {301,302,303,307,308},
                    // which made the silence far more likely to be hit.
                    let status = match r.status_code {
                        None | Some(302) => Some(ir::RedirectStatus::Found),
                        Some(301) => Some(ir::RedirectStatus::MovedPermanently),
                        Some(308) => Some(ir::RedirectStatus::PermanentRedirect),
                        // 303 and 307 have no RedirectPolicy variant, and the
                        // difference is method rewriting — precisely what an
                        // author picking them cares about.
                        Some(_) => None,
                    };
                    let Some(status) = status else {
                        problems.push(Problem::FilterUnsupported {
                            kind: format!(
                                "RequestRedirect statusCode {}",
                                r.status_code.unwrap_or_default()
                            ),
                        });
                        unprogrammable = true;
                        continue;
                    };
                    // Sōzu builds the `Location` from `redirect_scheme` plus
                    // the `rewrite_host`/`rewrite_path`/`rewrite_port` fields,
                    // under every policy — measured, including the two the
                    // proto leaves undocumented (PROTOCOL.md §13). So a host,
                    // path or port target is expressible; what is left to
                    // refuse is narrow, and each refusal is measured too.
                    let refuse = |kind: &str, problems: &mut Vec<Problem>| {
                        problems.push(Problem::FilterUnsupported {
                            kind: kind.to_string(),
                        });
                    };

                    // `ReplacePrefixMatch` needs the matched prefix's
                    // *remainder*: `$PATH[n]` indexes the path rule's regex
                    // captures, and the regex a Kubernetes prefix compiles to
                    // today has none, so a template naming `$PATH[1]` gets the
                    // frontend rejected (measured on 2.2.1, 2.3.2 and 2.3.6). A
                    // capturing spelling of the non-root prefix regex would
                    // express it (measured, PROTOCOL.md §13); not wired yet.
                    // A literal `path` keeps the request's query in
                    // `Location` on a path-only rule, every match but the
                    // root `/` (measured on 2.3.6), and drops it on any other
                    // rule (measured on a `REGEX` one) — on the root, where
                    // the redirect is programmed as it always was.
                    let path = match r.path.as_ref() {
                        None => None,
                        Some(p) => match p.r#type {
                            HttpRouteRulesFiltersRequestRedirectPathType::ReplaceFullPath => {
                                let Some(value) = p.replace_full_path.as_deref() else {
                                    refuse(
                                        "RequestRedirect ReplaceFullPath with no value",
                                        problems,
                                    );
                                    unprogrammable = true;
                                    continue;
                                };
                                if let Some(reason) = path_target_refusal(value) {
                                    refuse(
                                        &format!("RequestRedirect path.replaceFullPath {reason}"),
                                        problems,
                                    );
                                    unprogrammable = true;
                                    continue;
                                }
                                Some(value.to_string())
                            }
                            HttpRouteRulesFiltersRequestRedirectPathType::ReplacePrefixMatch => {
                                refuse("RequestRedirect path.type ReplacePrefixMatch", problems);
                                unprogrammable = true;
                                continue;
                            }
                            // Refused before, by `unknown_filter_value`.
                            HttpRouteRulesFiltersRequestRedirectPathType::Unknown => {
                                unprogrammable = true;
                                continue;
                            }
                        },
                    };

                    // A literal `$` is not a literal: it opens the `$HOST[n]` /
                    // `$PATH[n]` template grammar, and a value Sōzu cannot parse
                    // makes it **reject the frontend**. Translation is
                    // all-or-nothing, so one such route would fail every
                    // reconcile cluster-wide — refuse it here instead, with
                    // what Sōzu would write unchecked into the `Location`.
                    let hostname = r.hostname.clone();
                    if let Some(reason) = hostname.as_deref().and_then(host_target_refusal) {
                        refuse(&format!("RequestRedirect hostname {reason}"), problems);
                        unprogrammable = true;
                        continue;
                    }

                    // With neither a scheme nor a port, the port is the
                    // listener's, settled per listener (`filters_on_listener`).
                    let port = match r.port {
                        None => None,
                        Some(p) => match u16::try_from(p) {
                            // A port the scheme already implies asks for
                            // nothing: Gateway API derives it from the scheme
                            // when unset, so `https` and `https + 443` are the
                            // same redirect. Dropping it keeps the emitted
                            // `Location` free of a redundant `:443`.
                            Ok(443) if scheme == Some(ir::Scheme::Https) => None,
                            Ok(80) if scheme == Some(ir::Scheme::Http) => None,
                            Ok(p) => Some(p),
                            Err(_) => {
                                refuse("RequestRedirect port out of range", problems);
                                unprogrammable = true;
                                continue;
                            }
                        },
                    };

                    // Every target may be unset, a redirect naming only its
                    // status included: the Gateway API defines each unset
                    // field as the request's own value, so the `Location` is
                    // the request URL, which the conformance suite asserts
                    // (HTTPRoute308Redirect). With no rewrite field set, Sōzu
                    // builds it from the request: its scheme, its host without
                    // the port, its path and its query (measured on 2.3.7).
                    // The port it drops is put back per listener
                    // (`filters_on_listener`): the listener's own, left out on
                    // 80 for HTTP and 443 for HTTPS. A client that follows it
                    // comes back to this route, as after a `scheme` or `port`
                    // naming the listener's own, which were never refused
                    // either.
                    //
                    // With no hostname of its own, the redirect takes the
                    // request's `Host` (v1.7.0 `httproute_types.go:1253-1255`),
                    // as the filters before it left it. Sōzu builds the
                    // `Location` from the authority the client sent and
                    // answers before it applies any request header edit
                    // (2.3.7 `lib/src/protocol/mux/router.rs`:
                    // `build_redirect_location`, called at :1352, reads
                    // `context.authority`, the redirect returns at :1372,
                    // `apply_request_rewrites_and_headers` runs at :1427), so
                    // a `Host` edit before it would be lost: the client would
                    // be sent back to its own host.
                    if hostname.is_none() && !host_edits_on.is_empty() {
                        let mut on = host_edits_on.clone();
                        on.push(on_backend_ref);
                        pair_problems.push(Problem::FilterUnsupported {
                            kind: format!(
                                "{}RequestHeaderModifier editing Host before a RequestRedirect \
                                 without a hostname (Sōzu builds the Location from the host the \
                                 client sent)",
                                filters_origin(&on, backend_name)
                            ),
                        });
                        unprogrammable = true;
                    }

                    ff.redirect = Some(ir::Redirect {
                        scheme,
                        status,
                        hostname,
                        path,
                        port,
                    });
                }
            }
            HttpRouteRulesFiltersType::UrlRewrite if has_redirect => {
                // Both compile to the same `rewrite_*` fields, so one would
                // silently overwrite the other. The Gateway API keeps them
                // apart anyway (URLRewrite needs a backendRef, RequestRedirect
                // forbids one), so this is a malformed rule, not a gap.
                let redirect_on = if redirects_on.contains(&on_backend_ref) {
                    on_backend_ref
                } else {
                    !on_backend_ref
                };
                pair_problems.push(Problem::FilterUnsupported {
                    kind: format!(
                        "{}URLRewrite combined with RequestRedirect",
                        filters_origin(&[on_backend_ref, redirect_on], backend_name)
                    ),
                });
                unprogrammable = true;
            }
            HttpRouteRulesFiltersType::UrlRewrite if rewrite_seen.is_some() => {
                pair_problems.push(Problem::FilterUnsupported {
                    kind: format!(
                        "{}URLRewrite repeated in one rule",
                        filters_origin(
                            &[rewrite_seen.unwrap_or(on_backend_ref), on_backend_ref],
                            backend_name
                        )
                    ),
                });
                unprogrammable = true;
            }
            HttpRouteRulesFiltersType::UrlRewrite => {
                rewrite_seen = Some(on_backend_ref);
                // The CRD requires `urlRewrite` on this type; without it the
                // filter asks for nothing.
                let Some(rewrite) = &filter.url_rewrite else {
                    continue;
                };
                // A hostname that is present but empty is below the CRD's
                // minimum length: it reaches here only past an older or
                // hand-edited CRD and is refused by the grammar check below,
                // not taken for an absent one.
                //
                // Checked before the path, so a hostname that could never be
                // programmed refuses the rule whatever happens to the path —
                // a path the rule is served without (`ReplacePrefixMatch`, the
                // root prefix) included.
                let hostname = rewrite.hostname.as_deref();
                if let Some(hostname) = hostname {
                    // `$` opens Sōzu's `$HOST[n]` / `$PATH[n]` template
                    // grammar, and a value it cannot parse makes it reject the
                    // frontend; translation is all-or-nothing, so one such
                    // route would fail every reconcile. The CRD's hostname
                    // pattern already excludes it; refused here anyway, as for
                    // a redirect target.
                    if hostname.contains('$') {
                        problems.push(Problem::FilterUnsupported {
                            kind: "URLRewrite hostname containing '$' (Sōzu reads it as a \
                                   rewrite template and rejects the frontend)"
                                .to_string(),
                        });
                        unprogrammable = true;
                        continue;
                    }
                    // Sōzu copies the value unchecked into the forwarded
                    // request's authority, which an HTTP/1 backend reads as its
                    // `Host` line (read in the upstream 2.3.6 source), so a CR
                    // or LF would write header lines of its own. The CRD's
                    // `PreciseHostname` pattern excludes anything but
                    // lowercase RFC 1123 labels; whatever got past it (an
                    // older or hand-edited CRD) is refused here rather than
                    // forwarded.
                    if !is_precise_hostname(hostname) {
                        problems.push(Problem::FilterUnsupported {
                            kind: "URLRewrite hostname outside the Gateway API hostname \
                                   grammar (Sōzu forwards it unchecked as the request's Host)"
                                .to_string(),
                        });
                        unprogrammable = true;
                        continue;
                    }
                }
                // A rewrite Sōzu cannot honour whole is not applied at all,
                // its hostname included: half of one filter is an outcome
                // nobody asked for. The reports that serve the rule without it
                // say so.
                let and_hostname = if rewrite.hostname.is_some() {
                    ", its hostname included"
                } else {
                    ""
                };
                let path = match &rewrite.path {
                    None => None,
                    Some(p) => match p.r#type {
                        HttpRouteRulesFiltersUrlRewritePathType::ReplaceFullPath => {
                            let Some(value) = p.replace_full_path.as_deref() else {
                                problems.push(Problem::FilterUnsupported {
                                    kind: "URLRewrite ReplaceFullPath with no value".to_string(),
                                });
                                unprogrammable = true;
                                continue;
                            };
                            if let Some(reason) = path_target_refusal(value) {
                                problems.push(Problem::FilterUnsupported {
                                    kind: format!("URLRewrite path.replaceFullPath {reason}"),
                                });
                                unprogrammable = true;
                                continue;
                            }
                            // `rewrite_path` replaces the path and, on a
                            // path-only rule, Sōzu appends the request's
                            // query to it, as `ReplaceFullPath` asks (2.3.4,
                            // measured on 2.3.6). On the root `/` it drops
                            // the query (PROTOCOL.md §13): the rule is served
                            // there as it is, never with a rewrite that loses
                            // part of the request.
                            if !keeps_query {
                                problems.push(Problem::FilterUnsupported {
                                    kind: format!(
                                        "URLRewrite path on a rule matching the root prefix '/', \
                                         where Sōzu would drop the request's query (the rule is \
                                         served without the rewrite{and_hostname})"
                                    ),
                                });
                                continue;
                            }
                            Some(value.to_string())
                        }
                        // `ReplacePrefixMatch` needs the matched prefix's
                        // remainder, a capture the path rules emitted here do
                        // not have (`$PATH[1]` on them gets the frontend
                        // rejected, measured; PROTOCOL.md §13).
                        HttpRouteRulesFiltersUrlRewritePathType::ReplacePrefixMatch => {
                            problems.push(Problem::FilterUnsupported {
                                kind: format!(
                                    "URLRewrite path ReplacePrefixMatch (not wired: the rule is \
                                     served without the rewrite{and_hostname})"
                                ),
                            });
                            continue;
                        }
                        // Refused before, by `unknown_filter_value`.
                        HttpRouteRulesFiltersUrlRewritePathType::Unknown => {
                            unprogrammable = true;
                            continue;
                        }
                    },
                };
                // Neither field: both are optional in the CRD, and a rewrite
                // that names nothing changes nothing, so serving the rule as it
                // is honours it exactly — nothing to program, nothing to
                // report.
                if hostname.is_none() && path.is_none() {
                    continue;
                }
                // `rewrite_host` changes the forwarded host only: the proxy
                // still dials the cluster's backends. Since Sōzu 2.3.4
                // (upstream 026a1fb8) an HTTP/1 backend gets it as its one
                // `Host` line and an HTTP/2 backend as `:authority`; through
                // 2.3.3 an HTTP/1 backend got two `Host` lines, which Go's
                // `net/http` answers 400. It also wins over a request header
                // edit of `Host`, which is the order asked for when that edit
                // runs first; one that runs after is refused above. All
                // measured (PROTOCOL.md §13).
                if hostname.is_some() {
                    host_rewrite = Some(on_backend_ref);
                }
                ff.rewrite = Some(ir::Rewrite {
                    hostname: hostname.map(str::to_string),
                    path,
                });
            }
            // Sōzu has no CORS support: no response-header synthesis keyed on
            // Origin, no preflight handling. Serving the rule without the
            // filter would answer cross-origin requests the route author meant
            // to gate, so the rule is skipped like any other filter we cannot
            // honour.
            HttpRouteRulesFiltersType::Cors => {
                problems.push(Problem::FilterUnsupported {
                    kind: "CORS".to_string(),
                });
                unprogrammable = true;
            }
            HttpRouteRulesFiltersType::RequestMirror | HttpRouteRulesFiltersType::ExtensionRef => {
                problems.push(Problem::FilterUnsupported {
                    kind: format!("{:?}", filter.r#type),
                });
            }
            // Refused before, by `unknown_filter_value`.
            HttpRouteRulesFiltersType::Unknown => {
                unprogrammable = true;
            }
        }
    }
    // Name the backendRef in what its own filters report: the same words from
    // the rule's filters would send the reader to the wrong list. A report
    // quoting a header name is already held to its Event budget
    // ([`refuse_header_edit`]), so the prefixed one is held to it again.
    if let (Some(from), Some(name)) = (backend_problems, backend_name) {
        for problem in problems.iter_mut().skip(from) {
            if let Problem::FilterUnsupported { kind } = problem {
                let prefixed = format!("on backendRef {}, {kind}", shown_backend_ref(name));
                *kind = crate::clip(&prefixed, HEADER_EDIT_MESSAGE_BUDGET).into_owned();
            }
        }
    }
    // On a host rewrite Sōzu writes its own `X-Forwarded-Host`, carrying the
    // host the client sent, after the frontend's request edits have run, so an
    // edit that deletes that header cannot take effect: a Gateway `set` would
    // reach the backend as two values, a `remove` as Sōzu's one. Read in the
    // upstream 2.3.6 source (`apply_request_rewrites_and_headers`, under the
    // default `forwarded_headers = "both"` the chart keeps), not measured. An
    // `add` appends to the value Sōzu forwards, which is what it asks for.
    if let (Some(rewrite_on), false) = (host_rewrite, xfh_deleted_on.is_empty()) {
        let mut on = xfh_deleted_on;
        on.push(rewrite_on);
        pair_problems.push(Problem::FilterUnsupported {
            kind: format!(
                "{}URLRewrite hostname with a RequestHeaderModifier that sets or removes \
                 X-Forwarded-Host (Sōzu writes its own after the edits on a host rewrite)",
                filters_origin(&on, backend_name)
            ),
        });
        unprogrammable = true;
    }
    // Sōzu answers a redirect itself, and that answer never gets the
    // frontend's response header edits: `route_from_request` (mux/router.rs)
    // returns on the redirect before it snapshots them, which only a forwarded
    // request reaches (an HTTPS answer gets the listener's HSTS alone, never a
    // route's edit). Measured on 2.3.7 for 301/302/308, on both listeners and
    // over HTTP/2 (`docs/probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt`).
    // A redirect without them is not what the rule asks for, so the rule is
    // refused, whatever the filter order and whichever of the rule and its
    // backendRef carries each; a ResponseHeaderModifier naming no header asks
    // for nothing. Request edits stay: a redirect forwards no request for them
    // to edit. One of `Host` does not move a hostname-less redirect's
    // `Location` (same record; the redirect's own `hostname` does), which is
    // why one that runs before such a redirect is refused above. Sōzu's
    // per-frontend `redirect_template` could carry the edits, but a template
    // Sōzu cannot compile is accepted and then answered without them, and its
    // compiler is sozu-lib's, not linked here (PROTOCOL.md §13,
    // `docs/probes/redirect-template_sozu-2.3.7_2026-12-03.txt`).
    let response_edits_on: Vec<bool> = filters
        .iter()
        .filter(|(_, f)| {
            matches!(f.r#type, HttpRouteRulesFiltersType::ResponseHeaderModifier)
                && f.response_header_modifier.as_ref().is_some_and(|m| {
                    m.set.iter().flatten().next().is_some()
                        || m.add.iter().flatten().next().is_some()
                        || m.remove.iter().flatten().next().is_some()
                })
        })
        .map(|(on, _)| *on)
        .collect();
    if has_redirect && !response_edits_on.is_empty() {
        let on: Vec<bool> = response_edits_on.into_iter().chain(redirects_on).collect();
        pair_problems.push(Problem::FilterUnsupported {
            kind: format!(
                "{}ResponseHeaderModifier beside a RequestRedirect (Sōzu answers the redirect \
                 without the rule's response header edits)",
                filters_origin(&on, backend_name)
            ),
        });
        unprogrammable = true;
    }
    problems.extend(pair_problems);
    ParsedFilters {
        filters: ff,
        unprogrammable,
        unknown_value,
    }
}

/// What a filter carries that this build's generated types do not know, as
/// the `FilterUnsupported` kind that reports it: its `type`, or in the
/// sub-field its type selects a redirect's `scheme`, `statusCode` (an
/// integer the CRD holds to an enum) or path `type`, or a rewrite's path
/// `type`. The Gateway API asks for `Accepted: False` / `UnsupportedValue` on
/// the route for each; the rule is skipped rather than served without the
/// filter, because a filter is there to change what the response is.
fn unknown_filter_value(filter: &HttpRouteRulesFilters) -> Option<String> {
    match filter.r#type {
        HttpRouteRulesFiltersType::Unknown => Some(
            "a filter type this controller build does not know (its Gateway API CRDs are newer \
             than the types it was generated against)"
                .to_string(),
        ),
        HttpRouteRulesFiltersType::RequestRedirect => {
            let redirect = filter.request_redirect.as_ref()?;
            if matches!(
                redirect.scheme,
                Some(HttpRouteRulesFiltersRequestRedirectScheme::Unknown)
            ) {
                return Some("RequestRedirect scheme this controller build does not know".into());
            }
            if let Some(code) = redirect
                .status_code
                .filter(|code| !matches!(code, 301 | 302 | 303 | 307 | 308))
            {
                return Some(format!(
                    "RequestRedirect statusCode {code}, which this controller build does not know"
                ));
            }
            redirect
                .path
                .as_ref()
                .filter(|p| {
                    matches!(
                        p.r#type,
                        HttpRouteRulesFiltersRequestRedirectPathType::Unknown
                    )
                })
                .map(|_| "RequestRedirect path.type this controller build does not know".into())
        }
        HttpRouteRulesFiltersType::UrlRewrite => filter
            .url_rewrite
            .as_ref()?
            .path
            .as_ref()
            .filter(|p| matches!(p.r#type, HttpRouteRulesFiltersUrlRewritePathType::Unknown))
            .map(|_| "URLRewrite path.type this controller build does not know".into()),
        _ => None,
    }
}

/// The wire spelling of an HTTP method (`GET`, `POST`, …) via its serde rename.
fn method_string(method: &HttpRouteRulesMatchesMethod) -> Option<String> {
    serde_json::to_value(method)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
}

/// Whether the Gateway API hostname `wildcard` (`*.`-prefixed) matches every
/// name `host` stands for. A Gateway API wildcard is a suffix match over one
/// or more labels: `*.example.com` matches `a.example.com` and
/// `a.b.example.com`, never `example.com`. So `host` qualifies when it ends in
/// `.example.com` after at least one label of its own, whether it is an exact
/// name or a wildcard as deep or deeper (`*.example.com`, `*.a.example.com`).
///
/// This says which names a route and a listener share, not what Sōzu matches:
/// a wildcard reaches Sōzu as written, and Sōzu's `*.` matches exactly one
/// label (#82). Certificate coverage (`crate::tls_covers`) stays one label too,
/// as a TLS client checks it, which is why an HTTPS listener withholds the
/// deeper names no certificate is registered for ([`listener_hostnames`]).
fn wildcard_covers(wildcard: &str, host: &str) -> bool {
    wildcard.strip_prefix("*.").is_some_and(|suffix| {
        host.strip_suffix(suffix)
            .and_then(|prefix| prefix.strip_suffix('.'))
            .is_some_and(|labels| !labels.is_empty())
    })
}

/// The intersection of a route hostname and a listener hostname: the MORE
/// SPECIFIC of the two when they are compatible (`None` otherwise). When one
/// side is a wildcard covering the other, the covered — narrower — name *is*
/// the intersection: programming the route's own string when the listener is
/// the narrower side would emit a wildcard frontend and route hostnames the
/// listener never admits (the Gateway API intersects, it doesn't widen). Two
/// wildcards are either nested, and the deeper one is the intersection (`*.com`
/// on a `*.example.com` listener serves `*.example.com`), or disjoint.
fn host_intersection(route: &str, listener: &str) -> Option<String> {
    if route == listener || wildcard_covers(listener, route) {
        Some(route.to_string())
    } else if wildcard_covers(route, listener) {
        Some(listener.to_string())
    } else {
        None
    }
}

/// The hostnames a route serves on a listener: the route's hostnames intersected
/// with the listener's hostname constraint (a missing listener hostname matches
/// any; a route with no hostnames — an absent list or an empty one — inherits
/// the listener's; both missing is a catch-all `*`, which Sōzu routes as
/// `DomainRule::Any`). Several route hostnames can narrow to one name (`*.com`
/// and `*.example.com` on a `*.example.com` listener), which is listed once.
fn effective_hostnames(route: Option<&[String]>, listener: Option<&str>) -> Vec<String> {
    match (route.filter(|r| !r.is_empty()), listener) {
        (Some(routes), Some(l)) => {
            let mut hosts: Vec<String> = Vec::new();
            for host in routes.iter().filter_map(|h| host_intersection(h, l)) {
                if !hosts.contains(&host) {
                    hosts.push(host);
                }
            }
            hosts
        }
        (Some(routes), None) => routes.to_vec(),
        (None, Some(l)) => vec![l.to_string()],
        (None, None) => vec!["*".to_string()],
    }
}

/// The names the loaded certificates are registered under in Sōzu, per HTTPS
/// listener bind: what Sōzu looks a handshake's SNI up in, exactly or under a
/// `*.` one label above it, before falling back to its built-in default
/// certificate. A certificate is registered under its name override (an
/// Ingress `tls.hosts`, a Gateway listener's `hostname`) and under its CN/SAN
/// only where there is none ([`crate::extract_cert`]), so a SAN the override
/// leaves out is no name here. Arbitration
/// ([`crate::arbitrate_certificate_names`]) moves a name between the
/// claimants at a bind, never off it, so the set is final once every
/// certificate is loaded. It is built once per build and only looked up
/// afterwards ([`crate::tls_covers`], two lookups per name): tenants set both
/// how many names it holds and how many names their routes look up in it.
fn registered_sni_names(certificates: &[ClaimedCert]) -> BTreeMap<SocketAddr, BTreeSet<String>> {
    let mut names: BTreeMap<SocketAddr, BTreeSet<String>> = BTreeMap::new();
    for c in certificates {
        names
            .entry(c.cert.cert.listener)
            .or_default()
            .extend(c.cert.cert.names.iter().map(|n| n.to_ascii_lowercase()));
    }
    names
}

/// The hostnames a route serves on listener `l` ([`effective_hostnames`]),
/// split into those programmed and those an HTTPS listener withholds.
///
/// A name more than one label under an HTTPS listener's wildcard
/// (`a.b.example.com` or `*.b.example.com` on `*.example.com`) is beyond the
/// listener's own certificate, registered under the listener's hostname,
/// which covers one label for Sōzu's SNI lookup as for a TLS client. Sōzu
/// would answer its handshake with its built-in default certificate, a SAN
/// naming it or not (measured on 2.3.7,
/// `docs/probes/deep-sni_sozu-2.3.7_2026-12-03.txt`), so the name is served
/// only when a certificate at the same bind is registered for it, exactly or
/// under a `*.` one label above it (`registered`, see
/// [`registered_sni_names`]); otherwise it is withheld, for the caller to
/// report. An HTTP listener, and an HTTPS one without a hostname, keep every
/// name; those the latter serves without a certificate for them are reported
/// ([`default_certificate_hostnames`]).
fn listener_hostnames(
    route: Option<&[String]>,
    l: &ListenerInfo,
    registered: &BTreeMap<SocketAddr, BTreeSet<String>>,
) -> (Vec<String>, Vec<String>) {
    let hosts = effective_hostnames(route, l.hostname.as_deref());
    let (Some(ListenerProtocol::Https), Some(own)) = (l.protocol, l.hostname.as_deref()) else {
        return (hosts, Vec::new());
    };
    let own = BTreeSet::from([own.to_ascii_lowercase()]);
    let at_bind = l.bind.and_then(|bind| registered.get(&bind));
    hosts.into_iter().partition(|host| {
        let host = host.to_ascii_lowercase();
        crate::tls_covers(&own, &host)
            || at_bind.is_some_and(|names| crate::tls_covers(names, &host))
    })
}

/// Of the names `hosts` a route attaches to listener `l`, those Sōzu answers
/// with its built-in default certificate, no certificate at the same bind
/// being registered for them (`registered`, see [`registered_sni_names`]).
///
/// Only an HTTPS listener without a hostname has any: with one,
/// [`listener_hostnames`] withholds them. Here they are served, as they always
/// were, and reported once arbitration tells which still have a frontend. The
/// catch-all `*` of a route without hostnames is no name a certificate could be
/// expected to cover, so it is left out.
fn default_certificate_hostnames(
    l: &ListenerInfo,
    hosts: &[String],
    registered: &BTreeMap<SocketAddr, BTreeSet<String>>,
) -> Vec<String> {
    if l.protocol != Some(ListenerProtocol::Https) || l.hostname.is_some() {
        return Vec::new();
    }
    let at_bind = l.bind.and_then(|bind| registered.get(&bind));
    let covered = |host: &str| {
        at_bind.is_some_and(|names| {
            crate::tls_covers(names, host)
                // A certificate naming the bare `*` answers for one label, as
                // any wildcard does in Sōzu's lookup.
                || (!host.contains('.') && names.contains("*"))
        })
    };
    let mut uncovered: Vec<String> = Vec::new();
    for host in hosts {
        if host != "*" && !covered(&host.to_ascii_lowercase()) && !uncovered.contains(host) {
            uncovered.push(host.clone());
        }
    }
    uncovered
}

// ----------------------------------------------------------------------------
// Layer-4 routes (TCPRoute / UDPRoute)
// ----------------------------------------------------------------------------

/// A TCPRoute or UDPRoute flattened into the one shape they share.
///
/// The two CRDs are structurally identical — `rules` is `minItems: 1,
/// maxItems: 1`, the rule carries `backendRefs` and nothing else, there is no
/// hostname, no match and no filter — but kopium generates them as two
/// unrelated type trees. Flattening once here is cheaper than a trait over
/// four borrowed accessor types, and the count of layer-4 routes is small.
struct L4RouteView {
    kind: RouteKind,
    protocol: ir::L4Protocol,
    namespace: String,
    name: String,
    uid: Option<String>,
    /// Tie-break key for a port two routes both claim. Absent on an object the
    /// apiserver somehow never stamped, which sorts last: an established route
    /// should not lose its port to one whose age we cannot establish.
    creation: Option<String>,
    parent_refs: Vec<ParentRefView>,
    backend_refs: Vec<BackendRefView>,
}

struct ParentRefView {
    group: Option<String>,
    kind: Option<String>,
    name: String,
    namespace: Option<String>,
    port: Option<i32>,
    section_name: Option<String>,
}

/// A route's `backendRef`, whatever its kind.
struct BackendRefView {
    group: Option<String>,
    kind: Option<String>,
    name: String,
    namespace: Option<String>,
    port: Option<i32>,
    weight: Option<i32>,
    /// Per-backendRef filters, which no layer-4 route has.
    has_filters: bool,
}

/// `metadata.creationTimestamp` as its RFC 3339 spelling, which sorts
/// chronologically as a string (fixed-width, UTC, `Z`-suffixed).
fn creation_key(
    meta: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
) -> Option<String> {
    meta.creation_timestamp.as_ref().map(|t| t.0.to_string())
}

impl L4RouteView {
    fn of_tcp(route: &TcpRoute) -> Self {
        let (namespace, name) = meta_nn(&route.metadata.namespace, &route.metadata.name);
        Self {
            kind: RouteKind::TcpRoute,
            protocol: ir::L4Protocol::Tcp,
            namespace,
            name,
            uid: crate::obj_uid(&route.metadata),
            creation: creation_key(&route.metadata),
            parent_refs: route
                .spec
                .parent_refs
                .iter()
                .flatten()
                .map(|p| ParentRefView {
                    group: p.group.clone(),
                    kind: p.kind.clone(),
                    name: p.name.clone(),
                    namespace: p.namespace.clone(),
                    port: p.port,
                    section_name: p.section_name.clone(),
                })
                .collect(),
            backend_refs: route
                .spec
                .rules
                .iter()
                .flat_map(|r| r.backend_refs.iter())
                .map(|b| BackendRefView {
                    group: b.group.clone(),
                    kind: b.kind.clone(),
                    name: b.name.clone(),
                    namespace: b.namespace.clone(),
                    port: b.port,
                    weight: b.weight,
                    has_filters: false,
                })
                .collect(),
        }
    }

    fn of_udp(route: &UdpRoute) -> Self {
        let (namespace, name) = meta_nn(&route.metadata.namespace, &route.metadata.name);
        Self {
            kind: RouteKind::UdpRoute,
            protocol: ir::L4Protocol::Udp,
            namespace,
            name,
            uid: crate::obj_uid(&route.metadata),
            creation: creation_key(&route.metadata),
            parent_refs: route
                .spec
                .parent_refs
                .iter()
                .flatten()
                .map(|p| ParentRefView {
                    group: p.group.clone(),
                    kind: p.kind.clone(),
                    name: p.name.clone(),
                    namespace: p.namespace.clone(),
                    port: p.port,
                    section_name: p.section_name.clone(),
                })
                .collect(),
            backend_refs: route
                .spec
                .rules
                .iter()
                .flat_map(|r| r.backend_refs.iter())
                .map(|b| BackendRefView {
                    group: b.group.clone(),
                    kind: b.kind.clone(),
                    name: b.name.clone(),
                    namespace: b.namespace.clone(),
                    port: b.port,
                    weight: b.weight,
                    has_filters: false,
                })
                .collect(),
        }
    }

    /// `namespace/name`, how a conflict names the route that won.
    fn key(&self) -> String {
        format!("{}/{}", self.namespace, self.name)
    }

    /// Whether the rule splits its traffic over several `backendRefs`, through
    /// a cluster of the route's own ([`weighted`]), rather than routing to one
    /// Service port's cluster.
    fn is_weighted(&self) -> bool {
        self.backend_refs.len() > 1
    }

    /// `(namespace, name)` of the Service a single-`backendRef` rule names;
    /// `None` for a weighted rule, whose cluster serves several.
    fn backend_service(&self) -> Option<(String, String)> {
        if self.is_weighted() {
            return None;
        }
        self.backend_refs.first().map(|br| {
            (
                br.namespace
                    .clone()
                    .unwrap_or_else(|| self.namespace.clone()),
                br.name.clone(),
            )
        })
    }
}

/// One claim a route parent makes on a layer-4 socket, held until conflicts are
/// resolved. Two routes cannot share a socket — there is no hostname to
/// multiplex on — so exactly one claim per socket survives.
struct L4Claim {
    protocol: ir::L4Protocol,
    listener: SocketAddr,
    /// The port the listener *declares* — what a user reads and dials. Carried
    /// separately from `listener`, which holds the in-pod bind: a conflict
    /// message naming the bind would name a number nobody wrote down.
    advertised: u16,
    /// The cluster the socket forwards to; `None` for a route that holds the
    /// socket and forwards nothing ([`L4Backend::Refused`]).
    cluster_id: Option<String>,
    /// `namespace/name` of the backend Service, and whether it turns a health
    /// check on itself: what a dropped health check is reported against. A
    /// weighted rule's cluster is its own, so no other route or protocol can
    /// take its check: it carries the cluster id, and its Services' checks are
    /// settled and reported where it is built ([`weighted::resolve`]).
    service: String,
    asks_for_health_check: bool,
    /// Where a loss is reported: index into the route results, then into that
    /// result's parents.
    route: usize,
    parent: usize,
    /// Tie-break: oldest `creationTimestamp` first (absent last), then
    /// `namespace/name`.
    order: (bool, String, String),
}

/// A layer-4 route parent whose claim ended up routing: its socket's winner,
/// or a benign duplicate of the winner. Everything the settlements that run
/// after this module returns need (`crate::settle_health_checks`,
/// `crate::backend_tls`): which cluster carries TCP or UDP, which Service
/// ports it reaches, and where to report a check lost to UDP or a port a
/// BackendTLSPolicy closes.
pub(crate) struct L4Carrier {
    pub(crate) protocol: ir::L4Protocol,
    pub(crate) cluster_id: String,
    /// The Service ports the carrier forwards to, as the ids of their own
    /// clusters: `cluster_id` itself for a single reference; for a weighted
    /// rule, whose cluster is the route's own, the ports of its references
    /// with a positive weight ([`weighted::Plan::port_clusters()`]).
    pub(crate) port_clusters: Vec<String>,
    /// `namespace/name` of the backend Service.
    pub(crate) service: String,
    /// The Service turns the check on itself (`sozu.io/health-check: tcp`).
    pub(crate) asks_for_health_check: bool,
    /// Index into the route results, then into that result's parents.
    pub(crate) route: usize,
    pub(crate) parent: usize,
    /// `namespace/name` of the route, how a report names it.
    pub(crate) route_name: String,
}

/// What a layer-4 route parent claims its sockets with, when it claims them.
enum L4Backend {
    /// The cluster the socket forwards to: a Service port's, or a weighted
    /// rule's own ([`weighted::cluster_id`]).
    Cluster(String),
    /// The single backendRef names a port its Service exposes only over
    /// another protocol ([`Problem::ServicePortProtocolMismatch`]). The route
    /// keeps its claim, so the refusal never hands an older route's socket to
    /// a younger one, and forwards nothing: no frontend, so Sōzu binds no
    /// listener there and a connection is refused, a datagram dropped, as for
    /// an unclaimed port. Such a route resolved its port before layer-4 routes
    /// chose it by protocol; releasing its socket would move the port to
    /// another route on the upgrade. A weighted rule never claims this way:
    /// it was never programmed before, so it has no socket to keep, and such a
    /// reference is invalid there like any other ([`weighted::resolve`]).
    Refused,
}

/// Resolve one layer-4 route's backendRefs down to what its parents claim
/// their sockets with.
///
/// Several `backendRefs` are a weighted split, resolved to a cluster of the
/// route's own ([`weighted::resolve`]). A single one keeps its Service port's
/// cluster, and every rejection HTTPRoute applies to it holds unchanged:
/// Sōzu dials Services only, and a lone `weight: 0` — the drain pattern, easy
/// to forget down here — is refused rather than served all the traffic.
///
/// `None` claims no socket: the reference names nothing that exists, is not
/// permitted, or names something Sōzu cannot forward to. A single reference
/// to a port of another protocol claims its socket ([`L4Backend::Refused`]).
#[allow(clippy::too_many_arguments)]
fn resolve_l4_backend(
    inputs: &Inputs,
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    weighted_plans: &mut BTreeMap<String, weighted::Plan>,
    referenced: &mut BTreeSet<String>,
    view: &L4RouteView,
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) -> Option<L4Backend> {
    if view.is_weighted() {
        return weighted::resolve(
            inputs,
            index,
            weighted_plans,
            referenced,
            view,
            problems,
            resolved_refs,
            resolved_refs_reason,
        )
        .map(L4Backend::Cluster);
    }
    // The CRD requires at least one backendRef; an empty list means the object
    // predates that validation or reached us some other way. There is no
    // redirect-style backend-less rule at layer 4, so there is nothing to route.
    let Some(br) = view.backend_refs.first() else {
        problems.push(Problem::NoReadyEndpoints {
            service: "<none>".to_string(),
        });
        fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
        return None;
    };
    let is_service = br.group.as_deref().unwrap_or("").is_empty()
        && br.kind.as_deref().unwrap_or("Service") == "Service";
    if !is_service {
        problems.push(Problem::NonServiceBackend);
        fail_ref(resolved_refs, resolved_refs_reason, "InvalidKind");
        return None;
    }
    if br.weight == Some(0) {
        problems.push(Problem::ZeroWeightBackendUnsupported {
            service: br.name.clone(),
        });
        fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
        return None;
    }
    let backend_ns = br
        .namespace
        .clone()
        .unwrap_or_else(|| view.namespace.clone());
    if backend_ns != view.namespace
        && !reference_granted(
            inputs,
            &backend_ns,
            "",
            "Service",
            &br.name,
            &view.namespace,
            GW_GROUP,
            view.kind.as_str(),
        )
    {
        problems.push(Problem::BackendRefNotPermitted {
            reference: format!("Service {backend_ns}/{}", br.name),
        });
        fail_ref(resolved_refs, resolved_refs_reason, "RefNotPermitted");
        return None;
    }
    let Some(port) = br.port else {
        problems.push(Problem::ServicePortNotFound {
            service: br.name.clone(),
            port: "<unspecified>".to_string(),
        });
        fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
        return None;
    };
    match add_service_route(
        index,
        clusters,
        backends,
        referenced,
        &backend_ns,
        &br.name,
        // The entry of the route's own protocol, and no other: a UDPRoute
        // forwarded to a TCP entry's pod port would reach a port the Service
        // never declared for datagrams.
        &PortRef::L4Number(port, view.protocol),
        problems,
    ) {
        Err(problem) => {
            let refused = matches!(problem, Problem::ServicePortProtocolMismatch { .. });
            fail_ref(
                resolved_refs,
                resolved_refs_reason,
                unresolved_reason(&problem),
            );
            problems.push(problem);
            refused.then_some(L4Backend::Refused)
        }
        Ok((cid, has_endpoints)) => {
            if let Some(problem) = crate::external_name_problem(index, &backend_ns, &br.name) {
                fail_ref(
                    resolved_refs,
                    resolved_refs_reason,
                    unresolved_reason(&problem),
                );
                problems.push(problem);
            } else if !has_endpoints {
                problems.push(Problem::NoReadyEndpoints {
                    service: br.name.clone(),
                });
            }
            Some(L4Backend::Cluster(cid))
        }
    }
}

/// Attach the layer-4 routes to our Gateways' TCP/UDP listeners, resolve the
/// port conflicts they can create, and emit the surviving [`ir::L4Frontend`]s.
///
/// **Conflicts are settled here, not in the translator.** The translator's
/// `check_l4_conflicts` returns an error that `reconcile` propagates with `?`,
/// which fails the *entire* reconcile — every HTTP route in the cluster
/// included. One tenant's second TCPRoute must not be able to stop routing for
/// everyone else, so only the winning frontend is emitted, with a Problem on
/// the losing route. Both routes remain accepted and count as attached: route
/// attachment describes the parent relationship, not which backend gets traffic.
/// The translator's guard is left as a net that should never fire. A route
/// whose backendRef resolves contends, and so does one naming a port of
/// another protocol, which wins its socket to forward nothing
/// ([`L4Backend::Refused`]); any other unresolved route does not. A weighted
/// rule contends as [`weighted::resolve`] says: unless a reference with a
/// positive weight is invalid, a port of another protocol included.
///
/// The tie-break is oldest `creationTimestamp`, then `namespace/name`. The
/// second key is not decoration: `creationTimestamp` has one-second
/// granularity, so two routes applied together routinely tie, and without it
/// the winner would follow cache iteration order and flip between reconciles.
#[allow(clippy::too_many_arguments)]
fn attach_l4_routes(
    inputs: &Inputs,
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    gw_listeners: &BTreeMap<(String, String), Vec<ListenerInfo>>,
    routes: &mut Vec<RouteResult>,
    attached: &mut BTreeMap<(String, String, String), i32>,
) -> (Vec<ir::L4Frontend>, Vec<L4Carrier>) {
    let mut views: Vec<L4RouteView> = Vec::new();
    views.extend(inputs.tcp_routes.iter().map(|r| L4RouteView::of_tcp(r)));
    views.extend(inputs.udp_routes.iter().map(|r| L4RouteView::of_udp(r)));

    let mut claims: Vec<L4Claim> = Vec::new();
    // Each weighted route's index into `routes`, and its own cluster's id;
    // and what each such cluster is built from once the sockets are settled.
    let mut weighted_routes: Vec<(usize, String)> = Vec::new();
    let mut weighted_plans: BTreeMap<String, weighted::Plan> = BTreeMap::new();
    for view in &views {
        let mut parents = Vec::new();
        let mut route_listeners = BTreeSet::new();
        for pref in &view.parent_refs {
            let is_gateway = pref.group.as_deref().unwrap_or(GW_GROUP) == GW_GROUP
                && pref.kind.as_deref().unwrap_or("Gateway") == "Gateway";
            if !is_gateway {
                continue;
            }
            let gw_ns = pref
                .namespace
                .clone()
                .unwrap_or_else(|| view.namespace.clone());
            let Some(listeners) = gw_listeners.get(&(gw_ns.clone(), pref.name.clone())) else {
                continue; // not one of our Gateways
            };
            let addressable: Vec<&ListenerInfo> = listeners
                .iter()
                .filter(|l| l.routable)
                .filter(|l| pref.section_name.as_ref().is_none_or(|sn| sn == &l.name))
                .filter(|l| pref.port.is_none_or(|p| p == l.port))
                .collect();
            let candidates: Vec<&ListenerInfo> = addressable
                .iter()
                .copied()
                .filter(|l| l.accepted)
                // A TCPRoute on an HTTP listener is `NotAllowedByListeners`,
                // not `NoMatchingParent`: the parentRef addressed a listener,
                // that listener just does not serve this kind.
                .filter(|l| l.admits_kind(view.kind))
                .filter(|l| l.allow_from.admits(&view.namespace, &gw_ns, index))
                .collect();

            let mut problems = Vec::new();
            let mut resolved_refs = true;
            let mut resolved_refs_reason = "ResolvedRefs";
            let (accepted, accepted_reason) = if addressable.is_empty() {
                (false, "NoMatchingParent")
            } else if candidates.is_empty() {
                (false, "NotAllowedByListeners")
            } else {
                // Count each route once per listener, even when several
                // parentRefs select it or its backend cannot be resolved.
                route_listeners.extend(
                    candidates
                        .iter()
                        .map(|l| (gw_ns.clone(), pref.name.clone(), l.name.clone())),
                );
                let claimed = resolve_l4_backend(
                    inputs,
                    index,
                    clusters,
                    backends,
                    &mut weighted_plans,
                    referenced,
                    view,
                    &mut problems,
                    &mut resolved_refs,
                    &mut resolved_refs_reason,
                )
                .map(|backend| match backend {
                    L4Backend::Cluster(cluster_id) => Some(cluster_id),
                    L4Backend::Refused => None,
                });
                if let Some(cluster_id) = claimed {
                    let (service, asks_for_health_check) = match view.backend_service() {
                        Some((service_ns, service_name)) => {
                            let svc = index
                                .services
                                .get(&(service_ns.clone(), service_name.clone()))
                                .copied();
                            (
                                format!("{service_ns}/{service_name}"),
                                crate::service_asks_for_health_check(svc, index.health_check),
                            )
                        }
                        // A weighted rule, which always names its own cluster.
                        None => (cluster_id.clone().unwrap_or_default(), false),
                    };
                    // One claim per (parent, socket). A parentRef without a
                    // sectionName can address several listeners; each is its own
                    // socket and its own possible conflict.
                    for l in candidates.iter().filter(|l| l.programmed) {
                        let Some(bind) = l.bind else { continue };
                        claims.push(L4Claim {
                            protocol: view.protocol,
                            listener: bind,
                            advertised: u16::try_from(l.port).unwrap_or_default(),
                            cluster_id: cluster_id.clone(),
                            service: service.clone(),
                            asks_for_health_check,
                            route: routes.len(),
                            parent: parents.len(),
                            order: (
                                view.creation.is_none(),
                                view.creation.clone().unwrap_or_default(),
                                view.key(),
                            ),
                        });
                    }
                }
                // Accepted is about binding to this parent; a backendRef we
                // cannot resolve downgrades ResolvedRefs, not Accepted — the
                // same split the HTTPRoute path applies.
                (true, "Accepted")
            };

            parents.push(RouteParentResult {
                gateway_namespace: gw_ns,
                gateway_name: pref.name.clone(),
                section_name: pref.section_name.clone(),
                port: pref.port,
                accepted,
                accepted_reason,
                resolved_refs,
                resolved_refs_reason,
                problems,
                dropped_rules: Vec::new(),
            });
        }
        for listener in route_listeners {
            *attached.entry(listener).or_insert(0) += 1;
        }
        if !parents.is_empty() {
            if view.is_weighted() {
                weighted_routes.push((
                    routes.len(),
                    weighted::cluster_id(view.kind, &view.namespace, &view.name),
                ));
            }
            routes.push(RouteResult {
                kind: view.kind,
                namespace: view.namespace.clone(),
                name: view.name.clone(),
                uid: view.uid.clone(),
                parents,
            });
        }
    }

    // Settle the sockets. Sorted by the documented tie-break so the winner is
    // a property of the objects, never of iteration order. The claim index
    // breaks a remaining tie within one route, keeping the pass deterministic.
    let mut settled: Vec<usize> = (0..claims.len()).collect();
    settled.sort_by(|a, b| (&claims[*a].order, *a).cmp(&(&claims[*b].order, *b)));

    let mut l4_frontends = Vec::new();
    let mut winners: BTreeMap<(ir::L4Protocol, SocketAddr), (Option<String>, String)> =
        BTreeMap::new();
    // Every claim that ends up holding its socket: the socket's winner and its
    // benign duplicates. Those with a cluster route.
    let mut routing: Vec<usize> = Vec::new();
    for i in settled {
        let claim = &claims[i];
        let socket = (claim.protocol, claim.listener);
        match winners.get(&socket) {
            None => {
                winners.insert(socket, (claim.cluster_id.clone(), claim.order.2.clone()));
                // A refused winner holds the socket with no frontend.
                if let Some(cluster_id) = &claim.cluster_id {
                    l4_frontends.push(ir::L4Frontend {
                        protocol: claim.protocol,
                        listener: claim.listener,
                        cluster_id: cluster_id.clone(),
                    });
                }
                routing.push(i);
            }
            // Same socket, same cluster: two routes (or two parentRefs of one
            // route) asking for the identical thing. Sōzu would apply either
            // with the same effect, so this is a benign overlap, not a clash.
            // So are two refused claims: neither forwards anything.
            Some((cluster, _)) if *cluster == claim.cluster_id => routing.push(i),
            Some((_, winner)) => {
                let problem = Problem::L4RouteConflict {
                    port: claim.advertised,
                    protocol: l4_protocol_name(claim.protocol),
                    winner: winner.clone(),
                };
                let parent = &mut routes[claim.route].parents[claim.parent];
                if !parent.problems.contains(&problem) {
                    parent.problems.push(problem);
                }
            }
        }
    }
    l4_frontends.sort_by_key(|f| (f.protocol, f.listener));
    let routed: BTreeSet<&str> = routing
        .iter()
        .filter_map(|i| claims[*i].cluster_id.as_deref())
        .collect();
    // Read before `build_routed` takes the plans.
    let pooled: BTreeMap<String, Vec<String>> = weighted_plans
        .iter()
        .map(|(id, plan)| (id.clone(), plan.port_clusters().iter().cloned().collect()))
        .collect();
    weighted::build_routed(
        index,
        weighted_plans,
        &weighted_routes,
        &routed,
        clusters,
        backends,
        routes,
    );
    let carriers = routing
        .into_iter()
        .filter_map(|i| {
            let claim = &claims[i];
            let cluster_id = claim.cluster_id.clone()?;
            let port_clusters = pooled
                .get(&cluster_id)
                .cloned()
                .unwrap_or_else(|| vec![cluster_id.clone()]);
            Some(L4Carrier {
                protocol: claim.protocol,
                cluster_id,
                port_clusters,
                service: claim.service.clone(),
                asks_for_health_check: claim.asks_for_health_check,
                route: claim.route,
                parent: claim.parent,
                route_name: claim.order.2.clone(),
            })
        })
        .collect();
    (l4_frontends, carriers)
}

/// Is a cross-namespace reference allowed by a `ReferenceGrant` in the target
/// namespace?
#[allow(clippy::too_many_arguments)]
fn reference_granted(
    inputs: &Inputs,
    to_ns: &str,
    to_group: &str,
    to_kind: &str,
    to_name: &str,
    from_ns: &str,
    from_group: &str,
    from_kind: &str,
) -> bool {
    inputs.reference_grants.iter().any(|grant| {
        let grant_ns = grant.metadata.namespace.as_deref().unwrap_or("default");
        grant_ns == to_ns
            && grant
                .spec
                .from
                .iter()
                .any(|f| f.group == from_group && f.kind == from_kind && f.namespace == from_ns)
            && grant.spec.to.iter().any(|t| {
                t.group == to_group
                    && t.kind == to_kind
                    && t.name.as_deref().is_none_or(|n| n == to_name)
            })
    })
}

#[cfg(test)]
mod tests {
    use super::{
        as_rule_filters, effective_hostnames, host_intersection, wildcard_covers, KindHolds,
    };
    use sozu_gw_gateway_api::httproute::HttpRouteRulesBackendRefsFilters;

    #[test]
    fn an_empty_route_hostname_list_reads_as_an_absent_one() {
        // `hostnames: []` names no hostname: it inherits the listener's, or is
        // the catch-all without one — never an empty intersection, which would
        // leave the route attached to nothing.
        for listener in [None, Some("app.example.com"), Some("*.example.com")] {
            assert_eq!(
                effective_hostnames(Some(&[]), listener),
                effective_hostnames(None, listener),
                "listener hostname {listener:?}"
            );
        }
        assert_eq!(effective_hostnames(Some(&[]), None), ["*"]);
        assert_eq!(
            effective_hostnames(Some(&[]), Some("app.example.com")),
            ["app.example.com"]
        );
    }

    /// Every field of every filter a backendRef can carry comes through the
    /// conversion to a rule filter, so the drift guard in `as_rule_filters`
    /// never refuses what the generated types can hold.
    #[test]
    fn every_backend_ref_filter_field_converts_whole() {
        let json = serde_json::json!([
            { "type": "RequestHeaderModifier", "requestHeaderModifier": {
                "set": [{ "name": "a", "value": "1" }],
                "add": [{ "name": "b", "value": "2" }],
                "remove": ["c"] } },
            { "type": "ResponseHeaderModifier", "responseHeaderModifier": {
                "set": [{ "name": "a", "value": "1" }],
                "add": [{ "name": "b", "value": "2" }],
                "remove": ["c"] } },
            { "type": "RequestMirror", "requestMirror": {
                "backendRef": { "group": "", "kind": "Service", "name": "m",
                    "namespace": "ns", "port": 80 },
                "fraction": { "numerator": 1, "denominator": 2 },
                "percent": 50 } },
            { "type": "RequestRedirect", "requestRedirect": {
                "hostname": "h.example.com",
                "path": { "type": "ReplaceFullPath", "replaceFullPath": "/f",
                    "replacePrefixMatch": "/p" },
                "port": 8443, "scheme": "https", "statusCode": 301 } },
            { "type": "URLRewrite", "urlRewrite": {
                "hostname": "h.example.com",
                "path": { "type": "ReplacePrefixMatch", "replaceFullPath": "/f",
                    "replacePrefixMatch": "/p" } } },
            { "type": "ExtensionRef", "extensionRef": {
                "group": "example.com", "kind": "Filter", "name": "f" } },
            { "type": "CORS", "cors": {
                "allowCredentials": true, "allowHeaders": ["h"], "allowMethods": ["GET"],
                "allowOrigins": ["https://o.example"], "exposeHeaders": ["e"], "maxAge": 5 } },
            // A type this build does not know reads as `Unknown` on both sides.
            { "type": "Unknown" }
        ]);
        let filters: Vec<HttpRouteRulesBackendRefsFilters> =
            serde_json::from_value(json.clone()).expect("backendRef filters");
        let converted = as_rule_filters(&filters).expect("every filter converts");
        assert_eq!(serde_json::to_value(converted).unwrap(), json);
    }

    /// Whether `wildcard` covers `host` as Sōzu matches it, and so as it
    /// would merge two route kinds' rules: exactly one label under its `*.`
    /// (#82), never another wildcard. Its own oracle, not
    /// `host_intersection`, which reads a Gateway API wildcard over one or
    /// more labels.
    fn sozu_covers(wildcard: &str, host: &str) -> bool {
        wildcard.strip_prefix("*.").is_some_and(|suffix| {
            host.split_once('.')
                .is_some_and(|(label, rest)| !label.is_empty() && label != "*" && rest == suffix)
        })
    }

    /// The name two effective hostnames of one listener share in Sōzu, if
    /// any: `*` shares every name, a wildcard the names one label under it.
    fn hostnames_meet(a: &str, b: &str) -> Option<String> {
        match (a, b) {
            ("*", other) | (other, "*") => Some(other.to_string()),
            _ if a == b => Some(a.to_string()),
            _ if sozu_covers(a, b) => Some(b.to_string()),
            _ if sozu_covers(b, a) => Some(a.to_string()),
            _ => None,
        }
    }

    /// What [`KindHolds::meets`] answers, found by scanning every name held,
    /// exact names first, each map in its order.
    fn scan<'a>(holds: &'a KindHolds, hostname: &str) -> Option<(String, &'a str)> {
        holds
            .exact
            .iter()
            .chain(&holds.patterns)
            .find_map(|(held, route)| {
                hostnames_meet(hostname, held).map(|shared| (shared, route.as_str()))
            })
    }

    /// Every subset of a pool of names held, against every name of the pool
    /// asked: the indexed lookup answers what a scan of every name finds.
    #[test]
    fn a_lookup_finds_what_a_scan_of_every_held_name_finds() {
        let pool = [
            "*",
            "*.example.com",
            "*.other.com",
            "a.example.com",
            "b.example.com",
            "a.b.example.com",
            "example.com",
            "localhost",
            "a.other.com",
        ];
        for subset in 0u32..(1 << pool.len()) {
            let mut holds = KindHolds::default();
            for (i, name) in pool.iter().enumerate() {
                if subset & (1 << i) != 0 {
                    holds.hold(name.to_string(), &format!("HTTPRoute demo/{name}"));
                }
            }
            for asked in pool
                .iter()
                .chain(&["*.b.example.com", "c.example.com", "com"])
            {
                assert_eq!(
                    holds.meets(asked),
                    scan(&holds, asked),
                    "{asked} against {subset:#b}"
                );
            }
        }
    }

    /// Exact names of one kind against disjoint exact names of the other is
    /// a lookup per name, never a scan of the other kind's names: one tenant
    /// can attach as many hostnames as it likes, and arbitration runs inline
    /// in the global reconcile.
    #[test]
    fn disjoint_exact_names_are_settled_by_lookups() {
        const NAMES: usize = 20_000;
        let mut holds = KindHolds::default();
        for i in 0..NAMES {
            holds.hold(format!("h{i}.http.example.com"), "HTTPRoute demo/web");
        }
        // A wildcard and `*` held too, as a listener without a hostname and
        // a wildcard route would.
        let asked: Vec<String> = (0..NAMES)
            .map(|i| format!("g{i}.grpc.example.com"))
            .chain((0..NAMES).map(|i| format!("*.g{i}.grpc.example.com")))
            .collect();
        let started = std::time::Instant::now();
        assert!(asked.iter().all(|hostname| holds.meets(hostname).is_none()));
        let elapsed = started.elapsed();
        // A few milliseconds in a debug build. A scan of the held names per
        // lookup, as a first version did, took 50 s on the same input.
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "{} lookups against {NAMES} names took {elapsed:?}",
            asked.len()
        );
    }

    #[test]
    fn wildcard_covers_one_or_more_labels() {
        assert!(wildcard_covers("*.example.com", "a.example.com"));
        // The Gateway API's wildcard is a suffix match, dots included.
        assert!(wildcard_covers("*.example.com", "a.b.example.com"));
        assert!(wildcard_covers("*.example.com", "a.b.c.example.com"));
        assert!(!wildcard_covers("*.example.com", "example.com"));
        // Not a suffix-string match: `notexample.com` must not count.
        assert!(!wildcard_covers("*.example.com", "a.notexample.com"));
        assert!(!wildcard_covers("*.example.com", "a.b.notexample.com"));
        // A wildcard as deep or deeper is covered; a shallower one is not.
        assert!(wildcard_covers("*.example.com", "*.example.com"));
        assert!(wildcard_covers("*.example.com", "*.a.example.com"));
        assert!(wildcard_covers("*.com", "*.example.com"));
        assert!(!wildcard_covers("*.example.com", "*.com"));
        // Only `*.`-prefixed patterns are wildcards; a bare `*` (the builder's
        // catch-all spelling, not representable as a Gateway hostname) is not.
        assert!(!wildcard_covers("*", "example.com"));
        assert!(!wildcard_covers("a.example.com", "a.example.com"));
    }

    #[test]
    fn certificate_coverage_stays_one_label() {
        // The listener intersection reads a wildcard over several labels; a
        // TLS host does not, because a client checking the certificate does
        // not either (RFC 6125). The two must not be merged.
        let tls_hosts = std::collections::BTreeSet::from(["*.example.com".to_string()]);
        assert!(crate::tls_covers(&tls_hosts, "a.example.com"));
        assert!(!crate::tls_covers(&tls_hosts, "a.b.example.com"));
        assert!(wildcard_covers("*.example.com", "a.b.example.com"));
    }

    #[test]
    fn host_intersection_picks_the_more_specific_name() {
        // Equal → either.
        assert_eq!(
            host_intersection("app.example.com", "app.example.com").as_deref(),
            Some("app.example.com")
        );
        // Wildcard route × specific listener → the listener (narrower) wins.
        assert_eq!(
            host_intersection("*.example.com", "test.example.com").as_deref(),
            Some("test.example.com")
        );
        // Specific route × wildcard listener → the route (narrower) wins.
        assert_eq!(
            host_intersection("test.example.com", "*.example.com").as_deref(),
            Some("test.example.com")
        );
        // Several labels under the wildcard, either side.
        assert_eq!(
            host_intersection("foo.bar.wildcard.io", "*.wildcard.io").as_deref(),
            Some("foo.bar.wildcard.io")
        );
        assert_eq!(
            host_intersection("*.com", "abc.example.com").as_deref(),
            Some("abc.example.com")
        );
        // Two wildcards: the deeper one, whichever side carries it.
        assert_eq!(
            host_intersection("*.com", "*.example.com").as_deref(),
            Some("*.example.com")
        );
        assert_eq!(
            host_intersection("*.foo.example.com", "*.example.com").as_deref(),
            Some("*.foo.example.com")
        );
        // Incompatible → empty intersection.
        assert_eq!(host_intersection("a.example.com", "b.example.com"), None);
        assert_eq!(host_intersection("*.example.com", "example.com"), None);
        assert_eq!(host_intersection("example.com", "*.example.com"), None);
        assert_eq!(host_intersection("*.example.com", "*.example.net"), None);
        assert_eq!(
            host_intersection("*.a.example.com", "*.b.example.com"),
            None
        );
    }

    #[test]
    fn route_hostnames_narrowed_to_one_name_are_listed_once() {
        let routes =
            ["*.com", "*.example.com", "a.b.example.com", "example.net"].map(str::to_string);
        assert_eq!(
            effective_hostnames(Some(&routes), Some("*.example.com")),
            ["*.example.com", "a.b.example.com"]
        );
        assert_eq!(
            effective_hostnames(Some(&routes), Some("a.b.example.com")),
            ["a.b.example.com"]
        );
        assert!(effective_hostnames(Some(&routes), Some("example.org")).is_empty());
    }
}
