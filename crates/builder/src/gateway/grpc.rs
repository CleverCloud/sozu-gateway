//! `GRPCRoute` → the same IR as `HTTPRoute`.
//!
//! A gRPC call is an HTTP/2 `POST` to `/<service>/<method>`, so a GRPCRoute
//! compiles into the frontends an HTTPRoute would, on the same listeners and
//! through the same arbitration:
//!
//! - a method match becomes a path rule ([`method_path`]): an `Exact` service
//!   and method the `Exact` path `/service/method`, restricted to `POST`, a
//!   service alone the element-boundary prefix `/service`, a method alone or a
//!   `RegularExpression` a regex on the two path segments; no method match is
//!   the root prefix, every request;
//! - header matches become Sōzu header predicates through the HTTPRoute code,
//!   with its refusals and its precedence lifting (`lift_header_matches`), on
//!   a match naming an `Exact` service or no method at all only (below);
//! - the filters of the rule and of its only backendRef are read as the
//!   HTTPRoute filters they spell ([`parse_filters`]): `RequestHeaderModifier`
//!   and `ResponseHeaderModifier` become the same frontend header edits, with
//!   the same refusals; `RequestMirror` is reported and the rule routes
//!   without it, as on an HTTPRoute;
//! - what cannot be honoured is recorded as on an HTTPRoute (`DroppedRule`):
//!   a filter takes its rule out, a match Sōzu cannot hold is dropped, and a
//!   filter, method or header match type this build does not know rejects the
//!   route;
//! - the one Service `backendRef` is spoken to in HTTP/2 ([`cluster_variant`]);
//!   others beside it at `weight: 0` are only validated
//!   ([`set_aside_zero_weight`]);
//! - a rule nothing can serve as asked — its backendRefs cannot be resolved
//!   (missing, another kind, a cross-namespace reference without a grant, a
//!   split or a drain Sōzu cannot express, none at all), or it carries an
//!   `ExtensionRef` filter, which this controller never resolves and the API
//!   forbids skipping — keeps its matches and sends them to a cluster without
//!   backends ([`UNAVAILABLE_CLUSTER`]), which Sōzu answers itself with `503`,
//!   `UNAVAILABLE` to a gRPC client, as the GRPCRoute API asks, even when a
//!   filter it carries takes it out (it is still a dropped rule). Dropping the
//!   matches would hand those calls to another rule.
//!
//! The Gateway API ranks GRPCRoute rules by hostname, then the characters of
//! the matched service, then of the method, then the number of header
//! matches; a `RegularExpression` ranks as this implementation says, below
//! every `Exact` match one call can meet with it. Between plain matches Sōzu
//! keeps that order on its own only where its rules settle it whatever order
//! it holds them in: an `Exact` service and method names `POST`, and Sōzu
//! serves a path regex naming the method ahead of every one that does not; a
//! path regex longer than `/` wins over the root. Two method-less regexes are
//! served by whichever Sōzu holds last, and on a route without hostnames the
//! first held wins outright, so a plain match that one call can meet with a
//! higher one, to another backend, is skipped and reported
//! ([`settle_plain_order`]), never left to that order. Header matches follow
//! the HTTPRoute order, which agrees with the GRPCRoute one between an
//! `Exact` service and method, a service alone and no method match. Sōzu
//! serves any header match above every route without one, so a header match
//! on a method alone or a `RegularExpression` is refused here. One naming an
//! `Exact` service outranks those two in the GRPCRoute order
//! ([`MethodShape::rank`], the one order of both passes), as Sōzu serves it:
//! it is kept above them; one naming no method ranks below them, and is
//! skipped where they meet it (`grpc_outranked`).
//!
//! A match answered `UNAVAILABLE` is never skipped: that would hand its calls
//! to a broader match. Where either pass would skip it, its route is refused
//! on that hostname instead, every rule of it there, and the hostname settled
//! again without it (`arbitrate_frontends`, `UnavailableMatchUnordered`).
//! Where it cannot be programmed at all — a header match on a method named
//! alone or a `RegularExpression`, a header or method match Sōzu cannot hold
//! — nothing of its route is programmed on that parent, on any hostname,
//! every rule of it then a dropped rule ([`attach_rule`], [`settle_parent`],
//! `UnavailableMatchRefused`).
//!
//! A GRPCRoute and an HTTPRoute are never merged on one Gateway listener:
//! when their hostnames intersect there, the newer of the two is not attached
//! to that parent (`RouteKindConflict`), as the Gateway API allows.

use std::collections::{BTreeMap, BTreeSet};

use sozu_gw_gateway_api::grpcroute::{
    GrpcRouteRules, GrpcRouteRulesBackendRefs, GrpcRouteRulesBackendRefsFiltersType,
    GrpcRouteRulesFiltersType, GrpcRouteRulesMatches, GrpcRouteRulesMatchesHeaders,
    GrpcRouteRulesMatchesHeadersType, GrpcRouteRulesMatchesMethod, GrpcRouteRulesMatchesMethodType,
};
use sozu_gw_ir as ir;

use super::{
    as_rule_filters, check_zero_weight_refs, emit_frontends, fail_ref, header_matches,
    record_whole_drop, resolve_rule_backend, rule_backend_servable, set_aside_zero_weight,
    shown_backend_ref, unknown_header_type, BackendRefView, DroppedRule, HeaderMatchSpec,
    HeaderMatchType, ListenerInfo, MatchRefusal, ParentOutcome, ParsedFilters, RouteKind,
    RouteMatch,
};
use crate::{
    admit_path, FrontendSource, HeaderRegexes, HttpBackendProtocol, Index, Inputs, Problem,
    SourcedFrontend, SozuRequestHeaders, TreeOffer,
};

/// The cluster-id variant (`namespace.service.port.h2c`) of a Service port a
/// GRPCRoute reaches in HTTP/2 when the port's own clusters speak HTTP/1.1.
const H2C_VARIANT: &str = "h2c";

/// The id of the Service port a cluster id stands for: `cluster_id` itself,
/// but for a GRPCRoute's [`H2C_VARIANT`] of a port, which stands for that
/// port (`backend_tls` closes the two together). Unambiguous: namespace and
/// Service names are DNS labels without a dot, and no port's own id ends in
/// `.h2c` (`namespace.service.port`, or a protocol after it, `.tcp`, `.udp`,
/// `.sctp`).
pub(crate) fn port_cluster(cluster_id: &str) -> &str {
    cluster_id
        .strip_suffix(H2C_VARIANT)
        .and_then(|rest| rest.strip_suffix('.'))
        .unwrap_or(cluster_id)
}

/// The cluster a GRPCRoute rule nothing can serve is sent to: it has no
/// backends, so Sōzu answers every call itself with `503`
/// (`NoBackendForCluster`), which a gRPC client reads as `UNAVAILABLE`. Two
/// dot-separated parts: a Service cluster id has at least three
/// (`namespace.service.port`, each a DNS label without a dot), so no Service
/// port ever spells it.
pub(crate) const UNAVAILABLE_CLUSTER: &str = "sozu-gateway.unavailable";

/// One path segment of a gRPC request, `service` or `method`: any bytes but
/// `/`, as bytes, since Sōzu matches with `regex::bytes`.
const SEGMENT: &str = "(?-u:[^/])+";

/// How the regex of an `Exact` method named alone starts: [`SEGMENT`] for
/// the service.
const METHOD_ALONE: &str = "^/(?-u:[^/])+/";

/// The method a gRPC call always carries. Named on an `Exact` service and
/// method, so Sōzu serves it ahead of every method-less regex one call can
/// meet it with, whatever order it holds them in.
const GRPC_METHOD: &str = "POST";

/// Most GRPCRoute matches compiled to regexes — a method named alone, a
/// `RegularExpression` — weighed per (listener, hostname) by
/// [`settle_plain_order`]; the ones past it in the arbitration order (oldest
/// route, then `namespace/name`, then rule order) are skipped and reported. Each of them is weighed against every match that can
/// outrank it, so the bound keeps that work linear in the other matches of a
/// hostname, which one tenant could otherwise make quadratic. It matches
/// [`MAX_HEADER_MATCHES_PER_HOSTNAME`](crate::MAX_HEADER_MATCHES_PER_HOSTNAME),
/// and both shapes are implementation-specific support.
pub const MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME: usize = 64;

/// A GRPCRoute method match as the GRPCRoute order weighs it, carried on each
/// frontend it compiles to ([`SourcedFrontend::grpc`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MethodShape {
    /// No method match: every call.
    Any,
    /// An `Exact` service alone.
    Service(String),
    /// An `Exact` service and method.
    ServiceMethod(String, String),
    /// An `Exact` method named alone, under any service.
    MethodAlone(String),
    /// A `RegularExpression`, each side as compiled (without the anchors
    /// [`unanchored`] drops), `None` for a side left unset (any segment).
    Regex {
        service: Option<String>,
        method: Option<String>,
    },
}

impl MethodShape {
    /// Its place in the GRPCRoute order among the matches one call can meet:
    /// service characters first, then method characters; a
    /// `RegularExpression` below every `Exact` match, above no match at all.
    /// One order for plain matches ([`settle_plain_order`]) and header
    /// matches (`grpc_outranked`) alike.
    pub(crate) fn rank(&self) -> u8 {
        match self {
            MethodShape::ServiceMethod(..) => 4,
            MethodShape::Service(_) => 3,
            MethodShape::MethodAlone(_) => 2,
            MethodShape::Regex { .. } => 1,
            MethodShape::Any => 0,
        }
    }

    /// A method named alone or a `RegularExpression`: compiled to a path
    /// regex that the HTTPRoute order cannot rank.
    pub(crate) fn is_regex(&self) -> bool {
        matches!(
            self,
            MethodShape::MethodAlone(_) | MethodShape::Regex { .. }
        )
    }

    /// The service and method segments it accepts.
    fn segments(&self) -> (Segment<'_>, Segment<'_>) {
        use Segment::{Any, Literal, Pattern};
        match self {
            MethodShape::Any => (Any, Any),
            MethodShape::Service(service) => (Literal(service), Any),
            MethodShape::ServiceMethod(service, method) => (Literal(service), Literal(method)),
            MethodShape::MethodAlone(method) => (Any, Literal(method)),
            MethodShape::Regex { service, method } => (
                service.as_deref().map_or(Any, Pattern),
                method.as_deref().map_or(Any, Pattern),
            ),
        }
    }

    /// As a report names it: `exact pkg.Echo/Say`, `exact */Say`,
    /// `regex pkg\..*/*`, `any method`.
    pub(crate) fn describe(&self) -> String {
        match self {
            MethodShape::Any => "any method".to_string(),
            MethodShape::Service(service) => format!("exact {service}/*"),
            MethodShape::ServiceMethod(service, method) => format!("exact {service}/{method}"),
            MethodShape::MethodAlone(method) => format!("exact */{method}"),
            MethodShape::Regex { service, method } => format!(
                "regex {}/{}",
                service.as_deref().unwrap_or("*"),
                method.as_deref().unwrap_or("*")
            ),
        }
    }
}

/// One side of a [`MethodShape`].
#[derive(Clone, Copy)]
enum Segment<'a> {
    Any,
    Literal(&'a str),
    /// A `RegularExpression` side, matched against the whole segment.
    Pattern(&'a str),
}

/// Whether one segment of a call can meet both sides. Conservative: two
/// patterns are assumed to.
fn segment_meets(a: Segment, b: Segment, regexes: &mut HeaderRegexes) -> bool {
    match (a, b) {
        (Segment::Any, _) | (_, Segment::Any) | (Segment::Pattern(_), Segment::Pattern(_)) => true,
        (Segment::Literal(x), Segment::Literal(y)) => x == y,
        // `HeaderRegexes` matches a whole value, as the path rule matches a
        // whole segment.
        (Segment::Literal(literal), Segment::Pattern(pattern))
        | (Segment::Pattern(pattern), Segment::Literal(literal)) => {
            regexes.accepts(pattern, literal)
        }
    }
}

/// Whether one gRPC call can meet both method matches.
fn shapes_meet(a: &MethodShape, b: &MethodShape, regexes: &mut HeaderRegexes) -> bool {
    let ((a_service, a_method), (b_service, b_method)) = (a.segments(), b.segments());
    segment_meets(a_service, b_service, regexes) && segment_meets(a_method, b_method, regexes)
}

/// The id of [`UNAVAILABLE_CLUSTER`], declared once among the clusters.
fn unavailable_cluster(clusters: &mut BTreeMap<String, ir::Cluster>) -> String {
    clusters
        .entry(UNAVAILABLE_CLUSTER.to_string())
        .or_insert_with(|| ir::Cluster {
            id: UNAVAILABLE_CLUSTER.to_string(),
            load_balancing: ir::LbAlgorithm::default(),
            sticky_session: false,
            https_redirect: false,
            max_connections_per_ip: None,
            retry_after: None,
            http2: false,
            health_check: None,
        });
    UNAVAILABLE_CLUSTER.to_string()
}

/// The cluster a GRPCRoute reaches a Service port through, as the
/// [`add_service_route_as`](crate::add_service_route_as) variant: `None` for
/// the port's own cluster, which only a port declaring `kubernetes.io/h2c`
/// gives HTTP/2 (`HttpBackendProtocol::configure`).
///
/// gRPC is HTTP/2 end to end — trailers carry its status — so a GRPCRoute
/// speaks HTTP/2 to its backend whatever the port declares, which GEP-1911
/// lets the route kind decide when `appProtocol` is unset. Turning `http2` on
/// for the port's own cluster would switch every Ingress and HTTPRoute
/// routing to it to HTTP/2 as well, behind their owners' backs, and a backend
/// serving HTTP/1.1 next to gRPC (a REST gateway on the gRPC port) would then
/// fail them. So such a port gets a second cluster, over the same pods, that
/// only GRPCRoutes reach. A `kubernetes.io/wss` port gets one too, and is
/// reported (`HttpBackendProtocol::grpc_problem`): Sōzu cannot open TLS to a
/// backend.
pub(super) fn cluster_variant(protocol: &HttpBackendProtocol) -> Option<&'static str> {
    match protocol {
        HttpBackendProtocol::H2c => None,
        HttpBackendProtocol::Http1 | HttpBackendProtocol::Unsupported { .. } => Some(H2C_VARIANT),
    }
}

/// Resolve one GRPCRoute rule into frontends on the candidate listeners,
/// each with the names it serves there.
///
/// What the rule asks for and cannot be honoured is recorded as on an
/// HTTPRoute ([`DroppedRule`]): a filter takes the whole rule out, a match
/// Sōzu cannot hold is skipped and the rule's other matches still program,
/// and a value this build does not know (a filter type, a header or method
/// match type) rejects the route. Unless the rule is answered `UNAVAILABLE`
/// (`unavailable` below): its matches are then never skipped alone, since
/// another match would take their calls.
#[allow(clippy::too_many_arguments)]
pub(super) fn attach_rule(
    inputs: &Inputs,
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    frontends: &mut Vec<SourcedFrontend>,
    route_ns: &str,
    candidates: &[(&ListenerInfo, Vec<String>)],
    rule_index: usize,
    rule: &GrpcRouteRules,
    source: &FrontendSource,
    sozu_headers: &SozuRequestHeaders,
    outcome: &mut ParentOutcome,
) {
    // As on an HTTPRoute: a rule leaving one backendRef with a positive
    // weight is served by that one, the others only validated.
    let (typed_refs, zero_weight) =
        set_aside_zero_weight(rule.backend_refs.iter().flatten().collect(), |br| br.weight);
    let filter_problems = outcome.problems.len();
    let GrpcFilters {
        parsed:
            ParsedFilters {
                filters,
                unprogrammable,
                unknown_value,
            },
        extension_ref,
    } = parse_filters(rule, &typed_refs, &mut outcome.problems);
    // A filter we cannot honour takes the whole rule out, as on an
    // HTTPRoute: serving the rule without it answers something nobody asked
    // for. The rule is listed as dropped (`PartiallyInvalid` while another
    // rule is served; a value this build does not know rejects the route),
    // below, once it is known whether it is answered `UNAVAILABLE` all the
    // same — it also carries an `ExtensionRef`, or none of its backendRefs
    // can be served — whose error answer wins over dropping its matches,
    // which would leave its calls to another rule.
    let filter_reasons: Vec<Problem> = outcome.problems[filter_problems..].to_vec();
    if extension_ref {
        fail_ref(
            &mut outcome.resolved_refs,
            &mut outcome.resolved_refs_reason,
            "InvalidKind",
        );
    }

    let refs: Vec<BackendRefView> = typed_refs.iter().map(|br| ref_view(br)).collect();
    // Resolved even when an `ExtensionRef` decides the answer: each
    // backendRef still owes the route its `ResolvedRefs` verdict.
    let resolved = if unprogrammable && !extension_ref {
        // A rule its filter takes out reaches no backend: whether one of its
        // backendRefs could be served is checked aside, without reading the
        // pods behind it ([`refs_servable`]), and nothing of them is declared
        // or told unless none can.
        let mut problems = Vec::new();
        let (mut resolved_refs, mut resolved_refs_reason) = (true, "ResolvedRefs");
        let mut aside_referenced = BTreeSet::new();
        if refs_servable(
            inputs,
            index,
            &mut aside_referenced,
            route_ns,
            &refs,
            &mut problems,
            &mut resolved_refs,
            &mut resolved_refs_reason,
        ) {
            // Dropped as on an HTTPRoute, its matches never reduced: a value
            // this build does not know in one of them still rejects the
            // route, looked for here.
            drop_whole_rule(
                rule_index,
                rule,
                filter_reasons,
                unknown_value,
                &mut outcome.problems,
                &mut outcome.dropped_rules,
            );
            check_zero_weight(inputs, index, route_ns, &zero_weight, outcome);
            return;
        }
        referenced.extend(aside_referenced);
        for problem in problems {
            if !outcome.problems.contains(&problem) {
                outcome.problems.push(problem);
            }
        }
        if !resolved_refs {
            fail_ref(
                &mut outcome.resolved_refs,
                &mut outcome.resolved_refs_reason,
                resolved_refs_reason,
            );
        }
        None
    } else {
        resolve_refs(
            inputs,
            index,
            clusters,
            backends,
            referenced,
            route_ns,
            &refs,
            &mut outcome.problems,
            &mut outcome.resolved_refs,
            &mut outcome.resolved_refs_reason,
        )
    };
    check_zero_weight(inputs, index, route_ns, &zero_weight, outcome);
    // Taken out by a filter, yet answered `UNAVAILABLE` (whatever gets past
    // the check above with such a filter is): still a dropped rule, its
    // matches reduced below, where one this build does not know, or Sōzu
    // cannot hold, refuses the whole parent rather than leave its calls to
    // a broader match.
    if unprogrammable {
        record_whole_drop(
            rule_index,
            rule.name.clone(),
            filter_reasons,
            unknown_value,
            std::iter::empty(),
            &mut outcome.problems,
            &mut outcome.dropped_rules,
        );
    }
    // What the rule's calls get: its backend, or Sōzu's `503` — never
    // another rule's backend, which dropping the matches would leave them to.
    let (cluster_id, filters, unavailable) = match (extension_ref, resolved) {
        (false, Some(cluster_id)) => (cluster_id, filters, None),
        (true, _) => (
            unavailable_cluster(clusters),
            ir::FrontendFilters::default(),
            Some(
                "it carries an ExtensionRef filter, which this controller does not resolve \
                 and the Gateway API forbids skipping",
            ),
        ),
        (false, None) => (
            unavailable_cluster(clusters),
            ir::FrontendFilters::default(),
            Some("none of its backendRefs can be served"),
        ),
    };

    // No `matches` matches every request: the root prefix. A match Sōzu
    // cannot serve is skipped and reported, never widened, and the rule's
    // other matches still program — the HTTPRoute policy, a dropped match
    // ([`DroppedRule::matches`]) — unless the rule is answered `UNAVAILABLE`:
    // the calls it answers would then go to a broader match, of this route or
    // another, which the GRPCRoute API forbids for an invalid backend or an
    // unresolved filter. The parent is refused instead, all of it
    // ([`ParentOutcome::refused`], [`settle_parent`]), since no other match
    // can be programmed to answer those calls in its place.
    let mut route_matches: Vec<RouteMatch> = Vec::new();
    match rule.matches.as_deref() {
        None | Some([]) => route_matches.push(RouteMatch {
            path: ir::PathMatch::Prefix("/".to_string()),
            method: None,
            headers: vec![],
            grpc: Some(MethodShape::Any),
        }),
        Some(matches) => {
            let mut refused_matches = Vec::new();
            let mut refusals = Vec::new();
            let mut unknown_value = false;
            for (match_index, m) in matches.iter().enumerate() {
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
                let problem = match unavailable {
                    None => problem,
                    Some(cause) => {
                        outcome.refused = true;
                        Problem::UnavailableMatchRefused {
                            cause,
                            refusal: refused_match(&problem),
                        }
                    }
                };
                if !outcome.problems.contains(&problem) {
                    outcome.problems.push(problem.clone());
                }
                refused_matches.push(match_index);
                refusals.push(problem);
            }
            // A rule its filters already took out is listed once, whole.
            if !refused_matches.is_empty() && !unprogrammable {
                outcome.dropped_rules.push(DroppedRule {
                    index: rule_index,
                    name: rule.name.clone(),
                    matches: (!route_matches.is_empty()).then_some(refused_matches),
                    problems: refusals,
                    unknown_value,
                });
            }
        }
    }

    if let Some(cause) = unavailable.filter(|_| !route_matches.is_empty()) {
        let problem = Problem::AnsweredUnavailable { cause };
        if !outcome.problems.contains(&problem) {
            outcome.problems.push(problem);
        }
    }
    emit_frontends(
        frontends,
        candidates,
        &route_matches,
        Some(&cluster_id),
        unavailable,
        &filters,
        source,
        &mut outcome.problems,
    );
}

/// A `backendRef` as the resolution shared with HTTPRoute reads it.
fn ref_view(br: &GrpcRouteRulesBackendRefs) -> BackendRefView {
    BackendRefView {
        group: br.group.clone(),
        kind: br.kind.clone(),
        name: br.name.clone(),
        namespace: br.namespace.clone(),
        port: br.port,
        weight: br.weight,
        has_filters: br.filters.as_ref().is_some_and(|f| !f.is_empty()),
    }
}

/// Validate the references [`set_aside_zero_weight`] set aside
/// ([`check_zero_weight_refs`]), whether their rule is served, answered
/// `UNAVAILABLE` or dropped for a filter. An `ExtensionRef` on one of them
/// would process no call, so it decides no answer; it is still a reference
/// this controller does not resolve.
fn check_zero_weight(
    inputs: &Inputs,
    index: &Index,
    route_ns: &str,
    zero_weight: &[&GrpcRouteRulesBackendRefs],
    outcome: &mut ParentOutcome,
) {
    check_zero_weight_refs(
        inputs,
        index,
        RouteKind::GrpcRoute,
        route_ns,
        zero_weight.iter().map(|br| ref_view(br)),
        &mut outcome.problems,
        &mut outcome.resolved_refs,
        &mut outcome.resolved_refs_reason,
    );
    for br in zero_weight.iter().filter(|br| carries_extension_ref(br)) {
        let problem = Problem::FilterUnsupported {
            kind: format!(
                "on backendRef {}, ExtensionRef",
                shown_backend_ref(&br.name)
            ),
        };
        if !outcome.problems.contains(&problem) {
            outcome.problems.push(problem);
        }
        fail_ref(
            &mut outcome.resolved_refs,
            &mut outcome.resolved_refs_reason,
            "InvalidKind",
        );
    }
}

/// Record `rule` as dropped whole, for `reasons`, its matches searched for a
/// value this build does not know, which rejects the route whatever else
/// took the rule out ([`record_whole_drop`]).
fn drop_whole_rule(
    rule_index: usize,
    rule: &GrpcRouteRules,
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

/// A GRPCRoute match as the frontends of each listener and hostname are
/// built from, or why it is not programmed. A value this build does not know
/// is looked for first, so the reason given for the route's rejection names
/// it whatever else the match asks for.
fn reduce_match(
    m: &GrpcRouteRulesMatches,
    sozu_headers: &SozuRequestHeaders,
) -> Result<RouteMatch, MatchRefusal> {
    if let Some(problem) = unknown_match_value(m) {
        return Err(MatchRefusal::UnknownValue(problem));
    }
    let headers = header_matches(
        &header_specs(m.headers.as_deref().unwrap_or(&[])),
        sozu_headers,
    )
    .map_err(MatchRefusal::Unsupported)?;
    let (path, shape) = method_path(m.method.as_ref()).map_err(|refusal| {
        if refusal.unsupported_type {
            MatchRefusal::UnknownValue(refusal.problem)
        } else {
            MatchRefusal::Unsupported(refusal.problem)
        }
    })?;
    // Sōzu serves a header match above every route of its hostname without
    // one. The GRPCRoute order weighs the service and method characters
    // first: a plain `Exact` service outranks a method named alone with
    // header matches, and a regex's characters are the request's. Neither
    // shape can be lifted over (the HTTPRoute order has no rank for a regex),
    // so the header match is refused rather than served over the routes it
    // ranks below.
    if !headers.is_empty() && shape.is_regex() {
        return Err(MatchRefusal::Unsupported(Problem::GrpcMethodMatchRefused {
            method: written(m.method.as_ref()),
            reason: "header matches are kept only on a match naming an Exact service, or no \
                     method: Sōzu serves a header match above every route of its hostname \
                     without one, where the GRPCRoute order ranks the service and method \
                     characters a match names before its header matches"
                .to_string(),
        }));
    }
    // `POST` on an `Exact` service and method alone: every gRPC call is one,
    // and naming it makes Sōzu serve the match ahead of the service-wide,
    // method-alone and `RegularExpression` ones that the GRPCRoute order puts
    // below it, in every order it may hold them.
    let method = matches!(shape, MethodShape::ServiceMethod(..)).then(|| GRPC_METHOD.to_string());
    Ok(RouteMatch {
        path,
        method,
        headers,
        grpc: Some(shape),
    })
}

/// A GRPCRoute match's `headers`, as [`header_matches`] reads them.
fn header_specs(headers: &[GrpcRouteRulesMatchesHeaders]) -> Vec<HeaderMatchSpec<'_>> {
    headers
        .iter()
        .map(|h| HeaderMatchSpec {
            name: &h.name,
            r#type: match h.r#type {
                None | Some(GrpcRouteRulesMatchesHeadersType::Exact) => HeaderMatchType::Exact,
                Some(GrpcRouteRulesMatchesHeadersType::RegularExpression) => {
                    HeaderMatchType::RegularExpression
                }
                Some(GrpcRouteRulesMatchesHeadersType::Unknown) => HeaderMatchType::Unknown,
            },
            value: &h.value,
        })
        .collect()
}

/// The first value of `m` this build's generated types do not know, as the
/// problem that reports it: a method match `type`, or the `type` of a header
/// match that counts ([`unknown_header_type`]: of several entries naming one
/// header, the API says to ignore all but the first, whatever they ask for).
/// The GRPCRoute API asks for `Accepted: False` / `UnsupportedValue` on the
/// route for each, and the match is never guessed at.
fn unknown_match_value(m: &GrpcRouteRulesMatches) -> Option<Problem> {
    if let Some(method) = m.method.as_ref().filter(|method| {
        matches!(
            method.r#type,
            Some(GrpcRouteRulesMatchesMethodType::Unknown)
        )
    }) {
        return Some(Problem::GrpcMethodMatchRefused {
            method: written(Some(method)),
            reason: UNKNOWN_MATCH_TYPE.to_string(),
        });
    }
    unknown_header_type(&header_specs(m.headers.as_deref().unwrap_or(&[])))
}

/// What a match of a type this build does not know is told.
const UNKNOWN_MATCH_TYPE: &str =
    "the match type is not supported (Exact and RegularExpression are)";

/// Report a rule without backendRefs, which none of them can serve.
fn no_refs(
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) {
    problems.push(Problem::NoReadyEndpoints {
        service: "<none>".to_string(),
    });
    fail_ref(resolved_refs, resolved_refs_reason, "BackendNotFound");
}

/// Whether [`resolve_refs`] would resolve a rule's backendRefs to a cluster,
/// reported as it reports it when it would not, without reading the pods
/// behind the Service port or declaring anything
/// ([`rule_backend_servable`]): a Service port without a ready pod counts,
/// as it does there.
#[allow(clippy::too_many_arguments)]
fn refs_servable(
    inputs: &Inputs,
    index: &Index,
    referenced: &mut BTreeSet<String>,
    route_ns: &str,
    refs: &[BackendRefView],
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) -> bool {
    if refs.is_empty() {
        no_refs(problems, resolved_refs, resolved_refs_reason);
        return false;
    }
    rule_backend_servable(
        inputs,
        index,
        referenced,
        RouteKind::GrpcRoute,
        route_ns,
        refs,
        problems,
        resolved_refs,
        resolved_refs_reason,
    )
}

/// The cluster a rule's backendRefs resolve to, `None` (reported) when none
/// of them can be served: none at all, or what [`resolve_rule_backend`]
/// refuses.
#[allow(clippy::too_many_arguments)]
fn resolve_refs(
    inputs: &Inputs,
    index: &Index,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    referenced: &mut BTreeSet<String>,
    route_ns: &str,
    refs: &[BackendRefView],
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) -> Option<String> {
    if refs.is_empty() {
        no_refs(problems, resolved_refs, resolved_refs_reason);
        return None;
    }
    resolve_rule_backend(
        inputs,
        index,
        clusters,
        backends,
        referenced,
        RouteKind::GrpcRoute,
        route_ns,
        refs,
        problems,
        resolved_refs,
        resolved_refs_reason,
    )
}

/// What a match refusal says of the match, without what it leaves of the
/// rule, each tenant-chosen piece clipped.
fn refused_match(problem: &Problem) -> String {
    match problem {
        Problem::GrpcMethodMatchRefused { method, reason } => format!(
            "gRPC method match {:?}: {}",
            crate::clip(method, crate::MESSAGE_PIECE),
            crate::clip(reason, 2 * crate::MESSAGE_PIECE)
        ),
        Problem::HeaderMatchRefused { header, reason } => format!(
            "header match on {:?}: {}",
            crate::clip(header, crate::MESSAGE_PIECE),
            crate::clip(reason, 2 * crate::MESSAGE_PIECE)
        ),
        other => other.to_string(),
    }
}

/// Once every rule of one GRPCRoute parent is attached from `before` on: a
/// parent refused ([`ParentOutcome::refused`]) programs nothing, and none of
/// its matches is answered `UNAVAILABLE` either. Every rule of it is then
/// listed as dropped whole, each with the refusals that took the parent, so
/// the parent reads `Accepted: False` / `UnsupportedValue` and counts toward
/// no listener's `attachedRoutes`: listing only the rule whose match was
/// refused would leave it `Accepted` beside `PartiallyInvalid` while it
/// serves nothing. What a rule was already dropped for stays among its
/// reasons, a value this build does not know included.
pub(super) fn settle_parent(
    frontends: &mut Vec<SourcedFrontend>,
    before: usize,
    rules: &[GrpcRouteRules],
    outcome: &mut ParentOutcome,
) {
    if !outcome.refused {
        return;
    }
    frontends.truncate(before);
    outcome
        .problems
        .retain(|p| !matches!(p, Problem::AnsweredUnavailable { .. }));
    let refusals: Vec<Problem> = outcome
        .problems
        .iter()
        .filter(|p| matches!(p, Problem::UnavailableMatchRefused { .. }))
        .cloned()
        .collect();
    let earlier = std::mem::take(&mut outcome.dropped_rules);
    outcome.dropped_rules = rules
        .iter()
        .enumerate()
        .map(|(index, rule)| {
            let before = earlier.iter().find(|dropped| dropped.index == index);
            let mut problems = before.map(|d| d.problems.clone()).unwrap_or_default();
            for refusal in &refusals {
                if !problems.contains(refusal) {
                    problems.push(refusal.clone());
                }
            }
            DroppedRule {
                index,
                name: rule.name.clone(),
                matches: None,
                problems,
                unknown_value: before.is_some_and(|d| d.unknown_value),
            }
        })
        .collect();
}

/// Why a GRPCRoute method match cannot be programmed.
struct MethodRefusal {
    problem: Problem,
    /// The match type is one this build does not know, which reads
    /// `Accepted=False` with `UnsupportedValue`, as for a header match.
    unsupported_type: bool,
}

/// A method match as a report names it: `service/method`, either side
/// possibly empty, as written.
fn written(method: Option<&GrpcRouteRulesMatchesMethod>) -> String {
    crate::display_path(&format!(
        "{}/{}",
        method
            .and_then(|m| m.service.as_deref())
            .unwrap_or_default(),
        method.and_then(|m| m.method.as_deref()).unwrap_or_default()
    ))
}

/// The path rule a GRPCRoute method match compiles to, admitted with Sōzu's
/// own regex compilation ([`admit_path`]), and the match as the GRPCRoute
/// order weighs it.
///
/// - none, or neither field set: the root prefix `/`, every request;
/// - `Exact` (the default), service and method: the `Exact` path
///   `/service/method` (named `POST` by the caller); a service alone: the
///   prefix `/service`, which covers
///   `/service/<any method>`; a method alone (implementation-specific
///   support): `^/<any service>/method$`. A `/` in either is refused, since
///   the API asks for one path segment each;
/// - `RegularExpression` (implementation-specific): each side is a Rust
///   `regex` pattern, Sōzu's dialect, matched against the whole segment —
///   `^/(?:service)/(?:method)$`, an unset side matching any segment. Each is
///   compiled alone first, so a pattern cannot close the group it is put in.
///   One leading `^` and one trailing `$` are the segment's own bounds,
///   which the whole-segment match already sets, and are dropped
///   ([`unanchored`]); any other anchor is refused, since inside the path
///   rule it could only ever stand between two slashes, where it never
///   holds, and the match would be accepted and serve nothing.
fn method_path(
    method: Option<&GrpcRouteRulesMatchesMethod>,
) -> Result<(ir::PathMatch, MethodShape), MethodRefusal> {
    let Some(m) = method else {
        return Ok((ir::PathMatch::Prefix("/".to_string()), MethodShape::Any));
    };
    let service = m.service.as_deref().filter(|s| !s.is_empty());
    let name = m.method.as_deref().filter(|s| !s.is_empty());
    let refuse = |reason: String, unsupported_type: bool| MethodRefusal {
        problem: Problem::GrpcMethodMatchRefused {
            method: written(Some(m)),
            reason,
        },
        unsupported_type,
    };
    let (path, shape) = match m.r#type {
        None | Some(GrpcRouteRulesMatchesMethodType::Exact) => {
            if [service, name]
                .into_iter()
                .flatten()
                .any(|part| part.contains('/'))
            {
                return Err(refuse(
                    "an Exact service or method is one path segment and cannot contain '/'"
                        .to_string(),
                    false,
                ));
            }
            match (service, name) {
                (Some(service), Some(name)) => (
                    ir::PathMatch::Exact(format!("/{service}/{name}")),
                    MethodShape::ServiceMethod(service.to_string(), name.to_string()),
                ),
                (Some(service), None) => (
                    ir::PathMatch::Prefix(format!("/{service}")),
                    MethodShape::Service(service.to_string()),
                ),
                (None, Some(name)) => (
                    ir::PathMatch::Regex(format!("{METHOD_ALONE}{}$", regex::escape(name))),
                    MethodShape::MethodAlone(name.to_string()),
                ),
                (None, None) => (ir::PathMatch::Prefix("/".to_string()), MethodShape::Any),
            }
        }
        Some(GrpcRouteRulesMatchesMethodType::RegularExpression) => {
            let (service, name) = (service.map(unanchored), name.map(unanchored));
            for part in [service, name].into_iter().flatten() {
                if let Some(reason) = crate::sozu_regex_refusal(part) {
                    return Err(refuse(
                        format!(
                            "{:?} is not a regular expression Sōzu can compile: {reason}",
                            crate::display_path(part)
                        ),
                        false,
                    ));
                }
                if holds_anchor(part) {
                    return Err(refuse(
                        format!(
                            "{:?} holds an anchor (^, $, \\A, \\z) besides one leading ^ and one \
                             trailing $, and inside the path rule it would stand between two \
                             slashes, where it never holds",
                            crate::display_path(part)
                        ),
                        false,
                    ));
                }
            }
            (
                ir::PathMatch::Regex(format!(
                    "^/(?:{})/(?:{})$",
                    service.unwrap_or(SEGMENT),
                    name.unwrap_or(SEGMENT)
                )),
                MethodShape::Regex {
                    service: service.map(str::to_string),
                    method: name.map(str::to_string),
                },
            )
        }
        // Refused before, by `unknown_match_value`, which rejects the route
        // for it; refused here too should that ever change.
        Some(GrpcRouteRulesMatchesMethodType::Unknown) => {
            return Err(refuse(UNKNOWN_MATCH_TYPE.to_string(), true));
        }
    };
    let path = admit_path(path).map_err(|problem| match problem {
        Problem::InvalidPathRegex { reason, .. } => refuse(
            format!("the path rule it compiles to is not one Sōzu can compile: {reason}"),
            false,
        ),
        problem => MethodRefusal {
            problem,
            unsupported_type: false,
        },
    })?;
    Ok((path, shape))
}

/// A `RegularExpression` side without one leading `^` and one trailing `$`.
/// Matched against the whole segment, as [`method_path`] matches it, they
/// hold wherever a match starts and ends, whatever the alternation around
/// them, so dropping them changes no match. A trailing `$` preceded by an odd
/// run of backslashes is a literal `$`, and stays.
fn unanchored(pattern: &str) -> &str {
    let pattern = pattern.strip_prefix('^').unwrap_or(pattern);
    match pattern.strip_suffix('$') {
        Some(rest) if rest.bytes().rev().take_while(|&b| b == b'\\').count() % 2 == 0 => rest,
        _ => pattern,
    }
}

/// Whether a pattern holds an anchor — start or end of the haystack or of a
/// line, however spelled — parsed as `regex::bytes` parses it (the
/// `regex-syntax` its `regex` builds against, UTF-8 not required). One that
/// does not parse counts as holding one: it is refused either way.
fn holds_anchor(pattern: &str) -> bool {
    regex_syntax::ParserBuilder::new()
        .utf8(false)
        .build()
        .parse(pattern)
        .map_or(true, |hir| hir.properties().look_set().contains_anchor())
}

/// A GRPCRoute rule's filters, parsed ([`parse_filters`]).
struct GrpcFilters {
    parsed: ParsedFilters,
    /// It carries an `ExtensionRef`, on the rule or on a backendRef: the
    /// calls it matches are answered `UNAVAILABLE` rather than served without
    /// the filter.
    extension_ref: bool,
}

/// Whether a backendRef carries an `ExtensionRef` filter.
fn carries_extension_ref(br: &GrpcRouteRulesBackendRefs) -> bool {
    br.filters
        .iter()
        .flatten()
        .any(|f| matches!(f.r#type, GrpcRouteRulesBackendRefsFiltersType::ExtensionRef))
}

/// Parse a GRPCRoute rule's filters, and those of its single backendRef,
/// into IR filters, by the HTTPRoute code ([`super::parse_filters`]): a
/// GRPCRoute filter is an HTTPRoute one of the same name, on the rule and on
/// a backendRef alike — the header modifiers (set → delete + append, add →
/// append, remove → delete; a framing or connection header, an empty or
/// control-character value refused), `RequestMirror` (reported, the rule
/// routing without it) and `ExtensionRef` — so both levels are read and
/// checked as on an HTTPRoute, the backendRef's after the rule's, its
/// reports naming it. A type this build does not know takes the rule out
/// and rejects the route. An `ExtensionRef`, which the Gateway API forbids
/// skipping, is reported there and flagged here, on the rule or on any of
/// `refs`: one on a backendRef runs on the calls sent to it. `refs` leaves out
/// those set aside at `weight: 0`, whose filters run on none.
fn parse_filters(
    rule: &GrpcRouteRules,
    refs: &[&GrpcRouteRulesBackendRefs],
    problems: &mut Vec<Problem>,
) -> GrpcFilters {
    let extension_ref = rule
        .filters
        .iter()
        .flatten()
        .any(|f| matches!(f.r#type, GrpcRouteRulesFiltersType::ExtensionRef))
        || refs.iter().any(|br| carries_extension_ref(br));
    // A filter that does not come back whole as an HTTPRoute one, which only
    // a drift between the generated types can cause, is never served
    // without what it lost: the rule is taken out.
    let mut unreadable = false;
    let rule_filters = match as_rule_filters(rule.filters.as_deref().unwrap_or(&[])) {
        Some(filters) => filters,
        None => {
            problems.push(Problem::FilterUnsupported {
                kind: "a filter this controller build cannot read as an HTTPRoute filter"
                    .to_string(),
            });
            unreadable = true;
            Vec::new()
        }
    };
    let backend_ref_filters = match refs {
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
    // No GRPCRoute filter rewrites a path, so whether a rewrite keeps the
    // query never comes up.
    let mut parsed = super::parse_filters(
        &rule_filters,
        backend_ref_filters
            .as_ref()
            .map(|(name, filters)| (*name, filters.as_slice())),
        false,
        problems,
    );
    parsed.unprogrammable |= unreadable;
    GrpcFilters {
        parsed,
        extension_ref,
    }
}

/// Keep the GRPCRoute order between the plain (header-less) GRPCRoute
/// matches of each Sōzu hostname, as far as Sōzu holds it in every order it
/// may hold them, and skip the matches it would not: returns the frontends it
/// keeps, in order, and the ones it skips, with why.
///
/// Sōzu picks among the matching rules of a hostname partly by the order it
/// holds them in, which a fresh batch, an incremental add and a worker it
/// forks again all set differently (#80). For two plain matches one call can
/// meet, to another backend or with other filters, the higher one in the
/// GRPCRoute order ([`MethodShape::rank`], then the older route and the
/// earlier rule: the order collision resolution left them in) must win in
/// every such order (`unsettled`). It does for an `Exact` service and method,
/// named `POST`, over anything; for a service alone, a method alone or a
/// `RegularExpression` over the root, a path regex longer than `/`. It does
/// not for a service alone over a method alone or a `RegularExpression` (two
/// method-less regexes: the one held last wins), nor for two
/// `RegularExpression`s, nor for any two on a route without hostnames, whose
/// rules Sōzu serves first-held first. The lower match is skipped there and
/// reported ([`Problem::GrpcMatchUnordered`]), so the calls both match keep
/// reaching the higher one, which a match added later can then never take,
/// and the lower one's other calls go to whatever else matches them — unless
/// the lower one is answered `UNAVAILABLE`, whose route is then refused on
/// the hostname instead (`arbitrate_frontends`).
///
/// Two segments meet unless they are two different `Exact` names, or an
/// `Exact` name a `RegularExpression` side does not match whole; two
/// `RegularExpression` sides are assumed to meet. Matches of other kinds
/// sharing a Sōzu hostname (an Ingress, or a route of another Gateway on
/// the shared address) keep the HTTPRoute order between them and these.
///
/// Past [`MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME`] method-alone and
/// `RegularExpression` matches on one hostname, the newer ones are skipped
/// first ([`Problem::GrpcRegexMatchLimit`]). Each remaining match is weighed
/// against the higher ones it can meet, found by name for the `Exact` ones,
/// so the work stays linear in the `Exact` matches of a hostname.
pub(crate) fn settle_plain_order(
    frontends: Vec<SourcedFrontend>,
) -> (Vec<SourcedFrontend>, Vec<(SourcedFrontend, Problem)>) {
    let mut groups: BTreeMap<crate::Group, Vec<usize>> = BTreeMap::new();
    for (index, sf) in frontends.iter().enumerate() {
        if sf.grpc.is_some() && sf.frontend.header_matches.is_empty() {
            groups
                .entry(crate::group_of(&sf.frontend))
                .or_default()
                .push(index);
        }
    }
    let mut regexes = HeaderRegexes::default();
    let mut skips: Vec<(usize, Problem)> = Vec::new();
    for members in groups.values().filter(|members| members.len() > 1) {
        settle_group(&frontends, members, &mut regexes, &mut skips);
    }
    crate::take_skipped(frontends, skips)
}

/// [`settle_plain_order`] on the plain GRPCRoute frontends of one hostname,
/// `members` in frontend order.
fn settle_group(
    frontends: &[SourcedFrontend],
    members: &[usize],
    regexes: &mut HeaderRegexes,
    skips: &mut Vec<(usize, Problem)>,
) {
    let shape = |index: usize| {
        frontends[index]
            .grpc
            .as_ref()
            .expect("only GRPCRoute frontends are grouped")
    };
    let hostname = &frontends[members[0]].frontend.hostname;
    let mut weighed: Vec<usize> = Vec::with_capacity(members.len());
    let mut regex_count = 0;
    for &index in members {
        if shape(index).is_regex() {
            regex_count += 1;
            if regex_count > MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME {
                skips.push((
                    index,
                    Problem::GrpcRegexMatchLimit {
                        hostname: hostname.clone(),
                        limit: MAX_GRPC_REGEX_MATCHES_PER_HOSTNAME,
                    },
                ));
                continue;
            }
        }
        weighed.push(index);
    }
    // Highest first; a stable sort keeps the older route and the earlier
    // rule first within a rank.
    weighed.sort_by_key(|&index| std::cmp::Reverse(shape(index).rank()));

    // The matches kept so far, all of a rank at least the next one's, by
    // what finds the ones a lower match can meet.
    let mut by_service: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    let mut by_method: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    let mut exact: Vec<usize> = Vec::new();
    let mut services: Vec<usize> = Vec::new();
    let mut regex_kept: Vec<usize> = Vec::new();
    let mut every: Vec<usize> = Vec::new();
    for low in weighed {
        let higher: Box<dyn Iterator<Item = &usize>> = match shape(low) {
            // Two `Exact` services and methods meet only on one key, which
            // collision resolution already settled.
            MethodShape::ServiceMethod(..) => Box::new(std::iter::empty()),
            MethodShape::Service(service) => {
                Box::new(by_service.get(service.as_str()).into_iter().flatten())
            }
            MethodShape::MethodAlone(method) => Box::new(
                by_method
                    .get(method.as_str())
                    .into_iter()
                    .flatten()
                    .chain(&services),
            ),
            MethodShape::Regex { .. } => Box::new(exact.iter().chain(&services).chain(&regex_kept)),
            MethodShape::Any => Box::new(every.iter()),
        };
        let conflict = higher.copied().find_map(|high| {
            conflict(&frontends[high], &frontends[low], regexes).map(|reason| (high, reason))
        });
        if let Some((high, reason)) = conflict {
            let high = &frontends[high];
            skips.push((
                low,
                Problem::GrpcMatchUnordered {
                    hostname: hostname.clone(),
                    method_match: shape(low).describe(),
                    route: format!(
                        "{} ({})",
                        describe_object(&high.source),
                        crate::clip(&shape_of(high).describe(), crate::MESSAGE_PIECE)
                    ),
                    reason,
                },
            ));
            continue;
        }
        match shape(low) {
            MethodShape::ServiceMethod(service, method) => {
                by_service.entry(service.as_str()).or_default().push(low);
                by_method.entry(method.as_str()).or_default().push(low);
                exact.push(low);
            }
            MethodShape::Service(_) => services.push(low),
            MethodShape::MethodAlone(method) => {
                by_method.entry(method.as_str()).or_default().push(low);
                exact.push(low);
            }
            MethodShape::Regex { .. } => regex_kept.push(low),
            MethodShape::Any => {}
        }
        every.push(low);
    }
}

/// The object a frontend comes from, as a report names it:
/// `GRPCRoute demo/echo`.
fn describe_object(source: &FrontendSource) -> String {
    match source {
        FrontendSource::Ingress { namespace, name } => format!("Ingress {namespace}/{name}"),
        FrontendSource::Route {
            kind,
            namespace,
            name,
            ..
        } => format!("{} {namespace}/{name}", kind.as_str()),
    }
}

fn shape_of(sf: &SourcedFrontend) -> &MethodShape {
    sf.grpc.as_ref().expect("a GRPCRoute frontend")
}

/// Why Sōzu would not serve every call plain GRPCRoute frontends `high` and
/// `low` both match with `high`, in every order it may hold the two — `None`
/// when the two serve alike, when no call meets both, or when Sōzu's own
/// rules settle it. `high` ranks at least as high as `low`.
fn conflict(
    high: &SourcedFrontend,
    low: &SourcedFrontend,
    regexes: &mut HeaderRegexes,
) -> Option<&'static str> {
    let (h, l) = (&high.frontend, &low.frontend);
    if h.cluster_id == l.cluster_id && h.filters == l.filters {
        return None;
    }
    let reason = crate::unsettled(&h.hostname, offer(high), offer(low))?;
    shapes_meet(shape_of(high), shape_of(low), regexes).then_some(reason)
}

/// How Sōzu offers a GRPCRoute frontend ([`crate::tree_offer`]): a method
/// alone or a `RegularExpression` matches `/<service>/<method>`, so no
/// target shorter than `//`, which `tree_offer` cannot read off a regex.
fn offer(sf: &SourcedFrontend) -> TreeOffer {
    match crate::tree_offer(&sf.frontend) {
        TreeOffer::Regex { shortest } if shape_of(sf).is_regex() => TreeOffer::Regex {
            shortest: shortest.max(2),
        },
        offer => offer,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn method(value: serde_json::Value) -> GrpcRouteRulesMatchesMethod {
        serde_json::from_value(value).expect("a method match")
    }

    fn path(value: serde_json::Value) -> Result<ir::PathMatch, Problem> {
        method_path(Some(&method(value)))
            .map(|(path, _)| path)
            .map_err(|refusal| refusal.problem)
    }

    fn shape(value: serde_json::Value) -> MethodShape {
        method_path(Some(&method(value)))
            .map(|(_, shape)| shape)
            .unwrap_or_else(|refusal| panic!("{:?}", refusal.problem))
    }

    /// Every field of every filter a GRPCRoute rule or backendRef can carry
    /// comes through the conversion to an HTTPRoute rule filter, so the drift
    /// guard in `as_rule_filters` never refuses what the generated types can
    /// hold, and `parse_filters` reads each as the HTTPRoute filter it is.
    #[test]
    fn every_grpc_filter_field_converts_whole() {
        use sozu_gw_gateway_api::grpcroute::{
            GrpcRouteRulesBackendRefsFilters, GrpcRouteRulesFilters,
        };
        let json = json!([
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
            { "type": "ExtensionRef", "extensionRef": {
                "group": "example.com", "kind": "Filter", "name": "f" } },
            // A type this build does not know reads as `Unknown` on both sides.
            { "type": "Unknown" }
        ]);
        let on_rule: Vec<GrpcRouteRulesFilters> =
            serde_json::from_value(json.clone()).expect("rule filters");
        let converted = as_rule_filters(&on_rule).expect("every rule filter converts");
        assert_eq!(serde_json::to_value(converted).unwrap(), json);
        let on_backend_ref: Vec<GrpcRouteRulesBackendRefsFilters> =
            serde_json::from_value(json.clone()).expect("backendRef filters");
        let converted = as_rule_filters(&on_backend_ref).expect("every backendRef filter converts");
        assert_eq!(serde_json::to_value(converted).unwrap(), json);
    }

    /// The `.h2c` variant stands for its Service port, and nothing else does.
    #[test]
    fn only_the_h2c_variant_stands_for_another_cluster() {
        assert_eq!(port_cluster("demo.api.8080.h2c"), "demo.api.8080");
        assert_eq!(port_cluster("demo.api.53.tcp.h2c"), "demo.api.53.tcp");
        for own in [
            "demo.api.8080",
            "demo.api.53.tcp",
            "demo.api.53.udp",
            UNAVAILABLE_CLUSTER,
            "tcproute/demo/echo",
            "h2c",
        ] {
            assert_eq!(port_cluster(own), own);
        }
    }

    #[test]
    fn exact_service_and_method_is_the_exact_path() {
        assert_eq!(
            path(json!({ "service": "pkg.Echo", "method": "Say" })).unwrap(),
            ir::PathMatch::Exact("/pkg.Echo/Say".into())
        );
        assert_eq!(
            path(json!({ "type": "Exact", "service": "pkg.Echo", "method": "Say" })).unwrap(),
            ir::PathMatch::Exact("/pkg.Echo/Say".into())
        );
    }

    #[test]
    fn a_service_alone_is_its_prefix_and_nothing_is_the_root() {
        assert_eq!(
            path(json!({ "service": "pkg.Echo" })).unwrap(),
            ir::PathMatch::Prefix("/pkg.Echo".into())
        );
        assert_eq!(
            path(json!({ "service": "", "method": "" })).unwrap(),
            ir::PathMatch::Prefix("/".into())
        );
        assert_eq!(
            method_path(None).ok(),
            Some((ir::PathMatch::Prefix("/".into()), MethodShape::Any))
        );
    }

    #[test]
    fn a_method_alone_matches_it_under_any_service() {
        let ir::PathMatch::Regex(pattern) = path(json!({ "method": "Say" })).unwrap() else {
            panic!("a regex");
        };
        let re = regex::bytes::Regex::new(&pattern).unwrap();
        assert!(re.is_match(b"/pkg.Echo/Say"));
        assert!(!re.is_match(b"/pkg.Echo/SayMore"));
        assert!(!re.is_match(b"/Say"));
        assert!(!re.is_match(b"/a/b/Say"));
    }

    #[test]
    fn regular_expressions_match_whole_segments() {
        let ir::PathMatch::Regex(pattern) = path(json!({
            "type": "RegularExpression", "service": "pkg\\.Ech.", "method": "S.*"
        }))
        .unwrap() else {
            panic!("a regex");
        };
        let re = regex::bytes::Regex::new(&pattern).unwrap();
        assert!(re.is_match(b"/pkg.Echo/Say"));
        assert!(
            !re.is_match(b"/xpkg.Echo/Say"),
            "the service is matched whole"
        );
        assert!(!re.is_match(b"/pkg.Echo/Other"));
        let ir::PathMatch::Regex(any_service) =
            path(json!({ "type": "RegularExpression", "method": "Say|Shout" })).unwrap()
        else {
            panic!("a regex");
        };
        let re = regex::bytes::Regex::new(&any_service).unwrap();
        assert!(re.is_match(b"/a.B/Shout"));
        assert!(
            !re.is_match(b"/a.B/Sayx"),
            "the alternation stays inside its group"
        );
    }

    #[test]
    fn what_sozu_could_not_hold_is_refused() {
        for (value, unsupported_type) in [
            (json!({ "service": "a/b", "method": "M" }), false),
            (json!({ "method": "a/b" }), false),
            (
                json!({ "type": "RegularExpression", "service": "(" }),
                false,
            ),
            // Balanced on its own, so it cannot close the group it is put in;
            // what would is refused before it is composed.
            (
                json!({ "type": "RegularExpression", "service": "a)|(b" }),
                false,
            ),
            (json!({ "type": "SomethingNewer", "service": "a" }), true),
        ] {
            let refusal = method_path(Some(&method(value.clone())))
                .expect_err(&format!("{value} is refused"));
            assert!(
                matches!(refusal.problem, Problem::GrpcMethodMatchRefused { .. }),
                "{value}: {:?}",
                refusal.problem
            );
            assert_eq!(refusal.unsupported_type, unsupported_type, "{value}");
        }
    }

    /// The path rule compiled as Sōzu 2.3 compiles a `REGEX_PATH` rule:
    /// wrapped in `\A(?:…)\z`, over the path's bytes.
    fn sozu_regex(path: &ir::PathMatch) -> regex::bytes::Regex {
        let ir::PathMatch::Regex(pattern) = path else {
            panic!("a regex: {path:?}");
        };
        regex::bytes::Regex::new(&format!("\\A(?:{pattern})\\z")).expect("compiles")
    }

    #[test]
    fn a_leading_caret_and_a_trailing_dollar_bound_the_segment() {
        for (service, method) in [
            ("^pkg\\.Echo$", "^Say$"),
            ("^pkg\\.Echo", "Say$"),
            ("^(?:pkg\\.Echo|pkg\\.Other)$", "Say"),
        ] {
            let re = sozu_regex(
                &path(json!({ "type": "RegularExpression", "service": service, "method": method }))
                    .unwrap(),
            );
            assert!(re.is_match(b"/pkg.Echo/Say"), "{service} {method}");
            assert!(!re.is_match(b"/xpkg.Echo/Say"), "{service} {method}");
            assert!(!re.is_match(b"/pkg.Echo/Sayx"), "{service} {method}");
        }
        // An escaped `$` is a literal one, and stays.
        let re = sozu_regex(
            &path(json!({ "type": "RegularExpression", "service": "pkg\\$", "method": "Say" }))
                .unwrap(),
        );
        assert!(re.is_match(b"/pkg$/Say"));
        assert!(!re.is_match(b"/pkg/Say"));
        // A negated class is no anchor.
        let re = sozu_regex(
            &path(json!({ "type": "RegularExpression", "service": "[^.]+\\.Echo" })).unwrap(),
        );
        assert!(re.is_match(b"/pkg.Echo/Say"));
    }

    #[test]
    fn an_anchor_that_could_never_hold_is_refused() {
        for (service, name) in [
            ("^a|^b", "Say"),
            ("pkg", "^a|^b"),
            ("a$|b", "Say"),
            ("pkg", "a$|b"),
            ("pkg", "\\ASay"),
            ("\\Apkg", "Say"),
            ("pkg", "Say\\z"),
            ("pkg\\z", "Say"),
            ("(?m)^pkg$", "Say"),
            ("pkg", "(?m)^Say$"),
            ("^^pkg", "Say"),
            ("pkg", "Say$$"),
        ] {
            let refusal = method_path(Some(&method(json!({
                "type": "RegularExpression", "service": service, "method": name
            }))))
            .expect_err(&format!("{service} {name} is refused"));
            assert!(
                matches!(
                    &refusal.problem,
                    Problem::GrpcMethodMatchRefused { reason, .. } if reason.contains("anchor")
                ),
                "{service} {name}: {:?}",
                refusal.problem
            );
            assert!(!refusal.unsupported_type);
        }
    }

    #[test]
    fn each_match_carries_its_place_in_the_grpc_route_order() {
        let ranked = [
            shape(json!({ "service": "pkg.Echo", "method": "Say" })),
            shape(json!({ "service": "pkg.Echo" })),
            shape(json!({ "method": "Say" })),
            shape(json!({ "type": "RegularExpression", "service": "^pkg\\..*$" })),
            MethodShape::Any,
        ];
        assert_eq!(
            ranked[3],
            MethodShape::Regex {
                service: Some("pkg\\..*".into()),
                method: None
            },
            "the anchors the whole-segment match sets are dropped"
        );
        for pair in ranked.windows(2) {
            assert!(pair[0].rank() > pair[1].rank(), "{pair:?}");
        }
        assert!(ranked[2].is_regex() && ranked[3].is_regex());
        assert!(!ranked[0].is_regex() && !ranked[1].is_regex() && !ranked[4].is_regex());
    }

    #[test]
    fn two_matches_meet_unless_a_named_segment_tells_them_apart() {
        let mut regexes = HeaderRegexes::default();
        let mut meet = |a: serde_json::Value, b: serde_json::Value| {
            shapes_meet(&shape(a), &shape(b), &mut regexes)
        };
        let say = json!({ "service": "pkg.Echo", "method": "Say" });
        assert!(meet(say.clone(), json!({ "service": "pkg.Echo" })));
        assert!(!meet(say.clone(), json!({ "service": "pkg.Other" })));
        assert!(meet(say.clone(), json!({ "method": "Say" })));
        assert!(!meet(say.clone(), json!({ "method": "Shout" })));
        assert!(meet(
            json!({ "service": "pkg.Echo" }),
            json!({ "method": "Shout" })
        ));
        assert!(!meet(
            json!({ "method": "Say" }),
            json!({ "method": "Shout" })
        ));
        // A pattern is matched against the whole name.
        let regex = json!({ "type": "RegularExpression", "service": "pkg\\.E.*" });
        assert!(meet(say.clone(), regex.clone()));
        assert!(!meet(json!({ "service": "xpkg.Echo" }), regex.clone()));
        assert!(meet(json!({ "method": "Say" }), regex.clone()));
        assert!(!meet(
            json!({ "method": "Say" }),
            json!({ "type": "RegularExpression", "method": "Shout|Whisper" })
        ));
        // Two patterns are assumed to meet.
        assert!(meet(
            regex,
            json!({ "type": "RegularExpression", "service": "other\\..*" })
        ));
    }
}
