//! Weighted TCPRoute / UDPRoute rules.
//!
//! A rule with several `backendRefs` gets a cluster of its own, the route's:
//! its backends are the ready endpoints of every `backendRef` with a positive
//! weight, weighted so that each `backendRef` receives `weight / Σ weights` of
//! the connections — of the flows, on UDP. That is the unit Sōzu selects a
//! backend for at layer 4: once per TCP connection, once per UDP flow.
//!
//! The cluster balances by Sōzu's `random` policy, a draw over the backends'
//! weights (every policy honours a backend's weight since Sōzu 2.3.2). Each
//! pick lands on a `backendRef`'s endpoints with the probability its share
//! declares, whatever the endpoint counts and whatever was picked before, so
//! the split holds over any window of connections up to the draw's own
//! variance, and a backend update changes nothing but the weights. Round robin
//! would be exact over `Σw` picks but not over shorter windows: Sōzu runs it
//! as smooth weighted round robin, which picks the heavier of many near-equal
//! backends first and restarts its running weights on every backend update —
//! equal shares over 100 and 101 endpoints (weights 101 and 100) went 298/202
//! over the first 500 picks of a model of it, over 1000 and 1001 endpoints
//! 500/0. Each worker of each gateway replica draws on its own, and a backend
//! is a candidate only while it is eligible: one its health check holds down
//! or that is backing off after a failed connect is skipped, and a connect
//! retried after a failure draws again, so those picks go to the others.
//!
//! What Sōzu does with a weight decides the arithmetic ([`backend_weights`]):
//!  - a weight of `0` counts as `1` under every policy but `random`
//!    (`backend_weight`). `random` never draws a `0` beside a positive
//!    weight, but draws uniformly when every weight it draws over is `0`
//!    (`Random::weighted_index`; both in 2.3.7 `lib/src/load_balancing.rs`).
//!    It draws over the backends still eligible, and a health check holding
//!    the others down, or a refused connect retried without the backend that
//!    refused it (`lib/src/backends.rs`), can leave only zeros, which would
//!    then take connections. So a `weight: 0` reference contributes no
//!    backend at all;
//!  - one address is one candidate, weighing what its heaviest backend id
//!    weighs (`outranks_at_address`), so an endpoint two references share is
//!    one backend carrying the sum of their weights;
//!  - `random` draws over the `i32` sum of the weights and falls back to a
//!    uniform draw when it overflows, so the sum is held within `i32::MAX`.
//!
//! A reference with a positive weight that cannot take its share — invalid,
//! or a Service with no ready endpoint — must see that share, and only that
//! share, rejected. Sōzu cannot reject part of a cluster's traffic: it has no
//! backend that rejects, and a refused TCP connect is retried on another
//! backend. Handing the share to the other references would serve them more
//! than declared, so the rule fails closed instead
//! ([`Problem::WeightedRuleNotServed`]); no sink backend is invented. A
//! single-`backendRef` rule is not handled here: it keeps the Service port's
//! own cluster and every `sozu.io/*` setting on it.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use sozu_gw_ir as ir;

use super::{
    fail_ref, reference_granted, unresolved_reason, BackendRefView, L4RouteView, RouteKind,
    RouteResult, GW_GROUP,
};
use crate::{
    cluster_settings, resolve_backends, service_asks_for_health_check, Index, Inputs, PortRef,
    Problem, LB_ANNOTATION, MAX_CONN_PER_IP_ANNOTATION,
};

/// The most a cluster's backend weights add up to: Sōzu's `random` policy,
/// which a weighted rule's cluster uses, sums them as an `i32` and draws
/// uniformly, ignoring the weights, when the sum overflows.
const MAX_TOTAL_WEIGHT: u128 = i32::MAX as u128;

/// [`Problem::WeightedRuleNotServed`]'s cause for a reference that does not
/// resolve: the rule is not programmed.
const INVALID: &str = "is invalid, and Sōzu cannot reject only its share of the traffic: \
                       the rule is not programmed, and claims no port, until it resolves";

/// [`Problem::WeightedRuleNotServed`]'s cause for a reference whose Service
/// has no ready endpoint: the rule keeps its port with no backend.
const NOT_READY: &str = "has no ready endpoint, and Sōzu cannot reject only its share of the \
                         traffic: the rule's port turns away every new connection (UDP flow) \
                         until it has one";

/// [`Problem::WeightedRuleNotServed`]'s cause for a reference to an
/// `ExternalName` Service without endpoints: closed as [`NOT_READY`] is, but
/// waiting for an endpoint would not open it.
const EXTERNAL_NAME: &str = "names a Service of type ExternalName, which has no backend here, and \
                             Sōzu cannot reject only its share of the traffic: the rule's port \
                             turns away every new connection (UDP flow) until the reference \
                             names another Service, or its weight is 0";

/// The id of a weighted rule's cluster: `tcproute/<namespace>/<name>`, or
/// `udproute/…`.
///
/// A Service port's cluster is `namespace.service.port` (`.tcp`/`.udp`
/// appended on a twin), and neither a namespace nor a Service name can hold a
/// `/`, so the two never collide; the kind keeps a TCPRoute and a UDPRoute of
/// one name apart. The CRDs hold `rules` to exactly one, so the route names
/// its rule. The id does not depend on the weights or the Services: moving a
/// canary from 90/10 to 10/90 re-weights the backends in place (`AddBackend`
/// is an upsert) and never re-points the listener's frontend.
pub(super) fn cluster_id(kind: RouteKind, namespace: &str, name: &str) -> String {
    format!("{}/{namespace}/{name}", kind.as_str().to_ascii_lowercase())
}

/// How a status message names a reference: `Service demo/db:5432`.
fn describe(br: &BackendRefView, namespace: &str) -> String {
    let kind = br.kind.as_deref().unwrap_or("Service");
    let kind = match br.group.as_deref().unwrap_or("") {
        "" => kind.to_string(),
        group => format!("{kind}.{group}"),
    };
    let port = br.port.map(|p| format!(":{p}")).unwrap_or_default();
    format!("{kind} {namespace}/{}{port}", br.name)
}

fn push_once(problems: &mut Vec<Problem>, problem: Problem) {
    if !problems.contains(&problem) {
        problems.push(problem);
    }
}

/// Resolve a rule with several `backendRefs` to the route's own cluster, and
/// record what that cluster and its weighted backends are built from.
///
/// Every reference is checked as a single one would be — kind, ReferenceGrant,
/// port, Service — `weight: 0` included, and each failure downgrades
/// `ResolvedRefs` the same way. Its port resolves as a single reference's
/// does, to the Service port carrying the number over the route's own
/// protocol ([`Target`]). A reference with a positive weight that cannot
/// take its share fails the whole rule closed
/// ([`Problem::WeightedRuleNotServed`]):
///  - an invalid one leaves the rule unprogrammed: no cluster, and no socket
///    claimed, as a single invalid reference. That includes a number the
///    Service exposes only over another protocol
///    ([`Problem::ServicePortProtocolMismatch`]), on which a single reference
///    holds its socket and forwards nothing: that hold keeps a port where it
///    was before layer-4 routes resolved by protocol, and a weighted rule
///    held none then, being refused outright;
///  - one whose Service has no ready endpoint leaves the rule's cluster with
///    no backend: it still claims its socket, as a single reference to such a
///    Service does, and Sōzu turns away every new connection there until the
///    endpoint is ready. An `ExternalName` Service, which Kubernetes gives
///    no endpoints, closes the rule the same way ([`EXTERNAL_NAME`]).
///
/// Otherwise the rule claims its socket as long as one reference resolves to
/// a Service port, even when every weight is `0`: its cluster is then empty,
/// which turns away every connection, the rejection the Gateway API asks for.
/// When none resolves, it routes nothing and claims nothing, as a single
/// invalid reference does.
///
/// Nothing is built yet: the cluster's [`Plan`] is recorded under its id, and
/// [`build_routed`] builds the cluster and its backends once the sockets are
/// settled, for a route that won one. Every route contesting a socket comes
/// through here, and building them now would hold a backend per pod of each
/// Service of each losing route, routes times pods, which one tenant sets.
#[allow(clippy::too_many_arguments)]
pub(super) fn resolve(
    inputs: &Inputs,
    index: &Index,
    plans: &mut BTreeMap<String, Plan>,
    referenced: &mut BTreeSet<String>,
    view: &L4RouteView,
    problems: &mut Vec<Problem>,
    resolved_refs: &mut bool,
    resolved_refs_reason: &mut &'static str,
) -> Option<String> {
    // Keyed by Service port, so two references to one port are one share
    // carrying both weights, whatever their order, with whether the port has
    // a ready endpoint. Its addresses are not kept: they are resolved again
    // for a route that wins its socket, from the same key.
    let mut shares: BTreeMap<Target, (u64, bool)> = BTreeMap::new();
    // Whether any reference resolved to a Service port.
    let mut resolved_any = false;
    // Services that resolved with a positive weight, first reference first,
    // once each: those whose pods the cluster serves, now or once they are
    // ready. A drained canary's settings must not decide the stable one's.
    let mut services: Vec<(String, String)> = Vec::new();
    // The clusters of the Service ports those references resolved to: what
    // the rule reaches, for `backend_tls` (`Plan::port_clusters()`).
    let mut port_clusters: BTreeSet<String> = BTreeSet::new();
    // References with a positive weight that do not resolve, and those whose
    // Service has no ready endpoint.
    let mut invalid: Vec<(String, i32)> = Vec::new();
    let mut not_ready: Vec<(String, i32, &'static str)> = Vec::new();
    for br in &view.backend_refs {
        // The CRD bounds a weight to 0..=1000000; one that got past it below
        // zero is no share at all.
        let weight = br.weight.unwrap_or(1).max(0);
        let backend_ns = br
            .namespace
            .clone()
            .unwrap_or_else(|| view.namespace.clone());
        let reference = describe(br, &backend_ns);
        let mut fail = |problems: &mut Vec<Problem>, problem: Problem, reason: &'static str| {
            push_once(problems, problem);
            fail_ref(resolved_refs, resolved_refs_reason, reason);
            if weight > 0 {
                invalid.push((reference.clone(), weight));
            }
        };
        let is_service = br.group.as_deref().unwrap_or("").is_empty()
            && br.kind.as_deref().unwrap_or("Service") == "Service";
        if !is_service {
            fail(problems, Problem::NonServiceBackend, "InvalidKind");
            continue;
        }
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
            let problem = Problem::BackendRefNotPermitted {
                reference: format!("Service {backend_ns}/{}", br.name),
            };
            fail(problems, problem, "RefNotPermitted");
            continue;
        }
        let Some(port) = br.port else {
            let problem = Problem::ServicePortNotFound {
                service: br.name.clone(),
                port: "<unspecified>".to_string(),
            };
            fail(problems, problem, "BackendNotFound");
            continue;
        };
        // Recorded before resolution, as `add_service_route` does: an
        // EndpointSlice appearing later for a still-broken target is relevant.
        referenced.insert(format!("{backend_ns}/{}", br.name));
        let target = Target {
            namespace: backend_ns,
            service: br.name.clone(),
            port,
            protocol: view.protocol,
        };
        // A number exposed only over the other protocol is refused here
        // (`ServicePortProtocolMismatch`), as for a single reference.
        let (port_cluster, addresses) = match target.resolve(index, problems) {
            Ok(resolved) => resolved,
            Err(problem) => {
                let reason = unresolved_reason(&problem);
                fail(problems, problem, reason);
                continue;
            }
        };
        // Told whatever its weight, as any other reference that cannot be
        // served; but it keeps the socket, as a Service without a ready
        // endpoint does.
        if let Some(problem) =
            crate::external_name_problem(index, &target.namespace, &target.service)
        {
            fail_ref(
                resolved_refs,
                resolved_refs_reason,
                unresolved_reason(&problem),
            );
            push_once(problems, problem);
            if addresses.is_empty() && weight > 0 {
                not_ready.push((reference, weight, EXTERNAL_NAME));
            }
        } else if addresses.is_empty() && weight > 0 {
            // Only here: a drained reference scaled to zero is a normal
            // state, not news.
            push_once(
                problems,
                Problem::NoReadyEndpoints {
                    service: br.name.clone(),
                },
            );
            not_ready.push((reference, weight, NOT_READY));
        }
        resolved_any = true;
        let service = (target.namespace.clone(), target.service.clone());
        if weight > 0 && !services.contains(&service) {
            services.push(service);
        }
        if weight > 0 {
            port_clusters.insert(port_cluster);
        }
        // Widened before summing: sixteen references of at most 1000000 each.
        shares.entry(target).or_insert((0, !addresses.is_empty())).0 +=
            u64::try_from(weight).unwrap_or_default();
    }
    // Read even for a rule left out, for what they say about the Services'
    // configuration; a check reported as not run is withdrawn with the rule
    // ([`build_routed`]).
    let health_check = settings(index, view.protocol, &services, problems);
    if !invalid.is_empty() {
        for (reference, weight) in invalid {
            push_once(
                problems,
                Problem::WeightedRuleNotServed {
                    reference,
                    weight,
                    cause: INVALID,
                },
            );
        }
        return None;
    }
    if !resolved_any {
        return None;
    }

    // The shares the cluster serves: a positive weight over ready endpoints.
    // With none, every share — each one without an endpoint included — is
    // turned away, as the weights ask: nothing to report. Otherwise the ready
    // references' backends are left out too when one has no endpoint, so that
    // its share is not handed to them.
    let mut served: Vec<ServedShare> = shares
        .into_iter()
        .filter(|(_, (weight, ready))| *weight > 0 && *ready)
        .map(|(target, (weight, _))| ServedShare { target, weight })
        .collect();
    if !served.is_empty() && !not_ready.is_empty() {
        served.clear();
        for (reference, weight, cause) in not_ready {
            push_once(
                problems,
                Problem::WeightedRuleNotServed {
                    reference,
                    weight,
                    cause,
                },
            );
        }
    }

    let id = cluster_id(view.kind, &view.namespace, &view.name);
    plans.entry(id.clone()).or_insert(Plan {
        health_check,
        shares: served,
        port_clusters,
    });
    Some(id)
}

/// What [`resolve`] keeps of a weighted rule until the sockets are settled:
/// enough to build its cluster, and nothing that grows with the Services'
/// pods.
pub(super) struct Plan {
    health_check: Option<ir::HealthCheck>,
    /// The Service ports the cluster serves; empty when it serves none.
    shares: Vec<ServedShare>,
    /// The ids of the Service ports' own clusters for every reference with a
    /// positive weight that resolved, ready or not: the ports the rule sends
    /// traffic to, now or once they are ready. The rule's cluster pools their
    /// endpoints and never shares one of those clusters.
    port_clusters: BTreeSet<String>,
}

impl Plan {
    /// The ids of the Service ports' own clusters for every reference with a
    /// positive weight that resolved, ready or not: what a
    /// [`super::L4Carrier`] of the rule reaches.
    pub(super) fn port_clusters(&self) -> &BTreeSet<String> {
        &self.port_clusters
    }
}

/// A Service port a weighted rule's cluster serves, and the weight of the
/// references naming it.
struct ServedShare {
    target: Target,
    weight: u64,
}

/// The Service port a weighted rule's reference names: the entry carrying
/// `port` over `protocol`, the route's own, wherever the Service lists it
/// ([`PortRef::L4Number`]), as for a single reference.
///
/// [`resolve`] and [`build_routed`] both resolve a share through
/// [`Target::resolve`], from this one value: the protocol travels in the
/// [`Plan`], so the second resolution cannot pick another entry than the
/// first, a `targetPort` other than the one whose readiness was checked.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Target {
    namespace: String,
    service: String,
    port: i32,
    protocol: ir::L4Protocol,
}

impl Target {
    /// The id of the Service port's own cluster and the port's ready
    /// endpoints, sorted and free of duplicates, or why it does not resolve:
    /// a missing Service or port, or a number exposed only over another
    /// protocol (`ServicePortProtocolMismatch`).
    fn resolve(
        &self,
        index: &Index,
        problems: &mut Vec<Problem>,
    ) -> Result<(String, Vec<SocketAddr>), Problem> {
        let port = PortRef::L4Number(self.port, self.protocol);
        resolve_backends(index, &self.namespace, &self.service, &port, problems)
            .map(|(cluster_id, _, addresses)| (cluster_id, addresses))
    }
}

/// Build the cluster and backends of every weighted route in `weighted` — its
/// index into `routes`, and its cluster id — that a settled socket routes to,
/// from the [`Plan`] [`resolve`] left.
///
/// A route that lost every socket it claimed, or had no programmed listener
/// to claim one on, gets nothing: its cluster is its own, and nothing could
/// route to it. Nor does it keep a report that a check its Services disagree
/// on is not run ([`Problem::HealthCheckNotApplied`]), whether [`resolve`]
/// left it out or not, since no traffic flows unchecked. The route is
/// already told why it serves nothing (`L4RouteConflict`,
/// [`Problem::WeightedRuleNotServed`], or the listener's own status), as
/// `settle_health_checks` assumes of any cluster nothing routes to. Reports
/// about its references and its Services' configuration stay.
///
/// A routed cluster's Service ports are resolved again, as [`resolve`] found
/// them: from the same [`Target`], protocol included, over an index that has
/// not changed, and anything to report about them was reported then.
pub(super) fn build_routed(
    index: &Index,
    mut plans: BTreeMap<String, Plan>,
    weighted: &[(usize, String)],
    routed: &BTreeSet<&str>,
    clusters: &mut BTreeMap<String, ir::Cluster>,
    backends: &mut BTreeMap<String, ir::Backend>,
    routes: &mut [RouteResult],
) {
    for (route, id) in weighted {
        if !routed.contains(id.as_str()) {
            let parents = routes.get_mut(*route).map(|r| r.parents.as_mut_slice());
            for parent in parents.unwrap_or_default() {
                parent
                    .problems
                    .retain(|problem| !matches!(problem, Problem::HealthCheckNotApplied { .. }));
            }
            continue;
        }
        let Some(plan) = plans.remove(id) else {
            continue;
        };
        clusters.entry(id.clone()).or_insert(ir::Cluster {
            id: id.clone(),
            load_balancing: ir::LbAlgorithm::Random,
            // A cookie means nothing to a byte stream or a datagram.
            sticky_session: false,
            https_redirect: false,
            // Sōzu's global default, as for a Service port that sets none.
            // Sōzu counts it per cluster, so a non-zero default (chart
            // `sozu.maxConnectionsPerIp`) caps a client's connections to the
            // rule's Services together; it never reaches a UDP cluster.
            max_connections_per_ip: None,
            retry_after: None,
            http2: false,
            health_check: plan.health_check,
        });
        let mut reported = Vec::new();
        let addresses: Vec<(u64, Vec<SocketAddr>)> = plan
            .shares
            .iter()
            .map(|share| {
                let resolved = share.target.resolve(index, &mut reported);
                let addresses = resolved.map(|(_, addresses)| addresses);
                (share.weight, addresses.unwrap_or_default())
            })
            .collect();
        let shares: Vec<Share> = addresses
            .iter()
            .map(|(weight, addresses)| Share {
                weight: *weight,
                addresses,
            })
            .collect();
        for (address, weight) in backend_weights(&shares) {
            let backend_id = format!("{id}#{address}");
            backends.entry(backend_id.clone()).or_insert(ir::Backend {
                cluster_id: id.clone(),
                backend_id,
                address,
                weight: Some(weight),
                sticky_id: None,
            });
        }
    }
}

/// The health check a weighted rule's cluster runs, and a report for each
/// setting of its `services` — those it gives a share to — it does not apply.
///
/// A TCP check is the one setting the cluster can take as it is: Sōzu probes
/// each backend on its own, so when every Service resolves to the same check —
/// its annotations, or the controller-wide default — running it on the cluster
/// probes every endpoint exactly as its own Service's cluster would. When they
/// differ there is no one check to run, and the cluster runs none rather than
/// one some Service did not ask for. A UDP cluster runs none either way, as
/// for a single reference. The load-balancing policy is always a weighted
/// random draw and the per-IP cap always Sōzu's global default: a Service
/// that sets another policy or a cap is told
/// ([`Problem::WeightedClusterIgnoresAnnotation`]).
fn settings(
    index: &Index,
    protocol: ir::L4Protocol,
    services: &[(String, String)],
    problems: &mut Vec<Problem>,
) -> Option<ir::HealthCheck> {
    let mut checks: Vec<(String, bool, Option<ir::HealthCheck>)> = Vec::new();
    for (namespace, name) in services {
        let svc = index
            .services
            .get(&(namespace.clone(), name.clone()))
            .copied();
        let settings = cluster_settings(namespace, name, svc, index.health_check);
        let service = format!("{namespace}/{name}");
        // Without the annotation the Service asks for no policy: the default
        // `cluster_settings` reads is not a choice.
        let sets_policy = svc
            .and_then(|s| s.metadata.annotations.as_ref())
            .is_some_and(|a| a.contains_key(LB_ANNOTATION));
        if sets_policy && settings.load_balancing != ir::LbAlgorithm::Random {
            push_once(
                problems,
                Problem::WeightedClusterIgnoresAnnotation {
                    service: service.clone(),
                    annotation: LB_ANNOTATION,
                    reason: "the rule's cluster draws its backends at random by weight, which \
                             keeps the declared proportions over any window of connections",
                },
            );
        }
        // A UDP cluster gets no cap whatever its Service says (see the
        // translator's `cluster_request`), as for a single reference.
        if protocol == ir::L4Protocol::Tcp && settings.max_connections_per_ip.is_some() {
            push_once(
                problems,
                Problem::WeightedClusterIgnoresAnnotation {
                    service: service.clone(),
                    annotation: MAX_CONN_PER_IP_ANNOTATION,
                    reason: "Sōzu counts the cap per cluster, and the rule's cluster serves \
                             all of its Services together",
                },
            );
        }
        if let Some(problem) = settings.health_check_problem {
            push_once(problems, problem);
        }
        checks.push((
            service,
            service_asks_for_health_check(svc, index.health_check),
            settings.health_check,
        ));
    }
    match protocol {
        ir::L4Protocol::Udp => {
            for (service, asks, check) in checks {
                if asks && check.is_some() {
                    push_once(
                        problems,
                        Problem::HealthCheckNotApplied {
                            service,
                            reason: "Sōzu's TCP health check does not run on UDP traffic"
                                .to_string(),
                        },
                    );
                }
            }
            None
        }
        ir::L4Protocol::Tcp => {
            let first = checks.first().and_then(|(_, _, check)| check.clone());
            if checks.iter().all(|(_, _, check)| *check == first) {
                return first;
            }
            for (service, _, check) in checks {
                if check.is_some() {
                    push_once(
                        problems,
                        Problem::HealthCheckNotApplied {
                            service,
                            reason: "the weighted rule's Services do not all resolve to the same \
                                     health check, and the one cluster they share runs none"
                                .to_string(),
                        },
                    );
                }
            }
            None
        }
    }
}

/// One `backendRef`'s claim on a weighted rule's traffic: its weight (the sum,
/// for references naming one Service port) and its Service port's ready
/// endpoints, sorted and free of duplicates.
pub(super) struct Share<'a> {
    pub(super) weight: u64,
    pub(super) addresses: &'a [SocketAddr],
}

fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

/// The weight of every backend of a weighted rule's cluster, by address.
///
/// Each share's weight is spread evenly over its endpoints, endpoints shares
/// have in common are summed, and the result is divided by the greatest common
/// divisor, so a 70/30 split over one pod each is `7` and `3`. A share whose
/// weight is `0` or that has no endpoint has no backend. Exact whenever the
/// exact integers fit Sōzu's range ([`MAX_TOTAL_WEIGHT`]), which takes endpoint
/// counts whose least common multiple is large next to the weights: then the
/// range is apportioned instead (largest remainders, ties to the earlier share,
/// each endpoint at least `1`), which is off by at most one unit in two
/// billion per endpoint. Deterministic, and independent of the shares' order
/// but for which share an apportioned tie favours.
///
/// The weights follow the endpoint counts: a Service scaling from two pods to
/// three re-weights every backend of the rule, each an in-place upsert.
pub(super) fn backend_weights(shares: &[Share]) -> BTreeMap<SocketAddr, i32> {
    let active: Vec<&Share> = shares
        .iter()
        .filter(|s| s.weight > 0 && !s.addresses.is_empty())
        .collect();
    if active.is_empty() {
        return BTreeMap::new();
    }
    let within_range = |weights: &BTreeMap<SocketAddr, u128>| {
        weights
            .values()
            .try_fold(0u128, |total, weight| total.checked_add(*weight))
            .is_some_and(|total| total <= MAX_TOTAL_WEIGHT)
    };
    let weights = exact(&active)
        .map(reduced)
        .filter(within_range)
        .unwrap_or_else(|| reduced(apportioned(&active)));
    weights
        .into_iter()
        .map(|(address, weight)| (address, i32::try_from(weight).unwrap_or(i32::MAX)))
        .collect()
}

/// Every share's weight times the endpoint counts' least common multiple,
/// spread over its endpoints: each endpoint of a share of weight `w` over `n`
/// endpoints gets `w · lcm / n`, which is whole. `None` past `u128`.
fn exact(active: &[&Share]) -> Option<BTreeMap<SocketAddr, u128>> {
    let lcm = active.iter().try_fold(1u128, |lcm, share| {
        let n = share.addresses.len() as u128;
        lcm.checked_mul(n / gcd(lcm, n))
    })?;
    let mut weights: BTreeMap<SocketAddr, u128> = BTreeMap::new();
    for share in active {
        let each = u128::from(share.weight).checked_mul(lcm / share.addresses.len() as u128)?;
        for address in share.addresses {
            let weight = weights.entry(*address).or_insert(0);
            *weight = weight.checked_add(each)?;
        }
    }
    Some(weights)
}

/// [`MAX_TOTAL_WEIGHT`] minus one unit per endpoint, apportioned to the shares
/// by largest remainder and then evenly to each share's endpoints (the first
/// ones taking the remainder), every endpoint at least `1`: the total stays
/// within [`MAX_TOTAL_WEIGHT`].
fn apportioned(active: &[&Share]) -> BTreeMap<SocketAddr, u128> {
    let endpoints: u128 = active.iter().map(|s| s.addresses.len() as u128).sum();
    let budget = MAX_TOTAL_WEIGHT.saturating_sub(endpoints);
    let total: u128 = active.iter().map(|s| u128::from(s.weight)).sum();
    let mut quotas: Vec<u128> = Vec::with_capacity(active.len());
    let mut remainders: Vec<(u128, usize)> = Vec::with_capacity(active.len());
    for (i, share) in active.iter().enumerate() {
        let scaled = budget * u128::from(share.weight);
        quotas.push(scaled / total);
        remainders.push((scaled % total, i));
    }
    remainders.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let spare = budget - quotas.iter().sum::<u128>();
    for (_, i) in remainders.into_iter().take(spare as usize) {
        quotas[i] += 1;
    }
    let mut weights: BTreeMap<SocketAddr, u128> = BTreeMap::new();
    for (share, quota) in active.iter().zip(quotas) {
        let n = share.addresses.len() as u128;
        for (i, address) in share.addresses.iter().enumerate() {
            let each = (quota / n + u128::from((i as u128) < quota % n)).max(1);
            *weights.entry(*address).or_insert(0) += each;
        }
    }
    weights
}

/// Divided by their greatest common divisor.
fn reduced(weights: BTreeMap<SocketAddr, u128>) -> BTreeMap<SocketAddr, u128> {
    let divisor = weights.values().copied().fold(0, gcd).max(1);
    weights
        .into_iter()
        .map(|(address, weight)| (address, weight / divisor))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addresses(first: u16, count: u16) -> Vec<SocketAddr> {
        (first..first + count)
            .map(|port| SocketAddr::from(([10, 0, 0, 1], port)))
            .collect()
    }

    fn weights(shares: &[(u64, &[SocketAddr])]) -> BTreeMap<SocketAddr, i32> {
        let shares: Vec<Share> = shares
            .iter()
            .map(|(weight, addresses)| Share {
                weight: *weight,
                addresses,
            })
            .collect();
        backend_weights(&shares)
    }

    fn total(weights: &BTreeMap<SocketAddr, i32>) -> i64 {
        weights.values().map(|w| i64::from(*w)).sum()
    }

    /// What a share of the listed addresses receives, out of the total.
    fn fraction(weights: &BTreeMap<SocketAddr, i32>, of: &[SocketAddr]) -> f64 {
        let part: i64 = of.iter().map(|a| i64::from(weights[a])).sum();
        part as f64 / total(weights) as f64
    }

    #[test]
    fn the_conformance_split_is_seven_to_three_and_the_zero_weight_has_no_backend() {
        let (v1, v2, v3) = (addresses(1, 1), addresses(2, 1), addresses(3, 1));
        let out = weights(&[(70, &v1), (30, &v2), (0, &v3)]);
        assert_eq!(out, BTreeMap::from([(v1[0], 7), (v2[0], 3)]));
    }

    #[test]
    fn a_share_is_spread_over_its_endpoints_not_multiplied_by_them() {
        let (three, one) = (addresses(10, 3), addresses(20, 1));
        let out = weights(&[(70, &three), (30, &one)]);
        assert_eq!(
            out,
            BTreeMap::from([(three[0], 7), (three[1], 7), (three[2], 7), (one[0], 9)])
        );
        assert_eq!(fraction(&out, &three), 0.7);
    }

    #[test]
    fn an_endpoint_two_shares_hold_is_one_backend_carrying_both() {
        // Sōzu sees one address once, at its heaviest backend id: two ids
        // would give the shared pod 70 % instead of 85 %.
        let shared = addresses(1, 1);
        let both = [shared[0], addresses(2, 1)[0]];
        let out = weights(&[(70, &shared), (30, &both)]);
        assert_eq!(out, BTreeMap::from([(both[0], 17), (both[1], 3)]));
    }

    #[test]
    fn nothing_to_weigh_is_no_backend() {
        let one = addresses(1, 1);
        assert!(weights(&[]).is_empty());
        assert!(weights(&[(0, &one), (0, &one)]).is_empty());
        assert!(weights(&[(70, &[]), (0, &one)]).is_empty());
        // A share without endpoints leaves the others whole.
        assert_eq!(
            weights(&[(70, &[]), (30, &one)]),
            BTreeMap::from([(one[0], 1)])
        );
    }

    /// Sōzu's `random` policy draws each pick over the weights, keeping
    /// nothing from one pick, or one backend update, to the next: a share's
    /// chance on every pick is its fraction of the total. Equal shares over
    /// 100 and 101 endpoints (weights 101 and 100 each) must therefore be
    /// exactly even, before and after a Service scales — where smooth
    /// weighted round robin would hand the first hundred picks after every
    /// update to the 100-endpoint Service.
    #[test]
    fn equal_shares_over_unequal_endpoint_counts_are_even_on_every_pick() {
        for (a, b) in [(100, 101), (101, 101), (1000, 1001), (1001, 1003)] {
            let (left, right) = (addresses(1, a), addresses(10_000, b));
            let out = weights(&[(1, &left), (1, &right)]);
            assert_eq!(out.len(), usize::from(a + b));
            assert_eq!(fraction(&out, &left), 0.5, "{a} against {b}");
            assert!(total(&out) <= i64::from(i32::MAX));
        }
    }

    #[test]
    fn the_order_of_the_shares_does_not_matter() {
        let (a, b, c) = (addresses(1, 4), addresses(10, 7), addresses(20, 3));
        let forward = weights(&[(5, &a), (11, &b), (2, &c)]);
        let backward = weights(&[(2, &c), (11, &b), (5, &a)]);
        assert_eq!(forward, backward);
    }

    #[test]
    fn endpoint_counts_whose_multiple_is_too_large_are_apportioned_within_range() {
        // 2003 and 2011 are prime and the weights share no factor with them
        // or each other: the exact weights would add up to about 8e12.
        let (a, b) = (addresses(1, 2003), addresses(3000, 2011));
        let out = weights(&[(1_000_000, &a), (999_999, &b)]);
        assert_eq!(out.len(), 4014);
        assert!(out.values().all(|w| *w >= 1));
        assert!(total(&out) <= i64::from(i32::MAX));
        let expected = 1_000_000.0 / 1_999_999.0;
        assert!((fraction(&out, &a) - expected).abs() < 1e-6);
        // Within a share, endpoints differ by at most one unit.
        let of_a: BTreeSet<i32> = a.iter().map(|x| out[x]).collect();
        assert!(of_a.last().unwrap() - of_a.first().unwrap() <= 1);
    }

    #[test]
    fn exact_weights_past_u128_fall_back_without_overflowing() {
        // Twelve prime endpoint counts: each exact weight fits a u128, their
        // total does not.
        let primes = [997, 991, 983, 977, 971, 967, 953, 947, 941, 937, 929, 919];
        let mut port = 1;
        let groups: Vec<Vec<SocketAddr>> = primes
            .iter()
            .map(|n| {
                let group = addresses(port, *n);
                port += n;
                group
            })
            .collect();
        let shares: Vec<(u64, &[SocketAddr])> =
            groups.iter().map(|g| (100_000, g.as_slice())).collect();
        let out = weights(&shares);
        assert!(total(&out) <= i64::from(i32::MAX));
        for group in &groups {
            assert!((fraction(&out, group) - 1.0 / 12.0).abs() < 1e-6);
        }
    }

    #[test]
    fn a_share_too_small_for_its_endpoints_still_gives_each_one_unit() {
        // Weight 1 over 5000 endpoints against fifteen shares of 1000000: the
        // apportioned budget leaves the small share fewer units than
        // endpoints. Each still gets 1 — Sōzu's random draw never picks a 0
        // beside a positive weight, so the share would get nothing — and the
        // total stays within range.
        let small = addresses(1, 5000);
        let big: Vec<Vec<SocketAddr>> = (0..15).map(|i| addresses(10_000 + i, 1)).collect();
        let mut shares: Vec<(u64, &[SocketAddr])> = vec![(1, &small)];
        shares.extend(big.iter().map(|b| (1_000_000, b.as_slice())));
        let out = weights(&shares);
        assert!(small.iter().all(|a| out[a] == 1));
        assert!(total(&out) <= i64::from(i32::MAX));
        assert!(fraction(&out, &small) < 1e-5);
    }

    #[test]
    fn the_largest_api_values_stay_exact_and_within_range() {
        // Sixteen references (the CRD's limit) at the largest weight, with
        // 1 to 16 endpoints: the least common multiple is 720720.
        let groups: Vec<Vec<SocketAddr>> = (1..=16u16).map(|n| addresses(1000 * n, n)).collect();
        let shares: Vec<(u64, &[SocketAddr])> =
            groups.iter().map(|g| (1_000_000, g.as_slice())).collect();
        let out = weights(&shares);
        assert!(total(&out) <= i64::from(i32::MAX));
        for group in &groups {
            assert_eq!(fraction(&out, group), 1.0 / 16.0);
        }
    }

    /// Shares drawn by a fixed linear congruential generator: the realised
    /// proportions are exact on the exact path and within a millionth on the
    /// apportioned one, every weight is positive and the total in range.
    #[test]
    fn realised_proportions_follow_the_declared_weights() {
        let mut seed: u64 = 0x5eed;
        let mut next = |bound: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % bound
        };
        for _ in 0..300 {
            let count = 2 + next(15) as u16;
            let mut groups = Vec::new();
            let mut port = 1;
            for _ in 0..count {
                let n = 1 + next(40) as u16;
                groups.push((next(4) * next(1_000_001), addresses(port, n)));
                port += n;
            }
            let shares: Vec<(u64, &[SocketAddr])> =
                groups.iter().map(|(w, a)| (*w, a.as_slice())).collect();
            let out = weights(&shares);
            let declared: u64 = groups.iter().filter(|(w, _)| *w > 0).map(|(w, _)| w).sum();
            if declared == 0 {
                assert!(out.is_empty());
                continue;
            }
            assert!(out.values().all(|w| *w >= 1));
            assert!(total(&out) <= i64::from(i32::MAX));
            for (weight, group) in &groups {
                if *weight == 0 {
                    assert!(group.iter().all(|a| !out.contains_key(a)));
                    continue;
                }
                let expected = *weight as f64 / declared as f64;
                assert!(
                    (fraction(&out, group) - expected).abs() < 1e-6,
                    "{weight} of {declared} over {} endpoints",
                    group.len()
                );
            }
        }
    }

    #[test]
    fn the_cluster_id_is_one_no_service_port_can_spell() {
        assert_eq!(
            cluster_id(RouteKind::TcpRoute, "demo", "db"),
            "tcproute/demo/db"
        );
        assert_eq!(
            cluster_id(RouteKind::UdpRoute, "demo", "db"),
            "udproute/demo/db"
        );
    }
}
