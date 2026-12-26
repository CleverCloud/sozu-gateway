//! Intermediate Representation (IR) for the Sōzu gateway controller.
//!
//! Neutral, I/O-free Rust structures mapped 1:1 onto Sōzu's routing vocabulary.
//! The Builder produces this from Kubernetes objects; the Translator consumes it
//! to emit Sōzu protobuf commands. This crate depends on neither `kube` nor the
//! command socket, so it is unit-testable in isolation.
//!
//! Listeners are intentionally **not** modelled here: in Phase 1 they are
//! declared statically in Sōzu's `config.toml` and activated at boot, so the
//! controller only manages clusters / frontends / backends / certificates.
#![forbid(unsafe_code)]

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

/// Load-balancing algorithm for a cluster (the subset meaningful in Phase 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum LbAlgorithm {
    #[default]
    RoundRobin,
    Random,
    LeastLoaded,
    PowerOfTwo,
}

/// How an Ingress path is matched, mapped from Kubernetes `pathType`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum PathMatch {
    /// `pathType: Prefix` (Ingress) / `PathPrefix` (Gateway API), with
    /// Kubernetes' **element-boundary** semantics: `/foo` matches `/foo`,
    /// `/foo?q=1` and `/foo/bar` but never `/foobar`. That is narrower than a
    /// raw string prefix, so the translator compiles a non-root prefix to an
    /// anchored regex rather than to Sōzu's own `Prefix` rule.
    ///
    /// The trailing slash is insignificant (`/foo/` ≡ `/foo`) and the builder
    /// canonicalises it away, so one path has one spelling here.
    Prefix(String),
    /// `pathType: Exact`
    Exact(String),
    /// `pathType: ImplementationSpecific` → regex
    Regex(String),
}

/// The Sōzu path rule a frontend compiles to ([`Frontend::sozu_rule`]): what
/// the translator emits, and the rule half of the key Sōzu stores a route
/// under ([`Frontend::sozu_route_key`]) — one definition, so the builder's
/// collision arbitration and the translator can never disagree about what
/// collides.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SozuPathRule {
    /// A plain string prefix — only ever the root `/`.
    Prefix(String),
    /// An anchored regex matched against the request target, query string
    /// included: Sōzu's `PathRuleKind::Regex`, key letter `R`.
    Regex(String),
    /// The same anchored regex matched against the request path alone, up
    /// to its first `?`: Sōzu's `PathRuleKind::RegexPath` (2.3.4, upstream
    /// 660ce27e), key letter `Q`. Sōzu ranks it exactly like a `Regex`, and
    /// carries the request's query over to a rewritten path or a redirect
    /// `Location` that has no `?` of its own, which it does on no other kind
    /// (measured on 2.3.6, `docs/probes/regex-path_sozu-2.3.6_2026-11-23.txt`).
    RegexPath(String),
}

impl PathMatch {
    /// Compile to the Sōzu rule with **Kubernetes** semantics. Two measured
    /// facts about Sōzu 2.2.x drive the shape: path rules are matched against
    /// the request target with the query string still attached, and a `Regex`
    /// rule is `is_match`ed unanchored. Sōzu 2.3.0 and later (upstream
    /// 47eb07c) instead wrap every `Regex` value in `\A(?:…)\z`, so a rule
    /// must span the whole target. Every pattern emitted here is therefore
    /// written **full-span** — anchored at both ends by us, with an explicit
    /// tail consuming the remainder — so it matches the same targets under
    /// both routers: the move to 2.3 needed no change to the generated path
    /// rules, and a downgrade to 2.2.x would need none either (see
    /// `sozu_rules_match_the_same_targets_unanchored_and_anchored`).
    ///
    /// The tail is `(?-u:.*)`: any byte but LF, not any *UTF-8 character*.
    /// Sōzu compiles with `regex::bytes`, whose `.` in the default Unicode
    /// mode skips a byte that is not valid UTF-8, and a request target may
    /// carry one (kawa's `tolerant-http1-parser` admits `0xA0`–`0xFF`). The
    /// previous patterns stopped at the boundary and so never looked at the
    /// remainder; the tail must not be narrower than that. LF is the one byte
    /// it still excludes, and neither HTTP parser lets one into a target.
    ///
    /// - `Prefix`: element-boundary matching. `/foo` covers `/foo`, `/foo?q`
    ///   and `/foo/bar` but never `/foobar`, so a non-root prefix is a regex
    ///   whose remainder starts with `/` or `?` — Sōzu's own `Prefix` is a raw
    ///   `starts_with`. The root `/` stays a plain prefix (every target starts
    ///   with it, and it is cheaper). A trailing slash is insignificant and
    ///   trimmed, so `/foo/` ≡ `/foo`.
    /// - `Exact`: the whole path, query string allowed. Sōzu's `Equals` compares
    ///   the query-bearing target literally, so `/get?x=1` would not match
    ///   `Equals("/get")` — and Sōzu 2.2.x cannot remove an `Equals` rule it
    ///   holds (its rule equality has no `Equals` arm; 2.3.0 adds it, 795b95d),
    ///   so a route once added as `Equals` kept matching after its removal was
    ///   acknowledged. A regex has neither problem, and the query string alone
    ///   keeps `Exact` a regex on 2.3. The trailing slash is kept literal:
    ///   Exact means exact.
    /// - `Regex`: the user's own pattern, verbatim (validated by the builder).
    ///   Its meaning *does* change with the router: unanchored on 2.2.x,
    ///   full-span on 2.3. That is documented for users, not papered over.
    ///
    /// This is the pattern alone, read against the request target with its
    /// query. Which of the two regex kinds Sōzu matches it with is the
    /// frontend's to say ([`Frontend::path_only`]), so what is emitted and
    /// keyed is [`Frontend::sozu_rule`]; the pattern is the same either way.
    pub fn sozu_rule(&self) -> SozuPathRule {
        match self {
            PathMatch::Regex(v) => SozuPathRule::Regex(v.clone()),
            PathMatch::Exact(v) => {
                SozuPathRule::Regex(format!("^{}(?:\\?{REMAINDER})?$", regex_escape(v)))
            }
            PathMatch::Prefix(v) => {
                let trimmed = v.trim_end_matches('/');
                if trimmed.is_empty() {
                    SozuPathRule::Prefix("/".to_string())
                } else {
                    SozuPathRule::Regex(format!("^{}(?:[/?]{REMAINDER})?$", regex_escape(trimmed)))
                }
            }
        }
    }
}

/// The rest of a request target after a matched boundary: any bytes but LF,
/// in Sōzu's `regex::bytes` flavour (`-u` so `.` is one byte, not one UTF-8
/// character; see [`PathMatch::sozu_rule`]).
const REMAINDER: &str = "(?-u:.*)";

/// Escape every regex metacharacter so a literal path is matched literally.
fn regex_escape(literal: &str) -> String {
    let mut out = String::with_capacity(literal.len());
    for c in literal.chars() {
        if r"\.+*?()|[]{}^$".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// A routing target: one Sōzu cluster, typically one per Service:port.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cluster {
    pub id: String,
    pub load_balancing: LbAlgorithm,
    pub sticky_session: bool,
    pub https_redirect: bool,
    /// Max simultaneous connections from one source IP to this cluster; `None`
    /// uses Sōzu's global default. This is a connection cap, not an RPS quota.
    #[serde(default)]
    pub max_connections_per_ip: Option<u64>,
    /// `Retry-After` header (seconds) sent on the `429` when the cap is hit.
    #[serde(default)]
    pub retry_after: Option<u32>,
    /// The backends speak HTTP/2 with prior knowledge (h2c): Sōzu's
    /// `Cluster.http2`, set when an HTTP route reaches a Service port declaring
    /// `appProtocol: kubernetes.io/h2c` (Gateway API GEP-1911). Without it Sōzu
    /// speaks HTTP/1.1 to the backend, which an h2c-only server refuses.
    ///
    /// Skipped when `false`, so a cluster that does not set it serialises
    /// exactly as before; a plain field rather than an enum variant, so an
    /// older controller reading a shadow that carries it ignores it instead
    /// of failing the whole parse (see `docs/UPGRADING.md`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub http2: bool,
    /// Active health check Sōzu runs against every backend of the cluster;
    /// `None` runs none. Skipped when `None`, so a cluster without one
    /// serialises exactly as before and an older controller reading a shadow
    /// that carries one ignores the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health_check: Option<HealthCheck>,
}

/// A TCP-connect health check (Sōzu 2.3's `HEALTH_CHECK_MODE_TCP`): a backend
/// is healthy when a TCP connection to it is established within `timeout_secs`.
/// Nothing is sent and the probe closes the connection itself, so it detects a
/// black-holed, refusing or vanished backend. It does not reliably detect a
/// hung application: the kernel completes the handshake without the
/// application calling `accept`, until its accept queue is full.
///
/// Each Sōzu worker probes on its own and leaves an unhealthy backend out of
/// every selection, sticky ones included, until `healthy_threshold` probes in
/// a row succeed again — except when no backend passes normal selection
/// (health or connect back-off). It then fails open: it ignores health and
/// routes to every backend it is not backing off from after failed
/// connections, so an unhealthy backend can take traffic while a healthy one
/// is backing off (v2.3.2 `lib/src/backends.rs`, `Backend::can_open` and
/// `BackendList::select_tiers`).
///
/// There is deliberately no mode field: an enum gaining an `Http` variant later
/// would be a variant an older controller cannot parse, failing its whole
/// shadow (see `docs/UPGRADING.md`). An HTTP probe would come as an optional
/// field of its own, which an older controller ignores.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthCheck {
    /// Seconds between two probes of one backend. Sōzu adds a per-cluster
    /// jitter of up to a fifth of it, and starts no probe while the previous
    /// one to that backend is still in flight.
    pub interval_secs: u32,
    /// Seconds a probe may take to connect before it counts as a failure.
    pub timeout_secs: u32,
    /// Consecutive successful probes that bring an unhealthy backend back.
    pub healthy_threshold: u32,
    /// Consecutive failed probes that take a healthy backend out.
    pub unhealthy_threshold: u32,
    /// Port the probe dials on the backend's IP instead of its data port.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

/// One backend endpoint: a **pod IP:port** (never a ClusterIP).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backend {
    pub cluster_id: String,
    /// Stable id per endpoint so add/remove are idempotent across resyncs.
    pub backend_id: String,
    pub address: SocketAddr,
    /// Optional weight; `None` means equal weighting (Sōzu default).
    pub weight: Option<i32>,
    /// Value of Sōzu's sticky-session cookie for this backend; set only when
    /// the cluster is sticky. Sōzu writes `sticky_id` (or, when absent, the
    /// `backend_id`) into the cookie but finds a backend only by `sticky_id`,
    /// so a sticky cluster needs it for a returning client to land anywhere.
    /// It must be opaque (the cookie is client-visible) and stable across
    /// reconciles, restarts and replicas. Skipped when `None`, so a
    /// non-sticky backend serialises exactly as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sticky_id: Option<String>,
}

/// A route: hostname + path (+ method) → cluster, on the HTTP or HTTPS listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frontend {
    pub hostname: String,
    pub path: PathMatch,
    pub method: Option<String>,
    /// Target cluster, or `None` for a redirect-only frontend (no backend).
    pub cluster_id: Option<String>,
    /// `true` => HTTPS listener (`AddHttpsFrontend`), `false` => HTTP.
    pub tls: bool,
    /// The listener address this frontend attaches to (e.g. `0.0.0.0:80`).
    pub listener: SocketAddr,
    /// Per-route filters (Phase 3): header edits, redirect, rewrite.
    #[serde(default)]
    pub filters: FrontendFilters,
    /// Request headers the route additionally requires, all of them (an AND),
    /// as Sōzu 2.3's frontend header predicates (sozu#1253, 88a3bfef). Empty
    /// for every frontend but an HTTPRoute match with `headers`, or a copy the
    /// builder lifts above one (see `lift_header_matches` in the builder).
    ///
    /// Kept in Sōzu's canonical order ([`HeaderMatch::canonical`]): Sōzu's
    /// `HttpFrontend` equality, which `ConfigState::diff` compares, depends on
    /// the order, so a reordered list would diff as a Remove + Add of the same
    /// route. Not serialised when empty, so a shadow without header matches is
    /// byte-identical to one an older build wrote. An older build reading one
    /// that has them drops the field and loses track of those frontends, which
    /// is why a downgrade restarts Sōzu (`docs/UPGRADING.md`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub header_matches: Vec<HeaderMatch>,
    /// Sōzu matches the path rule against the request path alone, without
    /// its query string: a regex rule goes out as `REGEX_PATH` (2.3.4, key
    /// letter `Q`) instead of `REGEX` (`R`), with the same pattern
    /// ([`Frontend::sozu_rule`]). The root prefix, Sōzu's own `Prefix "/"`,
    /// ignores it, and the builder leaves it `false` there.
    ///
    /// The builder sets it on a compiled `Prefix`/`Exact` path without a
    /// literal `?` (the pattern then accepts the same requests either way,
    /// and on `REGEX_PATH` Sōzu keeps the query of a rewritten path or a
    /// redirect target) and on an HTTPRoute `RegularExpression` path, which
    /// the Gateway API matches against the path alone. An Ingress
    /// `ImplementationSpecific` regex keeps reading the target with its
    /// query, and so does a literal `?`, which a path alone never contains.
    ///
    /// It is part of what Sōzu holds, not a way of compiling it: the
    /// translator diffs a shadow against the desired IR compiling both with
    /// the current code, so the kind Sōzu was sent must be read back from the
    /// shadow. A shadow written before the field existed has none, which
    /// reads `false`: what Sōzu then holds. A controller restarted alone on a
    /// build that sets it, over a Sōzu still holding those routes as `REGEX`,
    /// therefore re-sends each of them as a removal then an add, removals
    /// first, in one batch: the routes are absent together while that batch
    /// applies, and their requests go to whatever else on the host matches
    /// them (the root prefix, typically, or a covering wildcard host); and an
    /// incremental worker may rank overlapping ones in another order until it
    /// is forked again (#80). A Pod rollout starts Sōzu and the
    /// shadow afresh and needs none of it. Skipped when `false`, so a shadow
    /// without path-only rules is byte-identical to one an older build wrote;
    /// an older build reading one that has them drops the field and compiles
    /// `R` keys Sōzu does not hold, which is why a downgrade restarts Sōzu
    /// (`docs/UPGRADING.md`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub path_only: bool,
}

/// One request-header condition of a frontend: Sōzu's `HeaderPredicate`.
///
/// Sōzu reads the **first** occurrence of the header, compares the name
/// ASCII-case-insensitively, and fails the condition when the request does not
/// carry the header (`lib/src/router/mod.rs`, `HeaderRule::matches`). Measured
/// on 2.3.2, that is Gateway API `HTTPHeaderMatch` semantics for one match.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct HeaderMatch {
    /// The header name, ASCII-lowercased: Sōzu lowercases it in the route key
    /// and in the router, so any other spelling is the same condition.
    pub name: String,
    pub kind: HeaderMatchKind,
}

/// How a [`HeaderMatch`] tests the header's value. The variant order is
/// Sōzu's `HeaderMatchKind` numbering (`EXACT = 0`, `REGEX = 1`), which the
/// derived `Ord` — and so [`HeaderMatch::canonical`] — relies on to sort the
/// way Sōzu's route key does. Sōzu's third kind, `PRESENT`, has no Gateway
/// API spelling and is not modelled.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum HeaderMatchKind {
    /// The value, byte for byte (case-sensitive). Sōzu trims the request
    /// value's surrounding whitespace before comparing.
    Exact(String),
    /// A regular expression that must match the whole value: Sōzu compiles
    /// it as written and wrapped in `\A(?:…)\z`, and matches with the latter.
    Regex(String),
}

impl HeaderMatchKind {
    /// Sōzu's `HeaderMatchKind` number and the value it carries.
    pub fn sozu_kind_and_value(&self) -> (i32, &str) {
        match self {
            HeaderMatchKind::Exact(value) => (0, value),
            HeaderMatchKind::Regex(value) => (1, value),
        }
    }
}

impl HeaderMatch {
    /// A conjunction in the form Sōzu files it under: names ASCII-lowercased,
    /// sorted by (name, kind, value), duplicates dropped — what
    /// `RequestHttpFrontend`'s `Display` and the router's `HeaderRules` both
    /// do, so two spellings of one conjunction are one route.
    pub fn canonical(matches: impl IntoIterator<Item = HeaderMatch>) -> Vec<HeaderMatch> {
        let mut out: Vec<HeaderMatch> = matches
            .into_iter()
            .map(|m| HeaderMatch {
                name: m.name.to_ascii_lowercase(),
                kind: m.kind,
            })
            .collect();
        out.sort();
        out.dedup();
        out
    }
}

/// The identity Sōzu stores an HTTP(S) frontend under: which frontend map it
/// lands in (`https`, one map per protocol) and the map key itself.
///
/// Sōzu keys the map on `RequestHttpFrontend`'s `Display`, the **unescaped**
/// string `{address};{hostname};{kind}{rule}[;{method}]` — `{kind}` is `P`
/// for a prefix, `R` for a regex and, since 2.3.4, `Q` for a path-only regex
/// — followed since 2.3.0 by one `;H{kind}:{name:?}={value:?}` per header
/// predicate (canonical order, see [`HeaderMatch::canonical`]), and rejects
/// an add on an occupied key.
/// Because the rule and method are joined with a bare `;`, two routes that
/// differ as tuples can share one key: a regex `/x;GET` with no method and a
/// regex `/x` restricted to `GET` both key as `…;R/x;GET`, and a regex path
/// can spell a predicate suffix the same way. Only the predicate's name and
/// value are `Debug`-quoted. Anything that decides whether two frontends
/// collide must therefore compare this, never a tuple of their fields. The
/// translator's tests pin it to `RequestHttpFrontend::to_string()`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SozuRouteKey {
    /// `true` for Sōzu's HTTPS frontend map, `false` for the HTTP one.
    pub https: bool,
    /// The map key, spelled exactly as Sōzu spells it.
    pub key: String,
}

impl Frontend {
    /// The path rule Sōzu holds this frontend under: the pattern
    /// [`PathMatch::sozu_rule`] compiles, as a `REGEX_PATH` rule when the
    /// frontend is [`path_only`](Frontend::path_only). Only the kind changes,
    /// never the pattern, so a frontend keeps its place in the key order a
    /// worker forked again replays its hostname in, among the rules of its
    /// own kind (#80).
    pub fn sozu_rule(&self) -> SozuPathRule {
        match self.path.sozu_rule() {
            SozuPathRule::Regex(pattern) if self.path_only => SozuPathRule::RegexPath(pattern),
            rule => rule,
        }
    }

    /// The key Sōzu stores this frontend under; see [`SozuRouteKey`].
    pub fn sozu_route_key(&self) -> SozuRouteKey {
        self.route_key_with(self.sozu_rule())
    }

    /// [`Frontend::sozu_route_key`] with a path-only regex spelled as the
    /// regex of the same pattern: the key two frontends contend for in the
    /// builder's arbitration. Sōzu holds a `REGEX` and a `REGEX_PATH` rule of
    /// one pattern under two keys, but ranks them in one class, where the one
    /// it holds last wins (#80): programmed side by side, a newer object
    /// could take an older one's requests with a twin of its rule. Folded,
    /// they keep the single owner they had when both were `REGEX`.
    pub fn contested_route_key(&self) -> SozuRouteKey {
        self.route_key_with(match self.sozu_rule() {
            SozuPathRule::RegexPath(pattern) => SozuPathRule::Regex(pattern),
            rule => rule,
        })
    }

    fn route_key_with(&self, rule: SozuPathRule) -> SozuRouteKey {
        // Sōzu's wire address carries only the IP and port, so its `Display`
        // never shows an IPv6 flow label or scope id; drop them here too.
        let address = SocketAddr::new(self.listener.ip(), self.listener.port());
        let (kind, rule) = match rule {
            SozuPathRule::Prefix(v) => ('P', v),
            SozuPathRule::Regex(v) => ('R', v),
            SozuPathRule::RegexPath(v) => ('Q', v),
        };
        let mut key = format!("{address};{};{kind}{rule}", self.hostname);
        if let Some(method) = &self.method {
            key.push(';');
            key.push_str(method);
        }
        // `Debug` quoting is injective whatever the toolchain escapes, so two
        // keys are equal exactly when the predicates are, here as in Sōzu.
        for predicate in HeaderMatch::canonical(self.header_matches.iter().cloned()) {
            let (kind, value) = predicate.kind.sozu_kind_and_value();
            key.push_str(&format!(";H{kind}:{:?}={value:?}", predicate.name));
        }
        SozuRouteKey {
            https: self.tls,
            key,
        }
    }
}

/// Request/response transformations applied to a frontend (Phase 3). Maps onto
/// Sōzu's per-frontend filter fields. Empty by default.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FrontendFilters {
    pub header_mods: Vec<HeaderMod>,
    pub redirect: Option<Redirect>,
    pub rewrite: Option<Rewrite>,
}

/// Append (`value: Some(non_empty)`) or delete (`value: None`) a header on the
/// request or the response. Replacement is a delete followed by an append on
/// the same frontend. An empty value also means delete in Sōzu's legacy wire
/// encoding, so the builder rejects empty Gateway `set` and `add` values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderMod {
    pub on: HeaderTarget,
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HeaderTarget {
    Request,
    Response,
}

/// A redirect: the `Location` a matching request is answered with.
///
/// Every field is a *target* — what to replace in the request's own URL. A
/// `None` keeps the request's value, which is Sōzu's `USE_SAME` for the scheme
/// and its behaviour for an unset `rewrite_host`/`rewrite_path`; the port is
/// the exception (see [`Redirect::port`]). All of them may be `None`, as for
/// a `RequestRedirect` naming only its status on a listener at its scheme's
/// well-known port (elsewhere the builder sets `port`): the `Location` is then
/// the request's own URL, as the Gateway API defines it, and a client that
/// follows it comes back to the same route.
///
/// The fields are additive, so an older controller reading a shadow that
/// carries them ignores what it does not know — unlike a new enum *variant*,
/// which would fail the whole parse (see `docs/UPGRADING.md`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Redirect {
    pub scheme: Option<Scheme>,
    pub status: RedirectStatus,
    /// Replaces the authority. Sōzu's `rewrite_host`.
    #[serde(default)]
    pub hostname: Option<String>,
    /// Replaces the whole path. Sōzu's `rewrite_path`, after which Sōzu
    /// appends the request's query on a [`path_only`](Frontend::path_only)
    /// frontend and drops it on any other.
    #[serde(default)]
    pub path: Option<String>,
    /// An explicit port in the `Location`. Sōzu's `rewrite_port`, left out of
    /// the `Location` when it is the well-known port of its scheme. Unlike the
    /// other targets, `None` does not keep the request's value: Sōzu strips
    /// the port from the request's authority, so the `Location` names the
    /// scheme's well-known port. The builder therefore sets the listener's
    /// port on a redirect naming neither scheme nor port, on a listener off
    /// its scheme's well-known port.
    #[serde(default)]
    pub port: Option<u16>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Scheme {
    Http,
    Https,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RedirectStatus {
    /// HTTP 301
    MovedPermanently,
    /// HTTP 302
    Found,
    /// HTTP 308. Unlike 301 it forbids a client rewriting the method to GET,
    /// which is the whole reason an author picks it.
    PermanentRedirect,
}

/// Rewrite the request's host and/or full path before proxying: Sōzu's
/// `rewrite_host` / `rewrite_path`, which leave the dialled backend alone. The
/// builder fills them from an HTTPRoute `URLRewrite`: `hostname`, and `path`
/// for a `ReplaceFullPath` — the latter only on frontends that are
/// [`path_only`](Frontend::path_only), the one rule kind on which Sōzu keeps
/// the request's query on a rewritten path.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Rewrite {
    pub hostname: Option<String>,
    pub path: Option<String>,
}

/// A TLS certificate loaded onto the HTTPS listener (from a K8s TLS Secret).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Certificate {
    /// The HTTPS listener address the cert is bound to (e.g. `0.0.0.0:443`).
    pub listener: SocketAddr,
    /// Leaf certificate, PEM.
    pub certificate: String,
    /// Intermediate chain, PEM (empty for self-signed).
    pub chain: Vec<String>,
    /// Private key, PEM.
    pub key: String,
    /// SNI names to serve this cert for: explicit hostnames, or inferred CN/SAN
    /// names for Gateway listeners without a hostname. An empty list in an
    /// older shadow still delegates inference to Sōzu.
    pub names: Vec<String>,
}

/// Layer-4 protocol for a raw TCP/UDP passthrough route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum L4Protocol {
    Tcp,
    Udp,
}

/// A raw layer-4 route: a listen address forwarded to a cluster's backends with
/// no HTTP parsing. One listen address maps to exactly one cluster — there is no
/// SNI/host multiplexing at L4. The cluster and backends are the same kind as
/// for HTTP (a Service resolved to pod IPs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct L4Frontend {
    pub protocol: L4Protocol,
    /// Address Sōzu listens on for this route (e.g. `0.0.0.0:5432`).
    pub listener: SocketAddr,
    pub cluster_id: String,
    /// The settings of the TCP listener on that address. Read only when
    /// `protocol` is TCP; the builder leaves the default on a UDP route.
    #[serde(default)]
    pub tcp: TcpListenerSettings,
    /// The settings of the UDP listener on that address. Read only when
    /// `protocol` is UDP; the builder leaves the default on a TCP route.
    #[serde(default)]
    pub udp: UdpListenerSettings,
}

/// What Sōzu applies to every session of a TCP listener, in seconds.
///
/// `Default` is not what the controller asks for by default (see the
/// builder's `BuildConfig`): it is what every build before these fields sent
/// for every listener, so a shadow written by one reads back as what Sōzu
/// holds. Do not change these values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TcpListenerSettings {
    /// Idle time on the client side. A byte in either direction re-arms both
    /// idle timers, so the smaller of the two is the one that closes a
    /// silent session.
    pub front_timeout: u32,
    /// Idle time on the backend side.
    pub back_timeout: u32,
    /// Time a backend has to accept the connection.
    pub connect_timeout: u32,
}

impl Default for TcpListenerSettings {
    fn default() -> Self {
        Self {
            front_timeout: 60,
            back_timeout: 30,
            connect_timeout: 3,
        }
    }
}

/// What Sōzu applies to every flow of a UDP listener.
///
/// `Default` is what every build before these fields sent, as for
/// [`TcpListenerSettings`]. Do not change these values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UdpListenerSettings {
    /// Seconds a flow is kept after the client's last datagram.
    pub front_timeout: u32,
    /// Seconds a flow is kept after the backend's last datagram.
    pub back_timeout: u32,
    /// Largest datagram payload forwarded, in bytes, in either direction; a
    /// larger one is dropped. Sōzu caps it at its `buffer_size`.
    pub max_rx_datagram_size: u32,
    /// Flows each worker holds at once on the listener; `0` lets Sōzu choose.
    pub max_flows: u32,
}

impl Default for UdpListenerSettings {
    fn default() -> Self {
        Self {
            front_timeout: 30,
            back_timeout: 30,
            max_rx_datagram_size: 1500,
            max_flows: 0,
        }
    }
}

/// The complete desired routing state compiled from all our Ingress objects.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Ir {
    pub clusters: Vec<Cluster>,
    pub frontends: Vec<Frontend>,
    pub backends: Vec<Backend>,
    pub certificates: Vec<Certificate>,
    /// Raw TCP/UDP routes (L4), from TCPRoute/UDPRoute. Empty otherwise.
    #[serde(default)]
    pub l4_frontends: Vec<L4Frontend>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_matches_compile_to_their_sozu_rules() {
        let regex = |s: &str| SozuPathRule::Regex(s.to_string());
        assert_eq!(
            PathMatch::Prefix("/".into()).sozu_rule(),
            SozuPathRule::Prefix("/".into())
        );
        assert_eq!(
            PathMatch::Prefix("/foo".into()).sozu_rule(),
            regex("^/foo(?:[/?](?-u:.*))?$")
        );
        assert_eq!(
            PathMatch::Prefix("/foo/".into()).sozu_rule(),
            regex("^/foo(?:[/?](?-u:.*))?$")
        );
        assert_eq!(
            PathMatch::Exact("/foo".into()).sozu_rule(),
            regex("^/foo(?:\\?(?-u:.*))?$")
        );
        assert_eq!(
            PathMatch::Exact("/foo/".into()).sozu_rule(),
            regex("^/foo/(?:\\?(?-u:.*))?$")
        );
        assert_eq!(
            PathMatch::Exact("/".into()).sozu_rule(),
            regex("^/(?:\\?(?-u:.*))?$")
        );
        assert_eq!(PathMatch::Regex("^/x$".into()).sozu_rule(), regex("^/x$"));
        assert_eq!(
            PathMatch::Exact("/a.b(c)".into()).sozu_rule(),
            regex("^/a\\.b\\(c\\)(?:\\?(?-u:.*))?$")
        );
    }

    /// The two routers a generated rule must satisfy: Sōzu 2.2.1 runs
    /// `regex::bytes::Regex::new(value).is_match(target)` unanchored, and 2.3.0
    /// and later wrap the value as `\A(?:value)\z` first (47eb07c). The
    /// shipped data plane is 2.3.6; the unanchored half is kept so a downgrade
    /// to 2.2.x routes the same. Each pattern is compiled both ways, on the
    /// `regex` version Sōzu builds against, and must give the same answer on
    /// every target — including a remainder that is not valid UTF-8, which
    /// Sōzu's HTTP/1 parser can admit.
    #[test]
    fn sozu_rules_match_the_same_targets_unanchored_and_anchored() {
        /// A request target and whether the rule must match it.
        type Expectation = (&'static [u8], bool);
        let cases: &[(PathMatch, &[Expectation])] = &[
            (
                PathMatch::Prefix("/foo".into()),
                &[
                    (b"/foo", true),
                    (b"/foo/", true),
                    (b"/foo/bar", true),
                    (b"/foo?q=1", true),
                    (b"/foo/bar?q=1", true),
                    (b"/foo/\xff\xfe", true),
                    (b"/foo?\xff", true),
                    (b"/foobar", false),
                    (b"/fo", false),
                    (b"/", false),
                    (b"/x/foo", false),
                    (b"/foo.bar", false),
                ],
            ),
            (
                PathMatch::Exact("/v1".into()),
                &[
                    (b"/v1", true),
                    (b"/v1?x=1", true),
                    (b"/v1?\xff", true),
                    (b"/v1/", false),
                    (b"/v1/x", false),
                    (b"/v1x", false),
                    (b"/v10", false),
                    (b"/", false),
                    (b"/x/v1", false),
                ],
            ),
            (
                PathMatch::Exact("/v1/".into()),
                &[(b"/v1/", true), (b"/v1/?a", true), (b"/v1", false)],
            ),
            (
                PathMatch::Exact("/a.b(c)".into()),
                &[(b"/a.b(c)", true), (b"/aXb(c)", false), (b"/a.bc", false)],
            ),
        ];
        for (path, targets) in cases {
            let SozuPathRule::Regex(value) = path.sozu_rule() else {
                panic!("{path:?} must compile to a regex");
            };
            let unanchored = regex::bytes::Regex::new(&value).expect("2.2.1 accepts the rule");
            let anchored = regex::bytes::Regex::new(&format!("\\A(?:{value})\\z"))
                .expect("the anchored router accepts the rule");
            for (target, expected) in *targets {
                let shown = String::from_utf8_lossy(target);
                assert_eq!(
                    unanchored.is_match(target),
                    *expected,
                    "{path:?} on {shown:?}, unanchored (Sōzu 2.2.1)"
                );
                assert_eq!(
                    anchored.is_match(target),
                    *expected,
                    "{path:?} on {shown:?}, anchored (Sōzu 2.3)"
                );
            }
        }
    }

    fn header(name: &str, kind: HeaderMatchKind) -> HeaderMatch {
        HeaderMatch {
            name: name.to_string(),
            kind,
        }
    }

    #[test]
    fn a_conjunction_is_canonical_whatever_its_spelling() {
        let exact = |v: &str| HeaderMatchKind::Exact(v.to_string());
        let regex = |v: &str| HeaderMatchKind::Regex(v.to_string());
        let canonical = vec![
            header("color", exact("blue")),
            header("version", exact("two")),
            header("version", regex("t.*")),
        ];
        assert_eq!(
            HeaderMatch::canonical(vec![
                header("Version", regex("t.*")),
                header("VERSION", exact("two")),
                header("color", exact("blue")),
                header("version", exact("two")),
            ]),
            canonical,
            "lowercased, sorted by (name, kind, value) with Exact before Regex, deduplicated"
        );
    }

    #[test]
    fn header_matches_extend_the_route_key_in_canonical_order() {
        let mut frontend = Frontend {
            hostname: "h.example.com".to_string(),
            path: PathMatch::Prefix("/".to_string()),
            method: Some("GET".to_string()),
            cluster_id: Some("c".to_string()),
            tls: false,
            listener: "0.0.0.0:80".parse().expect("listener"),
            filters: FrontendFilters::default(),
            header_matches: vec![],
            path_only: false,
        };
        assert_eq!(
            frontend.sozu_route_key().key,
            "0.0.0.0:80;h.example.com;P/;GET"
        );
        frontend.header_matches = vec![
            header("X-B", HeaderMatchKind::Regex("a\"b".to_string())),
            header("x-a", HeaderMatchKind::Exact("v;1".to_string())),
        ];
        assert_eq!(
            frontend.sozu_route_key().key,
            r#"0.0.0.0:80;h.example.com;P/;GET;H0:"x-a"="v;1";H1:"x-b"="a\"b""#
        );
    }

    #[test]
    fn a_frontend_without_header_matches_serialises_as_before() {
        // The frozen controller fixture covers the read side; this is the write
        // side, which an older build reads back after a downgrade.
        let frontend = Frontend {
            hostname: "h".to_string(),
            path: PathMatch::Prefix("/".to_string()),
            method: None,
            cluster_id: None,
            tls: false,
            listener: "0.0.0.0:80".parse().expect("listener"),
            filters: FrontendFilters::default(),
            header_matches: vec![],
            path_only: false,
        };
        let json = serde_json::to_value(&frontend).expect("serialises");
        assert!(json.get("header_matches").is_none(), "{json}");
    }

    fn frontend(path: PathMatch, path_only: bool) -> Frontend {
        Frontend {
            hostname: "h.example.com".to_string(),
            path,
            method: None,
            cluster_id: Some("c".to_string()),
            tls: false,
            listener: "0.0.0.0:80".parse().expect("listener"),
            filters: FrontendFilters::default(),
            header_matches: vec![],
            path_only,
        }
    }

    /// A path-only frontend keeps the pattern its path compiles to and
    /// changes only the kind; the root prefix is Sōzu's own `Prefix "/"`
    /// either way, while an `Exact` `/` compiles to a regex like any other.
    #[test]
    fn a_path_only_frontend_keeps_the_pattern_and_changes_the_kind() {
        let cases = [
            PathMatch::Prefix("/foo".into()),
            PathMatch::Exact("/v1".into()),
            PathMatch::Exact("/".into()),
            PathMatch::Regex("^/api/v2$".into()),
        ];
        for path in cases {
            let SozuPathRule::Regex(pattern) = path.sozu_rule() else {
                panic!("{path:?} compiles to a regex");
            };
            assert_eq!(
                frontend(path.clone(), false).sozu_rule(),
                SozuPathRule::Regex(pattern.clone())
            );
            assert_eq!(
                frontend(path, true).sozu_rule(),
                SozuPathRule::RegexPath(pattern)
            );
        }
        for path_only in [false, true] {
            assert_eq!(
                frontend(PathMatch::Prefix("/".into()), path_only).sozu_rule(),
                SozuPathRule::Prefix("/".into()),
                "the root prefix ignores path_only"
            );
        }
    }

    /// Sōzu spells a `REGEX_PATH` rule with its own letter, `Q`, where the
    /// method and header predicates follow as for any rule (the translator
    /// pins the whole key to `RequestHttpFrontend::to_string()`). The key
    /// the builder arbitrates on folds it back onto the `R` of the same
    /// pattern; the root prefix has one spelling.
    #[test]
    fn a_path_only_regex_is_keyed_with_q_and_contends_as_r() {
        let mut f = frontend(PathMatch::Exact("/m".into()), true);
        f.method = Some("GET".to_string());
        assert_eq!(
            f.sozu_route_key().key,
            "0.0.0.0:80;h.example.com;Q^/m(?:\\?(?-u:.*))?$;GET"
        );
        assert_eq!(
            f.contested_route_key().key,
            "0.0.0.0:80;h.example.com;R^/m(?:\\?(?-u:.*))?$;GET"
        );
        let legacy = Frontend {
            path_only: false,
            ..f.clone()
        };
        assert_ne!(f.sozu_route_key(), legacy.sozu_route_key());
        assert_eq!(f.contested_route_key(), legacy.sozu_route_key());
        assert_eq!(legacy.contested_route_key(), legacy.sozu_route_key());

        let root = frontend(PathMatch::Prefix("/".into()), true);
        assert_eq!(root.sozu_route_key().key, "0.0.0.0:80;h.example.com;P/");
        assert_eq!(root.contested_route_key(), root.sozu_route_key());
    }

    /// Why the builder can move a compiled path to `REGEX_PATH` without
    /// changing what it routes: with no literal `?`, the pattern accepts a
    /// target exactly when it accepts the target's path (Sōzu's
    /// `split_query`: everything before the first `?`). A literal `?` is
    /// the exception — a path never contains one — so such a rule keeps
    /// `REGEX`.
    #[test]
    fn a_compiled_path_accepts_the_same_targets_read_with_or_without_the_query() {
        let path_of = |target: &[u8]| -> Vec<u8> {
            target.iter().copied().take_while(|b| *b != b'?').collect()
        };
        let targets: &[&[u8]] = &[
            b"/foo",
            b"/foo?",
            b"/foo?q=1",
            b"/foo/",
            b"/foo/bar?q=1&r=/x",
            b"/foobar",
            b"/foobar?/foo",
            b"/fo?o",
            b"/v1",
            b"/v1?x=1",
            b"/v1/",
            b"/v1x?",
            b"/",
            b"/?q=1",
            b"/?/foo",
            b"/foo/\xff?\xfe",
        ];
        for path in [
            PathMatch::Prefix("/foo".into()),
            PathMatch::Exact("/v1".into()),
            PathMatch::Exact("/".into()),
            PathMatch::Exact("/foo/".into()),
        ] {
            let SozuPathRule::Regex(pattern) = path.sozu_rule() else {
                panic!("{path:?} compiles to a regex");
            };
            let rule = regex::bytes::Regex::new(&format!("\\A(?:{pattern})\\z"))
                .expect("Sōzu compiles the rule");
            for target in targets {
                assert_eq!(
                    rule.is_match(target),
                    rule.is_match(&path_of(target)),
                    "{path:?} on {:?}",
                    String::from_utf8_lossy(target)
                );
            }
        }

        let SozuPathRule::Regex(pattern) = PathMatch::Exact("/a?b".into()).sozu_rule() else {
            panic!("an exact path compiles to a regex");
        };
        let rule = regex::bytes::Regex::new(&format!("\\A(?:{pattern})\\z")).expect("compiles");
        assert!(rule.is_match(b"/a?b"), "REGEX reads the literal `?`");
        assert!(
            !rule.is_match(&path_of(b"/a?b")),
            "REGEX_PATH would never see it"
        );
    }

    #[test]
    fn a_frontend_that_is_not_path_only_serialises_as_before() {
        let json = serde_json::to_value(frontend(PathMatch::Exact("/v1".into()), false))
            .expect("serialises");
        assert!(json.get("path_only").is_none(), "{json}");
        let json = serde_json::to_value(frontend(PathMatch::Exact("/v1".into()), true))
            .expect("serialises");
        assert_eq!(json["path_only"], true, "{json}");
        let mut legacy = json.clone();
        legacy
            .as_object_mut()
            .expect("an object")
            .remove("path_only");
        let read: Frontend = serde_json::from_value(legacy).expect("an older frontend parses");
        assert!(!read.path_only, "an older frontend was sent as REGEX");
    }

    #[test]
    fn an_exact_and_a_prefix_on_one_path_are_distinct_rules() {
        assert_ne!(
            PathMatch::Exact("/foo".into()).sozu_rule(),
            PathMatch::Prefix("/foo".into()).sozu_rule()
        );
    }
}
