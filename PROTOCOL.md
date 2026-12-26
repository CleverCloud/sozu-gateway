# PROTOCOL.md — Sōzu command socket, as actually observed

**Source of truth for the Translator and `sozu-agent`.** Everything here is taken
verbatim from the real crate source and **confirmed against a live Sōzu 2.1.0**
with the probe in [`crates/sozu-agent/examples/probe.rs`](crates/sozu-agent/examples/probe.rs).
If this document and the code disagree, that is a bug to file.

- **Crate**: `sozu-command-lib` **2.3.7** (pinned). License **LGPL-3.0**.
  Edition 2024, `rust-version = 1.95.0`. protobuf via **prost 0.14**. It redacts sensitive
  `Debug` and error output (since 2.2.1). Its `command.proto` only *adds* to 2.2.1's. Of those
  additions we send the `REGEX_PATH` path rule kind (§4), the header predicates of §14 and the
  `mode` and `port` of a health check; every other message is encoded as before.
- **Data plane**: Sōzu **2.3.7** (`clevercloud/sozu:2.3.7`; binary is **musl** → run via Docker).
  The dated 2.1.0/2.2.0/2.2.1 observations below retain their original versions; what 2.3
  changed in the state semantics we rely on is in §3, §6, §7 and §9, and
  [the 2.2.1 validation](docs/E2E-RESULTS.md#sozu-221-upgrade-validation-2026-09-10)
  records the previous image's checks.
- **Generated proto**: `src/proto/command.rs` (prost-generated; `package command;`, **`syntax = "proto2"`**).
- **Type paths**: there are *no* root re-exports. Use the literal paths:
  - `sozu_command_lib::proto::command::{Request, Response, Cluster, AddBackend, RemoveBackend, RequestHttpFrontend, AddCertificate, ReplaceCertificate, RemoveCertificate, CertificateAndKey, PathRule, SocketAddress, IpAddress, Status, ...}`
  - the request oneof: `sozu_command_lib::proto::command::request::RequestType`
  - enums: `...::command::{ResponseStatus, PathRuleKind, RulePosition, LoadBalancingAlgorithms, TlsVersion, ...}`
  - channel: `sozu_command_lib::channel::Channel`
  - cert helpers: `sozu_command_lib::certificate::{split_certificate_chain, get_cn_and_san_attributes, calculate_fingerprint, load_full_certificate}`
  - state: `sozu_command_lib::state::ConfigState`

---

## 1. Transport & wire format

The command socket is a **UNIX stream socket**. The crate's `Channel<Tx, Rx>` owns
the framing — **we never reimplement it**.

- Frame = **8-byte little-endian length prefix** (value = `payload_len + 8`) followed
  by the **prost-encoded** message. (Source: `channel.rs` write/read paths + raw-frame test.)
- The JSON + `\0` form some code paths use is **only for state files**
  (`SaveState`/`LoadState` on disk), **not** the socket.
- API (`channel.rs`):
  - `Channel::<Tx, Rx>::from_path(path: &str, buffer_size: u64, max_buffer_size: u64) -> Result<_, ChannelError>` — returns a **non-blocking** channel.
  - `channel.blocking()?` — switch to blocking for synchronous send/recv.
  - `channel.write_message(&Tx)?` / `channel.read_message() -> Result<Rx, ChannelError>`.
  - `Tx`/`Rx` must be `prost::Message + Default + Debug`.
- Buffer sizing: `command_buffer_size` / `max_command_buffer_size` in `config.toml`
  bound the *server* side; the client picks its own sizes, 1 MiB / 16 MiB in `sozu-agent`.
  **The server's maximum is the ceiling that counts**, 1,638,400 bytes in the chart and in
  `deploy/sozu/config.toml`: it applies to each frame, length prefix included, and the client's
  16 MiB does not raise it. Measured on a local 2.3.7: a 1,638,400-byte frame is read; at 1,638,401
  bytes Sōzu closes the connection without an answer (it logs "peer declared a …-byte frame, above
  this end's …-byte ceiling"), and the client sees a reset or a broken pipe. `sozu-agent` takes
  that for a lost connection: it reconnects, sends the request once more, then fails the batch with
  a channel error, and a retry ends the same way as long as the request is that large. The main
  process also wraps a request in a `WorkerRequest` to relay it, so one within a few bytes of the
  ceiling is read and then refused, "N: could not queue the request on worker N". That refusal is
  not harmless: Sōzu then kills and restarts every worker, again each time the request is sent
  (measured on 2.3.7 with two workers; at 1,638,385 bytes the request still applied). Each
  request of a batch is its own frame, so what counts is the largest request, not the batch: in
  practice a certificate, sized by its PEMs and its list of names. A reply is held to the same
  ceiling, which is why the metrics scrape sends `no_clusters` by default
  ([UPGRADING](docs/UPGRADING.md)).

### ✅ Transport type — RESOLVED by probe

The external client sends a **bare `Request`** — i.e. `Channel<Request, Response>`.
`WorkerRequest { id, content }` is the **Sōzu↔Sōzu internal** envelope (proto comment:
*"This is sent only from Sōzu to Sōzu"*) and is **not** used on the command socket.
Confirmed: `Status`, `AddCluster`, `AddBackend`, `AddHttpFrontend`, `AddCertificate`,
`AddHttpsFrontend` all succeeded sent as bare `Request`.

---

## 2. Request envelope & how to build one

```proto
message Request { oneof request_type { /* tagged variants */ } }
```

Build a request by wrapping a `RequestType` variant — `From<RequestType> for Request`
exists (`proto/mod.rs`), so just `.into()`:

```rust
use sozu_command_lib::proto::command::{request::RequestType, Request, Status};
let req: Request = RequestType::Status(Status {}).into();
```

proto2 enum fields are stored as **`i32`** in Rust; set them with `Variant as i32`.
There are **no** generated setter/getter accessors for these — assign the i32 directly.
prost `map<…>` fields become **`BTreeMap`** (deterministic). Every message derives
`serde::{Serialize, Deserialize}` (JSON enum case = `SCREAMING_SNAKE_CASE`).

---

## 3. `RequestType` variants used

Rust variant names (PascalCase; proto field names are snake_case):

| Variant | Payload | Use |
|---|---|---|
| `Status(Status)` | `Status {}` (empty) | health/ack probe |
| `AddCluster(Cluster)` | upsert | one cluster per target Service |
| `RemoveCluster(String)` | cluster_id | GC |
| `AddBackend(AddBackend)` | upsert | **pod IP:port** (never ClusterIP) |
| `RemoveBackend(RemoveBackend)` | | scale-down / pod churn |
| `AddHttpFrontend(RequestHttpFrontend)` | verb=15 | HTTP route |
| `RemoveHttpFrontend(RequestHttpFrontend)` | verb=16 | |
| `AddHttpsFrontend(RequestHttpFrontend)` | verb=17 | HTTPS route (**same payload**, different verb) |
| `RemoveHttpsFrontend(RequestHttpFrontend)` | verb=18 | |
| `Add/RemoveHttp(s)FrontendWithHeaderPredicates(RequestHttpFrontend)` | verbs 66-69 (2.3+) | a frontend carrying `header_predicates`; see §14 |
| `AddCertificate(AddCertificate)` | | load Secret cert onto :443 listener |
| `ReplaceCertificate(ReplaceCertificate)` | | atomic cert rotation |
| `RemoveCertificate(RemoveCertificate)` | by fingerprint | |
| `LoadState(String)` / `SaveState(String)` | path | not sent by the controller, which persists its own shadow (§9) |
| `ListFrontends(FrontendFilters)` / `QueryClusterById(String)` | | verification/queries |
| `AddHttpListener`/`AddHttpsListener` | | not sent: these listeners are static in `config.toml` (see §8) |
| `AddTcpListener`/`AddUdpListener`, `ActivateListener`, `DeactivateListener`, `RemoveListener` | | layer-4 listeners, created and removed over the socket (see §8) |
| `Add`/`RemoveTcpFrontend`, `Add`/`RemoveUdpFrontend` | | TCPRoute / UDPRoute |

> HTTP vs HTTPS is the **verb** (`AddHttpFrontend` vs `AddHttpsFrontend`), the payload
> type is identical (`RequestHttpFrontend`); the `address` field selects which listener.

### State semantics that changed in 2.3 (read from source, measured where marked)

- **`RemoveCluster` cascades** (2.3.0, upstream c2cad338): it also removes every frontend and
  backend naming the cluster, and `ConfigState::diff` relies on that — it emits no removal for
  what the cascade takes (§9). A frontend removal the cascade made redundant answers `Ok`
  "nothing to remove: cluster … does not exist …", since 2.3.0 (same commit, §6).
- **A frontend removal is cluster-scoped.** It removes the stored entry only if it names the
  cluster that entry belongs to — always so for TCP/UDP, and for HTTP/HTTPS since 2.3.0 (2.2.1
  removed an HTTP route by its key alone). Naming another cluster answers "Did not find …" and
  leaves the route serving. Measured on 2.3.2: add K→a, add K→b (`Exists`), remove K naming b
  ("Did not find"), re-add K→b (`Exists` again). `sozu-agent` therefore looks the stored owner up
  with `ListFrontends` (it returns `cluster_id` for http, https, tcp and udp frontends) and
  removes that entry.
- **`AddBackend` upserts only inside an existing cluster** (2.3.2, upstream 8953343f): naming a
  cluster the state does not hold — never added, or already removed — fails with
  `ClusterNotFound` ("Backend names a cluster that does not exist …; add the cluster first",
  measured; 2.2.1 answered `Ok` and stored an orphan backend). Our tiers add clusters first.
- **A UDP frontend address is exclusive across clusters** (2.3.0, upstream 044efef): a second
  cluster's claim answers `UdpFrontendAddressTaken` ("UDP frontend address … is already claimed
  by another frontend", measured; 2.2.1 let the last add win). An exact re-add of the same
  identity still answers `Exists`.

---

## 4. Message field reference (exact, from `proto/command.rs`)

`required` proto2 fields are plain Rust types; `optional` → `Option<T>`; `repeated` → `Vec<T>`.
Use `..Default::default()` for everything not listed below.

### `RequestHttpFrontend`
```rust
cluster_id: Option<String>   // None = a deny/redirect-only frontend; Some(id) routes to a cluster
address:    SocketAddress    // REQUIRED — the listener address this attaches to (e.g. 0.0.0.0:443)
hostname:   String           // REQUIRED — SNI/Host match
path:       PathRule         // REQUIRED — see PathRule
method:     Option<String>
position:   i32 (RulePosition)  // Tree, or Post for the hostname-less "*"
headers:    Vec<Header>         // header edits; an empty value deletes the header
redirect: Option<i32>, redirect_scheme: Option<i32>  // RequestRedirect, Ingress HTTP→HTTPS (§13)
rewrite_host: Option<String>, rewrite_path: Option<String>, rewrite_port: Option<u32>
                                // the redirect's target, or a URLRewrite (never its port) (§13)
header_predicates: Vec<HeaderPredicate>              // HTTPRoute/GRPCRoute header matches (§14)
// Left unset: tags, required_auth, redirect_template, hsts
```

### `Cluster`
```rust
cluster_id:     String        // REQUIRED
sticky_session: bool          // REQUIRED
https_redirect: bool          // REQUIRED — always false: redirects are set per frontend (§13)
load_balancing: i32           // REQUIRED — LoadBalancingAlgorithms (RoundRobin = 0)
http2:          Option<bool>  // Some(true) for an HTTP/2 backend, else unset
max_connections_per_ip: Option<u64>, retry_after: Option<u32>  // the connection limit
health_check:   Option<HealthCheckConfig>  // TCP connect only, never on a UDP cluster
udp:            Option<UdpClusterConfig>   // UDP clusters only: affinity on source IP and port
// Left unset: proxy_protocol, answer_503, load_metric, answers, https_redirect_port,
// authorized_hashes, www_authenticate
// 2.3, fields 17–23, all left unset: max_connections_per_subnet, affinity_header,
// affinity_cookie, shard_percent, shard_min_backends, shard_mode, max_connection_attempts
```
On a UDP cluster, 2.3 applies `max_connections_per_ip` as a cap on concurrent flows per source
address, dropping new flows silently, with every client source port its own flow (2.3.0,
upstream 99e6aee2); the translator never sets it on a UDP cluster.

### Added in 2.3, not used here

Fields: `interface` on every listener config, `ActivateListener` / `DeactivateListener` /
`RemoveListener` (bind to a network interface); `AddBackend.unix_path` (a UNIX-socket backend).
Verbs 60–75 other than the header-predicate ones (66–69, used for HTTPRoute header matches, see
§14): `set/query_max_connections_per_subnet`, `set_max_connection_attempts`,
`add/update_https_listener_with_client_auth`, `close_sessions`,
`add_http(s)_frontend_with_silent_close` (70–71), `add_unix_backend` (72) and the protected
health-check verbs (73–75). `RequestType::add_http_frontend` and siblings pick the predicate or
`silent_close` verb when the payload needs it — `ConfigState::diff` included — so the
translator tiers those verbs with the plain ones, the `silent_close` ones even though our IR
never produces them. A 2.2.x data plane does not answer verbs it does not know.

Added in 2.3.4, not sent either: `HttpListenerConfig.h2c_prior_knowledge` (field 38;
`UpdateHttpListenerConfig` field 44), cleartext HTTP/2 by prior knowledge on an HTTP listener, off
by default, which the chart sets as the HTTP listeners' TOML key instead (`sozu.h2cPriorKnowledge`;
those listeners are declared at boot).

Added in 2.3.4 and **used**: `PathRuleKind::REGEX_PATH = 3` (upstream 660ce27e), a full-span regex
matched against the request path up to its first `?`, the query excluded. Every compiled
`Prefix`/`Exact` path but the root prefix `/`, which then accepts the same requests, and every
HTTPRoute `RegularExpression`, which the Gateway API matches against the path, goes out as one
(`ir::Frontend::path_only`), with the pattern a `REGEX` rule would carry. An Ingress
`ImplementationSpecific` regex and a `Prefix`/`Exact` literal holding a `?` stay `REGEX`.
Measured on 2.3.6 ([regex-path](docs/probes/regex-path_sozu-2.3.6_2026-11-23.txt)): it ranks in
the regex class — between a `REGEX` and a `REGEX_PATH` rule that both match, the one held last
wins, and it raises the bar to the whole target's length, so the root prefix never takes
`/?q=1` from a path-only `^/$`; the main process compiles it bare and wrapped, refusing what a
`REGEX` rule's compile refuses, with the same message; and its route key carries its own letter
(`…;Q<value>[;<method>]` in `RequestHttpFrontend::to_string()`), so a `REGEX` and a `REGEX_PATH`
rule of one pattern are two keys, and a removal naming the other kind is refused "Did not find
HttpFrontend". A worker forked again replays a hostname's frontends in key order, `P` < `Q` < `R`,
so a `REGEX` rule beside `REGEX_PATH` ones replays last and, on a named host (where the last
method-less regex offered wins), wins what it shares with a method-less one; an Ingress
`ImplementationSpecific` regex (`R/…`) used to replay before the compiled rules (`R^…`) and lose
it. On a hostname-less route, Sōzu's first-match `POST` list, the first replayed wins instead, so
there the compiled rule now wins and the regex used to (read in the upstream source).
On a rewritten path or a redirect `Location`, Sōzu appends the request's `?query` to a value that
has no `?` of its own, on this kind alone (§13 item 5). A worker older than 2.3.4 refuses a
`REGEX_PATH` frontend as an invalid path rule ([2.3.2](docs/probes/regex-path_sozu-2.3.2_2026-11-23.txt)).

### `AddBackend` / `RemoveBackend`
```rust
// AddBackend
cluster_id: String           // REQUIRED
backend_id: String           // REQUIRED — stable id per endpoint, e.g. "<cluster>-<ip>-<port>"
address:    SocketAddress    // REQUIRED — the POD IP:port
sticky_id:  Option<String>, load_balancing_parameters: Option<LoadBalancingParams>, backup: Option<bool>
// RemoveBackend = { cluster_id, backend_id, address } (all required)
```
On a `sticky_session` cluster the `SOZUBALANCEID` cookie is set to
`sticky_id.unwrap_or(backend_id)`, but a returning cookie is matched against
`sticky_id` only, so without one it never selects a backend. ✅ Measured on
2.2.1 (two backends, two workers): with `sticky_id: None` ten replays of the
cookie alternated between both backends; after an `AddBackend` upsert setting
`sticky_id` on the *existing* backends, every replay reached the pinned one and
the cookie was no longer re-issued. The upsert updates `sticky_id` in place in
the main process's state and in each worker. ✅ Re-measured on 2.3.2 (one
worker): the in-place upsert behaves the same, as does the cookie over HTTP/2.
2.3 also re-pins a sticky client whose backend is in connect back-off.

An `AddBackend` naming a cluster the main process does not hold is refused since
2.3: `could not apply request on the main process state: Backend names a cluster
that does not exist (cluster_id_bytes=N); add the cluster first`. 2.2.1 accepts it
and serves nothing for it. ✅ Measured on both
([partial-apply probes](docs/probes/)): after an acknowledged `RemoveCluster`, a
shadow that still lists the cluster re-sends only the new backend, which 2.3.2
refuses on every reconcile. On 2.3 `RemoveCluster` also removes the cluster's
backends and its HTTP, HTTPS, TCP and UDP frontends (`ConfigState::remove_cluster`,
read in the 2.3.2 source); 2.2.1 removes the cluster entry alone. The translator's
batches remove the frontends and backends explicitly before the cluster either way.

### `PathRule`
```rust
kind:  i32      // PathRuleKind: Prefix=0, Regex=1, Equals=2, RegexPath=3 (2.3.4, path-only)
value: String   // the prefix / regex / exact value
```

### `SocketAddress` / `IpAddress`
```rust
SocketAddress { ip: IpAddress, port: u32 }     // both REQUIRED
IpAddress { inner: Option<ip_address::Inner> } // Inner::V4(u32 fixed32) | V6(Uint128{low,high})
```
**Never hand-pack.** Use `From<std::net::SocketAddr>`:
`let a: SocketAddress = "10.0.0.5:8080".parse::<SocketAddr>()?.into();`
(also `SocketAddress::new_v4(a,b,c,d,port)`). ✅ Round-trip verified — traffic reached
`127.0.0.1:9000` correctly, so v4 `fixed32` packing is correct end-to-end.

### `AddCertificate` / `ReplaceCertificate` / `RemoveCertificate` / `CertificateAndKey`
```rust
AddCertificate     { address: SocketAddress, certificate: CertificateAndKey, expired_at: Option<i64> }
ReplaceCertificate { address, new_certificate: CertificateAndKey, old_fingerprint: String, new_expired_at: Option<i64> }
RemoveCertificate  { address: SocketAddress, fingerprint: String }   // hex-encoded fingerprint
CertificateAndKey {
    certificate:       String,        // REQUIRED — leaf PEM
    certificate_chain: Vec<String>,   // intermediate PEMs (empty for self-signed)
    key:               String,        // REQUIRED — private key PEM
    versions:          Vec<i32>,      // TlsVersion; empty => server default (TLS 1.2 + 1.3)
    names:             Vec<String>,   // explicit SNI names; if empty, derived from cert
}
```
`address` binds the cert to the matching **listener address** (`0.0.0.0:443`); SNI
selection is then done by Sōzu. ✅ Verified: explicit `names = [host]` served the right
cert under SNI (`openssl s_client -servername app.example.com` returned our CN/SAN).

---

## 5. Enums (exact i32 values)

```text
ResponseStatus:           Ok=0, Processing=1, Failure=2
PathRuleKind:             Prefix=0, Regex=1, Equals=2, RegexPath=3 (2.3.4, path-only)
RulePosition:             Pre=0, Post=1, Tree=2
LoadBalancingAlgorithms:  RoundRobin=0, Random=1, LeastLoaded=2, PowerOfTwo=3, Hrw=4, Maglev=5
TlsVersion:               SslV2=0, SslV3=1, TlsV10=2, TlsV11=3, TlsV12=4, TlsV13=5
                          (JSON / config.toml spelling: "TLS_V12", "TLS_V13")
```

---

## 6. Response semantics — ✅ verified

`Response { status: i32 (ResponseStatus), message: String, content: Option<ResponseContent> }`.

- A request fanned out to the workers returns an **interim `Processing`** message **then** a
  terminal `Ok`/`Failure`. The client **must loop reading until `status != Processing`** — and
  must accept a terminal answer as the *first* message: a request the main process refuses
  itself (state validation) gets its `Failure` with no `Processing` before it (measured on
  2.2.1, so the old "every request gets `Processing`" was already wrong there), and since 2.3.0
  a removal whose cluster is gone gets a terminal-only `Ok` ("nothing to remove: cluster
  … does not exist …", followed by "this key belongs to cluster …, left in place" when another
  cluster holds the key).
  Observed terminal messages: apply ops → `"Successfully applied request to all workers"`;
  `Status` → `"Successfully collected the status of workers"`.
- **A fan-out times out after `worker_timeout`** (default 10 s, unset in our config; measured
  answers at 10.01 s on 2.2.1 and 2.3.2). With no worker answer the terminal `Failure` has an
  **empty message**; with some, it lists only their `N: OK` segments (measured). A worker's late
  answer is dropped. Upstream's 2.3.2 notes call such a timeout indeterminate: a late worker
  success may still have applied the order, so workers must be restarted or reconciled before
  retrying.
- When **no** worker acknowledges (every worker refused, or the fan-out timed out without one
  `Ok`), the main process reverts its own state with an inverse request, by release (read):
  2.2.1 — listener and HTTP/HTTPS frontend adds; 2.3.0 — TCP/UDP frontend adds too; 2.3.1
  (6f1f1cc0) — frontend *removals*, restoring the stored frontend snapshotted before dispatch;
  2.3.2 — the predicate/`silent_close` verbs and an `ActivateListener` that turned an inactive
  listener active. Upserts (`AddCluster`, `AddBackend`) and certificates have no inverse.
  Measured: re-sending a refused `AddTcpFrontend` answered "already exists" (a main-process
  leftover) on 2.2.1, and the real worker refusal again on 2.3.2. When the workers applied the
  order late, the rollback splits main and workers (measured, every worker paused past the
  timeout): an add the main reverted but the workers serve makes every re-add fail "could not add
  frontend: … Could not add route" (2.2.1 and 2.3.2); a removal the main restored but no worker
  serves (since 2.3.1; measured on 2.3.2) makes the next removal fail "Did not find" in every
  worker — which `sozu-agent` tolerates as gone — and leaves a ghost that a re-forked worker
  resurrects. Removing the ghost's cluster drops it (main-process cascade); `sozu upgrade
  --worker N` for each worker re-forks them from the main state, socket identity unchanged, after
  which the retry converges in both directions (measured on 2.3.2).
- **During a soft stop** (`sozu shutdown`, or SIGTERM since 2.3.0) the main keeps answering
  `Status` while the workers drain, and frontend adds and removals fail
  "N: found no listener at …" (2.3; "… with address …" on 2.2), measured.
- **`Status` and `RunState` are unchanged** (`RUNNING=0, STOPPING=1, STOPPED=2,
  NOT_ANSWERING=3`). `NOT_ANSWERING` marks a worker that did not answer within `worker_timeout`,
  so that `Status` itself takes ~10 s (measured). A soft-stopping worker reads `RUNNING` until it
  exits, then `STOPPED`; a `STOPPED` entry stays listed until a main-process upgrade (read).
- For broadcast apply ops, the terminal `status == Ok` means *all workers applied*.
  `content` was `None` for `Add*`; `Status` carried `ContentType::Workers(WorkerInfos)`.
- `content_type` oneof of interest: `Workers`, `WorkerResponses(map<id, …>)`,
  `FrontendList(ListedFrontends)`, `Clusters(ClusterInformations)`, `ListenersList`.
- **Workers can disagree, and the terminal `Failure` says so in its `message`**: one
  `<worker id>: <message>` segment per worker that answered, joined by `, `, `OK` for one that
  applied the order (`0: OK, 1: found no listener …`). `sozu-agent` reads the outcome of a
  mutation there, not in `content`: `worker_segments` splits the message, and a failed teardown is
  tolerated as already done only when at least one segment says the object is not held and every
  other one says that or `OK`. All-`OK` segments under a `Failure` mean a worker never answered
  (above), so that one fails the batch. Such a tolerated teardown proves the main process dropped
  the object only if the main process refused it itself or a worker answered `OK`
  (`gone_from_main_process`).

---

## 7. Certificates

Build `CertificateAndKey` straight from the Kubernetes Secret bytes (`tls.crt` / `tls.key`):

- `split_certificate_chain(pem: String) -> Vec<String>` splits a concatenated PEM into
  individual certs (leaf is element 0; remainder is the chain).
- `get_cn_and_san_attributes(&X509Certificate) -> Vec<String>` derives SNI names. The builder
  calls it only for a Gateway listener without a `hostname`; otherwise `names` comes from the
  Ingress `tls[].hosts` or the listener's `hostname`. Either way `names` is sent filled in, never
  empty, which Sōzu would read as "derive them from the certificate".
- `calculate_fingerprint(pem_bytes) -> Vec<u8>` for the hex fingerprint used by
  `RemoveCertificate`/`ReplaceCertificate`.
- **Rotation decision**: `ConfigState::diff` emits cert change as `RemoveCertificate(old)` +
  `AddCertificate(new)` (brief gap; still so in 2.3, where the diff also turns an order-only
  change into a Remove + Add of the same cert, which our tiering would reorder into a lost
  certificate). For zero-gap rotation we emit
  `ReplaceCertificate { old_fingerprint, new_certificate }` ourselves.
- **2.3.2 validates the pair before any state change**, in the main process and in every worker
  (`tls::build_validated_certificate`, upstream 0bc160b7): rustls `CertifiedKey::keys_match`,
  accepting only `Ok` or `InconsistentKeys::Unknown`. A leaf rustls-webpki cannot parse as an
  end-entity cert, or whose SubjectPublicKeyInfo differs byte-wise from the one ring derives from
  the key, is refused ("could not apply request on the main process state: invalid private key:
  …"). Measured refused on 2.3.2 and accepted on 2.2.1: X509v1 (`UnsupportedCertVersion`), a
  compressed EC point and a mismatched pair (`KeyMismatch`). It also refuses a name over 4096
  bytes, one containing `/`, and one the SNI trie cannot insert; names are lowercased at load
  (2.3.0). The builder runs the same `keys_match` (`extract_cert`).
- **A same-fingerprint `ReplaceCertificate` whose names changed is applied** (2.3.2, 0bc160b7):
  each worker re-inserts the entry under its resolver lock. Measured: names `[a]` → `[b]` on one
  fingerprint serves `b` and drops `a` on 2.3.2; 2.2.1 acknowledged it and kept serving `a`
  (our #81). An identical replay is still a no-op, and a plain `AddCertificate` of an existing
  fingerprint is still ignored, so `Replace` stays the verb for a name change. The change test is
  a digest of the certificate's material (leaf, chain, key, versions, names), so a Secret whose
  intermediates changed on an unchanged leaf is a same-fingerprint `Replace` too; the translator
  sends one when the served chain (decoded, without copies of the leaf) differs. Measured on the
  test cluster, 2 workers: expand, restrict and rename on 8/8 handshakes each, and an added
  intermediate served — not served without the chain comparison
  ([E2E-RESULTS](docs/E2E-RESULTS.md#certificate-names-and-chains-on-sōzu-232-2026-10-19)).
- **A `ReplaceCertificate` fails `NotFound` when the listener holds no certificate at all**
  (2.3.0 deletes an emptied address bucket, upstream 6dd569ee); with another certificate present
  but the old fingerprint missing, it inserts the new one and answers `Ok`. `sozu-agent` answers
  that refusal with an `AddCertificate` of the replacement
  ([record](docs/probes/replace-certificate-fallback_sozu-2.3.2_2026-10-19.txt); unchanged on
  [2.3.6](docs/probes/replace-certificate-fallback_sozu-2.3.6_2026-11-23.txt)).

---

## 8. Listeners — HTTP/HTTPS static in `config.toml`, layer 4 over the socket

✅ With `activate_listeners = true` and `[[listeners]]` for `:80` (http) and `:443`
(https) in `config.toml`, **`AddHttpFrontend`/`AddHttpsFrontend`/`AddCertificate`
succeed without any `AddHttpListener`/`ActivateListener`** over the socket.

**HTTP and HTTPS**: the Helm chart renders one `[[listeners]]` per `HTTP`/`HTTPS` entry of its
`exposure` value, with their options, and the controller never adds, changes or removes one.
Note: HTTPS listeners advertising `h2` require `buffer_size >= 16393`.

**TCP and UDP**: their ports are user-defined, so the controller creates these listeners over the
socket, one per address an `ir::L4Frontend` names. The translator folds an `AddTcpListener` or
`AddUdpListener` with `active: true` into the desired `ConfigState`, and `ConfigState::diff` emits
the `Add*Listener` and its `ActivateListener` ahead of the frontend; when the last route of the
address goes, `RemoveTcpFrontend`/`RemoveUdpFrontend`, then `DeactivateListener`, then
`RemoveListener`. The values sent are fixed, not configurable:

| | `TcpListenerConfig` | `UdpListenerConfig` |
|---|---|---|
| `front_timeout` / `back_timeout` | 60 s / 30 s | 30 s / 30 s (flow idle times) |
| `connect_timeout` | 3 s | — |
| `expect_proxy` | `false` | — |
| `max_rx_datagram_size` | — | 1500 bytes |
| `max_flows` | — | 0 (Sōzu sizes it from its file-descriptor limit) |
| left unset | `public_address`, `sni_preread_*`, `interface` | `public_address`, `interface` |

---

## 9. `ConfigState` & the diff strategy — REUSE sozu's diff

`sozu_command_lib::state::ConfigState`:
```rust
ConfigState::new() -> Self
fn dispatch(&mut self, request: &Request) -> Result<(), StateError>   // fold an Add*/Remove* into state
fn diff(&self, other: &ConfigState) -> Vec<Request>                   // minimal requests: self -> other
fn generate_activate_requests(&self) -> Vec<Request>
fn produce_initial_state(&self) -> InitialState
fn cluster_state(&self, id: &str) -> Option<ClusterInformation>
```

**Translator** (`reconcile`): the controller's **shadow** is the last-applied `Ir`, not a
`ConfigState`. Both it and the desired `Ir` are folded, as `Add*` requests via `dispatch`, into a
fresh `ConfigState` each, and `shadow.diff(&desired)` gives the routing changes; certificates stay
out of both states and are diffed by hand (§7). On success the shadow becomes the desired `Ir`.
This is idempotent (`s.diff(&s)` is empty) and the crate self-verifies `diff` in its own
debug-assert tests.

**Since 2.3.0 the diff relies on the `RemoveCluster` cascade** (§3): it emits `RemoveCluster(X)`
and no removal for X's frontends and backends. Our tiers put `RemoveCluster` after the frontend
adds, so a route moved from X to another cluster would be added while X's frontend still held
the key. The translator therefore appends `shadow.cluster_removal_requests(X)` for every
`RemoveCluster(X)` the diff emits. That public helper returns the explicit
`Remove{Http,Https,Tcp,Udp}Frontend` (predicate-aware verbs) and `RemoveBackend` requests for
what X owns — `[]` when X is not in the state, never the `RemoveCluster` itself — so batches keep
their 2.2 shape and apply cleanly on 2.2.1, 2.3.2 and 2.3.6 data planes (measured on each; on
2.3.6 by the e2e suites' Service switches, 2026-11-23).

In debug builds `diff` replays its own output and checks the result. Through 2.3.2 it compared
`tcp_fronts` with an order-sensitive `Vec` equality, so it panicked when a cluster gained a TCP
frontend that sorts before one it already held (e.g. port 3000 added to a cluster holding 3001);
since 2.3.3 it compares each cluster's TCP frontends as a set (upstream 6064279a), so the linked
library accepts that shape. Release builds were never affected.

Caveats (respect these):
- `generate_requests` is **private**; `diff` / `dispatch` / `produce_initial_state` /
  `generate_activate_requests` are the public entry points.
- Frontend/certificate ordering in `diff` output is **non-deterministic** (HashSet diff);
  clusters/backends/listeners are deterministic (BTreeMap). **Sort the `Vec<Request>`** if
  we want stable logs/golden tests.
- The shadow lives in memory and is **persisted** after each successful apply, with the identity
  of the command socket it was applied to (`--shadow-file`, `/run/sozu/shadow.json`;
  `controller/src/shadow.rs`). After a batch that failed part-way, the requests Sōzu acknowledged
  (up to the first teardown tolerated without proof that the main process dropped the object, §6)
  are replayed onto the previous shadow, and the result is adopted and persisted only when it
  describes exactly the routing state they leave (`translator::replay_if_exact`); otherwise the
  shadow stays as it was. A controller that restarts alone resumes from it, and so still
  removes what left the desired state meanwhile. When the socket is another one (Sōzu restarted)
  or the file is missing or unreadable, it starts from an empty shadow and sends the full desired
  state. Sōzu's own `SaveState`/`LoadState` play no part.

---

## 10. Verified end-to-end sequence (probe output)

```
[1] Status                 -> PROCESSING -> OK  (content: Workers[id=0, Running])
[2] AddCluster             -> PROCESSING -> OK  "Successfully applied request to all workers"
    AddBackend             -> PROCESSING -> OK
    AddHttpFrontend        -> PROCESSING -> OK
[3] AddCertificate         -> PROCESSING -> OK
    AddHttpsFrontend       -> PROCESSING -> OK
[4] Status (idempotent)    -> PROCESSING -> OK

curl http  app.example.com:8080  -> 200   (served by backend through Sōzu)
curl https app.example.com:8443  -> 200
openssl s_client -servername app.example.com -> subject CN=app.example.com, SAN app.example.com
```

Reproduce, against a Sōzu whose `config.toml` declares an HTTP and an HTTPS listener on the two
`PROBE_HTTP*` addresses, a certificate for the host, and an HTTP server on `PROBE_BACKEND`; then
run the `curl` and `openssl` checks above:

```bash
SOZU_SOCK=./sozu.sock PROBE_HTTP=0.0.0.0:8080 PROBE_HTTPS=0.0.0.0:8443 \
PROBE_BACKEND=127.0.0.1:9000 PROBE_HOST=app.example.com \
PROBE_CERT=./app.crt PROBE_KEY=./app.key \
  cargo run -p sozu-gw-agent --example probe
```

---

## 11. Kubernetes → Sōzu mapping

| K8s | Sōzu |
|---|---|
| Ingress rule `host` (exact) | `RequestHttpFrontend.hostname` |
| Ingress rule `host` wildcard `*.x` | `hostname` wildcard: `*.` covers exactly one label (§12 item 3) |
| `pathType: Prefix` | `PathRule { RegexPath, "^<value>(?:[/?](?-u:.*))?$" }` — element-boundary matching (raw `Prefix` also matches `/foobar`), full-span so it reads the same once Sōzu anchors regexes (§12 item 3); matched against the path without its query, where the pattern accepts the same requests as against the target (the `ir` crate's tests, with Sōzu's `split_query` read in the upstream source) and Sōzu keeps the query of a rewritten path or redirect target (§4); a literal `?` in the value keeps `Regex`, which a path never holds; the root `/` stays `PathRule { Prefix, "/" }` |
| `pathType: Exact` | `PathRule { RegexPath, "^<value>(?:\\?(?-u:.*))?$" }` (a literal `?` keeps `Regex`) — never `Equals`: 2.2.x compares `Equals` against the query-bearing target (`/get?x=1` misses), and cannot remove an `Equals` rule it holds (`PathRule::eq` has no `Equals` arm), so a removed route kept serving — both measured live 2026-09-21 |
| `pathType: ImplementationSpecific` | `PathRule { Regex, value }`, against the target with its query (2.2.1 does **not** anchor regexes — measured; 2.3.0 and later anchor them at both ends and compile the value bare, then wrapped — write full-span patterns) |
| HTTPRoute `PathPrefix` / `Exact` / `RegularExpression` | as `Prefix` / `Exact` above, and `PathRule { RegexPath, value }` for a `RegularExpression`: the Gateway API matches a path, never its query |
| backend `Service` → `EndpointSlice` pod IPs | one `Cluster` + N `AddBackend` (pod `IP:port`) |
| `spec.tls[].secretName` (`tls.crt`/`tls.key`) | `AddCertificate` on the `:443` listener address |
| HTTP rule | `AddHttpFrontend` on `:80` listener address |
| TLS host | `AddHttpsFrontend` on `:443` listener address |

---

## 12. Settled questions

1. **Listener model**: HTTP/HTTPS listeners are static in `config.toml`, layer-4 ones are created
   over the socket (§8).
2. **State persistence on restart**: the controller persists its own shadow and resumes from it
   when Sōzu did not restart; it does not use `SaveState`/`LoadState` (§9).
3. **Regex path semantics** are now measured against a live Sōzu 2.1.0: rules are matched
   against the request target with the **query string still attached** (so `Equals("/foo")`
   does not match `/foo?page=2`), and regexes are **not anchored** (`/foo(/|$)` also matches
   `/xx/foo`). Both drive the `pathType: Prefix` and `Exact` mappings above. **Sōzu 2.3.0
   (upstream 47eb07c) reverses the second fact**: every `Regex` path rule is compiled bare, then
   wrapped in `\A(?:value)\z`, and must span the whole target, query string included (marked
   BREAKING upstream); the main process refuses a frontend whose value fails either compile
   (measured on 2.3.2: `/(?x)api # v1 only` and 249 nested groups, both accepted by 2.2.1; the
   wrapper adds two nesting levels against `regex-syntax`'s limit of 250, so 248 fails wrapped
   too, measured on the crate Sōzu builds against). The
   generated rules are written full-span for that reason — both anchors
   ours, plus a `(?-u:.*)` tail consuming the remainder as raw bytes, since Sōzu compiles with
   `regex::bytes` and kawa's tolerant parsing (Sōzu's opt-in `tolerant-http1-parser` build
   feature) admits `0xA0`–`0xFF` in a target. On 2.3.7 the tail is defensive: Sōzu keeps a
   target only if it is valid UTF-8 and answers any other with `503` before routing, which is
   what HTTP/2, whose parser admits `0x80`–`0xFF`, gets; the stock image, built without the
   feature, answers a byte above `0x7F` in an HTTP/1.1 target with `400` earlier ([measured on
   2.3.7](docs/probes/host-underscore_sozu-2.3.7_2026-12-03.txt)) — and the
   `ir` crate tests each rule compiled both ways on Sōzu's `regex` version. Re-measured on
   2.2.1 (2026-09-21): a `RemoveHttpFrontend` for an `Equals` rule is acknowledged but the
   worker keeps matching it — the isolated-host control answered 503 on the removed path
   against 404 on a sibling — which is why `Exact` is a regex too. 2.3.0 can remove an `Equals`
   rule (upstream 795b95d) but still compares it against the query-bearing target, so `Exact`
   stays a regex. Host matching (2.3.0, measured): case-insensitive (704b60d; a trailing dot
   still matches no host); `*.` covers exactly one label; and an exact host whose rules all miss
   the path or method hands the request to a covering `*.` host before the `POST` catch-all
   (2ea35516; 2.2.1 went straight to `POST`, or 404). The stock parser admits in a request host
   (`Host`, `:authority`) only ASCII letters, digits, `-` and `.`, then a `:port`. A host
   holding another ASCII character (`_`, `~`, a bracketed IPv6 literal) gets the stock image's
   own `400` before routing, a `POST` catch-all notwithstanding. Over HTTPS that holds once SNI
   binding accepts the authority; a binding Sōzu rejects answers `421` first. An HTTP/2
   `:authority` holding invalid UTF-8 leaves no host and gets `503` instead (read in the source). The
   `tolerant-http1-parser` build adds `_` alone (read in the source; measured for `_`, `~` and
   `[::1]` on 2.3.7, same record). Since 2.3.4 a `REGEX_PATH` rule reads the
   path alone, up to the first `?` (§4); every rule emitted here but the root prefix, an
   Ingress `ImplementationSpecific` regex and a literal `?` is one.
4. **Multi-worker fan-in**: a partial failure is read from the per-worker segments of the
   terminal message, not from `WorkerResponses` (§6). The chart runs two workers by default.

---

## 13. Rewrite & redirect templates — measured on 2.2.0; re-measured unchanged on 2.2.1 and 2.3.2 (2026-10-19), on 2.3.6 but for `Host` (2026-11-23) and on 2.3.7 (2026-12-03)

`RequestHttpFrontend` carries `rewrite_host`, `rewrite_path` and `rewrite_port`. The proto
documents them under `PERMANENT` only, and describes `rewrite_host` as rewriting "both the
backend authority/path and the wire request line". Both statements needed measuring before
anything could be mapped onto them; `crates/sozu-agent/examples/rewrite_redirect_probe.rs`
reproduces every row below against a live Sōzu. The 2026-10-19 runs gave the same answers on
`clevercloud/sozu:2.2.1` and `:2.3.2` except where a row says otherwise, and their echo backend
records every `Host` line, where 2.2.0's recorded only the last. The 2026-11-23 run on `:2.3.6`
gave the same answers on 30 of its 32 cases; the two that changed are both about `Host`. The
2026-12-03 run on `:2.3.7` gave the 2.3.6 answers on all 32 and adds the redirect port rows,
each request sent with `Host: <name>:8080` to a listener bound elsewhere, as a client that
dialled a port other than its scheme's own writes it.

Setup: one cluster with one backend (an in-process echo that reports the request line and the
`Host` it received), one frontend per row, request `GET /original` unless stated.

| Frontend fields | Observed |
| --------------- | -------- |
| *(none)* — control | `200`, backend sees `GET /original`, `Host: <frontend hostname>` |
| `rewrite_path="/rewritten"` | `200`, backend sees `GET /rewritten`, **Host unchanged** |
| `rewrite_host="elsewhere"`, `rewrite_path="/rewritten"` | `200`, backend sees `GET /rewritten` and **two** `Host: elsewhere` lines through 2.3.3 (2026-10-19; a Go `net/http` backend answers `400` to that, measured with a separate probe on both versions); **one** on 2.3.6 (upstream 026a1fb8, 2.3.4), which the Go backend answers `200` (2026-11-23) |
| `rewrite_path="/rewritten"`, request `GET /original?q=1&x=2` | `200`, backend sees `GET /rewritten` — **the query string is dropped** |
| `rewrite_path="/lit$PATH[0]eral"` | `200`, backend sees `GET /lit/originaleral` — `$PATH[0]` is the whole request path |
| `rewrite_path="/price$100"` | **`AddHttpFrontend` REJECTED**: `Could not parse path rewrite "/price$100"` |
| `rewrite_path="/price$$100"` | **REJECTED** too — `$$` is no escape (2026-10-19) |
| `redirect=PERMANENT`, `scheme=USE_HTTPS`, `rewrite_host="new"`, `rewrite_path="/new"` | `301`, `Location: https://new/new` |
| `redirect=FOUND`, same rewrites | `302`, `Location: https://new/new` |
| `redirect=PERMANENT_REDIRECT`, same rewrites | `308`, `Location: https://new/new` |
| `redirect=FOUND`, same rewrites + `rewrite_port=8443` | `302`, `Location: https://new:8443/new` |
| `redirect=FOUND`, `rewrite_host="example.org"`, no `rewrite_port`, request on `:8080` | `302`, `Location: http://example.org/original` — **the client's port is dropped** (2026-12-03) |
| `redirect=FOUND`, no rewrite at all, request on `:8080` | `302`, `Location: http://<host>/original` — the request's own host, its port dropped (2026-12-03) |
| `redirect=FOUND`, `rewrite_port=8080`, with or without `rewrite_host="example.org"`, request on `:8080` | `302`, `Location: http://example.org:8080/original`, or `http://<host>:8080/original` (2026-12-03) |
| `redirect=FOUND`, `rewrite_host="example.org"`, `rewrite_port=80` (`USE_SAME`, `http`) or `scheme=USE_HTTPS` + `rewrite_port=443`, request on `:8080` | no port: `http://example.org/original`, `https://example.org/original` (2026-12-03) |
| `redirect=FOUND`, `rewrite_host="example.org"`, `scheme=USE_HTTPS` + `rewrite_port=80` or `scheme=USE_HTTP` + `rewrite_port=443`, request on `:8080` | the port written: `https://example.org:80/original`, `http://example.org:443/original` (2026-12-03) |
| `redirect=FOUND`, `scheme=USE_HTTPS`, no rewrites | `302`, `Location: https://<request host><request path>` |
| `redirect=PERMANENT_REDIRECT` (or `PERMANENT`, `FOUND`), no `redirect_scheme`, no rewrites, on a `REGEX_PATH` prefix rule or the root `Prefix "/"` | `308` (`301`, `302`), `Location: <request scheme>://<request host, its port dropped><request path and query>`, the query kept on both rules, `https` on the HTTPS listener (2.3.7, 2026-12-03, [record](docs/probes/redirect-status-only_sozu-2.3.7_2026-12-03.txt)); a status-only `RequestRedirect` on a listener declared off 80/443 also carries that port as `rewrite_port` (item 7): `http://<request host>:8080<request path and query>` on an HTTP listener declared at 8080, `https://<request host>:8443…` on an HTTPS one at 8443, whatever port the client sent (same record) |
| `redirect=FOUND`, `rewrite_path="/new"` on the `Exact` regex, request `GET /original?q=1&x=2` | `302`, `Location: http://<host>/new` — **the query is dropped** (2026-10-19) |
| path rule `Regex "^/foo(/\|\?\|$)"` (the pre-full-span prefix shape), `rewrite_path="/pfx[$PATH[1]]"`, request `/foo/bar/baz` | 2.2.0 and 2.2.1: `200`, backend sees `GET /pfx[/]`. 2.3.x: `404` — anchored, the pattern no longer spans the target |
| today's prefix rule `^/foo(?:[/?](?-u:.*))?$`, `rewrite_path="/xyz$PATH[1]"` | **REJECTED** — the rule has no capture group, so `$PATH[1]` is out of range (2026-10-19) |
| prefix rule `^/foo(?:(/)((?-u:[^?\n]*)))?((?:\?(?-u:.*))?)$`, `rewrite_path="/xyz$PATH[1]$PATH[2]$PATH[3]"` | `/foo` → `/xyz`; `/foo/bar?q=1` → `/xyz/bar?q=1`; with `"/$PATH[2]$PATH[3]"`, `/foo` → `/`; with `"/new$PATH[3]"`, `/foo/bar?q=1` → `/new?q=1` (2026-10-19) |
| `Exact` rule `^/original((?:\?(?-u:.*))?)$`, `rewrite_path="/rewritten$PATH[1]"` (or a `FOUND` redirect to `"/new$PATH[1]"`) | `GET /rewritten?q=1&x=2` (`Location: …/new?q=1&x=2`) — a captured query survives (2026-10-19) |

Raw runs: [2.2.0](docs/probes/rewrite-redirect_sozu-2.2.0_2026-08-04.txt),
[2.2.1](docs/probes/rewrite-redirect_sozu-2.2.1_2026-10-19.txt),
[2.3.2](docs/probes/rewrite-redirect_sozu-2.3.2_2026-10-19.txt),
[2.3.6](docs/probes/rewrite-redirect_sozu-2.3.6_2026-11-23.txt),
[2.3.7](docs/probes/rewrite-redirect_sozu-2.3.7_2026-12-03.txt); the Go backend's answers:
[2.3.2](docs/probes/rewrite-host-go_sozu-2.3.2_2026-11-23.txt),
[2.3.6](docs/probes/rewrite-host-go_sozu-2.3.6_2026-11-23.txt).

What that settles:

1. **`rewrite_host` does not change which backend is dialled.** The proxy dialled the cluster's
   configured backend address and rewrote only the forwarded `Host`. Backends are explicit
   addresses (`AddBackend`), so there is no authority to resolve. An earlier recorded result —
   a route timing out with `408` under a literal rewrite — was taken against **2.1.0** and does
   not reproduce here. It was not faithful either: on 2.2.1 and 2.3.2 (and presumably 2.2.0,
   whose probe could not see it) an HTTP/1 backend receives the rewritten `Host` **twice**, which
   a strict backend refuses. Since 2.3.4 (upstream 026a1fb8) it receives one, and an HTTP/2
   backend gets the value as `:authority` (measured on 2.3.6), so `URLRewrite.hostname` is
   wired onto it, and a `ReplaceFullPath` beside it onto `rewrite_path` (5). On a host rewrite Sōzu also writes `X-Forwarded-Host`, carrying the
   host the client sent, after the frontend's request edits, when the listener's
   `forwarded_headers` emits that family (the default `both`) — read in the upstream 2.3.6 source
   (`apply_request_rewrites_and_headers`), not measured — so the builder refuses a `set` or
   `remove` of `X-Forwarded-Host` beside a hostname rewrite: neither could take effect.
2. **All three redirect policies honour the rewrite fields**, `FOUND` and `PERMANENT_REDIRECT`
   included, despite the proto documenting only `PERMANENT`. `rewrite_port` lands as an explicit
   port in `Location`.
3. **`$` is a template sigil, and an unparseable template is a hard reject.** Not a warning, not
   a passthrough: `AddHttpFrontend` returns `Failure`. Since translation is all-or-nothing, one
   route whose rewrite value contains a stray `$` would fail *every* reconcile. Any mapping onto
   these fields has to escape or refuse `$` in the builder.
4. **`$PATH[n]` indexes the path-rule regex's capture groups**, `[0]` being the whole match. The
   regex a Kubernetes `pathType: Prefix` compiles to (§ the path mapping above) has **no**
   capture group — its boundary and tail are non-capturing — so a template naming `$PATH[1]` gets
   the frontend rejected. `ReplacePrefixMatch` needs boundary, remainder and query captured
   separately: `^<esc>(?:(/)((?-u:[^?\n]*)))?((?:\?(?-u:.*))?)$` matches the same targets as
   today's rule and gives the Gateway API results in the table on 2.2.1, 2.3.2 and 2.3.6 (2.3's
   `\A(?:…)\z` wrapper adds no group). It is a change to that shared, load-bearing regex in
   `ir::PathMatch::sozu_rule`, not grafted on per route, and it does not extend to the root `/`,
   which must stay Sōzu's `Prefix "/"`: spelled as a regex it competes with every other regex of
   the host and the last one added wins (measured).
5. **A literal path rewrite discards the query string**, on the forwarding path and in a redirect
   `Location` alike. Gateway API's `ReplaceFullPath` replaces the path and leaves the query alone,
   so this is a real deviation, not a detail; capturing the query in the rule and appending its
   group (`/new$PATH[1]` on an `Exact` rule) keeps it (measured). Since 2.3.4 a `REGEX_PATH` rule
   (upstream 660ce27e) matches the path without its query, takes `$PATH[n]` from the path alone
   and appends the original query to a rewritten path or redirect `Location` that carries no `?`
   of its own (measured on 2.3.6, [regex-path](docs/probes/regex-path_sozu-2.3.6_2026-11-23.txt)):
   `rewrite_path="/rewritten"` turns `/lit/x?q=1&y=2` into `GET /rewritten?q=1&y=2`, a `FOUND`
   redirect to `"/new"` answers `Location: …/new?q=1`, and a value with a query of its own
   (`"/rewritten?own=1"`) keeps that one and drops the request's. Every HTTPRoute match but
   the root prefix is one (§4), so a `ReplaceFullPath` — redirect or `URLRewrite` — keeps the
   query there; the builder admits a path target only as a literal absolute path with no `$`,
   `?` or `#`, within the Gateway API's path character set (RFC 3986's: no control character,
   whitespace or non-ASCII byte; a CR/LF is written raw into the `Location`, measured, below).
   On the root `/`, Sōzu's own `Prefix "/"`, the query is still dropped: a redirect there is
   programmed as before and loses it, a `URLRewrite` path there is reported and its rule served
   without the rewrite.
6. **A redirect keeps the query only when no path target is set**, but on a `REGEX_PATH` rule
   (5). `rewrite_host` with `rewrite_path` unset answers `Location: <request scheme>://<new
   host><request path><request query>`, so only the authority moves; with `rewrite_path` set the
   query is gone on a `Prefix` or `Regex` rule, as on the forwarding path (2026-10-19 — 2.2.0
   measured only the first case).
7. **A redirect `Location` names `rewrite_port` and no other port.** Sōzu drops the port from
   the request's authority and writes back `rewrite_port` alone, leaving it out when it is the
   well-known port of the `Location`'s own scheme, not the listener's — 80 for `http`, 443 for
   `https`, so a `USE_HTTPS` redirect from an HTTP listener leaves out 443 and writes 80
   (measured on 2.3.7; `build_redirect_location` in the upstream source, where a cluster's
   `https_redirect_port`, which the translator never sends, would stand in for an unset
   `rewrite_port`). The Gateway API keeps the listener's port when a `RequestRedirect` names
   neither `scheme` nor `port`, so the builder spells that port out per listener, from the port
   the Gateway declares — the bind is never what the client dialled — unless it is the
   well-known port of the listener's scheme, which the `Location` leaves out anyway. Any other
   redirect goes out as its rule wrote it, a `port` equal to the well-known port of the rule's
   own `scheme` dropped; a scheme-less `port: 80` on an HTTP listener is sent, and Sōzu leaves
   it out of the `Location`.

### Header `set` appends instead of replacing — measured

`HeaderPosition`'s proto doc says the mutation "Mirrors HAProxy `http-request set-header` /
`http-response set-header` parity", and HAProxy's `set-header` **replaces**. The shipped
`clevercloud/sozu:2.2.0` binary appends.

| Frontend `headers` | Request sent | Backend / client sees |
| ------------------ | ------------ | --------------------- |
| `Request X-Env=prod` | `X-Env: staging` | `X-Env: staging`, `X-Env: prod` — **both** |
| `Request X-Env=prod` | *(none)* | `X-Env: prod` — one, so it is a pure append |
| `Request X-Env=` (empty val) | `X-Env: staging` | *(absent)* — delete works as documented |
| `Response X-Served-By=sozu` | backend answers `X-Served-By: backend` | `X-Served-By: backend`, `X-Served-By: sozu` |

These observations describe a **single protobuf Header entry**. They do not prevent composing
Gateway `set` from two entries: an empty value deletes existing occurrences, then a non-empty
value appends the replacement. Gateway `add` uses only the append entry; `remove` uses only the
delete entry. The controller now preserves this distinction without a protocol extension.

Sōzu 2.2.1's request path (`lib/src/protocol/mux/router.rs`, `apply_request_rewrites_and_headers`)
separates deletions from insertions, and its response path (`lib/src/protocol/mux/shared.rs`,
`apply_response_header_edits`) does the same for both HTTP/1 and HTTP/2. Each removes all existing
occurrences with a case-insensitive name comparison before appending the non-empty values.
The two entries belong to one frontend configuration, not separate control-plane updates.

A literal empty Gateway `set` or `add` value remains unrepresentable: the legacy wire encoding
would delete it. The builder drops the affected rule with `FilterUnsupported` and
`UnsupportedValue` (in `PartiallyInvalid`, or `Accepted=False` when the route has no other rule)
instead of silently changing its meaning. The IR schema
is unchanged; an older shadow containing the former append-only `set` is updated by replacing
the frontend on the next reconcile.

Raw run: [docs/probes/rewrite-redirect-headers_sozu-2.2.0_2026-08-05.txt](docs/probes/rewrite-redirect-headers_sozu-2.2.0_2026-08-05.txt).
Re-measured unchanged on 2.2.1 and 2.3.2 (2026-10-19, the raw runs above), which also show two
edits Sōzu does not apply faithfully: a delete + append of `Host` reaches the backend as two
different `Host` lines and a delete of `Host` removes nothing, and a CR/LF in a header value or
a redirect path is written raw into the backend request or the client response. The builder
now refuses both of the latter: a header edit value holding a control character other than a
tab, and a path target outside the Gateway API's path character set (§13 item 5). On 2.3.6
(2026-11-23) the `Host` half changed (upstream 026a1fb8, 2.3.4): a non-empty request edit of `Host` replaces the request authority — the last one wins and
`rewrite_host` wins over it — so the backend gets one `Host` carrying it, an HTTP/2 backend as
`:authority`, and a Gateway `add` of `Host` acts as a `set`; a delete still removes nothing. The
CR/LF half is unchanged.

An edit of a header that frames the message is written as given while Sōzu keeps the framing it
received (2.3.7, 2026-12-03,
[docs/probes/framing-headers_sozu-2.3.7_2026-12-03.txt](docs/probes/framing-headers_sozu-2.3.7_2026-12-03.txt)):
a response `Content-Length` set below the body's length still precedes the whole body, so the
client reads the rest as the answer to its next request; a removed one leaves a keep-alive
response without any length; an added `Transfer-Encoding: chunked` goes out beside the
`Content-Length` of an unchunked body. On the request side a `Content-Length: 0` or a removed
`Content-Length` makes the backend read the body as a request of its own, and an added
`Transfer-Encoding: chunked` makes it read the body as chunks. `Connection` and `Upgrade` edits
are forwarded as given, and a response `Connection: close` leaves Sōzu's connection open. An added
request `Expect: 100-continue` is forwarded with the body already sent; the probe's backend read
that body and nothing went out of step. The builder refuses these names, with the rest of the
framing and connection headers (`gateway::FRAMING_HEADERS`), and `Expect` in a request `set` or
`add`, fail-closed (`gateway::EXPECT`).

### A redirect carries none of the frontend's response edits — measured on 2.3.7

A frontend whose `redirect` is `PERMANENT`, `FOUND` or `PERMANENT_REDIRECT` is answered by Sōzu
itself, with its `301`/`302`/`308` default answer, and that answer gets none of the frontend's
`Response` `headers`. In `lib/src/protocol/mux/router.rs` (`route_from_request`) the redirect
branch returns before the frontend's response edits are copied onto the stream, which only a
forwarded request reaches; ahead of it an HTTPS listener copies only `Set`/`SetIfAbsent` edits,
the listener's HSTS, while a frontend `Header` always loads as an `Append` edit
(`lib/src/router/mod.rs`). Measured under all three policies, on the HTTP listener and on the
HTTPS one over HTTP/1.1 and HTTP/2: a `set` or `add` is absent from the answer and a `remove` of
`Sozu-Id` leaves it there, while on a forwarding frontend the same edits all apply, both removals
included: the backend's `X-Served-By`, and the `Sozu-Id` Sōzu adds to every forwarded response as
it does to its own answers (`HttpContext::on_response_headers`, `lib/src/protocol/kawa_h1/editor.rs`).
`Request` headers are not applied either, there being no forwarded request, and a request edit
of `Host` does not change the `Location` of a redirect without `rewrite_host`. The builder
therefore refuses a `RequestRedirect` beside a `ResponseHeaderModifier` that names a header,
whichever of the rule and its only backendRef carries each, and programs request edits beside one
as before, but for an edit of `Host` that runs before a redirect naming no `hostname`: the
Gateway API takes that redirect's host from the request as the edit left it, which Sōzu cannot
do, so the rule is refused. Raw run:
[docs/probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt](docs/probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt).

Sōzu has a way to send headers with a redirect, not wired: a frontend's own `redirect_template`
(field 11, in the proto since at least 2.3.2), a whole HTTP/1.1 response that
`HttpAnswers::render_inline_redirect` (`lib/src/protocol/mux/answers.rs`) renders in place of the
listener's and the cluster's answer for that frontend. Measured on 2.3.7, a template's fixed
headers reach the redirect on both listeners and over HTTP/2, so a `set` or `add` could be written
into it and a `remove` honoured by leaving the header out. What keeps it unwired: Sōzu compiles
the template only when a request meets it, and one it cannot compile (a status line other than
the policy's, the once-only `%REDIRECT_LOCATION` spelled twice) is acknowledged by the main
process and every worker, then answered with the default answer, without its headers, an `ERROR`
log line and the `http.redirect_template.compile_error` counter its only trace — the silent
approximation the refusal above exists to avoid. The compiler is sozu-lib's
(`HttpAnswers::template`), which the builder does not link, so it could not refuse such a
template with the calls Sōzu makes. A header value that is a whole template variable is replaced,
with no escape (measured: `%ROUTE` became `GET app.example.com:32991/tpl?q=1`; `%OFF` stayed), so
such tenant values would have to be refused. And the template must spell the whole answer,
`Location: %REDIRECT_LOCATION` and the default `Connection` and `Sozu-Id` lines included. Raw run:
[docs/probes/redirect-template_sozu-2.3.7_2026-12-03.txt](docs/probes/redirect-template_sozu-2.3.7_2026-12-03.txt).

---

## 14. Header predicates (HTTPRoute header matches) — measured on Sōzu 2.3.2, re-measured unchanged on 2.3.6

Sōzu 2.3 (#1253, 88a3bfef) adds `RequestHttpFrontend.header_predicates` (field 17), a
conjunction of `HeaderPredicate { name, kind, value }` with `kind` `EXACT = 0` (byte-equal),
`REGEX = 1` (compiled bare and as `\A(?:value)\z` with `regex::bytes`, matched with the
latter) or `PRESENT = 2` (not used: the Gateway API has no such type). The router reads the
**first** occurrence of the header, names compare ASCII-case-insensitively, and a request
without the header fails the predicate.

**Verbs.** A frontend with predicates travels on `Add/RemoveHttpFrontendWithHeaderPredicates`
(66/67) and `Add/RemoveHttpsFrontendWithHeaderPredicates` (68/69). Build requests with
`RequestType::add_http_frontend` / `remove_http_frontend` / `add_https_frontend` /
`remove_https_frontend`, which pick the verb from the payload; `ConfigState::diff` uses the
same helpers. A worker that predates predicates cannot decode these verbs and fails the
request, where the historical verb would install the frontend **without** its guard. Measured
against `clevercloud/sozu:2.2.1`: the first predicate add gets no answer and the batch fails
on the agent's read deadline
([docs/probes/header-matches_sozu-2.2.1_2026-10-19.txt](docs/probes/header-matches_sozu-2.2.1_2026-10-19.txt)).

**Route key.** `RequestHttpFrontend`'s `Display` appends one `;H{kind}:{name:?}={value:?}`
per predicate after the method: names ASCII-lowercased, entries sorted by
`(name, kind, value)` and deduplicated, name and value `Debug`-quoted. Without predicates
nothing is appended, so every older key is unchanged. Example:
`0.0.0.0:8080;app.example.com;P/;H0:"x-canary"="always";H1:"x-env"="pre(prod|view)"`.
The path is **not** quoted, so a regex path can spell a predicate suffix and share the key of
a real predicated frontend (Sōzu answers `Exists`); `ir::Frontend::sozu_route_key` mirrors the
whole key and the builder arbitrates such a clash like any other. It can also spell the key of a
copy the builder generates (below): `^/foo(?:\?(?-u:.*))?$;H0:"x"="1"`, a plain regex that
matches nothing, keys exactly like the copy of a plain Exact `/foo` lifted above a header match
`x: 1`. Equal keys therefore never mean equal matches. `HttpFrontend` equality, which
`ConfigState::diff` compares, is order-sensitive, so the translator always sends the canonical
order. Removal is cluster-scoped like any frontend's since 2.3.0.

**Refusals** (main process, before any worker sees the request — `validate_header_predicate`,
`command/src/config.rs`): a name that is not an RFC 9110 token, `Host`, `Cookie`, `EXACT`/`REGEX`
without a value, `PRESENT` with one, an `EXACT` value with a byte in `0x00-0x08`, `0x0A-0x1F`
or `0x7F`, and a regex that fails either compile. Each fails the batch; the builder refuses the
same inputs first (`HeaderMatchRefused`).

**Precedence.** Within one hostname leaf or one `PRE`/`POST` list, a frontend whose predicates
all hold outranks **every** frontend without predicates, whatever its path or method
(`select_tree_rule`, `select_listed_rule`, `lib/src/router/mod.rs`). Inside each class the
historical rules apply to the matching rules, in the order the leaf or list holds them:

- In a tree leaf (`TreeSelection::offer`, `lib/src/router/mod.rs:1071-1115`) the first regex
  rule whose method equals the request's wins at once. A method-less regex replaces whatever was
  chosen before it and raises the bar to the request target's length. A prefix rule **never
  reads the method**: it replaces the choice when it is at least as long as the bar, so of two
  equal prefixes the later wins, and a prefix as long as the target overrides an earlier regex —
  the root `/`, our only `Prefix` rule, on the target `/`.
- In a list the first match wins.

What decides by order differs between a fresh batch, an incremental add and a worker the main
process forks (`UpgradeWorker`, an automatic restart), which replays frontends in route-key
order (#80). Only two outcomes are fixed by the rules alone: a regex naming the method beats
every matching rule that is not a regex naming it (the root prefix never reads the method), and
a regex that cannot match a target as short as `/` beats the root prefix. Everything else between two rules of one class — two regexes naming the
method, two method-less regexes (every non-root path we emit), two root prefixes, an Exact `/`
and the root on the target `/`, any two rules of a list — goes to whichever the order favours.

The builder (`lift_header_matches`) makes the predicated class hold Gateway API precedence
(Exact path, longest prefix, method, most header matches, oldest route, name, rule order) as far
as those two outcomes reach, and skips what they cannot hold:

- **Copies.** Each plain route that outranks a header match on its hostname (Exact path it
  covers, longer prefix, the same path with a method; never a regex path either way) is copied
  into the predicated class with the header match's conditions and its own cluster and filters.
  A copy whose key a real frontend holds is dropped only when that frontend is its very match
  (compiled rule, method and predicates: a header match on the copied path, which outranks the
  plain route there whatever its backend); any other holder is a key spelled by a regex path,
  and the header match that needed the copy is skipped (`HeaderMatchCopyKeyTaken`). At most 64
  copies are added per (listener, hostname), counting only those actually added
  (`HeaderMatchPrecedenceLimit` beyond). A copy also takes its header match's method where the
  plain route names none: a copy matching a request its header match cannot would outrank, in
  the predicated class, every plain route for that request that outranks the copied one without
  outranking the header match, and none of those is copied.
- **Cap.** At most 64 header matches are weighed per (listener, hostname); the rest are skipped
  before any planning (`HeaderMatchLimit`), in collision-resolution order (oldest route, then
  `namespace/name`, then rule order), so input order never decides. The admission below is
  pairwise and settles one skip at a time, planning that hostname again after each; uncapped, n
  header matches that all overlap unsettled and need no copy (n root prefixes on n header names,
  each with its own response header filter) cost about n³/6 pair checks, 10¹⁰ at n = 4000, and
  the copy budget never applies to them. With the cap, one hostname's predicated class holds at
  most 128 frontends and sees at most 64 skips, each later round re-checks only the entries the
  last skip added, and each (listener, hostname) is planned alone, so the work is linear in the
  hostnames.
- **Admission.** Every two frontends of the predicated class — header matches and copies, a copy
  ranking as the plain route it copies — that one request can match, to different backends or
  with different filters, must be ordered by one of the two fixed outcomes, the Gateway API's way.
  "One request can match both" is decided conservatively: only paths with no common target,
  different methods, or one header with values no single value meets (two different exact values,
  an exact value the other's regex refuses) keep two apart. Where a pair is not ordered so, the
  lower-precedence header match is skipped on that hostname — the one a lower copy was made for —
  so the requests both match keep reaching the higher one: `HeaderMatchOutranksRoute` when the
  higher is a copy (a plain route), `HeaderMatchOverlap` when it is another header match. This
  refuses, besides a header-matched root naming no method under a plain root with a method or
  a plain Exact `/`, a header match on a prefix longer than `/` under a method-less plain route
  that outranks it, or under any when it names a method itself: two header matches on the root
  (the root prefixes tie, whichever has more header matches or the older route), an Exact
  `/foo` header match beside a header match on the prefix `/foo` that names a method (the
  method regex wins **deterministically**, against the Gateway API's Exact-first rule), two
  header matches on nested prefixes, and on a route without hostnames any two header matches
  one request can meet, or any copy, to different backends.
- **Two copies are weighed against each other too.** They carry the paths and methods of the
  plain routes they copy, so Sōzu orders them by the same rules, but in an insertion order of
  their own, for the requests with the header match's conditions: a header-matched root above a
  plain Exact `/foo` and a plain prefix `/foo` (two method-less regexes) would send a
  header-bearing `GET /foo` to whichever copy it holds last, where the Gateway API wants the
  Exact route. The header match is skipped (`HeaderMatchOutranksRoute`, naming both plain
  routes), and those requests reach the plain routes as they do without it. So a request a
  header match or a copy can serve reaches the Gateway API's choice in every order, and every
  other request reaches the plain routes exactly as without header matches: what is left to
  insertion order is only what two plain routes already leave to it (#80).

Measured: the kept plain-versus-header-match shapes route alike after incremental adds, worker
re-forks and a fresh batch, whichever way their cluster ids sort; each refused shape, programmed
anyway, hands the plain route's request to the header match in at least one of those orders; and
on a route without hostnames, HTTPRouteHeaderMatching's `version: two` + `color: blue` reached
`color: blue`'s backend in every round instead of `version: two`'s (the run predates the
admission check, which now skips `version: two`, `color: red` and `color: yellow` there). The
builder's tests replay every order of the matching frontends through a model of
`select_tree_rule` and `select_listed_rule` (`crates/builder/tests/header_matches.rs`).

**Headers Sōzu has already set when it routes.** The request editor runs before the lookup,
so a predicate sees its value, not the client's. Measured with a `regex .+` predicate and a
request that carries none of them: `X-Forwarded-For`, `X-Forwarded-Proto`, `X-Forwarded-Port`,
`Forwarded`, `X-Request-Id` and the correlation header (`Sozu-Id`, or the listener's
`sozu_id_header`) are present; `X-Real-IP` too once `send_x_real_ip` is on;
`X-Forwarded-Host`, `traceparent` (the image is built without `opentelemetry`) and
`User-Agent` are not.

Raw run: [docs/probes/header-matches_sozu-2.3.2_2026-10-19.txt](docs/probes/header-matches_sozu-2.3.2_2026-10-19.txt).
Re-run on 2.3.6 with the builder at this release, beside a control run of the same binary on 2.3.2
(2026-11-23): every verdict and round total is the same on both data planes
([2.3.6](docs/probes/header-matches_sozu-2.3.6_2026-11-23.txt),
[2.3.2 control](docs/probes/header-matches_sozu-2.3.2_2026-11-23.txt)); what differs from the
October record comes from the builder merged since, not from Sōzu.
