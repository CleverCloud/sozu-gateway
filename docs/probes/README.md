# Probe runs

Raw output of the measurement probes under `crates/sozu-agent/examples/`, kept
verbatim so a claim in [PROTOCOL.md](../../PROTOCOL.md) or
[E2E-RESULTS.md](../E2E-RESULTS.md) can be traced to the run it came from — and
so a later Sōzu version can be diffed against the same questions rather than
re-argued from doc comments.

Files are named `<probe>_<sozu-version>_<date>.txt` and are **immutable**: a new
run gets a new file. A result that changes between versions is the interesting
part; overwriting it hides exactly that. This is how the URLRewrite `408`
recorded against Sōzu 2.1.0 went unchallenged long enough to reach the feature
matrix as a hard limit.

## Running one

The probes talk to the command socket, so they need to run somewhere that mounts
it. Build an image carrying both the controller and the probe, install the chart
with it, and exec:

```sh
cargo build --release -p sozu-gw-controller
cargo build --release -p sozu-gw-agent --example rewrite_redirect_probe

# any image build that lands both binaries in /usr/local/bin works;
# scripts/build-image-nodocker.sh does the controller half without docker
helm upgrade --install sozu-gateway charts/sozu-gateway -n sozu-system \
  --set image.controller.repository=... --set controller.resyncSecs=0 --wait

kubectl exec -n sozu-system deploy/sozu-gateway -c controller -- \
  /usr/local/bin/rewrite_redirect_probe | tee docs/probes/<name>.txt
```

`controller.resyncSecs=0` with no routes applied keeps the controller idle: it
diffs its own shadow, never Sōzu's live state, so the frontends a probe programs
out of band are left alone.

The `grpc-*` records are the exception: they come from an out-of-tree harness
— shell scripts running docker `clevercloud/sozu` in front of small Go servers,
with grpc-go 1.75.0 clients, curl and Python — that is not in this repository.
Each file's header says how it was run and what each host or cluster name in it
stands for; the raw output follows it verbatim.

So are the records marked *ad hoc* in the table below (`rewrite-host-go`, `regex-path`,
`h2c-prior-knowledge`, `regex-path-live`, `deep-sni`, `redirect-response-headers`, `redirect-template`,
`redirect-status-only`, `framing-headers`, `grpcroute`, `grpcroute-order`): Rust examples built on the repository at
the commit their header names, whose source is not in this repository — the first three and `redirect-template`
measured features this controller did not use yet, `regex-path-live`, `grpcroute` and `grpcroute-order` the change
that put one to use, `deep-sni` a limit a change had to keep within, `redirect-response-headers` a filter
combination the controller then stopped programming, `redirect-status-only` a controller change that relies on what
Sōzu already did, and `framing-headers` what the builder now refuses. The
`idna-hostnames` record drives Sōzu's own CLI, and the `host-underscore` record that CLI, curl and small raw
HTTP/1.1 and HTTP/2 Python clients; each header holds the method. The ad hoc records of the 2.3.8 bump
(`regex-path`, `certificate-keys`, `unsolicited-upgrade`, `command-size-limit`, `tcp-half-close`,
`worker-and-soft-stop`) drive a local binary the same way, through its CLI and Python clients.

| Probe | Question |
| ----- | -------- |
| `grpc-backend-changes` (out of tree) | Whether open gRPC streams survive a backend's GOAWAY (GracefulStop) or its removal from the cluster, and whether RPCs are balanced per RPC or per client connection — see [Upgrading](../UPGRADING.md#a-service-port-declaring-kubernetesioh2c-gets-http2) |
| `grpc-cleartext` (out of tree) | What Sōzu's HTTP listener does with an HTTP/2 prior-knowledge preface and with an `Upgrade: h2c` offer (to an HTTP/1.1 backend that ignores it); also trailer passthrough, with a probe bug in its request-trailer cases |
| `grpc-errors` (out of tree) | Which gRPC status a client derives from Sōzu's own `502`/`503`/`504`/`404` answers, and what a backend killed mid-stream does to the stream |
| `grpc-http2-flip` (out of tree) | Whether flipping a cluster's `http2` (`sozu cluster h2`, an `AddCluster`) reaches a keep-alive connection already open, in both directions |
| `grpc-idle-timeouts` (out of tree) | Which timeout bounds a silent gRPC stream once `back_timeout` is raised, and whether raising `back_timeout` and `front_timeout` together lifts it |
| `grpc-quick-interop` (out of tree) | Whether an h2c-only backend behind an `http2` cluster serves HTTP/1.1 keep-alive and HTTP/2 clients, 64 MiB both ways and `TE: trailers`; what an HTTP/1.1-only backend behind `http2`, and an h2c-only one without it, answer; grpc-go's interop cases over HTTPS and over the cleartext listener |
| `grpc-streams` (out of tree) | How long a gRPC stream may stay silent, with and without client PINGs; whether a stream with steady traffic outlives that; large messages; 300 concurrent calls on one connection |
| `grpc-verify` (out of tree) | A later re-check, on a two-worker config: the cleartext refusal, the interop cases, error mapping, an `AddCluster` without `http2` after one with it, and a WebSocket handshake to an h2c port |
| `h2c_backend_probe` | Whether a backend that speaks only h2c reaches HTTP/2 through Sōzu when its cluster carries `http2` (the `appProtocol: kubernetes.io/h2c` mapping) — from an HTTP/1.1 and an HTTP/2 client on the HTTPS listener and an HTTP/1.1 client on the HTTP listener — and what fails without it; plus a cleartext prior-knowledge h2c client, an HTTP/1.1-only backend behind `http2`, and a WebSocket upgrade to a port serving both. Programs Sōzu through IR → translator → agent and needs `curl` with HTTP/2. Runs against a local `sozu start` with `SOZU_SOCK`/`PROBE_HTTP`/`PROBE_HTTPS` pointed at it — see [Upgrading](../UPGRADING.md#a-service-port-declaring-kubernetesioh2c-gets-http2) |
| `header_match_probe` | Whether HTTPRoute header matches route as the Gateway API says once the builder has mapped them onto Sōzu 2.3 header predicates and lifted the routes that outrank them: the requests of four v1.6.1 conformance tests (HeaderMatching, Matching, MethodMatching, MatchingAcrossRoutes) and of the precedence shapes the builder keeps or refuses (`HeaderMatchOutranksRoute`, `HeaderMatchOverlap`, plus the refused ones programmed anyway), before and after the header matches are added, after each worker is re-forked (key-order replay, #80) and after a fresh batch; the removal verbs; and which request headers Sōzu has already set when it routes, with default and non-default listener options. Runs against a local `sozu start` with `SOZU_SOCK`/`PROBE_LISTEN_BASE`/`PROBE_BACKENDS` pointed at it |
| `health_check_probe` | Whether a TCP-connect health check, as the translator emits it, takes a black-holed backend of a TCPRoute cluster out of rotation and how fast (each worker's `health_check.down`, read over the socket) — both when the check is turned on against a dead backend and when a backend stops answering under a running check — and what turning the check on and off costs: one `AddCluster` upsert each. Self-contained: runs its own echo backends; against a local `sozu start` or a container, with `SOZU_SOCK`/`PROBE_TCP_*`/`PROBE_LIVE`/`PROBE_DYING`/`PROBE_DEAD` pointed at it |
| `l4_weights_probe` | Whether a weighted TCPRoute and UDPRoute split their traffic as their weights say once the builder has compiled them into a cluster of the route's own: the shape of the v1.7.0 conformance tests TCPRouteWeightedRouting and UDPRouteWeightedRouting (weights 70/30/0), then the weights moved (backend upserts only), a second pod for one Service, that Service without a ready pod (the rule keeps its port and turns everything away rather than hand the share to the other), that Service deleted (the rule is not programmed), and every weight at `0` (TCP sessions closed, fresh UDP flows dropped, while a flow opened before keeps its backend), each tallied over fresh TCP connections and fresh UDP flows; the cluster draws at random by weight, so a tally is a sample of the split. Programs Sōzu through builder → translator → agent and runs the Services' pods itself. Runs against a local `sozu start` or container with `SOZU_SOCK`/`PROBE_PODS`/`PROBE_TCP`/`PROBE_UDP`/`PROBE_DIAL`/`PROBE_SAMPLES`/`PROBE_UDP_SOURCE` pointed at it — see [L4](../features.md#l4-tcpudp) |
| `metrics_probe` | What `QueryMetrics` returns with and without `no_clusters`, and whether the per-cluster query wedges the workers (pair it with a lowered `max_command_buffer_size`). It also runs against a local `sozu start`, with `SOZU_SOCK`/`PROBE_HTTP_*` pointed at it — see [Upgrading](../UPGRADING.md#metrics-exports-proxy-wide-sōzu-series-only) |
| `owner_eviction_probe` | Whether the agent converges when Sōzu stores a frontend under a cluster the shadow never knew — an add for another cluster on the same HTTP route key or L4 address, and a removal naming the wrong cluster — read back from the main process's own frontend list. Runs against a local `sozu start` with `SOZU_SOCK`/`PROBE_HTTP` pointed at it |
| `partial_apply_probe` | Whether the controller's baseline converges after a batch Sōzu applied only in part, for four sequences: a batch removing a cluster fails on a later request, then the cluster is wanted back with a new backend; a batch re-pointing a route to another live cluster fails the same way, then the route is deleted; a batch switching a UDP route's cluster to another algorithm while dropping the route fails right after the cluster's upsert, then the route is wanted back (`udp`) or the first state is (`udp-revert`). Each runs the controller's loop four times, the shadow after the failure kept unchanged, replayed with the acknowledged removals alone, replayed with every acknowledged request, and replayed only when that describes the routing state exactly, and reads each step back from the main process's frontend list (and the UDP cluster from the main process and each worker). Runs against a local `sozu start` with `SOZU_SOCK`/`PROBE_HTTP`/`PROBE_HTTPS` pointed at it, `PROBE_UDP_PORT` the first of eight free UDP ports |
| `replace_certificate_fallback_probe` | Whether a certificate rotation lands on a listener Sōzu holds no certificate for — the state a shadow lagging behind a landed `RemoveCertificate` leaves — sent raw and through the agent, read back from the main process's certificate list (the served leaf is checked with `openssl s_client`). Runs against a local `sozu start` with `SOZU_SOCK`/`PROBE_HTTPS`/`PROBE_CERT_*`/`PROBE_KEY_*` pointed at it |
| `sni_ownership_probe` | Which certificate a handshake gets when two certificates at one HTTPS listener name the same SNI (the later-expiring one, on 2.2.1 and 2.3.2), and whether stripping the name from the newer claimant's certificate with the translator's same-fingerprint `ReplaceCertificate` restores the other on a running Sōzu (2.3.2 only; 2.2.1 acknowledges it and keeps serving). It also races handshakes against the name changing hands in one batch: in the translator's order, then with the batch that gives the name (the order `CertRank` fixes) and the one that takes it back (ordered by the tiers) each reversed on its own, then both (`PROBE_ROUNDS` round trips each; the `sni-ownership_*` runs predate that split and reverse both). Runs against a local `sozu start` (or a container) with `SOZU_SOCK`/`PROBE_HTTPS`/`PROBE_CONNECT` pointed at it |
| `rewrite_redirect_probe` | What `rewrite_host` / `rewrite_path` / `rewrite_port` actually do, on the forwarding path and under each redirect policy, plus whether a `Header` `set` replaces or appends — see [PROTOCOL.md §13](../../PROTOCOL.md) |

The probes also run against a local `docker run --rm --network host --user 1000:1000
clevercloud/sozu:<version>` with the socket directory bind-mounted from the host (keep the
socket path under 108 bytes, through a symlink if need be); each record's header says how it was
run.

## Records

| Question | Sōzu | Record |
| -------- | ---- | ------ |
| `metrics_probe` | 2.2.1 | [metrics-no-clusters_sozu-2.2.1_2026-09-23.txt](metrics-no-clusters_sozu-2.2.1_2026-09-23.txt) |
| `metrics_probe` (runs 1–2 of the 2.2.1 record, docker) | 2.3.2 | [metrics-no-clusters_sozu-2.3.2_2026-10-19.txt](metrics-no-clusters_sozu-2.3.2_2026-10-19.txt) |
| `owner_eviction_probe` | 2.2.1, 2.3.2 | [owner-eviction_sozu-2.2.1_2026-10-19.txt](owner-eviction_sozu-2.2.1_2026-10-19.txt), [owner-eviction_sozu-2.3.2_2026-10-19.txt](owner-eviction_sozu-2.3.2_2026-10-19.txt) |
| `rewrite_redirect_probe` | 2.2.0 | [rewrite-redirect_sozu-2.2.0_2026-08-04.txt](rewrite-redirect_sozu-2.2.0_2026-08-04.txt), [rewrite-redirect-headers_sozu-2.2.0_2026-08-05.txt](rewrite-redirect-headers_sozu-2.2.0_2026-08-05.txt), [redirect-host-targets_sozu-2.2.0_2026-08-11.txt](redirect-host-targets_sozu-2.2.0_2026-08-11.txt) |
| `rewrite_redirect_probe` (extended: every `Host` line, capturing rules, `$$`, `Host` edits, CR/LF) | 2.2.1, 2.3.2 | [rewrite-redirect_sozu-2.2.1_2026-10-19.txt](rewrite-redirect_sozu-2.2.1_2026-10-19.txt), [rewrite-redirect_sozu-2.3.2_2026-10-19.txt](rewrite-redirect_sozu-2.3.2_2026-10-19.txt) |
| TCP half-close (no example; the method is in each record) | 2.2.0, 2.2.1 | [tcp-half-close_2026-09-10.md](tcp-half-close_2026-09-10.md) |
| TCP half-close (local docker, Python client) | 2.3.2 | [tcp-half-close_sozu-2.3.2_2026-10-19.txt](tcp-half-close_sozu-2.3.2_2026-10-19.txt) |
| Container restart detection | 2.2.1 | [restart-generation_2026-09-10.md](restart-generation_2026-09-10.md) |
| Every in-tree probe above, re-run for the 2.3.6 bump (each record compares itself with its 2.3.2 one) | 2.3.6 | [metrics-no-clusters](metrics-no-clusters_sozu-2.3.6_2026-11-23.txt), [tcp-half-close](tcp-half-close_sozu-2.3.6_2026-11-23.txt), [health-check](health-check_sozu-2.3.6_2026-11-23.txt), [owner-eviction](owner-eviction_sozu-2.3.6_2026-11-23.txt), [partial-apply](partial-apply_sozu-2.3.6_2026-11-23.txt), [replace-certificate-fallback](replace-certificate-fallback_sozu-2.3.6_2026-11-23.txt), [sni-ownership](sni-ownership_sozu-2.3.6_2026-11-23.txt), [sni-ownership-race](sni-ownership-race_sozu-2.3.6_2026-11-23.txt), [header-matches](header-matches_sozu-2.3.6_2026-11-23.txt) (with a [2.3.2 control](header-matches_sozu-2.3.2_2026-11-23.txt) of the same binary), [h2c-backend](h2c-backend_sozu-2.3.6_2026-11-23.txt), [rewrite-redirect](rewrite-redirect_sozu-2.3.6_2026-11-23.txt) |
| Hostname IDNA verdicts across the ICU4X 2.4 / Unicode 18 data move (Sōzu's own CLI) | 2.3.2, 2.3.6 | [idna-hostnames_sozu-2.3.2-vs-2.3.6_2026-11-23.txt](idna-hostnames_sozu-2.3.2-vs-2.3.6_2026-11-23.txt) |
| `rewrite_host` and `Host` edits to a Go `net/http` backend over HTTP/1.1 and h2c (ad hoc) | 2.3.2, 2.3.6 | [rewrite-host-go_sozu-2.3.2_2026-11-23.txt](rewrite-host-go_sozu-2.3.2_2026-11-23.txt), [rewrite-host-go_sozu-2.3.6_2026-11-23.txt](rewrite-host-go_sozu-2.3.6_2026-11-23.txt) |
| The 2.3.4 `REGEX_PATH` rule kind: matching, rewrites, redirects, precedence, re-fork replay, refusals, route key (ad hoc) | 2.3.2, 2.3.6 | [regex-path_sozu-2.3.2_2026-11-23.txt](regex-path_sozu-2.3.2_2026-11-23.txt), [regex-path_sozu-2.3.6_2026-11-23.txt](regex-path_sozu-2.3.6_2026-11-23.txt) |
| The 2.3.4 `h2c_prior_knowledge` HTTP listener option (ad hoc) | 2.3.2, 2.3.6 | [h2c-prior-knowledge_sozu-2.3.2_2026-11-23.txt](h2c-prior-knowledge_sozu-2.3.2_2026-11-23.txt), [h2c-prior-knowledge_sozu-2.3.6_2026-11-23.txt](h2c-prior-knowledge_sozu-2.3.6_2026-11-23.txt) |
| WebSocket upgrade, response header edit, scheme redirect and host rewrite over HTTP/1.1, with and without `h2c_prior_knowledge` (out of tree: a local `sozu start` routed from its TOML, Python client and backend) | 2.3.7 | [h2c-prior-knowledge-http1_sozu-2.3.7_2026-12-03.txt](h2c-prior-knowledge-http1_sozu-2.3.7_2026-12-03.txt) |
| The path-only rule kind as this controller emits it: the real builder, translator and agent against Sōzu 2.3.6, compiled paths before and after, query kept on redirects and rewrites, a migration from the previous controller's shadow, worker re-forks (ad hoc) | 2.3.6 | [regex-path-live_sozu-2.3.6_2026-11-23.txt](regex-path-live_sozu-2.3.6_2026-11-23.txt) |
| The certificate a handshake gets for an SNI more than one label under a registered `*.` name, under an exact or `*.` name for it, and whether a SAN counts beside an explicit name list (ad hoc) | 2.3.7 | [deep-sni_sozu-2.3.7_2026-12-03.txt](deep-sni_sozu-2.3.7_2026-12-03.txt) |
| A `RequestRedirect` beside a `ResponseHeaderModifier`, as the controller emitted it before refusing the combination: whether Sōzu's `301`/`302`/`308` answer carries the response edits a forwarded route gets, on both listeners and over HTTP/2, and whether a request edit of `Host` reaches a hostname-less redirect's `Location` (ad hoc) | 2.3.7 | [redirect-response-headers_sozu-2.3.7_2026-12-03.txt](redirect-response-headers_sozu-2.3.7_2026-12-03.txt) |
| A frontend's own `redirect_template`, which the controller never sets: whether its fixed headers reach the `302` on both listeners and over HTTP/2, how a header value spelling a template variable is read, and what Sōzu does with a template it cannot compile (ad hoc) | 2.3.7 | [redirect-template_sozu-2.3.7_2026-12-03.txt](redirect-template_sozu-2.3.7_2026-12-03.txt) |
| A `RequestRedirect` naming only its status (the HTTPRoute308Redirect manifest, 301, 302 and the refused 303) through the real builder, translator and agent: the `Location` Sōzu answers on HTTP and HTTPS, on a path-only prefix rule and on the root prefix, with a query, a sub-path, a port in `Host` and `POST`, and on listeners declared at 8080 and 8443 (ad hoc) | 2.3.7 | [redirect-status-only_sozu-2.3.7_2026-12-03.txt](redirect-status-only_sozu-2.3.7_2026-12-03.txt) |
| What Sōzu does with a header edit of `Content-Length`, `Transfer-Encoding`, `Trailer`, `Connection`, `Upgrade` or `Expect`, on the request and on the response, seen from a strict backend and a raw client on one keep-alive connection (ad hoc) | 2.3.7 | [framing-headers_sozu-2.3.7_2026-12-03.txt](framing-headers_sozu-2.3.7_2026-12-03.txt) |
| `l4_weights_probe` (local docker, deploy config, 2 workers) | 2.3.7 | [l4-weights_sozu-2.3.7_2026-12-03.txt](l4-weights_sozu-2.3.7_2026-12-03.txt) |
| A `Host` or `:authority` holding `_` on the stock image, built without `tolerant-http1-parser`: HTTP/1.1, cleartext HTTP/2 by prior knowledge and HTTPS (with and without a certificate naming the SNI), against a catch-all, a named host and a `*.` host; a byte above `0x7F` in an HTTP/1.1 target and in an HTTP/2 `:path` as controls (Sōzu's own CLI, curl, raw Python clients) | 2.3.7 | [host-underscore_sozu-2.3.7_2026-12-03.txt](host-underscore_sozu-2.3.7_2026-12-03.txt) |
| GRPCRoute through the real builder, translator and agent, as the change that added it first compiled it, before review (its header says what changed since), with grpc-go over cleartext HTTP/2 by prior knowledge and TLS: method matches, a header match on a `RegularExpression` method match (since refused), a header edit, the `.h2c` cluster (ad hoc) | 2.3.7 | [grpcroute_sozu-2.3.7_2026-12-03.txt](grpcroute_sozu-2.3.7_2026-12-03.txt) |
| An Exact GRPCRoute method named `POST` against a service-wide match, in both insertion orders and after a worker re-fork, and without the method; a refused rule's cluster without backends read by grpc-go (ad hoc) | 2.3.7 | [grpcroute-order_sozu-2.3.7_2026-12-03.txt](grpcroute-order_sozu-2.3.7_2026-12-03.txt) |
| The 2.3.8 bump, against a local release binary: `owner_eviction_probe` | 2.3.8 | [owner-eviction_sozu-2.3.8_2026-12-26.txt](owner-eviction_sozu-2.3.8_2026-12-26.txt) |
| `partial_apply_probe` | 2.3.8 | [partial-apply_sozu-2.3.8_2026-12-26.txt](partial-apply_sozu-2.3.8_2026-12-26.txt) |
| `replace_certificate_fallback_probe` | 2.3.8 | [replace-certificate-fallback_sozu-2.3.8_2026-12-26.txt](replace-certificate-fallback_sozu-2.3.8_2026-12-26.txt) |
| `sni_ownership_probe`, 40 rounds | 2.3.8 | [sni-ownership_sozu-2.3.8_2026-12-26.txt](sni-ownership_sozu-2.3.8_2026-12-26.txt) |
| `sni_ownership_probe`, 200 rounds | 2.3.8 | [sni-ownership-race_sozu-2.3.8_2026-12-26.txt](sni-ownership-race_sozu-2.3.8_2026-12-26.txt) |
| `header_match_probe` | 2.3.8 | [header-matches_sozu-2.3.8_2026-12-26.txt](header-matches_sozu-2.3.8_2026-12-26.txt) |
| `health_check_probe`, one run at the default timing | 2.3.8 | [health-check_sozu-2.3.8_2026-12-26.txt](health-check_sozu-2.3.8_2026-12-26.txt) |
| `metrics_probe`, the chart's buffers and lowered ones, with a 2.3.7 run: no worker wedges | 2.3.8 | [metrics-no-clusters_sozu-2.3.8_2026-12-26.txt](metrics-no-clusters_sozu-2.3.8_2026-12-26.txt) |
| `h2c_backend_probe` | 2.3.8 | [h2c-backend_sozu-2.3.8_2026-12-26.txt](h2c-backend_sozu-2.3.8_2026-12-26.txt) |
| `rewrite_redirect_probe` | 2.3.8 | [rewrite-redirect_sozu-2.3.8_2026-12-26.txt](rewrite-redirect_sozu-2.3.8_2026-12-26.txt) |
| `REGEX_PATH` rules as the controller writes them, with a 2.3.7 control (ad hoc, Sōzu's own CLI) | 2.3.8 | [regex-path_sozu-2.3.8_2026-12-26.txt](regex-path_sozu-2.3.8_2026-12-26.txt) |
| Hostname IDNA verdicts, with a 2.3.7 control (Sōzu's own CLI) | 2.3.8 | [idna-hostnames_sozu-2.3.8_2026-12-26.txt](idna-hostnames_sozu-2.3.8_2026-12-26.txt) |
| Which certificate keys the ring build of 2.3.7 and the AWS-LC build of 2.3.8 load, and the builder's verdict on each (ad hoc, Sōzu's own CLI and `openssl s_client`) | 2.3.8 | [certificate-keys_sozu-2.3.8_2026-12-26.txt](certificate-keys_sozu-2.3.8_2026-12-26.txt) |
| Whether a backend's unasked-for `101`, or an accepted h2c offer, turns a shared client connection into a tunnel, with a 2.3.7 control (ad hoc) | 2.3.8 | [unsolicited-upgrade_sozu-2.3.8_2026-12-26.txt](unsolicited-upgrade_sozu-2.3.8_2026-12-26.txt) |
| What a command of exactly `max_command_buffer_size` does to the workers, with a 2.3.7 control (ad hoc) | 2.3.8 | [command-size-limit_sozu-2.3.8_2026-12-26.txt](command-size-limit_sozu-2.3.8_2026-12-26.txt) |
| TCP half-close, with a 2.3.7 control (ad hoc) | 2.3.8 | [tcp-half-close_sozu-2.3.8_2026-12-26.txt](tcp-half-close_sozu-2.3.8_2026-12-26.txt) |
| A killed worker, and frontend changes during a soft stop, with a 2.3.7 control (ad hoc) | 2.3.8 | [worker-and-soft-stop_sozu-2.3.8_2026-12-26.txt](worker-and-soft-stop_sozu-2.3.8_2026-12-26.txt) |
