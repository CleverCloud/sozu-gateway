# End-to-end results

This document records the behaviour of the Sōzu gateway as validated end-to-end on a live
Kubernetes cluster, not just in unit tests. The pure logic (builder, translator) is covered by
golden tests in `crates/*/tests/`; this page is about the assembled system serving real traffic.

The latest data-plane upgrade check is
[Sōzu 2.3.6 on 2026-11-23](#sōzu-236-upgrade-validation-2026-11-23).
Earlier measurements keep their original versions and environments.

## Environment of the original runs

- Managed Kubernetes cluster, **Cilium** CNI (LoadBalancer via Cilium LB-IPAM), single node,
  Kubernetes v1.36.
- Data plane: **Sōzu 2.2.0** (`clevercloud/sozu:2.2.0`), control plane built from this repo.
- The controller image was distributed via the anonymous `ttl.sh` registry (no credentials), the
  add-on installed with the Helm chart, traffic generated with [`hey`](https://github.com/rakyll/hey).

## 1. Functional path (Ingress + TLS)

Installing the chart, then a demo app (`whoami`) with a TLS `Ingress` of class `sozu`:

| Check | Result |
| ----- | ------ |
| `helm install` (controller + Sōzu in one Pod) | Pod `2/2` Running |
| `Service type=LoadBalancer` | external IP assigned (Cilium LB-IPAM) |
| HTTP through Sōzu (`Host: app.example.com`) | **200**, served by a real backend pod |
| HTTPS through Sōzu (SNI `app.example.com`) | **200**, served cert CN = `app.example.com` |
| Controller convergence | reacts to `Secret`/`EndpointSlice` appearing: `0 → 1 → 2` backends, cert added |
| Hot route removal (`kubectl delete ingress`) | subsequent requests `404` — no proxy restart |

## 2. Zero-downtime hot reload (config changes)

A web app (nginx, 3 replicas, `maxUnavailable=0` rolling update, `preStop` drain) behind an
`Ingress`, with **continuous load** (`hey -c 50`) flowing through the LoadBalancer while the app
was churned.

Operations performed during the load window: `rollout restart`, scale `3 → 8`, scale `8 → 1`, an
env-change rollout, and an Ingress **hot-add** of a `/v2` path.

| Metric | Result |
| ------ | ------ |
| Requests | **266 433** over 95 s (~**2 800 req/s**) |
| Status codes | **`[200]` 100 %** — 0 non-200 |
| Transport errors (refused/timeout) | **0** |
| Latency | p50 **17 ms**, p95 23 ms, p99 **29 ms**, max 252 ms |

The controller applied every backend/frontend delta to the **running** Sōzu (no restart): backends
tracked `0→…→8→…→1`, frontends `1→2` on the Ingress edit. **No outage, no 5xx.**

> Zero-downtime during pod churn also relies on the application draining gracefully
> (`maxUnavailable=0` + a `preStop` so a terminating pod keeps serving until the controller has
> reconciled it out of Sōzu). The controller never restarts the proxy and applies only minimal,
> idempotent deltas.

## 3. Data-plane (Sōzu) replacement under load

Replacing the Sōzu Pod itself — mechanically what a Sōzu version bump does — while load was
flowing through the LoadBalancer:

| Scenario | Requests | Result |
| -------- | -------- | ------ |
| `replicaCount=1`, Pod replaced | 128 179 | **`[200]` 100 %**, 0 errors |
| `replicaCount=2`, rolling replace | 170 066 | **`[200]` 100 %**, 0 errors |

Why it held: the rolling update keeps the old, already-programmed Pod serving until the new Pod is
`Ready`, and the new Pod's co-located controller programs Sōzu within the readiness delay — so by
the time the LoadBalancer routes to it, the routes exist.

> **Program gap — now gated.** The controller container exposes `/readyz`, which turns green only
> after its first successful reconcile (Sōzu programmed). A fresh Pod is therefore `Ready` — and
> joins the Service — only once its routes exist, closing the cold-start "program gap" the plain
> Sōzu TCP probe left open. A robust data-plane upgrade wants `replicaCount >= 2` and
> `maxUnavailable=0`, both of which the chart now defaults to. Keep the controller's
> `sozu-command-lib` compatible with the target Sōzu image; the 2.2.1 patch upgrade
> already has the matching library and needs no controller dependency change.

## 4. Gateway API (Phase 2)

Installing the Gateway API CRDs (v1.6.1 standard channel), then a `GatewayClass`, a `Gateway`
(HTTP + HTTPS listeners) and an `HTTPRoute` to the demo app:

| Check | Result |
| ----- | ------ |
| Controller detects the CRDs | logs `Gateway API detected; watching …` (Ingress-only otherwise) |
| Routing through Sōzu (same IR/translator) | HTTP **200** + HTTPS **200** |
| `GatewayClass` status | `Accepted=True` |
| `Gateway` status | `Accepted=True`, `Programmed=True` |
| `HTTPRoute` status (per parent) | `Accepted=True`, `ResolvedRefs=True` |
| Status loop-safety | `HTTPRoute` `resourceVersion` stable over 12 s — no self-triggered loop |

A Gateway route and an Ingress to the same Service share one Sōzu cluster, confirming both APIs
compile to the same IR.

## 5. HTTPRoute filters (Phase 3)

Two HTTPRoutes on the HTTP listener — one carrying header modifiers, one a redirect — exercised
against the `whoami` demo (which echoes the request it received):

| Check | Result |
| ----- | ------ |
| `RequestHeaderModifier` (`set X-Env: prod`) | whoami echoes `X-Env: prod` in the request it sees |
| `ResponseHeaderModifier` (`set X-Served-By: sozu`) | response carries `X-Served-By: sozu` |
| `RequestRedirect` (`scheme: https`, `statusCode: 301`) | **301 Moved Permanently**, `Location: https://old.example.com/` |
| Redirect-only route (no `backendRef`) | accepted and programmed as a cluster-less Sōzu frontend |

The redirect route has no `backendRef` (the Gateway API forbids combining `RequestRedirect` with
backends), so it maps to a frontend with no cluster — Sōzu answers the 301 itself.

The suite now also applies a `URLRewrite.hostname` route
([url-rewrite.yaml](../examples/api-gateway/url-rewrite.yaml)) and asserts that whoami sees the
rewritten `Host` and an `X-Forwarded-Host` carrying the requested one; and, since path rules
match the path alone (`REGEX_PATH`), that a `RegularExpression` match takes a target with a query
string, that a `URLRewrite` `ReplaceFullPath` reaches whoami with the request's query, and that a
`RequestRedirect` `ReplaceFullPath` keeps it in `Location`. No run of these is recorded here yet;
the data-plane behaviour they rely on is measured in §5c,
[rewrite-host-go](probes/rewrite-host-go_sozu-2.3.6_2026-11-23.txt) and
[regex-path](probes/regex-path_sozu-2.3.6_2026-11-23.txt), except `X-Forwarded-Host`, which is
read in the upstream source.

## 5b. Layer-4 routing through the Gateway API (TCPRoute / UDPRoute)

`just e2e-l4-routes`, on Gateway API **v1.6.1** standard-channel CRDs (which is where
`tcproutes`/`udproutes` live from v1.6 on — they are no longer experimental-only). A `Gateway`
with a `protocol: TCP` listener on 9000 and a `protocol: UDP` listener on 9001, both declared in
the chart's `exposure` table, with a TCPRoute and a UDPRoute attached by `sectionName`.

Probed by an **in-cluster** socat client rather than `kubectl port-forward`: port-forward is
TCP-only, so a UDPRoute cannot be exercised through it at all, and talking to the Service also
covers the Service-port → in-pod-bind mapping the exposure table exists for.

| Check | Result |
| ----- | ------ |
| TCPRoute `Accepted` / `ResolvedRefs` | **True** / **True** |
| UDPRoute `Accepted` / `ResolvedRefs` | **True** / **True** |
| `status.parents[].parentRef.sectionName` | preserved (`echo-tcp`) — see the parentRef-fidelity fix |
| Listener `Programmed`, `attachedRoutes` | **True**, `1` on each of the two listeners |
| Raw TCP round-trip through Sōzu | echo returned (`hello-tcproute`) |
| Raw **UDP** round-trip through Sōzu | echo returned (`hello-udproute`) |
| Second TCPRoute claiming port 9000 | `Accepted=False`, reason `RouteConflict`, incumbent untouched |
| Traffic during that conflict | **still served** — the losing route does not fail the reconcile |

These results predate the [L4 attachment correction](https://github.com/CleverCloud/sozu-gateway/pull/72).
That change keeps both competing routes accepted and counted, and identifies the
winner in the losing parent's `Accepted` message. Its e2e expectations reflect
the new behavior; the historical measurements above remain unchanged.

The last two rows are the point of settling layer-4 port conflicts in the builder rather than in
the translator: a `TranslatorError` is propagated by `?` out of `reconcile`, so one tenant's second
route would have stopped routing for every other tenant, HTTP included.

The UDP round-trip is worth calling out separately: nothing in this repo had ever exercised Sōzu's
UDP proxy before, so "UDPRoute programs a UDP frontend" and "a datagram comes back" were two
different claims. Both are now measured.

The [2026-09-10 TCP probe check](probes/tcp-half-close_2026-09-10.md) reproduced
an empty reply after a client half-close on both Sōzu 2.2.0 and 2.2.1. Keeping
the probe's write side open restored TCP echo; its five-second inactivity
timeout and the UDP probe are preserved. (Annotation, 2026-10-19: the same
empty reply was reproduced locally on 2.3.2, 3 of 3 runs
([record](probes/tcp-half-close_sozu-2.3.2_2026-10-19.txt)), so the workaround
stays; upstream sozu#1840.)

## 5c. Rewrite and redirect targets — a measurement, not a feature

Two things this project reported as unsupported rested on the proto's doc comments plus one
result taken against an older Sōzu. Both were re-measured against **Sōzu 2.2.0** with
`crates/sozu-agent/examples/rewrite_redirect_probe.rs`, which programs its own frontends over
the command socket and drives raw HTTP against its own in-process echo backend. The full table
is in [PROTOCOL.md §13](../PROTOCOL.md); the verdicts:

| Question | Answer |
| -------- | ------ |
| `URLRewrite` with `ReplaceFullPath` (`rewrite_path` alone) | **Works.** Backend sees the rewritten path, `Host` untouched, `200` |
| `URLRewrite` with `hostname` (`rewrite_host`) | **Works.** Only the forwarded `Host` changes; the proxy still dials the cluster's configured backend |
| The recorded `408` under a literal rewrite | **Does not reproduce on 2.2.0.** It was taken against 2.1.0 |
| `RequestRedirect` host/path target under `PERMANENT` | `Location: https://new/new` |
| … under `FOUND` (Gateway API's **default** 302) | `Location: https://new/new` — undocumented in the proto, works |
| … under `PERMANENT_REDIRECT` (308) | `Location: https://new/new` |
| `RequestRedirect` `port` target (`rewrite_port`) | `Location: https://new:8443/new` |
| A literal `$` in a rewrite value | **`AddHttpFrontend` is rejected.** Translation is all-or-nothing, so one such route fails *every* reconcile |
| Query string across a path rewrite | **Dropped** — Gateway API's `ReplaceFullPath` keeps it |
| `ReplacePrefixMatch` via `$PATH[1]` | Yields `/` — the compiled prefix regex's only capture group is the boundary `(/\|?\|$)`, not the remainder |

**No behaviour changed in this pass, by design.** The deliverable is the measurement. What it
buys is that three "not supported" rows in [features.md](features.md) were wrong about *why*:
`URLRewrite` and redirect host/path/port targets are not Sōzu limits, they are unwired — with
two conditions any wiring must meet first (refuse or escape `$`; decide what to do about the
dropped query string, which is a spec deviation rather than a detail). `ReplacePrefixMatch`
stays a genuine limit, and now with a measured reason.

**Addendum, 2026-10-19 — re-measured on Sōzu 2.2.1 and 2.3.2.** The same probe, extended and
with an echo backend that records every `Host` line, gave identical answers on
`clevercloud/sozu:2.2.1` and `:2.3.2`
([2.2.1](probes/rewrite-redirect_sozu-2.2.1_2026-10-19.txt),
[2.3.2](probes/rewrite-redirect_sozu-2.3.2_2026-10-19.txt)), except the legacy
`^/foo(/|\?|$)` row, which 2.3's anchored router answers `404`. The new cases qualify the
table above:

| Question | Answer on 2.2.1 and 2.3.2 |
| -------- | ------------------------- |
| `URLRewrite` with `hostname` (`rewrite_host`) | The backend receives **two** `Host` lines; a Go `net/http` backend answers `400` (separate probe). Not faithful, so it was left unwired (one line since 2.3.4, and wired since: see the 2026-11-23 addendum) |
| `ReplacePrefixMatch` via `$PATH[n]` | On today's capture-less prefix regex, `$PATH[1]` gets the frontend **rejected** (the `/` above came from the older regex). With a capturing spelling of the same rule, `/foo` → `/xyz`, `/foo/bar?q=1` → `/xyz/bar?q=1`: feasible for a non-root prefix |
| Query string across a path rewrite | Dropped by a literal `rewrite_path`; kept when the rule captures it and the template appends that group |
| `RequestRedirect` path target and the query | **Dropped** (`Location: …/new` for `/original?q=1&x=2`), which the shipped `path.replaceFullPath` redirect inherited until its rules moved to `REGEX_PATH` (2026-11-23 addendum; it still does on the root prefix); a redirect without a path target keeps it |
| `$$` in a rewrite value | Rejected like `$`: there is no escape |

**Addendum, 2026-11-23 — re-measured on Sōzu 2.3.6.** The same probe gave the same answers on
`clevercloud/sozu:2.3.6` for 30 of its 32 cases
([2.3.6](probes/rewrite-redirect_sozu-2.3.6_2026-11-23.txt)); the two that changed are both
about `Host` (upstream 026a1fb8, first released in 2.3.4):

| Question | Answer on 2.3.6 |
| -------- | --------------- |
| `URLRewrite` with `hostname` (`rewrite_host`) | The backend receives **one** `Host` line, and the Go `net/http` backend answers `200` ([2.3.2](probes/rewrite-host-go_sozu-2.3.2_2026-11-23.txt), [2.3.6](probes/rewrite-host-go_sozu-2.3.6_2026-11-23.txt)); an HTTP/2 backend gets it as `:authority`. Nothing upstream blocks it any more, and `URLRewrite.hostname` is now wired onto it; a `URLRewrite` with a `path` was still reported then and served without the rewrite (wired since, below) |
| Gateway `set` (or `add`) of `Host` | Replaces the `Host` the backend receives (on 2.3.2 a second, different line); `rewrite_host` wins over it; a delete of `Host` still removes nothing |
| Everything else above | Unchanged: the literal `$`/`$$` refusals, the dropped query, `$PATH[n]` on a capture-less rule, the redirect targets and the CR/LF passthrough |

The query those rows drop is the one a `Prefix` or `Regex` rule loses. On the path-only
`REGEX_PATH` rule (2.3.4, measured on 2.3.6,
[regex-path](probes/regex-path_sozu-2.3.6_2026-11-23.txt)), Sōzu appends the request's query to
a rewritten path or a redirect `Location` that has no `?` of its own: `/lit/x?q=1&y=2` reaches
the backend as `/rewritten?q=1&y=2` and redirects to `…/new?q=1&y=2`. Every HTTPRoute match the
controller emits but the root prefix is now one, which is what wires `URLRewrite`
`ReplaceFullPath` and keeps the query of a `RequestRedirect` path target
([UPGRADING](UPGRADING.md)).

## 5d. Data-plane shutdown — a measurement, not a feature

> Measured on Sōzu 2.2.x. Two of its facts no longer hold from 2.3.0: SIGTERM
> soft-stops Sōzu (upstream 57c92699), and a soft `sozu shutdown` waits for the
> drain and ignores `--timeout`, whose `0` now means no timeout. The `preStop`
> delay keeps its purpose; see [UPGRADING.md](UPGRADING.md#sōzu-232). Measured
> later (2026-10-19), on 2.2.1 and 2.3.2 alike: HTTP/2 streams are force-closed
> 5 s into the soft stop, so the "HTTP/2 streams" drained below holds only that long.

Sōzu registers no signal handler, and a signal with no handler is discarded when
it reaches PID 1 of a container. Deleting a gateway Pod therefore did nothing
until the grace period expired and the kubelet SIGKILLed the proxy, severing
whatever was mid-response. `sozu shutdown` over the command socket is the only
graceful stop, and a `preStop` hook the only place to invoke it.

Measured by deleting one gateway Pod and timing until it was gone, on a
three-node managed cluster (k8s v1.35.7), controller image built from the branch:

| Chart | Result |
| ----- | ------ |
| Before the hook | **31–32 s**, ending in SIGKILL, no soft stop in the logs |
| With the hook (`delaySeconds: 5`) | **6 s** — the delay, plus about a second of draining |
| `helm upgrade --reuse-values` into the hook | succeeds; the *outgoing* Pod is the old spec and still pays its full grace period |
| `FailedPreStopHook` events | none |

Two things the number does not cover. `--timeout 0` on `sozu shutdown` is
documented as disabling the timeout but is applied as **zero nanoseconds**, so
the command gives up before the proxy answers — the budget has to be a real
duration, and it is derived from what the grace period leaves after the delay.
And what drains is HTTP/1 exchanges in progress and HTTP/2 streams: layer-4
sessions, WebSockets and idle keep-alives are cut once the delay elapses, so
`gracePeriodSeconds` buys those tenants nothing.

---

## 6. Gateway API conformance

The latest campaigns ran on 2026-12-01 against master **7edc47b** and **Sōzu 2.3.7**, on the
official **v1.7.0** suite: all five Gateway profiles with every non-mesh extended feature that
has a test declared, an exploratory map rather than a submittable report, then two focused runs
([record](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md)). Core:
GATEWAY-HTTP **23 / 40**, TCP **18 / 20**, UDP **18 / 21**, and TLS 12 / 21 and GRPC 11 / 17 on
Gateway-level tests only (TLSRoute is not implemented, nor was GRPCRoute at that commit, and one
TLS pass is vacuous); every profile's result is `failure`. On the v1.6.2 suite the same controller and Sōzu
scored GATEWAY-HTTP **23 / 37** core and 2 / 3 extended, TCP 17 / 19 and UDP 19 / 20 on
2026-11-27 ([report](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-11-27.yaml)), the failed set
of the 2026-11-23 run on Sōzu 2.3.2
([analysis](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-11-23.md) of that run against 2.3.6).
The campaign below ran the official **v1.6.2** suite and standard CRDs against master **431017f**
and **Sōzu 2.2.1** on 2026-09-10:

| Profile | Core | Extended |
| ------- | ---- | -------- |
| GATEWAY-HTTP | **18 / 37** | **1 / 3** |
| GATEWAY-TCP | **14 / 19** | not selected |
| GATEWAY-UDP | **16 / 20** | not selected |

None passes. The profiles share Gateway tests: their union is **57 distinct
tests, 31 passed and 26 failed**, with no selected test skipped. One UDP PASS
returns without behavioral assertions because TLSRoute was not selected.
The [full analysis](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-09-10.md)
records assertion coverage, failure attribution, environment, reproduction
and the [unaltered report](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-09-10.yaml).

The HTTP result is not a controlled regression measurement against August:
v1.6.2 fixes a reporter that could record parallel tests as passed before
their assertions. The two changed verdicts are Gateway status gaps in code
that predates the proxy upgrade. That analysis was the first to separate
wildcard depth, certificate names, POST path ordering and header replacement,
each with its own evidence, from the route collisions the earlier runs blamed;
the limits below describe the current state.

The [repository runner](../tests/conformance/README.md) now provides a pinned, reproducible
procedure and CI checks; the stored report remains the original measurement.

The earlier HTTP campaigns and their contemporary interpretations follow.

The **official** `kubernetes-sigs/gateway-api` conformance suite, `GATEWAY-HTTP` profile, run
against a live cluster (`GatewayClass=sozu`, `rbac.allowStatusWrites=true`).

The profile is **not passing** — and with Sōzu it **cannot** be (see the limits below), so the
goal is a recorded, explained failure, not the "Conformant" badge. It is not "partial" in the
upstream sense either: a partial report skips tests or needs setup steps the suite does not
expect, but fails none, and every profile result in the run log below is `failure`.

### Run log

One row per run. Reports under [docs/conformance/](conformance/) are **immutable**: a re-run adds
a file, never edits one, so a row always points at the bytes it describes.

A score is meaningless without its denominator and the suite that produced it — the CRD bundle and
the conformance suite are versioned separately, and `--supported-features` changes what is even
attempted. Record all of it or the next row is as unreadable as a bare "3 → 16 → 12".

| Date | CRD bundle | Suite | Core | Extended | Declared `--supported-features` | Report | Delta vs previous |
| ---- | ---------- | ----- | ---- | -------- | ------------------------------- | ------ | ----------------- |
| 2026-07-02 | v1.2.1 | v1.2.1 | 12 / 33 | 0 / 3 | `HTTPRouteResponseHeaderModification`, `HTTPRouteSchemeRedirect`, `HTTPRouteMethodMatching` | [gateway-http_crd-v1.2.1_2026-07-02.yaml](conformance/gateway-http_crd-v1.2.1_2026-07-02.yaml) | first recorded run at this shape |
| 2026-08-04 | v1.6.1 | v1.6.1 | **did not run** | did not run | same three | [gateway-http_crd-v1.6.1_2026-08-04_setup-blocked.md](conformance/gateway-http_crd-v1.6.1_2026-08-04_setup-blocked.md) | the suite aborts in setup — see below. Nothing to compare |
| 2026-08-04 | v1.6.1 | v1.6.1 | 17 / 37 | 0 / 3 | same three | [gateway-http_crd-v1.6.1_2026-08-04_selector-excluded.yaml](conformance/gateway-http_crd-v1.6.1_2026-08-04_selector-excluded.yaml) | **conditioned run** — the `Selector` base Gateway carries `gateway-api/skip-this-for-readiness`, without which nothing runs at all. **Not comparable to row 1**: different suite, denominator 33 → 37, and a base object excluded |
| 2026-08-04 | v1.6.1 | v1.6.1 | 17 / 37 | 0 / 3 | same three | [gateway-http_crd-v1.6.1_2026-08-04_master-control.yaml](conformance/gateway-http_crd-v1.6.1_2026-08-04_master-control.yaml) | **control run** on `master` (c68a72d, i.e. E0–E6), same conditioning as row 3. Identical result *and identical failed-test set* → E7–E11 moved no test either way |
| 2026-08-05 | v1.6.1 | v1.6.1 | **18 / 37** | 0 / 3 | same three | [gateway-http_crd-v1.6.1_2026-08-05_selector-evaluated.yaml](conformance/gateway-http_crd-v1.6.1_2026-08-05_selector-evaluated.yaml) | **unconditioned** — nothing excluded, nothing annotated. `from: Selector` is evaluated for real, so the setup gate passes on its own; `HTTPRouteCrossNamespace` newly passes |
| 2026-08-10 | v1.6.1 | v1.6.1 | **19 / 37** | 0 / 3 | same three | [gateway-http_crd-v1.6.1_2026-08-10.yaml](conformance/gateway-http_crd-v1.6.1_2026-08-10.yaml) | unconditioned, on `master` 5fe5713. `GatewayWithAttachedRoutes` newly passes — a route sharing no hostname with its listener now reads `Accepted: False` / `NoMatchingListenerHostname` and no longer inflates `attachedRoutes`. Nothing regressed |
| 2026-08-11 | v1.6.1 | v1.6.1 | **20 / 37** | **1 / 3** | same three | [gateway-http_crd-v1.6.1_2026-08-11.yaml](conformance/gateway-http_crd-v1.6.1_2026-08-11.yaml) | unconditioned. Redirect hostname/path/port targets wired: `HTTPRouteRedirectHostAndStatus` passes, and `HTTPRouteRedirectScheme` becomes the **first extended test to pass** — two of its four cases carry a `hostname`, so the whole test failed on them |
| 2026-09-10 | v1.6.2 | v1.6.2 | **18 / 37** | **1 / 3** | same three | [gateway-http-tcp-udp_crd-v1.6.2_2026-09-10.yaml](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-09-10.yaml) | unconditioned, master 431017f / Sōzu 2.2.1; also TCP 14/19 and UDP 16/20. Two Gateway status verdicts change; the old parallel reporter prevents attributing this delta to the proxy upgrade |
| 2026-11-23 | v1.6.2 | v1.6.2 | **23 / 37** | **2 / 3** | same three | [gateway-http-tcp-udp_crd-v1.6.2_2026-11-23_sozu-2.3.2.yaml](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-11-23_sozu-2.3.2.yaml) | unconditioned, master 2fb8cfc / **Sōzu 2.3.2**; also TCP 17/19 and UDP 19/20. Not a delta against the row above (other cluster, master moved on by the Sōzu 2.3 work): the control for the next row |
| 2026-11-23 | v1.6.2 | v1.6.2 | **24 / 37** | **2 / 3** | same three | [gateway-http-tcp-udp_crd-v1.6.2_2026-11-23_sozu-2.3.6.yaml](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-11-23_sozu-2.3.6.yaml) | same cluster and values, **Sōzu 2.3.6** (run first); TCP 17/19, UDP 19/20. Only `HTTPRouteMultipleGateways` moves: a route collision the builder decides before Sōzu, timing-dependent ([analysis](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-11-23.md)) |
| 2026-11-27 | v1.6.2 | v1.6.2 | **23 / 37** | **2 / 3** | same three | [gateway-http-tcp-udp_crd-v1.6.2_2026-11-27.yaml](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-11-27.yaml) | unconditioned, master 7edc47b / **Sōzu 2.3.7**, another cluster, same runner and values; TCP 17/19, UDP 19/20. The failed set of the 2.3.2 row: `HTTPRouteMultipleGateways` fails again; on one shared address it passes only through timing (see the limits below) |
| 2026-12-01 | v1.7.0 | v1.7.0 | **23 / 40** | 13 / 64 | **the 43 non-mesh features that have a test** | [gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_all-features.yaml](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_all-features.yaml) | **exploratory, extended not comparable**: same controller and Sōzu, five profiles (core TCP 18/20, UDP 18/21, and TLS 12/21 and GRPC 11/17 on Gateway-level tests only), those features declared so that extended counts what works, `exposure` entries added for the suite's extra listener ports. The 14 HTTP core failures above reproduce; of v1.7.0's four new core tests three fail, two of them first on the runner's own permissions ([record](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md)) |

Two focused runs followed the 2026-12-01 campaign, with the runner's permissions fixed and
`sozu.h2cPriorKnowledge` on. They are not rows: a focused report lists every unselected test as
skipped, so it holds no score. On the shared instance
([report](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_focused-shared-h2c.yaml),
4 tests), `HTTPRoutePreserveForeignStatus` and `HTTPRouteBackendProtocolH2C` pass and
`GatewayPreserveForeignConditions` fails on the controller's status write. With provisioned
instances behind `ClusterIP` Services
([report](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_focused-provisioned-h2c.yaml),
10 tests), `HTTPRouteMultipleGateways` passes and `GatewayNameMaximumLength`, which passes shared,
fails. The [record](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md#campaign-2-focused-runs)
reads every verdict.

> **A conditioned row is not a score.** Rows 3 and 4 exist to produce a per-test picture, not a
> number to quote — quoting `17/37` without "with a base Gateway excluded from readiness" is exactly
> the kind of decontextualised figure this log was created to stop. **Row 5 is the first
> unconditioned figure on the v1.6.1 suite** and the one to cite.

### `Selector` is evaluated now, and the suite runs

Rows 2–4 were taken before `allowedRoutes.namespaces.from: Selector` was implemented, and they are
kept because the sequence is the point. What follows is the state they described; row 5 is what
changed.

The suite's shared base manifests include a `backend-namespaces` Gateway whose listener uses
`from: Selector`. With no Namespace label index the controller failed that listener **closed** —
`Programmed: False` — and `NamespacesMustBeReady` requires *every* Gateway in the conformance
namespaces to be Programmed **during setup**. One object we failed closed therefore aborted the
whole profile before a single test ran: 2 530 polling lines naming it, then
`context deadline exceeded`.

So the arithmetic in the roadmap — "recovering the 5 `Selector` tests takes 12/33 to ~17/33, still
a failure, so do it for correctness rather than for the scoreboard" — was right about the reason
and understated the stakes: on a current suite it was the precondition for measuring anything.

**Row 5 closes that.** The listener is evaluated against the Namespace cache's labels, the base
Gateway reads `Programmed: True` on its own, and the suite runs end to end with nothing excluded
and nothing annotated: **18/37 core**. `HTTPRouteCrossNamespace` newly passes on top of the three
the exclusion had already unblocked.

`GatewayWithAttachedRoutes` — the fifth of the documented blast radius — still fails, and is no
longer attributable to `Selector`. Why is not yet measured, so it is listed as an open item below
rather than explained here.

The rest of the 12 → 18 delta is the suite growing: v1.6.1 adds four core tests to GATEWAY-HTTP
(33 → 37), of which two pass and two fail (`HTTPRouteMultipleGateways`, `HTTPRouteNoBackendRefs`).

### Why the two passes are not the two the roadmap asked for

The plan called for one run just after the API-version bump and one after the port-model change, so
that a delta could be attributed to one or the other. Both had already merged by the time this ran,
which makes that split unrecoverable — the honest thing is to say so rather than present a single
number as if it had been decomposed. The two boundaries that still existed were taken instead:
the last recorded v1.2.1 run against the v1.6.1 suite (rows 1 → 3, the API/suite delta), and
`master` against this stack on the *same* suite (the control run, isolating E7–E11).

### How the score got here

An earlier campaign took core from **3 → 16**: `observedGeneration`, the `Remove*` reconcile wedge,
catch-all `*` routing, invalid-route status reasons, `allowedRoutes.namespaces`, per-listener
status, and cert `ReferenceGrant` denial reporting.

The **16 → 12** that followed is an *honesty correction, not a regression*: the `from: Selector`
fail-closed change removed passes that were artifacts of the old fail-open bug (below), while
`HTTPRouteInvalidCrossNamespaceParentRef` newly passed. Those two campaigns predate this run log
and have no immutable report of their own, which is exactly the gap the log exists to close.

Each re-run keeps paying for itself. This one caught a controller bug in the field: one hung status
write could park the reconcile loop for ~5 minutes (kube's default ~295 s read timeout), starving
every status-polling test. Fixed by giving one-shot API calls a seconds-bounded client.

> **Historical — the `Selector` fail-closed blast radius (5 tests), before row 5 fixed it.** The suite's shared base infrastructure
> includes a `backend-namespaces` Gateway whose listeners use
> `allowedRoutes.namespaces.from: Selector`. An unevaluable selector fails CLOSED (the listener
> admits no routes, `Programmed: False`), so that base Gateway never reads `Programmed` — which
> fails `HTTPRouteCrossNamespace` and `GatewayWithAttachedRoutes` directly, and gates the *setup*
> of `GatewayModifyListeners`, `GatewayObservedGenerationBump` and
> `HTTPRouteObservedGenerationBump` (the framework waits for every base Gateway before running
> them; `GatewayClassObservedGenerationBump` needs no Gateway and passes). **Note:** the
> hostname/path routing tests (`ListenerHostnameMatching`, `HostnameIntersection`,
> `PathMatchOrder`) still route correctly by hand but fail on a base-setup cert-timing gate.

### Reproduce

```bash
git clone --depth 1 --branch v1.6.1 https://github.com/kubernetes-sigs/gateway-api
cd gateway-api   # raise the suite's client QPS (default 5 flakes on status polling):
# in conformance/conformance.go, after config.GetConfig(): cfg.QPS = 100; cfg.Burst = 200
cd conformance   # from v1.6 the suite is its own Go module inside a workspace,
                 # so `go test ./conformance` from the root no longer resolves it
go test . -run TestConformance -timeout 150m -args \
  --gateway-class=sozu --conformance-profiles=GATEWAY-HTTP \
  --supported-features=HTTPRouteResponseHeaderModification,HTTPRouteSchemeRedirect,HTTPRouteMethodMatching \
  --organization=clevercloud --project=sozu-gateway \
  --url=https://github.com/CleverCloud/sozu-gateway \
  --contact=https://github.com/CleverCloud/sozu-gateway/issues \
  --version=<version under test> --report-output=report.yaml
```

For the current wrapper, on the v1.7.0 suite with combined profiles, use the
[runner README](../tests/conformance/README.md); the v1.6.2 campaigns follow the
[2026-09-10 reproduction](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-09-10.md#reproduction-and-retained-evidence).
The 2026-12-01 v1.7.0 row and its focused runs used a modified copy of that wrapper; their
[record](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md#configuration-and-harness)
lists every change. The commands above retain the historical v1.6.1 procedure.

The gateway must be deployed with a `sozu` GatewayClass present and must publish Gateway addresses:
the chart's default does since they were [decoupled from Ingress status](UPGRADING.md#gateway-addresses-no-longer-need-rbacallowstatuswrites);
before that it needed `rbac.allowStatusWrites=true`.
For the historical HTTP-only command, name the report `gateway-http_crd-<bundle>_<YYYY-MM-DD>.yaml`;
combined HTTP/TCP/UDP campaigns use `gateway-http-tcp-udp_crd-<bundle>_<YYYY-MM-DD>.yaml`, and
five-profile ones `gateway-http-tls-grpc-tcp-udp_crd-<bundle>_<YYYY-MM-DD>.yaml`.
Add a row above for each complete campaign.

It runs unconditioned now. Rows 2–4 predate the `Selector` implementation, when the suite aborted
in setup; the workaround they used was to keep the base Gateway out of the readiness gate while the
run started, and it is kept here only because those rows cite it:

```bash
# alongside the run, until the suite is past setup
until kubectl -n gateway-conformance-infra get gateway backend-namespaces >/dev/null 2>&1; do sleep 3; done
while kubectl -n gateway-conformance-infra annotate gateway backend-namespaces \
  gateway-api/skip-this-for-readiness=true --overwrite >/dev/null 2>&1; do sleep 3; done
```

Two practical notes: the first run on a cold node times out in setup on **image pulls** — v1.6.1's
base manifests add grpc/tls/tcp/coredns backends — so re-run once the images are cached; and
`go test` without `-v` prints nothing until the package finishes, which looks like a hang for the
~24 minutes a full run takes.

### `GatewayClass.status.supportedFeatures`

Published, and holding exactly the features whose **every** Gateway API v1.7.0 test passed in the
run of **2026-12-01** (master 7edc47b, Sōzu 2.3.7:
[record](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md), its
[first recorded passes](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md#first-recorded-passes),
[report](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_all-features.yaml)), each
only on a deployment that offers what its tests needed in that run:

- `HTTPRouteBackendProtocolWebSocket`, `HTTPRouteHostRewrite`, `HTTPRouteNamedRouteRule`,
  `HTTPRouteResponseHeaderModification` and `HTTPRouteSchemeRedirect`, always: their tests use
  only the suite's base Gateways (HTTP on 80, HTTPS on 443, the chart's default `exposure`;
  without those the suite stops in setup, whatever the list);
- `HTTPRouteParentRefPort` only when `exposure` advertises HTTP on **8080 and 8090** too:
  `HTTPRouteListenerPortMatching` declares HTTP listeners on 80, 8080 and 8090, and passed with
  all three exposed. On the default exposure those listeners are refused (`PortUnavailable`), its
  port-8080/8090 routes with them, and the test would fail, although `parentRef.port` is honoured
  on any exposure;
- `HTTPRouteBackendProtocolH2C` only when the chart's `sozu.h2cPriorKnowledge` is on, which the
  chart tells the controller (`SOZU_GW_SOZU_H2C_PRIOR_KNOWLEDGE`): its test reaches the gateway
  over cleartext HTTP/2 by prior knowledge, and it failed in that run with the option off (Sōzu
  answers the preface `400`) and passed in its focused re-run with the option on
  ([report](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_focused-shared-h2c.yaml)).
  That re-run ran no other claimed feature: with the option on, the other claims rest on the run
  with it off and on a local check that their HTTP/1.1 behaviours (WebSocket upgrade, response
  header edit, scheme redirect, host rewrite) answer alike on a prior-knowledge listener
  ([probe](probes/h2c-prior-knowledge-http1_sozu-2.3.7_2026-12-03.txt)).

`FeatureName` is an upstream, boolean-per-feature vocabulary, and the conformance tooling
cross-checks what an implementation declares: GEP-2162 has reports generated from this list. The
suite run without any feature flag (nor `--run-test`) infers its features from it and stops before
any test when it is empty; given `--conformance-profiles` as well, it then runs every test of a
listed feature, one failure failing the profile. (Without profiles it adds no core feature, so it
applies no base manifest and skips every HTTPRoute test.)
The v1.6.2 rows select three extensions explicitly through `--supported-features`: scheme redirect
passes, and so does response header modification since the 2026-11-23 rows, while method matching
fails one case. The 2026-12-01 v1.7.0 row declared every non-mesh feature that has a test, to map
what works.
Left out although their tests passed on 2026-12-01: `HTTPRouteDestinationPortMatching`, an
experimental-channel feature; `GatewayAddressEmpty`, which passed only because `spec.addresses` was
ignored then (now that it is checked, the test needs the gateway's Service to publish an IP address,
and no recorded run has passed it since); `HTTPRouteRetryConnectionError`, which passed on Sōzu's
own failover after a refused connect while the rule's `retry` is reported but not applied. Core features (`Gateway`, `HTTPRoute`, …) are not
listed: a conformance profile adds its own, and none passes in full.

The list lives in [`controller/src/status.rs`](../crates/controller/src/status.rs) whose rule is
that an entry is added only when a **recorded run** shows all its tests passing — never because the
code looks like it implements the feature. A GatewayClass never written has no field at all, which
matches no list, so the first pass writes it. `write_gatewayclass` compares the published list as
well as the conditions, because a list changed by a version bump, by the exposure or by the h2c
option travels with conditions that did not move, and a conditions-only guard would compute the
new list and never write it.

**Header replacement has a controller fix.** In the runs up to 2026-09-10, the compiler emitted
one non-empty Sōzu `Header` for Gateway `set`, so an existing `X-Env: staging` survived alongside
`X-Env: prod` and the request/response header-modifier tests failed. The current compiler instead
emits a deletion followed by an append on the same frontend ([PROTOCOL.md §13](../PROTOCOL.md)),
and both tests pass in every row since 2026-11-23.
Empty `set`/`add` values are explicitly refused. The historical reports above remain unchanged.

**The limits behind the HTTP failures,** as measured on 2026-12-01 (Sōzu 2.3.7); the
[record](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md#what-failed-and-why)
attributes every failure. They supersede the interpretations recorded with the earlier runs: an
invalid `backendRef` answering `503`, header matching missing, and the shared address driving most
routing failures.

- **No HTTP 500** ([#78](https://github.com/CleverCloud/sozu-gateway/issues/78)). The builder drops
  the match of an invalid `backendRef`, so the request gets `404` or a broader or later rule
  answers `200`, where the spec wants exactly `500`: the traffic checks of the
  `HTTPRouteInvalid*BackendRef`, `*ReferenceGrant`, `…PartiallyInvalid…`, `HTTPRouteRuleOrder` and
  `HTTPRouteNoBackendRefs` tests.
- **No weighted split** (`HTTPRouteWeight`). Header matches are programmed since Sōzu 2.3; those
  Sōzu can only order by insertion are refused (`HTTPRouteHeaderMatching`), and overlapping
  hostname-less paths follow insertion order too (`HTTPRouteMatching`, `HTTPRoutePathMatchOrder`,
  [#80](https://github.com/CleverCloud/sozu-gateway/issues/80)). Query matching is an extended test.
- **One-label wildcards** (`HTTPRouteHostnameIntersection`, `HTTPRouteListenerHostnameMatching`,
  [#82](https://github.com/CleverCloud/sozu-gateway/issues/82)).
- **One address for every Gateway.** `HTTPRouteMultipleGateways` puts a hostname-less `/` route on
  each of two Gateways and expects a different backend from each. On one shared Service both
  Gateways publish the *same* address, so the two cases send byte-identical requests to the same
  socket and require different answers. It cannot pass reliably there, and is not a routing gap: a
  pass, as on 2026-11-23 with Sōzu 2.3.6, comes only through timing (the two subtests run in
  parallel, each waiting for an eventually consistent answer, while the backend serving `/`
  changed). It passes with `gatewayProvisioning`, one instance and address per Gateway
  ([2026-09-10](conformance/gateway-provisioning_crd-v1.6.2_2026-09-10.md),
  [2026-12-01](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md#campaign-2-focused-runs));
  in the test cluster those Services had to be `ClusterIP`, the provider refusing a second load
  balancer. Real users on a shared address route by hostname (no collision).

**Implementable remaining gaps** (would raise the count):
1. ~~**Evaluate `allowedRoutes.namespaces.from: Selector` for real**~~ — **done** (row 5). It was
   worth the entire run, not 5 tests: without it the v1.6.1 suite aborted in setup.
2. ~~**`GatewayWithAttachedRoutes`**~~ — **done** (row 6). Diagnosed as a real bug, not a suite
   quirk: a route whose hostnames intersect none of its listener's read `Accepted` while serving
   nothing, and inflated `attachedRoutes`. Fixed by reporting `NoMatchingListenerHostname` and
   counting only the listeners a route actually matches.
3. ~~**`HTTPRouteRedirectHostAndStatus`**~~ — **done** (row 7), and it took `HTTPRouteRedirectScheme`
   with it.
4. ~~**Per-Gateway HTTPS listener** (`HTTPRouteHTTPSListener`)~~ — **passes** in every row since
   2026-11-23.

(`GatewaySecret{Invalid,Missing}ReferenceGrant` now pass — cert `ReferenceGrant` denial reports
`RefNotPermitted`, with the grant `group` checked too.)

## Reproduce

```sh
just e2e            # section 1: Ingress + TLS — install + demo app + HTTP/HTTPS + hot removal
just e2e-gateway    # sections 4–5: Gateway API routing + header/redirect filters
just e2e-l4-routes  # section 5b: TCPRoute + UDPRoute through the Gateway API
just e2e-all        # all three, sharing one freshly-built image
```

Each suite builds + pushes the controller image to the anonymous `ttl.sh` registry by default (no
credentials needed) and installs the add-on on the current kube-context; the scripts live under
[scripts/](../scripts/).

The load/churn harnesses used for sections 2–3 live under `.scratch/` (developer scaffolding, not
shipped): `hot-reload-test2.sh` (config hot reload) and `dataplane-upgrade-test.sh` (Sōzu Pod
replacement).

## Restart handling

Both halves of the Pod can restart independently, and each case is handled — but
not identically, and only one of the two is gap-free.

| Case | Behaviour |
| ---- | --------- |
| Controller restarts, Sōzu stays up | Gap-free. The persisted shadow is reloaded (`resumed shadow from persisted state`) and **zero** requests are re-applied — the baseline is real, so orphans are still pruned. |
| Sōzu restarts, controller stays up | Detected and repaired, but **not instantly**. Sōzu comes back holding no routes while the in-memory shadow still claims everything is applied, so the diff stays empty and requests 404 until the controller notices. |

Detection of the second case is **polled, not pushed**: the restart-generation
probe runs on a liveness tick (`SOZU_GW_SOZU_PROBE_SECS`, chart
`controller.sozuProbeSecs`, 2 s by default), on the periodic resync
(`SOZU_GW_RESYNC_SECS`, 60 s by default) and when the command socket reconnects.
A Sōzu main-process crash under a live controller therefore leaves the data plane
unprogrammed until the next tick after Sōzu is back, plus the full re-apply, and
`/readyz` drops from the detection until that re-apply succeeds. Keep
`replicaCount >= 2` so another Pod keeps answering — the chart's default is 2.
Multiple replicas do not remove the restarted Pod's detection window or by
themselves guarantee gap-free requests. `SOZU_GW_SOZU_PROBE_SECS=0` disables the
liveness tick and leaves the resync, up to a minute away; with
`SOZU_GW_RESYNC_SECS=0` as well, only the reconnect path is left.

The probe reads the connected command socket's identity and Sōzu's live
worker-PID set, and only a changed socket resets the shadow. Worker PIDs can be
reused across container restarts, so they are insufficient on their own, and a
worker that restarted on the same socket was fed the main process's state. The
probe does not depend on whether the state looks empty; the reasoning is in the
doc comment on `check_restart_generation` in
[crates/controller/src/shadow.rs](../crates/controller/src/shadow.rs).

The [2026-09-10 container-restart checks](probes/restart-generation_2026-09-10.md)
record the reused-PID failure and recovery with the socket identity check.

Observed on a **single worker bounce**, when the probe still treated one as a
restart (it no longer does, see above) — the cheap way to exercise the path (a
worker bounce leaves the main process holding its state, which is why the agent's
duplicate-add repair fires; a real restart would have nothing to collide with):

```
WARN sozu_gw_controller::shadow: Sōzu's worker generation changed (restarted?);
     resetting the shadow to re-apply the full state baseline=Some({7, 8}) current=Some({8, 33})
INFO sozu_gw_controller: applying changes to sozu … requests=16
WARN sozu_gw_agent: sozu already holds this frontend's route key; repairing with a remove + re-add
```

Traffic was uninterrupted for that bounce. It is *not* evidence that a full
Sōzu restart is gap-free — see the detection window above.

## Certificate names and chains on Sōzu 2.3.2 (2026-10-19)

[#81](https://github.com/CleverCloud/sozu-gateway/issues/81) acceptance on the test cluster
(Kubernetes v1.37.0, one gateway Pod, Sōzu 2.3.2 with 2 workers). One EC leaf for
`a`, `b` and `c.example.com`; the Ingress's `tls.hosts` is expanded, restricted and renamed
on that same certificate, then `tls.crt` gains an intermediate. Each cell is the number of
fresh `openssl s_client -servername` handshakes, out of 8, that got our leaf, and the
length of the chain served on the last one; any other answer is Sōzu's default
certificate.

Controller with the chain comparison:

```
== initial (tls hosts: a.example.com)
   a.example.com: 8/8 chain=1
   b.example.com: 0/8 chain=1
   c.example.com: 0/8 chain=1
== expand (tls hosts: a.example.com b.example.com)
   a.example.com: 8/8 chain=1
   b.example.com: 8/8 chain=1
   c.example.com: 0/8 chain=1
== restrict (tls hosts: b.example.com)
   a.example.com: 0/8 chain=1
   b.example.com: 8/8 chain=1
   c.example.com: 0/8 chain=1
== rename (tls hosts: c.example.com)
   a.example.com: 0/8 chain=1
   b.example.com: 0/8 chain=1
   c.example.com: 8/8 chain=1
== chain: add an intermediate to tls.crt (same leaf)
   c.example.com: 8/8 chain=2
== controller warnings/errors since start:
== sozu errors since start:
```

The same run with the 2.3.2 bump alone (names already apply in place, the chain does not):

```
== initial (tls hosts: a.example.com)
   a.example.com: 8/8 chain=1
   b.example.com: 0/8 chain=1
   c.example.com: 0/8 chain=1
== expand (tls hosts: a.example.com b.example.com)
   a.example.com: 8/8 chain=1
   b.example.com: 8/8 chain=1
   c.example.com: 0/8 chain=1
== restrict (tls hosts: b.example.com)
   a.example.com: 0/8 chain=1
   b.example.com: 8/8 chain=1
   c.example.com: 0/8 chain=1
== rename (tls hosts: c.example.com)
   a.example.com: 0/8 chain=1
   b.example.com: 0/8 chain=1
   c.example.com: 8/8 chain=1
== chain: add an intermediate to tls.crt (same leaf)
   c.example.com: 8/8 chain=1
== controller warnings/errors since start:
== sozu errors since start:
```

---

## Known limitations

- Installing the Gateway API CRDs under a running controller takes effect on the next resync tick
  (`SOZU_GW_RESYNC_SECS`, 60 s by default), not immediately: the controller re-probes, then exits so
  the restarted process can wire the watches. With `SOZU_GW_RESYNC_SECS=0` there is no re-probe, and
  the Deployment has to be restarted by hand.

## Sōzu 2.3.6 upgrade validation (2026-11-23)

A fresh cluster: two amd64 worker nodes, Kubernetes **v1.37.2**, a provider LoadBalancer. The
controller image was built with the repository's Dockerfile and deployed by digest; the Sōzu
images are the published `clevercloud/sozu:2.3.2` (`sha256:273fc588…`) and `:2.3.6`
(`sha256:27a14a59…`), unmodified.

| Check | Result |
| ----- | ------ |
| `scripts/e2e.sh` on 2.3.6 (Ingress, TLS, path types, opt-out redirect, rotation, Service switch, deletion) | all 32 assertions pass |
| `scripts/e2e-gateway.sh` on 2.3.6 | passes on a warm cluster; the cold first run hit the known CRD race (the suite probed at 09:40:54, the controller's resync noticed the new CRDs and restarted into Gateway mode at 09:40:55) |
| `scripts/e2e-l4-routes.sh` on 2.3.6 | all assertions pass, re-pointing included, no reconcile failure |
| Rolling upgrade, two replicas, master on 2.3.2 → this controller on 2.3.6 | **1,991 requests** over 137 s, all **200**, no transport error; **1,115** of them from the start of the upgrade to 60 s after the rollout, the old Pods' drain included; p99 12.6 ms against 12.9 ms before |
| Gateway API conformance, 2.3.6 then 2.3.2 as the control | every verdict the same but one route collision the builder decides, timing-dependent ([analysis](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-11-23.md)) |
| The repository's regression probes, against local containers | the same answers as on 2.3.2 but for `Host` edits and `rewrite_host`, which now reach the backend as one `Host`; the 2.3.4 `REGEX_PATH` rule and h2c prior knowledge, measured on their own, behave as upstream documents ([records](probes/README.md#records)) |
| Hostname IDNA verdicts | Unicode 18 data: each version accepts names the other refuses ([record](probes/idna-hostnames_sozu-2.3.2-vs-2.3.6_2026-11-23.txt)) |

The continuous probe ran in a Pod in the cluster, `curl` 8.10.1 against the gateway Service's
ClusterIP with an Ingress host, a new connection per request, a 50 ms pause and a 5 s timeout; its
clock has one-second resolution. The upgrade was one `helm upgrade` changing only the two images.
This is one measured upgrade window, not a throughput benchmark.

## Sozu 2.2.1 upgrade validation (2026-09-10)

The dedicated `sozu-gateway-upgrade` cluster had three amd64 nodes, Kubernetes
**v1.36.3**, Cilium and Gateway API **v1.6.1** standard CRDs. Two gateway replicas
were upgraded from `clevercloud/sozu:2.2.0` to `clevercloud/sozu:2.2.1`, with the
same controller built from revision `c8c0226` before and after. The running
binary reported `sozu 2.2.1`; both Pods became `2/2` Ready.

| Check | Result |
| ----- | ------ |
| Fresh HTTP connections during the rolling upgrade | **3,133 requests** over **180.02 s**, all **200**, no transport errors |
| Ingress with TLS | HTTP **301** to HTTPS, HTTPS **200**, certificate CN `app.example.com`, **404** after hot route removal |
| Gateway API header filters and redirect | Request/response header injection passed; backend-less HTTPS redirect returned **301** with the expected Location |
| TCP and UDP echo | Passed with independent in-cluster probes; the original L4 suite's TCP probe half-closed before receiving its reply, also reproduced on 2.2.0 |
| Existing header plus Gateway `set` | Still appends: the backend received both `X-Env: staging` and `X-Env: prod` |

The continuous HTTP probe targeted the gateway Service from inside the cluster,
using a separate Ingress, a new connection per request, a 50 ms pause and a 5 s
timeout. It covered the image upgrade and the later L4 exposure rollout. This
is one measured upgrade window, not a throughput benchmark.

Docker was unavailable. The release controller binary was packaged with `crane`
on Ubuntu 24.04 (it requires GLIBC 2.39), with public CA certificates and uid/gid
1000, then distributed by digest through `ttl.sh` with a 24-hour tag. The Sōzu
image was unmodified. This run does **not** validate the shipped Debian bookworm
Dockerfile. HTTP/TLS suite probes used pod port-forwarding; the external
LoadBalancer addresses were unreachable from the workspace. This upgrade
check did not rerun full Gateway API conformance; the subsequent
[2026-09-10 campaign](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-09-10.md)
records that separate measurement from an in-cluster runner.


## Gateway API conformance fixes (2026-09-10)

The [separate controller-fixes campaign](conformance/gateway-http-tcp-udp_crd-v1.6.2_2026-09-10_after-fixes.md)
records the combined candidate from PRs #62–#77 against the same 57 official
v1.6.2 tests: **53 PASS / 4 FAIL**, compared with **31 PASS / 26 FAIL** at baseline.
HTTP records 34/37 core and 2/3 extended; TCP records 19/19 and UDP 20/20.
The four remaining HTTP failures exercise unsupported header predicates.

The tested integration included the workarounds from #66, #67, #74 and #75,
which were subsequently closed in favor of native Sōzu work, and the unmerged
wildcard workaround in #69. **53/57 is a historical experimental result, not
the conformance of the current default branch.** The report links an archive of complete original logs,
intermediate failures, UDP startup retries, the listener-rejection test that
returns without behavioral assertions, and manual availability measurements.
It also records restoration of the original deployment and its remaining UDP
smoke failures. Profile totals alone do not establish overall conformance.
