# Gateway API conformance, 2026-12-01: the v1.7.0 suite with every tested feature declared

The official Gateway API **v1.7.0** suite (upstream `e26d183d`) ran against master `7edc47b` and
`clevercloud/sozu:2.3.7` with all five Gateway profiles (HTTP, TLS, GRPC, TCP, UDP) and **every
non-mesh extended feature that has a test declared**, so that unsupported features run and fail
instead of being skipped. Those are 43 features; the four without a v1.7.0 test
(`ClusterTrustBundle`, `GatewayAddressRoutability`, `GatewayAddressRoutabilityCluster`,
`GatewayListenerFilters`) were not declared and appear in the reports as unsupported, which
changes no score. Two focused runs the same afternoon settled what the first could not: one with
the runner's permissions fixed and cleartext HTTP/2 on, one with a provisioned instance per
Gateway.

This is an **exploratory map of what works, not a report that could be submitted upstream**:
every profile's result is `failure`, the extended scores count what passes rather than what is
claimed, the implementation version is a commit, and the Helm values add listener ports the chart
does not expose by default. These are measurements of this implementation and deployment, not a
certification.

## Scores (campaign 1)

| Profile | Core | Extended, every tested feature declared | Result |
| --- | --- | --- | --- |
| GATEWAY-HTTP | **23 / 40** | 13 / 64 | `failure` |
| GATEWAY-TLS | 12 / 21 | 3 / 18 | `failure` |
| GATEWAY-GRPC | 11 / 17 | 2 / 13 | `failure` |
| GATEWAY-TCP | **18 / 20** | 2 / 11 | `failure` |
| GATEWAY-UDP | **18 / 21** | 2 / 11 | `failure` |

147 of the 170 registered tests ran (the 23 mesh tests are out of scope): **52 passed, 95 failed**,
none of the selected ones skipped. The profiles share tests, so their denominators must not be
summed: across them there are 71 distinct core tests (38 pass) and 73 distinct extended tests (14
pass); three more tests belong to no profile and fail (`HTTPRouteDisallowedKind`,
`GRPCRouteNamedRule`, `GRPCRouteRequestHeaderModifier`).

Read these scores with four facts in mind:

- `GatewayPreserveForeignConditions` is core in all five profiles and fails in each. Here it failed
  on the runner's own missing permission; with that fixed (campaign 2a) it fails on a controller
  defect instead, so it costs every profile one core test either way.
- No TLS or GRPC pass exercises a TLSRoute or a GRPCRoute, neither of which is implemented: all
  eleven GRPC core passes, and eleven of the twelve TLS ones, are Gateway and GatewayClass tests
  the HTTP profile shares, and so are the extended passes, `GatewayInvalidParametersRef` and
  `GatewayOptionalAddressValue`, but for one TLS test (below).
- Two TLS passes are vacuous: `TLSRouteListenerTerminateNotSupported` (core) and
  `TLSRouteListenerMixedTerminationNotSupported` (extended) return without asserting anything when
  `TLSRouteModeTerminate` and `TLSRouteModeMixed` are declared (upstream
  `conformance/tests/tlsroute-listener-terminate-not-supported.go:44-46`,
  `tlsroute-listener-mixed-termination-not-supported.go:45-48`).
- Declaring every tested feature makes the extended column a measurement of what works. It is not
  comparable with the earlier rows, which declare three features, and none of it is published in
  `GatewayClass.status.supportedFeatures`, which stays empty.

## Campaign 2: focused runs

Both runs reuse campaign 1's image, suite and feature list, with the runner's permissions fixed and
`sozu.h2cPriorKnowledge: true`. A focused report lists every unselected test as skipped: its
statistics are not profile scores.

**2a: shared data plane, 4 tests** (16:38:37 to 16:42:27 UTC).

| Test | Verdict | Reading |
| --- | --- | --- |
| `HTTPRoutePreserveForeignStatus` | PASS | the foreign `status.parents[]` entry survives the controller's writes; campaign 1's failure was the runner's |
| `HTTPRouteBackendProtocolH2C` | PASS | end-to-end h2c once the HTTP listener accepts prior knowledge; without it Sōzu answers the preface `400` and the test fails, as in campaign 1 |
| `GatewayPreserveForeignConditions` | FAIL | "the `conformance.gateway.networking.k8s.io/StaleCondition` condition was removed": the controller's Gateway status write, a JSON merge patch, replaces the whole `conditions` list (read in `crates/controller/src/status.rs`) |
| `GatewayInfrastructureMetadata` | FAIL | with the runner's 403 gone, the real failure shows: no ServiceAccount, Pod or Service carries the `gateway-name` label, and the shared mode creates nothing per Gateway |

**2b: provisioned instances, 10 tests** (16:43:09 to 16:57:44 UTC): `gatewayProvisioning.enabled`
with `gatewayProvisioning.service.type: ClusterIP`, so each Gateway gets its own controller + Sōzu
instance and address. ClusterIP was required: with the inherited `LoadBalancer` type the provider
refused a second load balancer. The main release Service stayed a `LoadBalancer`.

| Test | Verdict | Reading |
| --- | --- | --- |
| `HTTPRouteMultipleGateways` | PASS | it cannot pass reliably on one shared address (below), and passes once each Gateway has its own |
| `HTTPRouteSimpleSameNamespace`, `HTTPRouteHTTPSListener`, `TCPRouteParentRefPortAndSectionName`, `UDPRoute`, `GatewayOptionalAddressValue` | PASS | HTTP, HTTPS, TCP and UDP work through provisioned instances (`UDPRoute` took 73 s against 2 s shared: instance startup) |
| `GatewayNameMaximumLength` | FAIL | provisioned mode only, and core in every profile: the Gateway with a 253-character name never becomes ready. Read in the code, not measured: the instance's Gateway scope must be DNS labels of at most 63 characters (`crates/controller/src/scope.rs`) |
| `GatewayInfrastructureMetadata` | FAIL | instances live in the release namespace and carry `sozu.io/gateway-uid`, not the `gateway-name` label |
| `GatewayHTTPListenerIsolation` | FAIL | the same eight subtests as in shared mode: the cause is inside one Gateway, not the shared data plane |
| `HTTPRouteMultipleRoutesAttachmentSameHostnameIntersection` | FAIL | subtests 1 and 3–6 fail as in shared mode; subtest 2 passes in both |

The provisioned mode therefore gains `HTTPRouteMultipleGateways` (HTTP core) and loses
`GatewayNameMaximumLength` (core in all five profiles).

## Compared with 2026-11-27

The baseline is the last v1.6.2 campaign, recorded here for the first time
([report](gateway-http-tcp-udp_crd-v1.6.2_2026-11-27.yaml)): the same controller revision and the
same Sōzu 2.3.7 image (`sha256:662aaaa1…`), the repository's runner and values unchanged (three
extended features declared), on another cluster (Kubernetes v1.37.3, 2026-11-27T16:08:37Z to
16:43:44Z). It scored GATEWAY-HTTP **23 / 37** core and 2 / 3 extended, TCP 17 / 19 and UDP
19 / 20 — the failed set of the 2026-11-23 Sōzu 2.3.2 run.

- **HTTP core, 23 / 37 to 23 / 40.** The 14 failures reproduce on the same subtests for the same
  reasons. v1.7.0 adds four core tests: `GatewayNameMaximumLength` passes,
  `GatewayPreserveForeignConditions` and `HTTPRoutePreserveForeignStatus` fail (the runner, then a
  controller defect for the first; the runner alone for the second), and `HTTPRouteRuleOrder` fails
  (its invalid rule is dropped and the identical rule after it answers `200` where a `500` is
  required). `GatewayInvalidParametersRef` moved from core to extended, behind the
  `GatewayInfrastructure` feature, and passes there.
- **TCP core, 17 / 19 to 18 / 20.** `TCPRouteInvalidNonTCPListener` passes: the values add an
  HTTP entry on port 5300, so its Gateway is accepted — a deployment change, not a code one.
  `GatewayPreserveForeignConditions` is new and fails; `TCPRouteWeightedRouting` still fails.
- **UDP core, 19 / 20 to 18 / 21.** `UDPRouteNotAllowedByListeners` fails because TLSRoute is
  declared: the test then really runs, and its `TLS` listener on 443 never becomes Programmed.
  Without TLSRoute declared it returns without asserting, as on v1.6.2.
  `GatewayPreserveForeignConditions` is new; `UDPRouteWeightedRouting` still fails.
- **The three extended features of earlier rows.** `HTTPRouteResponseHeaderModifier` and
  `HTTPRouteRedirectScheme` still pass; `HTTPRouteMethodMatching` still fails on its fourth case.
- `HTTPRouteMultipleGateways` fails in both shared runs. On 2026-12-01 its two routes were created
  within the same second (14:13:32.250 and .405 UTC), so the builder's age arbitration fell back to
  `namespace/name` and the other route read `RouteCollision`. On one address its two subtests send
  identical requests that need two answers, so it cannot pass reliably there: a pass comes only
  through timing, as on 2026-11-23 with Sōzu 2.3.6, when `/` was served from one backend and then
  the other while the two subtests, run in parallel, each waited for an eventually consistent
  answer.

## First recorded passes

These tests had never been selected, for want of a declared feature or an exposed port. A first
pass is the first recorded one, not a fixed regression.

| Test | Why it passes |
| --- | --- |
| `GatewayWithAttachedRoutesWithPort8080`, `HTTPRouteListenerPortMatching` | the values' HTTP entries on 8080 and 8090 |
| `GatewayOptionalAddressValue` | a side effect: `spec.addresses` is ignored and the shared address published |
| `GatewayNameMaximumLength` | new in v1.7.0, shared mode |
| `HTTPRouteRedirectPort` | redirect `port` target (`rewrite_port`) |
| `HTTPRouteRewriteHost` | `URLRewrite.hostname` (Sōzu ≥ 2.3.4 sends one `Host`) |
| `HTTPRouteNamedRule` | `rules[].name` is ignored without harm |
| `HTTPRouteInvalidParentRefNotMatchingListenerPort`, `HTTPRouteInvalidParentRefSectionNameNotMatchingPort` | status only |
| `HTTPRouteBackendProtocolWebSocket` | three `101` upgrades in Sōzu's access log |
| `HTTPRouteRetryConnectionError` | Sōzu's own failover on a refused connect; the route's `retry` is not read |
| `HTTPRoutePreserveForeignStatus`, `HTTPRouteBackendProtocolH2C` | campaign 2a only |

`GatewaySecretMissingReferenceGrant` also passes its new missing-Secret case.

Every v1.7.0 test of these features passed in campaign 1: `HTTPRouteResponseHeaderModification`,
`HTTPRouteSchemeRedirect`, `HTTPRouteHostRewrite`, `HTTPRouteNamedRouteRule`,
`HTTPRouteParentRefPort`, `HTTPRouteBackendProtocolWebSocket`, `HTTPRouteRetryConnectionError`,
`GatewayAddressEmpty`, and `HTTPRouteDestinationPortMatching`, an experimental-channel feature. Not
`GatewayPort8080` nor `HTTPRoutePortRedirect`: `HTTPRouteRedirectPortAndScheme` fails its case with
neither scheme nor port on the 8080 listener, whose `Location` gets no port. A feature that passes
here is not thereby claimed: `HTTPRouteRetryConnectionError` passes although `retry` is not read, and
`GatewayAddressEmpty` by a side effect.

## What failed, and why

Causes come from the suite log, the controller's log and Sōzu's access and audit logs, read
test by test, and from the code where a test stops before the behaviour it targets.

| Cause | Tests | Mechanism |
| --- | --- | --- |
| No native HTTP `500` ([#78](https://github.com/CleverCloud/sozu-gateway/issues/78)) | 8 HTTP core: `HTTPRouteInvalidBackendRefUnknownKind`, `HTTPRouteInvalidCrossNamespaceBackendRef`, `HTTPRouteInvalidNonExistentBackendRef`, `HTTPRouteInvalidReferenceGrant`, `HTTPRoutePartiallyInvalidViaInvalidReferenceGrant`, `HTTPRouteReferenceGrant`, `HTTPRouteRuleOrder`, `HTTPRouteNoBackendRefs` | the builder drops the match of an invalid `backendRef`, so the request gets `404` or a broader or later rule answers `200`; Sōzu 2.3.7 cannot answer `500`. Their status cases pass. `HTTPRouteNoBackendRefs` fails first on a controller status defect: an omitted `backendRefs` reads `ResolvedRefs: False` / `BackendNotFound` for a Service `"<none>"` (the [2026-11-23 record](gateway-http-tcp-udp_crd-v1.6.2_2026-11-23.md) attributes it to #78 alone) |
| Route precedence left to Sōzu's insertion order ([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)) | 3 HTTP core: `HTTPRouteMatching`, `HTTPRoutePathMatchOrder`, `HTTPRouteHeaderMatching`; extended `HTTPRouteMethodMatching` (case 4), `HTTPRouteQueryParamMatching` (case 18), `HTTPRouteMultipleRoutesAttachmentSameHostnameIntersection` (case 3) | hostname-less routes are first-match in the order added, and the builder refuses header matches Sōzu can only order by insertion (`HeaderMatchOverlap`, `HeaderMatchOutranksRoute`) |
| One-label wildcards | 2 HTTP core: `HTTPRouteHostnameIntersection` (case 8 is the builder's one-label coverage, case 20 Sōzu's, [#82](https://github.com/CleverCloud/sozu-gateway/issues/82)), `HTTPRouteListenerHostnameMatching` (cases 4, 5); extended `HTTPRouteMultipleRoutesAttachmentSameHostnameIntersection` (cases 4–6) | `foo.bar.wildcard.io` under `*.wildcard.io` is dropped by the builder and never reaches Sōzu; two wildcards of different depth intersect to nothing (`NoMatchingListenerHostname`) |
| Weighted backends refused | `HTTPRouteWeight` (HTTP core), `TCPRouteWeightedRouting` (TCP core), `UDPRouteWeightedRouting` (UDP core); extended `HTTPRouteRequestHeaderModifierBackendWeights` | the builder refuses more than one `backendRef` on every route kind; for HTTP, Sōzu also picks a backend per connection, not per request ([#79](https://github.com/CleverCloud/sozu-gateway/issues/79)). `HTTPRouteRequestHeaderModifierBackendWeights` would also need a header edit per picked backend, where Sōzu edits headers per frontend, before it picks one |
| One address for every Gateway | `HTTPRouteMultipleGateways` (HTTP core) | identical requests to one socket must get two answers; passes with provisioned instances (2b) |
| Controller status defect | `GatewayPreserveForeignConditions` (core, all profiles) | the Gateway status write drops conditions set by another controller (2a) |
| Kinds not implemented | TLSRoute: 8 TLS core and its extended tests; GRPCRoute: 5 GRPC core and its extended tests; ListenerSet: 13 extended; BackendTLSPolicy: 9 extended; `HTTPRouteDisallowedKind`, and `UDPRouteNotAllowedByListeners` once TLSRoute is declared | a `TLS` listener is refused (`UnsupportedProtocol`, the Gateway `ListenersNotValid`) and the suite's readiness gate waits out its 300 s; a GRPCRoute gets no status, no Event and no log line; nothing watches ListenerSet or BackendTLSPolicy, and a backend with `appProtocol: HTTPS` is sent cleartext |
| Gateway `spec.tls` served without it | 6 extended: `GatewayFrontendClientCertificateValidation`, `…InsecureFallback`, `GatewayFrontendInvalidDefaultClientCertificateValidation`, `GatewayInvalidFrontendClientCertificateValidation`, `GatewayInvalidTLSBackendConfiguration`, `GatewayTLSBackendClientCertificate` | only `GatewaySpecUnsupported` is reported; conditions stay `True` and the listener serves every client unauthenticated. `InsecureFallback` would also need Sōzu to request a client certificate without requiring it: its `OPTIONAL` mode aborts the handshake on an untrusted one |
| Other features Sōzu lacks | `HTTPRoute303Redirect`, `HTTPRoute307Redirect`, `HTTPRouteCORS` (refused, `Accepted: False`); the three mirror tests, `HTTPRouteQueryParamMatching`, the two timeout tests, `HTTPRouteRetry` and the two retry-with-timeout tests (reported, or for `retry` ignored); `HTTPRouteHTTPSListenerDetectMisdirectedRequests`; TLS termination on TCP and mixed termination on one port | `HTTPRouteRetry` fails exactly its five "succeeds after N retries" cases of 15: `retry` is dropped unread and the route stays `Accepted`. The misdirected-request test gets no `421` because the shared certificate entry's names include a bare `*` |
| Controller-only gaps | `HTTPRoute308Redirect`, `HTTPRouteRedirectPortAndScheme` (one case of 15), `HTTPRouteBackendRequestHeaderModifier`, `HTTPRouteBackendURLRewrite`, `HTTPRouteRedirectPath`, `HTTPRouteRewritePath` (`ReplacePrefixMatch`), `GatewayHTTPListenerIsolation` (8 cases), `GatewayInfrastructureMetadata`, `HTTPRouteMultipleRoutesAttachmentSameHostnameIntersection` (case 1) | `HTTPRoute308Redirect` sets only a status code, and the builder refuses a redirect that changes nothing (`Accepted: False`). `HTTPRouteRedirectPath` is refused whole, so its `ReplaceFullPath` cases never run. Listener isolation fails inside one Gateway: a less specific listener is given the names of a more specific one, and Sōzu falls back from an exact host to a wildcard and the hostname-less routes. Contested route keys are settled by age, not by the original hostname's specificity, so an older `*.example.com` route keeps `abc.example.com` from a newer route naming it exactly |
| Harness and configuration | campaign 1: `GatewayPreserveForeignConditions` (five times), `HTTPRoutePreserveForeignStatus`, `GatewayInfrastructureMetadata` (403 to the runner); `GatewayStaticAddresses` (no address pool given); `HTTPRouteBackendProtocolH2C` (prior knowledge off) | the repository runner's ClusterRole grants neither `*/status` writes nor `serviceaccounts` reads; `BackendTLSPolicyPreserveForeignStatus` has the same latent problem. `GatewayStaticAddresses` would fail anyway: `spec.addresses` is not read |

Once the runner is fixed, 16 HTTP core failures remain, of which 13 need Sōzu (#78, #80, #82) or
a workaround the project declined: the combined candidate of 2026-09-10, whose workarounds were
since closed, reached 34/37 HTTP core on the v1.6.2 suite and Sōzu 2.2.1
([after-fixes record](gateway-http-tcp-udp_crd-v1.6.2_2026-09-10_after-fixes.md)). In GATEWAY-TCP
and GATEWAY-UDP, the harness and the values aside, what fails is the status defect and the
weighted `backendRefs`, and `UDPRouteNotAllowedByListeners` only because TLSRoute was declared.

The controller decoded every v1.7.0 object: one start at 12:46:58 UTC, no restart, no decode error,
64 status writes answered `NotFound` for objects the suite had already deleted. The only new
standard field among the kinds it watches is HTTPRoute `rules[].retry`, which it drops unread
(above).

## Configuration and harness

- **Cluster.** A managed test cluster: Kubernetes v1.36.7, four nodes, Cilium.
  Gateway API **v1.7.0** standard-channel CRDs, with the bundle's safe-upgrades
  ValidatingAdmissionPolicy.
- **Images.** Controller built from `7edc47b` and pushed through a temporary registry inside the
  cluster, `ttl.sh` being unavailable (`sha256:67971440…`, recorded by campaign 2's metadata);
  `clevercloud/sozu:2.3.7` (`sha256:662aaaa1…`), unmodified.
- **Runner.** The repository's [conformance runner](../../tests/conformance/README.md) at `7edc47b`,
  copied with three changes: pinned to v1.7.0 (`e26d183dbbc1bb782b78addbd26faba03955c152`); five
  profiles, with TLSRoute and GRPCRoute among the core features; the 43 non-mesh extended
  features that have a test passed to `--supported-features`. The test timeout went from 150 to
  600 minutes. The wrapper compiled unchanged against v1.7.0, built with Go 1.27.4 (v1.7.0
  declares `go 1.27.0`) into image `sha256:ca26647e…`. QPS/Burst 100/200, tests serial,
  unmodified fixtures and assertions.
- **Campaign 2 runner.** The same copy, with the runner's ClusterRole also granting `serviceaccounts`
  and `get`/`update`/`patch` on the `/status` of nine kinds, the suite's output written to a file in
  its Pod, and `--selected-tests`.
- **Helm values.** The repository's [conformance values](../../tests/conformance/values.yaml)
  (`replicaCount: 1`, `rbac.allowStatusWrites: true`, a `LoadBalancer` Service, shared mode) plus
  six `exposure` entries for the listener ports the v1.7.0 suite uses, each on its own bind: HTTP
  5300→15300, 8080→18080, 8090→18090 and HTTPS 6443→16443, 7443→17443, 8443→18443. The TCP
  9300–9321 and UDP 5300–5312 entries are unchanged. `sozu.h2cPriorKnowledge` was off in
  campaign 1 (the chart default) and on in campaign 2; 2b also set `gatewayProvisioning`.
- **Timeline.** Campaign 1 ran from 12:48 to 16:37 UTC (the suite reports 13,748 s). The local
  session driving it was lost at about 15:18 UTC, and with it the local copy of the log up to that
  point and the runner's metadata; the suite kept running in its Pod but blocked on its full output
  pipe until 15:32, when draining the pipe in the Pod recovered the rest, every final verdict line
  included. The pause fell inside TLSRoute tests that fail on their refused listener anyway. The
  report itself is the suite's own file, untouched.
- **Exit status.** All three runs completed and exited 1 on selected failures. In 2a and 2b the
  suite's own cleanup timed out deleting `gateway-conformance-infra`; the harness's cleanup completed,
  and no verdict depends on it.

## Limits

- Not submittable. Upstream accepts a report only when every profile is `success` or `partial`
  (v1.7.0 `conformance/reports/README.md:125-138`), and `partial` means skipped tests or unexpected
  setup steps, never a failed test: every profile here is `failure`. The version is a commit, the
  features are declared by hand rather than read from `GatewayClass.status.supportedFeatures`, and
  the `exposure` entries and h2c are values outside the chart defaults.
- The extended scores, and campaign 1 as a whole, are not comparable with the three-feature rows of
  the run log; the core scores are, with the denominator changes above.
- Provisioned mode was measured on ten tests only; a full campaign in that mode was not run.
- The subtest numbers above come from the suite's log, which this record does not retain; the
  reports carry test-level verdicts only.

## Reports

Unaltered upstream reports:
[campaign 1, every tested feature](gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_all-features.yaml)
(SHA-256 `874b788ee4514e41a6db8b11ce9918d5a5c6431ad411b847294728ac9e058027`),
[campaign 2a, shared, focused](gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_focused-shared-h2c.yaml)
(SHA-256 `5257f906d715692550680b579fee38104bfcf737f2ccb4368a9fb639572a2e90`),
[campaign 2b, provisioned, focused](gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01_focused-provisioned-h2c.yaml)
(SHA-256 `4a152b411fcc10f08d7041e9cc6b2a44ea9a31ad4f63139a83be347e91e66c26`), and the
[2026-11-27 v1.6.2 baseline](gateway-http-tcp-udp_crd-v1.6.2_2026-11-27.yaml)
(SHA-256 `52f0cef96ffca6763eb41c8c7627a7d6968f52e0505afc922383245e9baab20f`).
