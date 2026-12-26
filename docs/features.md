# Feature support

What the controller does and does not do today (Phase 1 Ingress + TLS, Phase 2 Gateway
API, Phase 3 HTTPRoute filters). It distinguishes what Sōzu
**fundamentally cannot do** from what is simply **not wired up yet**, so a hard constraint is never
mistaken for a roadmap item.

Legend: ✅ supported · 🟡 planned · ❌ not supported.

| Area | Feature | Status | Notes |
| ---- | ------- | :----: | ----- |
| Ingress | IngressClass selection (`spec.ingressClassName`) | ✅ | |
| Ingress | Legacy `kubernetes.io/ingress.class` annotation | ✅ | |
| Ingress | Default IngressClass (`is-default-class`) | ✅ | reconciles class-less Ingresses |
| Ingress | Host match — exact | ✅ | the `Host` header is matched case-insensitively (Sōzu ≥ 2.3.0; a trailing-dot `Host` matches no host). A request whose path or method no rule of the exact host matches falls through to a covering `*.` wildcard host, then to the hostname-less catch-all. A host Sōzu cannot parse (it fails IDNA/UTS #46 processing, e.g. `xn--a.example.com`, although the apiserver accepts it) is reported (`InvalidHostname`) and its rule skipped |
| Ingress | Host match — wildcard (`*.example.com`) | ✅ | exactly one extra label ([#82](https://github.com/CleverCloud/sozu-gateway/issues/82)); also serves an exact host's path/method misses (Sōzu ≥ 2.3.0), then falls through to the hostname-less catch-all |
| Ingress | `pathType: Prefix` | ✅ | element-boundary (`/foo` covers `/foo`, `/foo/bar` and `/foo?q=1`, never `/foobar`): compiled to an anchored regex, matched against the path without its query (Sōzu ≥ 2.3.4's `REGEX_PATH`, the same requests); the root `/` is Sōzu's own prefix rule. A literal `?` in the path keeps Sōzu's `REGEX`, against the target with its query. Overlapping paths of one host that go to different Services can be [served by the wrong one](#overlapping-paths-on-one-host) ([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)), and paths are matched [as received](#paths-are-matched-as-received) |
| Ingress | `pathType: Exact` | ✅ | compiled to an anchored whole-path regex, matched against the path without its query (`REGEX_PATH`; Sōzu's `Equals` misses `/get?x=1` and cannot be removed once added); a literal `?` in the path keeps `REGEX`, as for `Prefix`. A `Prefix` covering the same path for another Service can [take its requests](#overlapping-paths-on-one-host) ([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)) |
| Ingress | `pathType: ImplementationSpecific` | ✅ | mapped to a Sōzu regex (`REGEX`), verbatim — Sōzu ≥ 2.3.0 anchors it at both ends (`\A(?:…)\z`) against the whole request target, query string included, so a substring or suffix pattern no longer matches: write a full-span pattern; the apiserver requires the path to start with `/`, which `/{0}^/api(?:[/?](?-u:.*))?$` satisfies while still anchoring the start; a pattern Sōzu cannot compile, bare or anchored, is reported (`InvalidPathRegex`) and that path is skipped |
| Ingress | Multiple Ingresses / hosts / paths | ✅ | de-duplicated by the key Sōzu stores a route under (`address;host;rule[;method]`, so a regex `/x;GET` and `/x` + `GET` contest one key, and so do a `REGEX` and a `REGEX_PATH` rule of one pattern, which Sōzu holds apart); a contested key is won by the oldest claimant (`creationTimestamp`, then `namespace/name`), Ingress and HTTPRoute alike, and the loser is reported with `RouteCollision` |
| Ingress | Rule without a host (catch-all) | ✅ | one plain-HTTP `*` frontend (Sōzu `DomainRule::Any`), emitted in `POST` position so it never shadows a specific-host route. No HTTPS frontend: a `*` is not covered by any certificate, so the host stays plain HTTP. Among hostless paths Sōzu takes the **first rule added** that matches, not the most specific, and a re-forked worker re-adds them in key order, so overlapping hostless paths (`/` and `/api`) can route to the wrong one (pre-existing, [#80](https://github.com/CleverCloud/sozu-gateway/issues/80)) |
| Ingress | `spec.defaultBackend` | ❌ | not routed; reported as a `DefaultBackendUnsupported` problem |
| Ingress | `backend.resource` (non-Service backend) | ❌ | only Service backends |
| TLS | Termination from a `Secret` (`tls.crt`/`tls.key`) | ✅ | `type: kubernetes.io/tls` Secrets only (the controller watches nothing else); works with cert-manager-issued Secrets. Each TLS entry must list `hosts` — a hostless entry is reported (`TlsEntryWithoutHosts`) and skipped. A `tls.key` that does not load (PKCS#8/PKCS#1/SEC1; RSA, ECDSA P-256/P-384, Ed25519) is reported (`InvalidCertificate`) and the Secret is skipped. So is a pair Sōzu 2.3.6 refuses: a leaf rustls-webpki cannot parse as an end-entity certificate (e.g. X509v1, an unknown critical extension, over 64 KiB), or whose public key is not byte-for-byte the one derived from `tls.key` (a mismatched key, a compressed EC point). Its hosts then get no HTTPS frontend and no HTTP→HTTPS redirect; plain HTTP keeps routing |
| TLS | SNI host selection | ✅ | handled by Sōzu |
| TLS | One certificate owner per SNI name | ✅ | when objects at one HTTPS listener name the same host with different certificates (Ingress `tls[].hosts`, Gateway listener `hostname` or inferred names), the oldest claimant's certificate keeps it, whichever expires last. Age is the claiming object's (`creationTimestamp`, then `namespace/name`, as for route keys), not the claim's: adding a host to an older object wins it. The name is dropped from the others' certificates (one left with no name is not loaded); each certificate that lost names is reported once with `CertificateNameClaimed` (a Warning Event; on a Gateway also in the listener's `Programmed` message). Copies of one certificate are no conflict. Applied live from Sōzu 2.3.2 — see [Upgrading](UPGRADING.md#a-contested-sni-name-is-served-by-its-oldest-claimants-certificate) |
| TLS | Wildcard vs exact certificate names across objects | ❌ | not arbitrated: `*.example.com` and `app.example.com` are different names, and Sōzu serves the exact one, so a newer object's `app.example.com` certificate wins that host over an older `*.example.com` owner |
| TLS | Wildcard certificate | ✅ | |
| TLS | Zero-gap certificate rotation | ✅ | `ReplaceCertificate` |
| TLS | Intermediate chain changes on an unchanged leaf | ✅ | a same-fingerprint `ReplaceCertificate` carrying the new chain, applied in place by Sōzu 2.3.2; Secrets sharing a leaf with different chains serve the one with the most intermediates, whatever order they are read in and whichever of them keeps SNI names |
| TLS | SNI name changes on an unchanged certificate | ✅ | a same-fingerprint `ReplaceCertificate`, applied in place by Sōzu 2.3.2 — no Pod roll ([#81](https://github.com/CleverCloud/sozu-gateway/issues/81)) |
| TLS | Client-certificate validation (mTLS; Gateway `spec.tls.frontend`) | ❌ | not enforced, and the listener is **not served without it**: an HTTPS listener that `default` or the `perPort` entry for its port asks to validate client certificates is refused in either mode — `Accepted: False` / `UnsupportedValue`, `Programmed: False`, a `ClientCertificateValidationUnsupported` Warning Event — so its routes and certificates are not programmed there; the Gateway's other listeners, HTTP ones included, are served as before. `AllowInsecureFallback` is refused too: it requests a client certificate and admits a client whatever it presents, which Sōzu cannot do (its optional client authentication refuses a certificate it cannot verify); the Gateway still reads `InsecureFrontendValidationMode: True`. The refusal reserves nothing on the shared HTTPS listener of its port: the refused listener's hostnames are free, so another object declaring one, however recent, serves it, and so does another object's covering wildcard host or another Gateway's hostname-less HTTPS listener, as when the Gateway is deleted; its certificate, not loaded, no longer covers a name several labels under another HTTPS wildcard listener there that only it was registered for, which that listener's route then reports `HostnameWithoutCertificate`. The CA references never read `ResolvedRefs: True`, on a listener also refused for its port or hostname too: one of another kind than a core `ConfigMap`, or in another namespace without a `ReferenceGrant`, sets `ResolvedRefs: False` / `InvalidCACertificateKind` or `RefNotPermitted`, and when every entry is invalid the listener is refused `NoValidCACertificate`, whatever else refuses it; a ConfigMap sets `ResolvedRefs: False` / `CACertificateRefNotResolved`, since the controller, validating no client certificate, never looks it up or checks its `ca.crt`. Sōzu 2.3 has a client-auth policy per HTTPS listener; the first HTTPS `exposure` entry is shared by every Ingress and Gateway on the instance, while a further, Gateway-only entry is its own listener, so per-port `AllowValidOnly` enforcement there is representable later. See [Upgrading](UPGRADING.md#a-gateway-https-listener-that-asks-for-client-certificates-is-no-longer-served) |
| TLS | TLS to backends (`BackendTLSPolicy`, Gateway `spec.tls.backend`) | ❌ | Sōzu has no TLS towards backends ([sozu#1218](https://github.com/sozu-proxy/sozu/issues/1218)); backends are plain pod IP:port. A `BackendTLSPolicy` therefore **fails closed**: a TCP port of the Service it targets (the port its `sectionName` names, every TCP port without one) that an Ingress, HTTPRoute or GRPCRoute proxies to keeps its routes, and the cluster each reaches it through (the port's own, or a GRPCRoute's `.h2c` cluster of the port) is programmed with no backends, so Sōzu answers its requests `503` itself instead of sending them in cleartext. Such an HTTPRoute or GRPCRoute reads `ResolvedRefs: False` / `UnsupportedProtocol`, and it and an Ingress get a `BackendTlsPolicyUnsupported` Warning Event. A port only TCPRoutes reach is left alone (they forward the client's own TLS); a single-backendRef TCPRoute shares the port's own cluster, so it is closed too, and told, when an Ingress or HTTPRoute (or a GRPCRoute to a `kubernetes.io/h2c` port) reaches the port, and keeps forwarding beside only GRPCRoutes through the `.h2c` cluster; while a weighted TCPRoute or UDPRoute rule forwards through a cluster of its own and keeps forwarding, untold; UDP ports never are. The policy's `status.ancestors` has an entry per Gateway whose routes reach a closed port (a single-backendRef TCPRoute sharing one included): `Accepted: False`, never `True` — `NoValidCACertificate` when no `caCertificateRefs` entry is usable, `Conflicted` for the newer of two policies on one target (`creationTimestamp`, then `namespace/name`), `Invalid` otherwise, `wellKnownCACertificates` included; for a policy that is itself valid, `Invalid` means "cannot be honoured by Sōzu", as its message says — and `ResolvedRefs` `False` / `InvalidKind` for a reference that is not a core ConfigMap, `InvalidCACertificateRef` for a ConfigMap missing or without a parseable PEM `ca.crt` (under `data` or `binaryData`). A target that covers only UDP ports (`Invalid`) or whose `sectionName` names no port (`TargetNotFound`) attaches to nothing and closes nothing, and is reported to every Gateway whose routes reach its Service (a weighted layer-4 rule's through any reference with a positive weight); one covering TCP and UDP ports closes the TCP ones and warns of the others. An Ingress has no Gateway to name in it. Read at `v1` only (Gateway API ≥ v1.4), and watched wherever that CRD is served, even without the rest of the Gateway API, so an Ingress to a targeted port is closed there too. A Gateway `spec.tls.backend` client certificate, which only a BackendTLSPolicy would have presented, is reported (`GatewaySpecUnsupported`) and the Gateway served as before. See [Upgrading](UPGRADING.md#a-backendtlspolicy-closes-the-service-ports-it-targets) |
| TLS | HTTP → HTTPS redirect | ✅ | automatic for TLS-enabled Ingress hosts (301); opt out with `sozu.io/ssl-redirect: "false"` |
| Routing | Backends = pod IPs from EndpointSlice | ✅ | never the Service ClusterIP; `addressType: IPv4`/`IPv6` only — an FQDN slice is reported (`FqdnEndpointsUnsupported`) and ignored. Whoever can write EndpointSlices chooses where the gateway connects: see [who can write EndpointSlices](#who-can-write-endpointslices) |
| Routing | EndpointSlice zone hints, Service `trafficDistribution` | ❌ | not read: every ready pod gets its share, whatever its zone |
| Routing | Multi-port Service (match by port name) | ✅ | an EndpointSlice port is matched to the Service port by name, `""` meaning none; a slice whose only port has no name is also used for a Service port of the same protocol, and one named for another port never is |
| Routing | Backend protocol from the Service port's `appProtocol` (GEP-1911) | ✅ | HTTP routes only (Ingress and HTTPRoute; a GRPCRoute always speaks HTTP/2, see its row). `kubernetes.io/h2c` makes Sōzu speak HTTP/2 with prior knowledge to the pods (`Cluster.http2`), for HTTP/2 and HTTP/1.1 clients alike — clients of a pod that does not speak h2c then get `503` ([measured](probes/h2c-backend_sozu-2.3.2_2026-10-19.txt)); `kubernetes.io/wss` is reported and still sent HTTP/1.1 (next row); every other value, `grpc`, `http2`, `https` and `kubernetes.io/ws` included, keeps HTTP/1.1. A port number the Service exposes over both UDP and TCP resolves to the TCP entry, and each entry is its own cluster. TCPRoute/UDPRoute ignore it. Needs Sōzu 2.3, see [Upgrading](UPGRADING.md#a-service-port-declaring-kubernetesioh2c-gets-http2) |
| Routing | TLS to backends (`appProtocol: kubernetes.io/wss`, `https`) | ❌ | not supported by Sōzu. An HTTPRoute to a `kubernetes.io/wss` port reads `ResolvedRefs: False` / `UnsupportedProtocol`, and it and an Ingress get an `UnsupportedAppProtocol` Warning Event; both are still programmed as before, sending cleartext HTTP/1.1, because dropping the rule's match would let another rule answer it. An empty cluster's `503` is not used either: other invalid HTTPRoute and Ingress `backendRef`s drop their match today (a GRPCRoute's is answered `UNAVAILABLE` from a backend-less cluster, see its row) ([#78](https://github.com/CleverCloud/sozu-gateway/issues/78) tracks an error answer) — unless a `BackendTLSPolicy` targets the port, which closes it (the TLS row above). `https` is neither honoured nor refused |
| Routing | WebSocket to a port declaring `kubernetes.io/h2c` | ❌ | the HTTP/1.1 `Upgrade` does not cross the HTTP/2 backend connection: a pod serving both protocols answers the handshake as a plain `GET`, and the client gets `200` instead of `101`, with no error ([measured](probes/h2c-backend_sozu-2.3.2_2026-10-19.txt)). Serve WebSockets from a port without it |
| Routing | Ready-endpoint filtering | ✅ | excludes not-ready endpoints |
| Routing | Hot reload — no proxy restart | ✅ | see [E2E-RESULTS.md](E2E-RESULTS.md) |
| Routing | Idempotent reconcile + periodic resync | ✅ | |
| Routing | Load-balancing algorithm selection | ✅ | Service annotation `sozu.io/load-balancing` (round-robin/random/least-loaded/power-of-two); `power-of-two` spreads across every backend since Sōzu 2.3.0 (2.2.1 used two of them) |
| Routing | Sticky sessions | ✅ | Service annotation `sozu.io/sticky-sessions: "true"`; the `SOZUBALANCEID` cookie holds an opaque per-backend id. A client is re-pinned when its backend is gone **or** after a single connect timeout to it (Sōzu 2.3: the backend enters back-off) |
| Routing | Per-endpoint weights | 🟡 | set by a weighted `TCPRoute`/`UDPRoute` rule only (each pod carries its `backendRef`'s share, see [L4](#l4-tcpudp)); no standard K8s per-endpoint weight to map from otherwise. Sōzu honours a backend weight under every policy since 2.3.2, a weight of `0` counting as `1` (`random` reads the raw value) |
| Routing | Hostless catch-all (`*`) answering for another object's host | ❌ | not arbitrated: two catch-alls on one path contest one route key and are settled like any other (`RouteCollision`), but a catch-all also serves another object's hostname on every path that object does not route |
| Routing | Request host holding `_` (`Host`, `:authority`) | ❌ | the stock `clevercloud/sozu` image the chart deploys answers it with Sōzu's own `400 Bad Request` before any routing, whatever routes exist, a hostname-less catch-all included, over HTTP/1.1, cleartext HTTP/2 and HTTPS alike (on HTTPS, under Sōzu's default strict SNI binding, a host that differs from the SNI and that the certificate served for that SNI does not name gets the binding's `421` first): its request-host parser admits only ASCII letters, digits, `-` and `.` (then a `:port`), and the build feature that adds `_` (`tolerant-http1-parser`) is off in that image ([measured](probes/host-underscore_sozu-2.3.7_2026-12-03.txt) on 2.3.7; `~` and an IPv6 literal such as `[::1]` likewise, in every build). RFC 3986 allows `_` in a host name (`reg-name`), but an Ingress host and a Gateway API hostname cannot hold one, so only clients sending such a name to a catch-all, hostname-less or wildcard (`*.`) route are refused (a `*.corp.example` route loses `my_svc.corp.example`), e.g. a gRPC client whose `:authority` is a service name, as in the Gateway API conformance suite's GRPCRouteRequestHeaderModifier test (`gateway_api_conformance.echo_basic.grpcecho.GrpcEcho`) |
| Routing | Active health checks (TCP connect) | ✅ | implementation-specific and opt-in: chart `sozu.healthCheck.mode: "tcp"` for every Service, or the `sozu.io/health-check` annotations per Service (below). A TCP check proves the port accepts a connection, not that the application is alive. Each Sōzu worker probes every backend, so the probe rate is about replicas × workers × backends / interval (Sōzu adds up to a fifth of the interval as jitter); a backend speaking another protocol may log every probe (MariaDB: `Aborted connection`). A backend that stops answering is left out of rotation — 6.3 to 9.4 s later at the default timing in the [recorded runs](probes/health-check_sozu-2.3.2_2026-10-19.txt) — and its sticky clients are re-pinned — except when no backend passes normal selection (health or connect back-off): Sōzu then fails open, ignoring health for every backend it is not backing off from, so a down backend can take traffic while a healthy one is backing off. Only on a Service port a programmed Ingress, HTTPRoute, GRPCRoute (its `.h2c` cluster included) or TCPRoute actually routes to: a port whose only route lost its route key or its socket, or routes nothing, gets no probes. A weighted TCPRoute rule probes its pods only when every Service it gives a positive weight resolves to the same check (its annotations or the default), and otherwise runs none and reports `HealthCheckNotApplied`. Never on a UDP cluster: a TCPRoute and a UDPRoute to a port number the Service exposes over both protocols reach two clusters, one per entry, and the TCP one keeps its check; but a Service port entry routed by a UDPRoute and by an Ingress or HTTPRoute (an Ingress naming a UDP entry by name, or either by a number the Service exposes over no TCP) is one cluster, and loses the check with `HealthCheckNotApplied`, a Warning Event on each of those objects and on the UDPRoute. Needs Sōzu ≥ 2.3.0 (`sozu.io/health-check-port` ≥ 2.3.2) |
| Routing | HTTP-mode health checks | 🟡 | Sōzu 2.3 has them (path, accepted statuses); not wired: they overlap kubelet readiness, and a wrong path marks every backend down, which Sōzu answers by failing open to them anyway |
| API gateway | Request/response header edits | ✅ | via HTTPRoute (and GRPCRoute, see its row) `RequestHeaderModifier`/`ResponseHeaderModifier`: `set` replaces, `add` appends, `remove` deletes; empty `set`/`add` values are rejected, and so are values holding an ASCII control character other than a tab (a CR/LF, NUL, DEL), which Sōzu would write raw into the header ([measured](probes/rewrite-redirect_sozu-2.3.6_2026-11-23.txt) for a request edit), every `set`, `add` or `remove` of a header that frames the message or governs the connection — `Content-Length`, `Transfer-Encoding`, `Trailer`, `Connection`, `Keep-Alive`, `Proxy-Connection`, `TE`, `Upgrade`, in any case — which Sōzu writes as given while it frames the body as it received it, desynchronising the connection ([measured](probes/framing-headers_sozu-2.3.7_2026-12-03.txt)), and a request `set` or `add` of `Expect`, refused fail-closed (a backend answering an unrequested `100-continue` before reading the body Sōzu already forwarded would read it as the next request; not measured): the rule is dropped (`UnsupportedValue`, see [route status](#route-status)), unprogrammed, its requests left to whatever else matches them. `remove: [Expect]` stays programmed, and a `remove` name that is not an RFC 9110 token too, since Sōzu never writes it; a `set` or `add` name must be one, as the CRD already demands. On `Host`, since Sōzu 2.3.4 `set` and `add` both replace the Host the backend gets (one line, `:authority` to an HTTP/2 backend) and `remove` does nothing; 2.3.2 sent a second `Host` line instead ([measured](probes/rewrite-host-go_sozu-2.3.6_2026-11-23.txt)). It does nothing after another filter either: the value an earlier `set`, `add` or `URLRewrite` hostname gave `Host` is the one the backend gets, never the client's. Response edits never reach a redirect, which Sōzu answers itself, so a `ResponseHeaderModifier` beside a `RequestRedirect` refuses the rule, whichever of the rule and its `backendRef` carries each (see the redirect rows); request edits beside one are kept and have no request to edit, but for an edit of `Host` before a `RequestRedirect` naming no `hostname`, which drops the rule (see the redirect-target row). The edits of a rule's only `backendRef` are checked as the rule's own (see the per-`backendRef` rows) |
| API gateway | URL rewrite — `hostname` | ✅ | HTTPRoute `URLRewrite.hostname`, as Sōzu's `rewrite_host`: the backend gets the rewritten host as its one `Host` line (`:authority` to an HTTP/2 backend), and the backend dialled is still the route's own. Needs Sōzu ≥ 2.3.4: 2.3.2 sent an HTTP/1 backend two `Host` lines, which a Go backend answers `400`; 2.3.6 sends one, answered `200` (measured on [2.3.2](probes/rewrite-host-go_sozu-2.3.2_2026-11-23.txt) and [2.3.6](probes/rewrite-host-go_sozu-2.3.6_2026-11-23.txt)). It wins over a `RequestHeaderModifier` on `Host` (measured), which is the filters' order when that edit runs first; a `set` or `add` of `Host` that runs after it, later in the rule's list or on its `backendRef`, drops the rule (`UnsupportedValue`). Sōzu adds `X-Forwarded-Host` carrying the host the client sent (read in the upstream source). Refused, the rule dropped (`UnsupportedValue`, see [route status](#route-status)): a `set` or `remove` of `X-Forwarded-Host` beside it (Sōzu writes its own after the edits), a hostname outside the CRD's own grammar — a literal `$` (Sōzu reads it as a rewrite template and rejects the frontend), or a CR/LF, which Sōzu would forward unchecked (read in the upstream source) — and, whatever their order, combining with `RequestRedirect` or repeating `URLRewrite`, both refused by the CRD too, within one list (across the rule and its `backendRef`, here only). A `URLRewrite` whose `path` cannot be applied is not applied at all, hostname included (next rows) |
| API gateway | URL rewrite — `ReplaceFullPath` | ✅ | as Sōzu's `rewrite_path`, beside the `hostname` when there is one: the backend gets the new path followed by the request's query, which Sōzu appends on a path-only `REGEX_PATH` rule (Sōzu ≥ 2.3.4, [measured on 2.3.6](probes/regex-path_sozu-2.3.6_2026-11-23.txt)). A rule matching the root prefix `/` (a rule without `matches` included) is Sōzu's own prefix rule, which drops the query (measured, [PROTOCOL.md §13](../PROTOCOL.md)): reported (`FilterUnsupported`), and served **without** the rewrite, its `hostname` included. Refused, the rule dropped (`UnsupportedValue`, see [route status](#route-status)): a value that is not a plain absolute path — empty, not starting with `/`, or containing `$` (Sōzu reads it as a rewrite template and rejects the frontend), `?` (Sōzu would keep that query and drop the request's), `#` (the query Sōzu appends would land in the fragment), or anything outside the path character set the Gateway API admits in a path match (RFC 3986's, `%` only as a percent-encoding): an ASCII control character or whitespace (Sōzu writes it unchecked into the request line), a non-ASCII byte, `"`, `<`, `>`, `\`, `^`, `` ` ``, `{`, `\|`, `}`. Write a literal `?` or `#` as path data percent-encoded (`%3F`, `%23`). A hostname outside the hostname grammar refuses the rule whatever its path |
| API gateway | URL rewrite — `ReplacePrefixMatch` | 🟡 | not wired: reported (`FilterUnsupported`), the rule served without the rewrite, `hostname` included. **Measured expressible** on 2.2.1, 2.3.2 and 2.3.6 with a capturing spelling of the non-root prefix regex ([PROTOCOL.md §13](../PROTOCOL.md)); on today's capture-less regex `$PATH[1]` gets the frontend rejected. The root `/` must keep Sōzu's plain prefix rule |
| API gateway | Redirects — scheme + status | ✅ | `RequestRedirect`, 301/302/308 (303 and 307 have no Sōzu policy and are refused), `scheme` `http` or `https` (a scheme this build does not know, which only a newer CRD admits, is refused, and rejects the whole route with `Accepted: False` / `UnsupportedValue`, see [route status](#route-status)). A redirect naming only its status is programmed as the Gateway API defines it: its `Location` is the request's own URL — scheme, host, path and query, the query kept on the root prefix `/` too, and the port of the listener it came in on, as for any redirect setting neither `scheme` nor `port` (next row): `:8080` on a listener declared at 8080 ([measured on 2.3.7](probes/redirect-status-only_sozu-2.3.7_2026-12-03.txt)) — so a client that follows it comes back to the same route. A `RequestHeaderModifier` beside a redirect is programmed as before, no request being forwarded for it to edit, but for an edit of `Host` before a redirect naming no `hostname`: it does not change the `Location` ([measured on 2.3.7](probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt); the redirect's `hostname` does), so it drops the rule (next row). A `ResponseHeaderModifier` beside a redirect refuses the rule (the response header row below) |
| API gateway | Redirects — hostname / path / port target | ✅ | `hostname`, `path.replaceFullPath` and `port`, under 301/302/308. An unset hostname, path or scheme keeps the request's own value. An unset `port` follows the Gateway API: the well-known port of the redirect's `scheme`, or, with no `scheme` either, the port of the Gateway listener the request came in on — its declared (advertised) port, not the port Sōzu binds in the Pod; the `Location` names a port only when it is not the well-known one of its scheme (80 for `http`, 443 for `https`; Sōzu writes the port it is given and drops the client's, [measured on 2.3.7](probes/rewrite-redirect_sozu-2.3.7_2026-12-03.txt)), so a redirect on a listener at 8080 keeps `:8080`. The query string is kept, after a `path.replaceFullPath` too, on every match but the root prefix `/` (Sōzu ≥ 2.3.4's `REGEX_PATH`, [measured on 2.3.6](probes/regex-path_sozu-2.3.6_2026-11-23.txt)); on a rule matching the root `/`, Sōzu's own prefix rule, a `path.replaceFullPath` still drops it (a known defect: Sōzu appends the query on `REGEX_PATH` alone, read in the upstream source; measured dropped on a `REGEX` rule). Refused, with the reason: `path.replacePrefixMatch`, a path target that is not a plain absolute path (empty, not starting with `/`, or containing `$`, `?`, `#`, or anything outside the Gateway API's path character set — an ASCII control character or whitespace, a non-ASCII byte, `"`, `<`, `>`, `\`, `^`, `` ` ``, `{`, `\|`, `}`, a `%` not starting a percent-encoding; on every rule, the root prefix included), a hostname target with `$`, a control character or whitespace, and combining with `URLRewrite`. With no `hostname` target the `Location` carries the host the client sent: Sōzu answers the redirect before it applies any request header edit ([measured on 2.3.7](probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt) for a `set` of `Host`; read in the 2.3.7 source), so a `RequestHeaderModifier` that `set`s, `add`s or `remove`s `Host` before such a redirect, in the rule's list or across the rule and its `backendRef`, drops the rule too (`UnsupportedValue`, see [route status](#route-status)). A redirect on a rule's only `backendRef` is the rule's (see the per-`backendRef` rows) |
| API gateway | Redirects — response header edits | 🟡 | refused today: Sōzu's default `301`/`302`/`308` answer carries none of the frontend's response header edits ([measured on 2.3.7](probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt), on both listeners and over HTTP/2, `remove` included), so a rule pairing a `RequestRedirect` with a `ResponseHeaderModifier` that names a header, whichever of the rule and its only `backendRef` carries each, is not programmed, the rule dropped (`UnsupportedValue`, see [route status](#route-status)), rather than served without them. Sōzu's per-frontend `redirect_template`, a whole answer with fixed headers, can carry them ([measured](probes/redirect-template_sozu-2.3.7_2026-12-03.txt)); not wired because Sōzu compiles it only when a request meets it and answers a template it cannot compile with its default answer, without the headers, after accepting it on every process, and the builder does not link that compiler to refuse one first ([PROTOCOL.md §13](../PROTOCOL.md)) |
| API gateway | HTTP Basic auth | 🟡 | Sōzu Cluster field; not wired (no core Gateway filter) |
| API gateway | Connection limit per source IP | ✅ | Service annotation `sozu.io/max-connections-per-ip` (a connection cap, not an RPS quota); chart-wide default `sozu.maxConnectionsPerIp`, `0` (unlimited). Counted per Service port (the chart-wide default counts a weighted `TCPRoute` rule's Services together, see [L4](#l4-tcpudp)) and per worker, on the client IP the Service preserves; its `429` rejections appear in `/metrics` only with `metrics.perCluster: true`. Never applied to a UDPRoute: Sōzu 2.3 would turn it into a silent per-source flow cap counting every client port, so the controller sends none on a UDP cluster |
| API gateway | Match on header value | ✅ | HTTPRoute header matches, see the Gateway API rows (Sōzu ≥ 2.3) |
| API gateway | Match on query param | ❌ | not supported by Sōzu |
| API gateway | Weighted split across multiple Services | 🟡 | `TCPRoute`/`UDPRoute` only, per connection and per UDP flow (see the Gateway API rows). Not over HTTP, and not a weight problem there (weights are honoured; since Sōzu 2.3.2 by every policy): Sōzu selects a backend per backend connection, not per request, so a keep-alive client stays on one Service, and it has no native `500` for the spec's invalid-backend share ([#79](https://github.com/CleverCloud/sozu-gateway/issues/79), [#78](https://github.com/CleverCloud/sozu-gateway/issues/78)) |
| API gateway | Request mirroring / shadowing | ❌ | not supported by Sōzu |
| API gateway | CORS (HTTPRoute `CORS` filter) | ❌ | not supported by Sōzu: no preflight answer, no response headers keyed on `Origin`. Refused rather than served without it, since the filter gates which cross-origin requests succeed: the rule is skipped (`FilterUnsupported`), a dropped rule (`UnsupportedValue`, see [route status](#route-status)) |
| Gateway API | `GatewayClass` (by `controllerName`) | ✅ | status `Accepted` reported |
| Gateway API | `GatewayClass.status.supportedFeatures` (GEP-2162) | ✅ | lists only the features whose every Gateway API v1.7.0 conformance test passed in the [recorded run](conformance/gateway-http-tls-grpc-tcp-udp_crd-v1.7.0_2026-12-01.md) of 2026-12-01 (Sōzu 2.3.7), each only where the deployment offers what its tests needed there: `HTTPRouteBackendProtocolWebSocket`, `HTTPRouteHostRewrite`, `HTTPRouteNamedRouteRule`, `HTTPRouteResponseHeaderModification` and `HTTPRouteSchemeRedirect` always; `HTTPRouteParentRefPort` only when `exposure` advertises HTTP on 8080 and 8090 too (its test declares listeners there; `parentRef.port` itself is honoured on any exposure); `HTTPRouteBackendProtocolH2C` only with the chart's `sozu.h2cPriorKnowledge` on (its test reaches the gateway by prior knowledge). Written by the default instance, with Gateway status writes on. Not claimed although their tests passed: `GatewayAddressEmpty` (it passed while `spec.addresses` was ignored; now that the field is checked, it needs the gateway's Service to publish an IP address, and no recorded run has passed it since), `HTTPRouteRetryConnectionError` (`retry` is reported, not applied) and the experimental `HTTPRouteDestinationPortMatching`; no core feature, since no profile passes in full. See [E2E-RESULTS §6](E2E-RESULTS.md#gatewayclassstatussupportedfeatures) |
| Gateway API | `Gateway.spec.infrastructure.parametersRef` | ❌ | no parameter kinds are supported; an explicit reference rejects the Gateway with `Accepted: False` / `InvalidParameters`, without programming its routes or certificates |
| Gateway API | `Gateway.spec.infrastructure` labels and annotations | ❌ | ignored, not reported: the shared instance creates nothing per Gateway, and the instances `gatewayProvisioning` creates carry neither them nor the `gateway.networking.k8s.io/gateway-name` label |
| Gateway API | `Gateway.spec.addresses` | 🟡 | checked, never assigned: a Gateway has the addresses of the Service in front of its proxy (the publish Service, or a provisioned instance's own) and no other, and nothing projects a requested one onto that Service yet. A type other than `IPAddress` or `Hostname` rejects the Gateway with `Accepted: False` / `UnsupportedAddress`, without programming its routes or certificates. A value that Service does not publish reads `Programmed: False` / `AddressNotUsable`, and an empty value of a type it has none of `Programmed: False` / `AddressNotAssigned`; with no publish Service configured, or one whose type carries no address (on a chart install, which publishes its own Service while Gateway status writes are on, a `NodePort` one), every request reads the same, there being nothing to check it against. A Gateway whose listeners are programmed stays served on the published addresses meanwhile, and `status.addresses` keeps listing them. While a `LoadBalancer` Service waits for its address, every Gateway reads `Programmed: False` / `AddressNotAssigned` whatever it requests, the message naming that Service. An empty value is met by any published address of its type. A load-balancer ingress point carrying both an IP and a hostname publishes both, so either meets a request. `status.addresses` holds at most 16 addresses, the CRD's limit: an address meeting each request first, in the order requested, then the others in the Service's order; a request is met only by what the list holds, and the `Programmed` message says when the list was cut |
| Gateway API | `ListenerSet`, `Gateway.spec.allowedListeners` | ❌ | never attached: a Gateway serves only the listeners it declares. Each ListenerSet naming a Gateway of this controller is refused, `Accepted` and `Programmed` both `False`: `NotAllowed` when the Gateway's `allowedListeners` does not admit it (the default, `from: None`; `Same`, `All` and `Selector` are evaluated, and a selector that cannot be evaluated admits nothing), `ListenersNotValid` when it does, each listener then reading `Accepted: False` / `TooManyListeners`. A Gateway whose `allowedListeners` is not `None` stays `Accepted` and is reported (`AllowedListenersUnsupported`); where the cluster serves ListenerSet, its `status.attachedListenerSets` reads 0. ListenerSet status is written by the default controller instance only, for every Gateway of this controller (with `gatewayProvisioning.enabled`, the Ingress-only instance, not the per-Gateway ones); a refusal names the controller (`; refused by <controllerName>`) and goes back to the CRD's `Pending` as soon as this controller no longer answers that ListenerSet (Gateway deleted or moved to another class, `parentRef` moved elsewhere). Watched only when the CRD is served (Gateway API ≥ v1.5), by the default instance. See [Upgrading](UPGRADING.md#listenersets-are-answered-with-a-refusal) |
| Gateway API | `Gateway` HTTP/HTTPS listeners | ✅ | must declare a port the chart's `exposure` table advertises for that protocol (default `80`/`443`); a mismatch is rejected with `PortUnavailable`. A Gateway with no accepted listeners reports `Accepted: False` / `ListenersNotValid`; a mix of accepted and rejected listeners reports `Accepted: True` / `ListenersNotValid`. An unresolved certificate affects `Programmed` and `ResolvedRefs`, without rejecting the Gateway. A listener `hostname` Sōzu cannot parse (IDNA) is rejected with `UnsupportedValue` and reported (`InvalidHostname`). An HTTPS listener the Gateway's `spec.tls.frontend` asks to validate client certificates on is refused (see the client-certificate row) |
| Gateway API | `HTTPRoute` (host, path, method) | ✅ | status `Accepted`/`ResolvedRefs` per parent, and `PartiallyInvalid` while some of its rules are dropped ([route status](#route-status)). Overlapping paths of one host that go to different Services can be [served by the wrong one](#overlapping-paths-on-one-host) ([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)), and paths are matched [as received](#paths-are-matched-as-received). Every path match but the root prefix `/` — `PathPrefix`, `Exact` and `RegularExpression` — is matched against the request path without its query string, as the Gateway API specifies (Sōzu ≥ 2.3.4's `REGEX_PATH`). A `RegularExpression` match Sōzu cannot compile is dropped and reported (`InvalidPathRegex`, a Warning Event), like a query match or a refused header match; the rule's other matches still program, and the match is listed in `PartiallyInvalid` ([route status](#route-status)). A hostname Sōzu cannot parse (IDNA) is dropped and reported too (`InvalidHostname`), but it is no dropped rule and not in `PartiallyInvalid`: it is the route's, not a rule's. A route whose hostnames intersect none of the listener's is `Accepted: False` / `NoMatchingListenerHostname` and does not count toward `attachedRoutes` — it is attached to nothing |
| Gateway API | HTTPRoute collision precedence | ✅ | among emitted frontends sharing one Sōzu route key (the `;`-joined listener, host, rule and method string), or keys that differ only by the regex rule kind (an Ingress `ImplementationSpecific` regex, read with the query, against an HTTPRoute `RegularExpression` of the same text, read without it, which Sōzu would rank by insertion): oldest creation timestamp, then alphabetical `namespace/name`, then first rule; two different matches of one route that share the key report the second as `RouteCollision`. A parent losing a key reads `Accepted: False` / `RouteCollision` and does not count toward its listener's `attachedRoutes`. Skipped rules do not reserve a match. See [mixed Ingress collisions](UPGRADING.md#httproute-collision-precedence) |
| Gateway API | Separate Gateway addresses and routing tables | ✅ | `gatewayProvisioning.enabled` automatically provisions a Deployment and Service per owned Gateway; the default instance serves Ingress. Local routing controllers remain per Pod. The instances live in the release namespace, not the Gateway's, and are labelled `sozu.io/gateway-uid` rather than `gateway.networking.k8s.io/gateway-name`. Their number is not capped, and the provisioner's rights cover the whole release namespace: see [what the ServiceAccounts can reach](#what-the-serviceaccounts-can-reach) and [UPGRADING](UPGRADING.md#automatic-gateway-instances) |
| Gateway API | `ReferenceGrant` (cross-namespace refs) | ✅ | gates cross-ns backend/cert refs; it does not limit the addresses an EndpointSlice of the route's own namespace lists ([who can write EndpointSlices](#who-can-write-endpointslices)) |
| Gateway API | `allowedRoutes.namespaces` — `from: All`/`Same` | ✅ | |
| Gateway API | `allowedRoutes.namespaces` — `from: Selector` | ✅ | evaluated against Namespace labels (`matchLabels` + `matchExpressions`, ANDed; an empty selector matches every namespace). `Selector` **replaces** `Same`: the Gateway's own namespace is admitted only if its labels match. A selector this build cannot evaluate — an unknown `operator`, a malformed expression, `from: Selector` with no selector — still fails closed and is reported (`NamespaceSelectorInvalid`) |
| Gateway API | One Service `backendRef` per rule | ✅ | a single ref with `weight: 0` (drain) is rejected (`ZeroWeightBackendUnsupported`): on an HTTPRoute Sōzu cannot express the spec's all-zero-weight 500, and on a TCPRoute/UDPRoute only a rule with several `backendRefs` can drain (see [L4](#l4-tcpudp)) |
| Gateway API | Weighted multi-`backendRef` split — `TCPRoute`, `UDPRoute` | ✅ | per connection (TCP) and per flow (UDP), which is what a weight means at layer 4, through a cluster of the route's own whose pods carry their reference's share, drawn at random by weight. A reference with a positive weight that cannot take its share (invalid, or no ready pod) leaves the whole rule unserved rather than hand its share to the others (`WeightedRuleNotServed`): Sōzu cannot reject one share alone. See [L4](#l4-tcpudp) |
| Gateway API | Weighted multi-`backendRef` split — `HTTPRoute` | ❌ | per-connection backend selection under connection reuse, and no native `500` ([#79](https://github.com/CleverCloud/sozu-gateway/issues/79), [#78](https://github.com/CleverCloud/sozu-gateway/issues/78)) — see the API-gateway row; reported (`WeightedBackendsUnsupported`) and the rule skipped |
| Gateway API | Header matches — `Exact`, `RegularExpression` | ✅ | Sōzu ≥ 2.3 header predicates; refusals in [Header matches](#header-matches) below (`HeaderMatchRefused`, the match is skipped and listed in `PartiallyInvalid`; an unknown `type` rejects the route, `UnsupportedValue`; see [route status](#route-status)) |
| Gateway API | Header-match precedence | 🟡 | Sōzu ranks a frontend whose header conditions hold above every frontend without any, and settles the rest partly by the order it added them. The builder weighs at most 64 header matches per hostname (the oldest routes' first; the rest are skipped, `HeaderMatchLimit`), copies the routes that outrank a header match (Exact path, longer prefix, method) above it, up to 64 added copies per hostname, and programs a header match only where Sōzu orders it the Gateway API's way in every order against every route, header match and copy to another backend that one request can meet with it: a path other than `/` naming a method above one naming none, a path longer than `/` above the root `/`. Otherwise the lower header match is skipped there and reported (`HeaderMatchOutranksRoute`, `HeaderMatchOverlap`, `HeaderMatchCopyKeyTaken`): e.g. one without a method under a plain `/` with a method or a plain Exact `/`, one on `/` above two overlapping plain routes Sōzu orders by insertion (Exact `/foo` and prefix `/foo`), two header matches on `/` that one request can meet, an Exact path beside a prefix with a method, nested prefixes, any two to different backends that can meet on a route without hostnames. Regex paths are not copied — see [Header matches](#header-matches) |
| Gateway API | Query-parameter matches | ❌ | not supported by Sōzu; reported (`QueryMatchUnsupported`) and that match skipped, listed in `PartiallyInvalid` — the rule's other matches still program |
| Gateway API | Listener isolation (`GatewayHTTPListenerIsolation`) | ❌ | not supported, and not claimed. Listeners on one Sōzu listener share its route table: a request whose path or method misses on its exact host falls through to a covering `*.` host, then to the hostname-less routes, whichever listeners they came from. A route attached to a less specific listener also serves a name a more specific listener of the same Sōzu listener declares, when the route lists it (`abc.foo.example.com` on a `*.example.com` listener); where it meets a route of the more specific listener on the same host, path and method, the older route keeps the key and the newer one, if it routes the request elsewhere, is reported `RouteCollision` |
| Gateway API | Wildcard hostnames (`*.example.com`) | 🟡 | a route attaches by the Gateway API's intersection, where a wildcard matches one or more labels: a route hostname `a.b.example.com` under a `*.example.com` listener is served, and `*.com` on a `*.example.com` listener is narrowed to `*.example.com`. A wildcard programmed in Sōzu still matches exactly one label, as Sōzu matches them: a request two labels under it misses it ([#82](https://github.com/CleverCloud/sozu-gateway/issues/82)). On an HTTPS listener a name more than one label under its wildcard (`a.b.example.com`, `*.b.example.com`) is beyond the listener's certificate, registered under the listener's hostname alone (a SAN naming the deeper name does not count, [measured](probes/deep-sni_sozu-2.3.7_2026-12-03.txt)): it is served only when a certificate at the same Sōzu listener is registered for it (exactly or under a `*.` one label above it: another listener's `hostname`, the names a listener without one infers from its certificate, an Ingress `tls.hosts` entry), and otherwise not programmed there and reported (`HostnameWithoutCertificate`), rather than served with Sōzu's default certificate. A route left with no other name on that listener does not attach to it, and one left with no listener reads `Accepted: False` / `HostnameWithoutCertificate`, never `NoMatchingListenerHostname`: its hostnames do intersect |
| Gateway API | Rule-level filters (header edit, redirect, URL rewrite) | ✅ | see the API-gateway rows above (`ReplacePrefixMatch`, and a `URLRewrite` path on the root prefix `/`, are reported unsupported; a `RequestRedirect` combines with neither a `URLRewrite` nor a `ResponseHeaderModifier`) |
| Gateway API | Per-`backendRef` filters — the rule's only `backendRef` | ✅ | that backendRef receives every request the rule matches, so its filters are programmed and checked as the rule's own, after them: a header the backendRef's filter `set`s or `remove`s loses the values the rule's appended (`Host` excepted, see the header-edit, `hostname` and redirect-target rows: a `remove` of it does nothing, a `set` or `add` of it after a `URLRewrite` hostname drops the rule, and so does any edit of it before a `RequestRedirect` naming no `hostname`); a second `URLRewrite`, a second `RequestRedirect` and a `RequestRedirect` beside a `URLRewrite` across the two levels drop the rule, and so does a `RequestRedirect` beside a `ResponseHeaderModifier`, on either level, as on the rule (`UnsupportedValue`, see [route status](#route-status)); a filter type or redirect `scheme` this build does not know rejects the whole route, as on the rule. A backendRef's own reports name it (`FilterUnsupported`, "on backendRef …", or "across the rule and backendRef …" for a pair). `ExtensionRef`, `RequestMirror` and a `URLRewrite` `ReplacePrefixMatch` are reported and the rule served without them, as on the rule. A rule dropped for its filters still has its backendRef checked: `ResolvedRefs` reads `False` with the reason when it does not resolve |
| Gateway API | Per-`backendRef` filters — one `backendRef` among several | ❌ | a frontend's filters apply whichever backend serves the request; reported (`FilterUnsupported`) beside the weighted split, and the rule is not programmed |
| Gateway API | `rule.timeouts` | ❌ | no Sōzu equivalent; reported (`TimeoutsUnsupported`), the rule still routes without the timeout |
| Gateway API | `rule.retry` on backend connection errors | ✅ | native, on every route, with or without `retry`: a refused or timed-out backend connection fails over at once to a backend the request has not tried, and an idempotent request (`GET`, `HEAD`, `PUT`, `DELETE`, `OPTIONS`, `TRACE`) whose idle backend connection was closed before any answer is re-sent, so a backend may process it twice (see the Sōzu 2.3.2 entry of [UPGRADING.md](UPGRADING.md)); up to 5 attempts, the first included (Sōzu's default budget, the same for every route) |
| Gateway API | `rule.retry.attempts` | 🟡 | not applied: `attempts` of 1 or more is reported (`RetryUnsupported`, also in the route's `Accepted` message) and the rule still routes within Sōzu's budget; `attempts: 0` must disable retries and cannot, so its rule is skipped, a dropped rule (`UnsupportedValue`, see [route status](#route-status)), unless the rule forwards nothing (a `RequestRedirect`, which Sōzu answers without a backend: no retry is made, and neither `attempts` nor `codes` is reported); an unset `attempts` (experimental-channel CRDs before v1.7.0) leaves the budget to the implementation and is not reported. Applying it needs a per-cluster attempt budget (planned) |
| Gateway API | `rule.retry.codes` (retry on a response status) | ❌ | Sōzu never retries on a response status; reported (`RetryUnsupported`, also in the route's `Accepted` message), the rule still routes and the backend's answer reaches the client as it is |
| Gateway API | `rule.retry.backoff` | ❌ | Sōzu retries at once; the rule is skipped and the whole route reads `Accepted: False` / `UnsupportedValue`, whatever its other rules (no `PartiallyInvalid`), as the Gateway API asks of an implementation with no backoff ([route status](#route-status)) |
| Gateway API | TLS `Passthrough` | ❌ | terminate only |
| Gateway API | `Gateway` TCP/UDP listeners | ✅ | the declared port must be a `TCP`/`UDP` entry of the chart's `exposure` table (only Helm can open a Service port); `owner` may reserve it for one namespace |
| Gateway API | `TCPRoute` / `UDPRoute` | ✅ | one Service `backendRef`, or several weighted ones, each port resolving to the Service port of the route's own protocol (TCP for a TCPRoute, UDP for a UDPRoute; a port without `protocol` is TCP) — a number exposed only over another protocol is `ResolvedRefs: False` / `BackendNotFound`, with a `ServicePortProtocolMismatch` Warning Event, and fails a weighted rule closed; a socket belongs to the oldest route with a resolved backend reference or a single one naming a port of another protocol, by `creationTimestamp` then `namespace/name` (`L4RouteConflict` on other claimants), and forwards nothing in the second case; all admitted routes remain `Accepted: True` and count toward the listener's `attachedRoutes` |
| Gateway API | `GRPCRoute` | ✅ | optional CRD (`v1`, Gateway API ≥ v1.1), probed at startup like TCPRoute/UDPRoute; status `Accepted`/`ResolvedRefs` per parent, and `PartiallyInvalid` while some of its rules are dropped, as on an HTTPRoute ([route status](#route-status)). HTTPS listeners list it among their `supportedKinds` (clients negotiate HTTP/2 with ALPN); an HTTP listener only with the chart's `sozu.h2cPriorKnowledge` on (a gRPC client without TLS speaks HTTP/2 by prior knowledge, which Sōzu answers with `400` otherwise). Off, a GRPCRoute on an HTTP listener reads `NotAllowedByListeners`, told why (`GrpcNeedsCleartextHttp2`) when no other listener of its parent carries it, and an HTTP listener whose `allowedRoutes.kinds` names GRPCRoute reads `Accepted: False` / `UnsupportedProtocol` (and `InvalidRouteKinds`), as the GRPCRoute API requires, and carries no route, HTTPRoutes it also names included. **An HTTPRoute and a GRPCRoute are never merged on one Gateway listener**: when they share a name there that Sōzu would serve for both (the same name, a catch-all, or a wildcard and a name one label under it), the older route (`creationTimestamp`, then `namespace/name`) is attached and the newer one reads `Accepted: False` / `RouteKindConflict` on that parent, as the GRPCRoute API allows — an older route one rule of which is dropped, or rejected for a value this build does not know, still holds the listener with the rules it serves; serve REST and gRPC on one name with one kind, or on two hostnames or listeners. Routes of Gateways sharing the instance's address still meet on one Sōzu hostname, where the HTTPRoute order below applies between the kinds. A method match is a path rule on `/service/method`: `Exact` service and method an `Exact` path matching `POST` only (every gRPC call is one), a service alone the prefix `/service`, a method alone or `RegularExpression` (Rust `regex` syntax, each side matched whole: one leading `^` and one trailing `$` are dropped, any other anchor is refused, as it could never hold inside the path rule) a path regex; one Sōzu cannot hold is dropped and reported (`GrpcMethodMatchRefused`), listed in `PartiallyInvalid`, the rule's other matches still programmed, or refuses its route on a rule answered `UNAVAILABLE` (below); a method or header match `type` this build does not know rejects the route (`Accepted: False` / `UnsupportedValue`), its other rules still programmed, and of several header matches naming one header only the first counts, its type included. A name more than one label under an HTTPS wildcard listener is withheld and reported (`HostnameWithoutCertificate`), as for an HTTPRoute. Between plain matches of one hostname the GRPCRoute order (service characters, then method characters; a `RegularExpression`, implementation-specific, below every `Exact` match it can meet) is kept wherever Sōzu keeps it in every order it may hold the routes in: an `Exact` service and method wins over a service alone, a method alone and a `RegularExpression`, anything wins over no method match. Where Sōzu would serve whichever it holds last — a service alone over a method alone or a `RegularExpression`, two `RegularExpression`s, and any two matches one call can meet on a route without hostnames, which Sōzu serves first-held first — the lower match is skipped and reported (`GrpcMatchUnordered`) when the two go to different backends or filters, so a match added later never takes an older higher one's calls; past 64 method-alone and `RegularExpression` matches on one hostname the newest are skipped (`GrpcRegexMatchLimit`). Header matches as on an HTTPRoute, on a match naming an `Exact` service or no method only: Sōzu serves any header match above every route of its hostname without one, so a header match on a method alone or a `RegularExpression` is refused (`GrpcMethodMatchRefused`). Header matches follow the same GRPCRoute order as plain ones: one naming an `Exact` service, alone or with its method, outranks a plain method alone and a plain `RegularExpression` and is served above them; one naming no method ranks below them and is skipped where they meet it (`HeaderMatchOutranksRoute`), never served the wrong way round. `RequestHeaderModifier`/`ResponseHeaderModifier` and `ReferenceGrant` (from `GRPCRoute`) as on an HTTPRoute (same rows), on the rule or on its only backendRef, whose filters run after the rule's and are checked with them: a filter that cannot be honoured (an empty or control-character value, a header that frames the message) drops the rule, a filter type this build does not know rejects the route; `RequestMirror` reported, the rule served without it. **A rule nothing can serve keeps its matches, answered `UNAVAILABLE`**: when none of its backendRefs can be served (a missing Service or port, a kind other than Service, a cross-namespace reference without a grant, a weighted split or a `weight: 0` drain Sōzu cannot express, no backendRef at all) or it carries an `ExtensionRef` filter, on the rule or on its backendRef (this controller resolves none, and the Gateway API forbids skipping one), its matches go to a cluster without backends (`sozu-gateway.unavailable`), which Sōzu answers itself with `503`, read by gRPC clients as `UNAVAILABLE`, rather than to another rule, even when the rule also carries a filter this controller cannot honour (it is then still a dropped rule); reported `AnsweredUnavailable` beside the cause, `ResolvedRefs: False`. Such a match is never skipped, which would hand its calls to a broader match: where it cannot be programmed at all (a header match on a method alone or a `RegularExpression`, a header or method match Sōzu refuses), nothing of its route is programmed on that parent, every rule of it dropped (`Accepted: False` / `UnsupportedValue`, `UnavailableMatchRefused`); where Sōzu could not keep it in the GRPCRoute order (where a match to a backend would be skipped above), its route is refused on that hostname, every rule of it there (`Accepted: False` / `UnsupportedValue`, `UnavailableMatchUnordered`), whichever route holds the higher match, a newer one or another namespace's included, and after three rounds of refusals bringing back matches that unsettle others, every route answering `UNAVAILABLE` on that hostname is refused there; a route refused on a hostname no longer counts in `attachedRoutes`, but still holds the listener there against a newer route of the other kind; and a route no longer reports an `AnsweredUnavailable` cause none of its matches is answered so for any more, refused or beaten to its Sōzu route key by an older route's identical match (whose backend then serves those calls). HTTP/2 to the backend whatever its port declares: a port declaring `kubernetes.io/h2c` shares its cluster with HTTP routes, any other gets a second cluster over the same pods (`namespace.service.port.h2c`), so an Ingress or HTTPRoute to that port keeps HTTP/1.1; `kubernetes.io/wss` is reported (`UnsupportedProtocol`) and still sent cleartext; a `BackendTLSPolicy` on the port closes the cluster the GRPCRoute reaches, and the port's own too when an Ingress or HTTPRoute reaches it (the TLS-to-backends row), so its calls are answered `UNAVAILABLE` and the route reads `ResolvedRefs: False`. A gRPC request is told apart by its path, not its `content-type`. Inherited limits: one-label wildcards (#82), no weighted split (#79), no native error status other than Sōzu's own answers (#78), one shared address for every Gateway of an instance; header matches Sōzu can only order by insertion (#80): the GRPCRoute tier "more header matches wins" is never served where two header matches one call can meet go to different backends or filters, since Sōzu settles them by the order it holds them in (any two on a route without hostnames, two with the same method match on a named hostname), so the lower one is skipped (`HeaderMatchOverlap`) and GRPCRouteHeaderMatching loses `version: two`, `color: red` and `color: yellow`; no hostname-intersection precedence: a Sōzu route key two routes contest on an intersected name goes to the older, never to the one whose own hostname is more specific, and the other reads `Accepted: False` / `RouteCollision`, which fails the extended GRPCRouteMultipleRoutesAttachmentSameHostnameIntersection. On the stock `clevercloud/sozu` image a call whose `:authority` holds `_` gets Sōzu's own `400` before any routing (the request-host row above, [measured](probes/host-underscore_sozu-2.3.7_2026-12-03.txt)), read by gRPC clients as `INTERNAL`: GRPCRouteRequestHeaderModifier dials such an authority and fails on it, not on the filter. grpc-go calls routed end to end on 2.3.7, cleartext by prior knowledge and over TLS, an unmatched method answered `UNIMPLEMENTED` ([measured](probes/grpcroute_sozu-2.3.7_2026-12-03.txt) locally, not with the conformance suite); an exact method named `POST` kept its calls from a service-wide match in both insertion orders and after a worker re-fork, where without the method a later service-wide match took them until the re-fork, and a refused rule was answered `UNAVAILABLE` ([measured](probes/grpcroute-order_sozu-2.3.7_2026-12-03.txt)) |
| Gateway API | `TLSRoute` | ❌ | a Gateway listener with `protocol: TLS` is refused (`UnsupportedProtocol`) |
| Protocols | HTTP / HTTPS (L7) | ✅ | |
| Protocols | gRPC (GRPCRoute, or an HTTPRoute or Ingress to a `kubernetes.io/h2c` port) | ✅ | HTTPS listener ([measured](probes/grpc-quick-interop_sozu-2.3.2_2026-10-19.txt)); the HTTP listener too with the chart's opt-in `sozu.h2cPriorKnowledge` (Sōzu ≥ 2.3.4, next row), where curl's HTTP/2 by prior knowledge reached an h2c backend over HTTP/2 ([measured](probes/h2c-prior-knowledge_sozu-2.3.6_2026-11-23.txt) on 2.3.6), and grpc-go reached one through a GRPCRoute on 2.3.7 (see its row); an HTTPRoute or Ingress was not tried with a gRPC client there. Measured on Sōzu 2.3.2 with grpc-go: a stream with no DATA or HEADERS for [30 s](probes/grpc-streams_sozu-2.3.2_2026-10-19.txt) is reset and HTTP/2 PINGs do not count (send heartbeats, or [raise](probes/grpc-idle-timeouts_sozu-2.3.2_2026-10-19.txt) `sozu.timeouts.back` and `front`, listener-wide); 100 concurrent streams per client connection, Sōzu's default (`lib/src/protocol/mux/h2.rs:173`), more queue on the client ([300 one-second calls on one channel took 3.04 s](probes/grpc-streams_sozu-2.3.2_2026-10-19.txt)); RPCs are [balanced per client connection](probes/grpc-backend-changes_sozu-2.3.2_2026-10-19.txt), not per RPC; a backend's GOAWAY or removal from the endpoints [loses nothing](probes/grpc-backend-changes_sozu-2.3.2_2026-10-19.txt) with ≥ 2 endpoints; Sōzu's `502`/`503`/`504` [read as](probes/grpc-errors_sozu-2.3.2_2026-10-19.txt) `UNAVAILABLE`, `404` as `UNIMPLEMENTED`. Read from Sōzu 2.3.2's source, not measured: a soft stop closes HTTP/2 client connections, open gRPC streams included, 5 s after it starts unless the listener sets `h2_graceful_shutdown_deadline_seconds` (`lib/src/https.rs:1478-1484`). See [Upgrading](UPGRADING.md#a-service-port-declaring-kubernetesioh2c-gets-http2) |
| Protocols | Cleartext HTTP/2 from clients by prior knowledge (h2c) | ✅ | opt-in, chart `sozu.h2cPriorKnowledge` (off by default), on every HTTP listener of `exposure`; needs Sōzu ≥ 2.3.4 (upstream 2c3b43e3), which the chart enforces on every `image.sozu.tag` that names a version ([Upgrading](UPGRADING.md#the-chart-refuses-a-sōzu-image-older-than-234)): Sōzu 2.3.2 refuses to start with the option in its config ([measured](probes/h2c-prior-knowledge_sozu-2.3.2_2026-11-23.txt)). Measured on 2.3.6 ([record](probes/h2c-prior-knowledge_sozu-2.3.6_2026-11-23.txt)): a connection opening with the preface is served HTTP/2 and every other one stays HTTP/1.x; `:scheme` and `X-Forwarded-Proto` stay `http`; a connection that sends nothing or stalls inside the preface is closed at `request_timeout` with no answer and no access log line, where it gets a `408` (or an immediate `400`) without the option. Off, the listener answers the preface with `400` ([measured](probes/grpc-cleartext_sozu-2.3.2_2026-10-19.txt) on 2.3.2, where it was deliberate upstream, `lib/src/http.rs:764-782`). The same value also tells the controller whether GatewayClass status may claim `HTTPRouteBackendProtocolH2C`, and whether an HTTP listener admits GRPCRoutes. See [Upgrading](UPGRADING.md#cleartext-http2-by-prior-knowledge-opt-in) |
| Protocols | Cleartext HTTP/2 from clients by `Upgrade: h2c` | ❌ | unsupported upstream, with the option or without ([measured](probes/h2c-prior-knowledge_sozu-2.3.6_2026-11-23.txt) on 2.3.6): Sōzu never upgrades the offer itself, answers over HTTP/1.1 and forwards the header to an HTTP/1.1 backend (2.3.2 `lib/src/http.rs:770-772`). That was measured only with an HTTP/1.1 backend that ignores the offer; a backend that accepts it was not tried. Without the opt-in above, HTTP/2 to clients is TLS-only (ALPN h2), so gRPC over `http://` fails before routing |
| Protocols | TCP / UDP ingress (L4) | ✅ | `TCPRoute`/`UDPRoute` only (the `tcp/udp-services` ConfigMaps are gone); one port → one route (one Service, or a weighted split), no host routing; any `(port, transport)` no other `exposure` entry advertises (with the defaults, neither `80/TCP` nor `443/TCP`), on an unprivileged bind (> 1024); a UDP client that keeps sending stays on a backend that is gone — see [below](#l4-tcpudp) |
| Operations | Exposure via `Service type=LoadBalancer` | ✅ | |
| Operations | Connection capacity | ✅ | Sōzu's buffer pool (`sozu.maxBuffers`, default 20000 per worker) covers its 10,000-connection limit for HTTP/1 and TCP; an HTTP/2 connection needs one buffer plus two per allocated stream slot (finished slots are kept for reuse). Buffer-pool memory up to `maxBuffers × 16 KiB` per worker, committed only as connections arrive; TLS and other connection state need headroom on top, as do two Sōzu 2.3 costs outside the pool (read from the source): replay captures, up to about 16.8 MB allocated per worker, and a 16 MiB HTTP/2 connection window that lets a stalled upload hold about 6.25 MiB of kernel receive buffer at 100 streams (about 1 MiB on 2.2.1) |
| Operations | Structured logs (`tracing`) | ✅ | Sōzu's own log is busy even when idle: [how to quiet it](#sōzus-log-on-an-idle-gateway) |
| Operations | IPv6 listeners | ❌ | proxy, health and metrics listeners bind IPv4 only, see [Platform](#platform) |
| Operations | arm64 images | ❌ | both images are linux/amd64 only, see [Platform](#platform) |
| Operations | Controller limited to some namespaces | ❌ | it watches the whole cluster, and its ServiceAccount may read every Secret: see [what the ServiceAccounts can reach](#what-the-serviceaccounts-can-reach) |
| Operations | Prometheus `/metrics` (controller + proxy-wide Sōzu series) | ✅ | pulled over the command socket on each scrape; `metrics.enabled` |
| Operations | Per-Service / per-backend Sōzu metrics | ✅ | opt-in only, `metrics.perCluster`: on a large gateway the per-cluster answer can outgrow Sōzu's command buffer. The merged answer outgrows it first, and the main process refuses it, so the scrape answers `503`. Then a worker's own answer does: on 2.2.1, 2.3.2 and 2.3.6 that wedged the workers ([measured](probes/metrics-no-clusters_sozu-2.3.6_2026-11-23.txt)); 2.3.7, the chart's image, ships the upstream fix, and the worker drops the answer instead, so the scrape answers `200` without its Sōzu series and nothing in `/metrics` flags it (read in the upstream changelog and source, measured once on a local binary, not recorded under [probes](probes/); the `503` read in the controller). See [Upgrading](UPGRADING.md#metrics-exports-proxy-wide-sōzu-series-only) |
| Operations | Gateway API status write-back (loop-safe) | ✅ | Accepted/Programmed/ResolvedRefs, `InsecureFrontendValidationMode` on a Gateway whose `spec.tls.frontend` selects `AllowInsecureFallback` (the listeners it covers are refused all the same), and `PartiallyInvalid` on a route parent some of whose rules are dropped ([route status](#route-status)), and Accepted/ResolvedRefs on each `BackendTLSPolicy` ancestor (the TLS to backends row); `rbac.allowGatewayStatusWrites`, on by default. The condition types the Gateway API defines are the controller's; any other, written by another controller on a GatewayClass, a Gateway, a listener, this controller's own route parent entry or BackendTLSPolicy ancestor entry, or a ListenerSet this controller refuses and the listener entries it keeps, is written back exactly as it was read, in its place (a `NotAllowed` refusal, or a release back to `Pending`, removes the entries whole, with what they held), and so is another controller's policy ancestor entry; another controller's route parent entry is kept as read too, but ahead of this controller's own, which are written last; each write is conditional on the version it was merged against |
| Operations | `Gateway.status.addresses` | ✅ | with Gateway status writes on (the default), the address of the gateway's own Service: a `LoadBalancer`'s ingress IPs or hostnames, a `ClusterIP`'s cluster IPs. While a `LoadBalancer` has none yet the Gateway reads `Programmed: False` / `AddressNotAssigned`; routing is not held back. Not for a `NodePort` Service (the Gateway stays `Programmed: True` with no address, unless it requests one). A load-balancer ingress point carrying both an IP and a hostname lists both. At most 16 are listed, the CRD's limit, those meeting the Gateway's `spec.addresses` first; that field is checked against these addresses, never projected onto the Service (see the `Gateway.spec.addresses` row) |
| Operations | Ingress `status` write-back (loadBalancer) | ✅ | publishes the gateway LB address; enable with `rbac.allowStatusWrites` (Gateway addresses do not need it) |
| Operations | Dedicated `/healthz` readiness gate | ✅ | `/readyz` goes green only after the first reconcile, and drops again if Sōzu restarts with no routes until the re-apply succeeds, so a Pod is in the Service only while it can actually serve |

## Notes

- <a id="route-status"></a>**Route status: dropped rules.** An HTTPRoute rule the controller
  cannot program because of what it asks for (a filter it cannot honour, on the rule or on its
  only `backendRef`, refused as the rows above say, or a `retry` with `attempts: 0`) is dropped;
  so is a match it cannot serve (a query match, a refused header match, a `RegularExpression`
  Sōzu cannot compile), the rule's other matches kept, whether or not the rule's backend
  resolves. As the Gateway API asks, a route
  with at least one rule left stays `Accepted: True`, counts toward its listeners'
  `attachedRoutes`, and carries
  `PartiallyInvalid: True` / `UnsupportedValue` on each parent, whose message starts with
  `Dropped Rule` and lists what was dropped and why (rule index, its `name` if set, the match
  indexes when only some are dropped; at most five rules shown, the others counted, 2 KiB at
  most, shared among the rules shown so each keeps its index). A route whose every rule is
  dropped reads `Accepted: False` / `UnsupportedValue` and is not counted; a fully valid route
  has no `PartiallyInvalid`, and the controller removes the one it wrote once the rules are
  fixed. Each reason is also a Warning Event on the route, its note cut, marked `…`, to fit the
  1 KiB the apiserver accepts when its text is longer (a long refused regex, for example; every
  problem message is held to 900 bytes, each long tenant piece of it clipped first). The
  `Accepted` and `ResolvedRefs` messages that list problems show five at most, the others
  counted, within 8 KiB shared among them: a long diagnostic (a refused regex quotes its
  pattern) is cut, marked `…`, rather than allowed past the 32768 characters the CRDs accept,
  which would get the whole status update refused and leave the route's previous status standing.

  A value this build does not know, from CRDs newer than the controller (a filter `type`; a
  match's path `type`, `method`, header or query `type`; a `RequestRedirect` `scheme`,
  `statusCode` or path `type`; a `URLRewrite` path `type`), rejects the whole route: every one
  of those fields says an unknown value must set `Accepted: False` / `UnsupportedValue`, so the
  route reads that and is not counted in `attachedRoutes` even beside valid rules, which are
  still programmed, as before, and carries no `PartiallyInvalid`. A header match entry the API
  says to ignore (a later one naming the same header in another case) is ignored with its type.
  Its own rule or match is never guessed at: an unknown path type is not served as a prefix, nor
  an unknown method sent as a word (`UnknownMatchValue`, a Warning Event, like the filter and
  header refusals). A `retry.backoff` rejects the whole route the same way, its rule not
  programmed: the Gateway API asks exactly that, on the route, of an implementation that
  retries with no backoff (`RetryUnsupported`).

  What backend references resolve to never makes a dropped rule (the filters of a rule's only
  `backendRef` are the rule's, above), and a rule dropped for its filters still has them checked,
  so `ResolvedRefs` tells what they resolve to, though nothing is programmed for them. An invalid
  one (a missing Service or port, a
  forbidden cross-namespace reference, a kind other than `Service`, a rule with no
  `backendRefs`) is what the Gateway API itself handles that way: the rule is kept, answering
  `500`, and the route `Accepted`, which the conformance suite checks, so it is reported in
  `ResolvedRefs: False` alone, never in `PartiallyInvalid`, although Sōzu, with no native `500`
  ([#78](https://github.com/CleverCloud/sozu-gateway/issues/78)), programs nothing for it. A
  weighted split across several `backendRefs`, or a single one with `weight: 0`, is no invalid
  reference: the API asks for the split, or for a `500` when every weight is zero, with
  `ResolvedRefs: True`. Sōzu can do neither, and the controller reports both, as before, with
  `ResolvedRefs: False` / `BackendNotFound`: a deviation of its own, kept here, not a
  requirement. A route whose only rule asks for either stays `Accepted: True`, with no
  `PartiallyInvalid`, and serves nothing. Neither is a header match skipped on one hostname for
  Gateway API precedence (a Warning Event only), nor a route key lost to an older object
  (`RouteCollision`, which still sets `Accepted: False`). TCPRoute and UDPRoute rules carry only
  backend references, so they never read `PartiallyInvalid`: a reference such a rule cannot
  serve is reported in `ResolvedRefs` alone, as on an HTTPRoute (several weighted `backendRefs`
  are served there, see [L4](#l4-tcpudp)). A GRPCRoute follows the HTTPRoute rules (its row): a
  filter it cannot honour, on the rule or on its only `backendRef`, drops the rule, a method or
  header match Sōzu cannot hold drops the match, and a filter, method or header match `type` this
  build does not know rejects the route. Its rule whose backend references cannot be served is
  kept and answered `UNAVAILABLE` (Sōzu's own `503`), reported in `ResolvedRefs` alone, as the
  GRPCRoute API asks; dropped for its filters, it is still answered so. One whose match answered
  `UNAVAILABLE` cannot be programmed at all takes its whole parent out, every rule of it dropped,
  `Accepted: False` / `UnsupportedValue`.
- **Gateway certificate name inference.** An HTTPS listener without `hostname` uses its
  certificate's DNS SANs, falling back to the CN only when no DNS SAN exists. Names are merged
  with explicit listener hostnames only after validation. Empty inference, malformed SNI
  patterns, regex syntax, non-ASCII names, and names longer than Sōzu's 4096-byte limit leave
  that listener `ResolvedRefs: False` with reason `InvalidCertificateRef`. Exact names,
  leading `*.` wildcards and the certificate wildcard `*` remain supported. A rejected
  listener does not change a shared certificate already serving explicit hostnames.
  A later name change on an already loaded certificate with the same fingerprint is a
  same-fingerprint `ReplaceCertificate`, which Sōzu applies in place since 2.3.2
  ([#81](https://github.com/CleverCloud/sozu-gateway/issues/81); 2.2.1 ignored it and needed a
  Pod roll). See [Upgrading](UPGRADING.md#gateway-certificate-name-inference).
- **Regex paths (`ImplementationSpecific`, HTTPRoute `RegularExpression`).** The pattern is
  handed to Sōzu verbatim. What it is matched against differs: an Ingress
  `ImplementationSpecific` regex reads the whole request target, query string included (Sōzu's
  `REGEX`), as it always has; an HTTPRoute `RegularExpression` reads the path alone, up to the
  first `?` (Sōzu ≥ 2.3.4's `REGEX_PATH`, [measured on
  2.3.6](probes/regex-path_sozu-2.3.6_2026-11-23.txt)), as the Gateway API matches a path, so
  `^/api$` takes `/api?x=1` too and no pattern can read the query. Sōzu 2.3.0 and later wrap
  every rule in `\A(?:…)\z` (2.2.1 did **not** anchor regexes — measured, see PROTOCOL.md — so
  `/api` also matched `/x/api`): `/api` matches **only** `/api` — and, as an Ingress path,
  whose query string is part of the target, not `/api?x=1`; measured on 2.3.2, `/api/v[0-9]+`
  no longer matches `/api/v1/x` and `\.js$` matches nothing.
  Anchor both ends yourself and spell out the tail — `^/api(?:[/?](?-u:.*))?$` for an
  element-boundary prefix, `^/api(?:\?(?-u:.*))?$` for an exact path with a query; a
  suffix-shaped pattern needs a leading `(?-u:.*)`, `^(?-u:.*)\.js(?:\?(?-u:.*))?$`. Such a
  pattern means the same on 2.2.1 and 2.3. The tail is `(?-u:.*)` rather than `.*` because Sōzu
  compiles with `regex::bytes`, whose Unicode `.` skips a byte that is not valid UTF-8. On Sōzu
  2.3.7 that is defensive: no target that is not valid UTF-8 reaches the router. The stock
  image's HTTP/1.1 parser answers any byte above `0x7F` with `400` (kawa's tolerant parsing,
  the opt-in `tolerant-http1-parser` build feature that image lacks, admits `0xA0`–`0xFF`), and
  over HTTP/2 a target that is not valid UTF-8 gets `503`
  ([measured](probes/host-underscore_sozu-2.3.7_2026-12-03.txt) on 2.3.7). A pattern that
  compiles bare but not once
  wrapped (an `(?x)` comment swallowing the closing group, nesting within two levels of the
  parser's limit, e.g. 248–249 nested groups) is refused by Sōzu 2.3.2 and reported here
  (`InvalidPathRegex`). **An Ingress path must start with
  `/`** (apiserver validation, every `pathType`); a regex still anchors its start behind a slash
  matched zero times, `/{0}^/api(?:[/?](?-u:.*))?$`, which the apiserver accepts and Sōzu
  compiles. An HTTPRoute `RegularExpression` value has no such constraint. An HTTPRoute
  `RegularExpression` that spells the same rule as a `Prefix`/`Exact` path on the same host is
  one route to Sōzu (both read the path alone) and is arbitrated as a collision; an Ingress
  regex cannot spell one (it starts with `/`, a compiled rule with `^`). An Ingress
  `ImplementationSpecific` regex and an HTTPRoute `RegularExpression` of the same text are two
  routes to Sōzu, one read with the query and one without, and are still arbitrated as one. A
  pattern that merely overlaps another rule is a second route, and which of the two Sōzu applies
  is the order they were added — undefined here, do not lean on it. A worker Sōzu forks again
  re-adds a hostname's routes in key order, its `REGEX` rules (Ingress `ImplementationSpecific`,
  a literal `?`) after its `REGEX_PATH` ones, so where an `ImplementationSpecific` regex and a
  method-less `Prefix`/`Exact` path both match on a named host, a re-forked worker serves the regex
  (an `ImplementationSpecific` `/.*` takes `/api/x` from `Prefix /api`), where it used to serve the
  `Prefix`/`Exact` path; on a hostname-less route, Sōzu's first-match list, it is the reverse. Sōzu
  appends the method to the complete pattern with a bare `;`, so a pattern ending in `;GET`
  shares the key of that pattern *without* the `;GET` suffix restricted to `GET` (`/x;GET`
  against `/x` + `GET`) and the two are arbitrated as a collision; write a literal `;` as
  `[;]` to avoid that.
- **API-gateway filters.** Header edits, redirects and host rewrites are exposed through the IR
  and Gateway API HTTPRoute filters (Phase 3). A Gateway `set` deletes existing occurrences before
  appending its value; `add` appends and `remove` deletes, on requests and responses. Empty `set`
  or `add` values cannot be distinguished from deletion in Sōzu's protocol: the affected rule is
  dropped (reason `UnsupportedValue`, see [route status](#route-status)) with a
  `FilterUnsupported` problem. Other rules keep routing. Redirect host/path/port targets are **wired** — measured working on
  Sōzu 2.2.0 under every policy and re-measured unchanged on 2.2.1, 2.3.2 and 2.3.6 (see
  [E2E-RESULTS §5c](E2E-RESULTS.md) and [PROTOCOL.md §13](../PROTOCOL.md)), with a literal `$`
  refused in the builder because Sōzu reads it as a rewrite template and rejects the frontend
  outright, which an all-or-nothing translation turns into a failed reconcile for everyone;
  so is, in a path target, a `?` (Sōzu would keep that query and drop the request's, which a
  `ReplaceFullPath` keeps), a `#` (the query Sōzu appends would land in the fragment), and
  anything outside the Gateway API's path character set — a control character or whitespace,
  which Sōzu would write unchecked, where a CR/LF writes header lines of its own, a non-ASCII
  byte or another character a path carries only percent-encoded. A header edit value holding a
  control character other than a tab is refused the same way, and so is an edit of a header that
  frames the message or governs the connection (`Content-Length`, `Transfer-Encoding`, `Trailer`,
  `Connection`, `Keep-Alive`, `Proxy-Connection`, `TE`, `Upgrade`: Sōzu writes it as given and
  keeps the framing it received, so a response `Content-Length` edit makes the client read the
  rest of the body as its next response,
  [measured](probes/framing-headers_sozu-2.3.7_2026-12-03.txt)), or a request `set` or `add` of
  `Expect` (fail-closed, not measured). A literal path target keeps the
  request's query only on a path-only `REGEX_PATH` rule (Sōzu ≥ 2.3.4, every HTTPRoute match
  but the root prefix `/`), which appends it to the new path, in
  a redirect `Location` as on the forwarding path; on the root `/`, Sōzu's own prefix rule, it
  **drops the query string**, so a `path.replaceFullPath` redirect there loses it, and a
  `URLRewrite` `ReplaceFullPath` there is reported and not applied. `URLRewrite.hostname` is
  wired: Sōzu 2.3.4 gives the backend one `Host` line, where 2.3.2 sent two. A redirect is
  Sōzu's own answer and never carries the frontend's response header edits, so a rule pairing
  a `RequestRedirect` with a `ResponseHeaderModifier` is dropped (reason `UnsupportedValue`, see
  [route status](#route-status)), like an empty `set` value, rather than served without them ([measured on
  2.3.7](probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt)). Sōzu's per-frontend
  `redirect_template` could carry them, but is not wired yet (see the redirect rows). The
  filters of a rule's only `backendRef` run after the rule's own and are programmed on the same
  frontend, under the same checks (see the per-`backendRef` rows).
  The per-source-IP connection limit is wired through Service annotations (see below). HTTP Basic
  auth exists in Sōzu's data plane but has no core Gateway API filter, so it remains unwired.
- <a id="header-matches"></a>**Header matches.** An HTTPRoute `headers` match becomes a Sōzu
  header predicate (2.3+): the name is case-insensitive, the first occurrence of the header is
  tested, `Exact` compares bytes and `RegularExpression` must match the whole value; several
  entries naming one header count once, the first. Refused, so the match is skipped and reported:
  `Host` and `Cookie`, a name that is not a token, an `Exact` value that is empty, carries a
  control character or starts or ends with whitespace (Sōzu trims it from the request), a regex
  Sōzu cannot compile, and the headers Sōzu sets before it routes, whose value would be Sōzu's —
  `X-Forwarded-For`, `X-Forwarded-Proto`, `X-Forwarded-Port`, `Forwarded`, `X-Request-Id`, the
  correlation header (`sozu.hardening.sozuIdHeader`, `Sozu-Id` by default) and, with
  `sendXRealIp` or `elideXRealIp`, `X-Real-IP` (measured, [docs/probes](probes/)). Sōzu ranks a
  frontend whose conditions hold above every frontend without any, whatever their paths or
  methods, and settles the rest partly by the order it added them, which differs between a
  fresh batch, an incremental add and a worker it re-forks (route-key order,
  [#80](https://github.com/CleverCloud/sozu-gateway/issues/80)); the Gateway API ranks path
  (Exact, then the longest prefix), then method, then header count, then the oldest route. The
  builder weighs at most 64 header matches per hostname and listener: past them, in the order
  route collisions are settled in (the oldest route first, then `namespace/name`, then rule
  order, whatever order the routes arrive in), the rest are skipped there and reported,
  `HeaderMatchLimit`, so a newcomer cannot displace an older route's header match by adding more.
  That cap is what bounds the controller's work, a pairwise check repeated after each skip, which
  one tenant could otherwise make cubic in its header matches, and the skips it reports reach
  their routes through an index rather than a scan per report; it is far above the seven of the
  busiest conformance shape. The builder then copies each plain route that outranks a header
  match on the same hostname — an Exact path it covers, a longer prefix, the same path with a
  method — above it with the header conditions added and, where the plain route names no method,
  the header match's own, so a copy takes no request its header match cannot; up to 64 added
  copies per hostname (beyond that the header match is skipped there,
  `HeaderMatchPrecedenceLimit`; a copy a header match on that very path already stands in for is
  not added and not counted). That budget bounds the route table, not the work: a header match
  that needs no copy costs none of it. It then programs a header match only if, against every
  route, header match and copy one request can meet together with it or its copies (same
  hostname, a common path, compatible methods, header values one request can carry for both)
  and that sends it elsewhere, Sōzu's own rules pick the Gateway API's winner whatever order it
  holds the two in:
  a path other than `/` naming a method above one naming none, a path longer than `/` above a
  header match on the root `/` (measured through incremental adds, worker restarts and a fresh
  batch). Otherwise the
  lower-ranked header match is skipped on that hostname and reported, the route staying
  `Accepted`, so the requests both can match keep reaching the higher one; the skipped match's own
  requests go to whatever else matches them — a plain route, a header match it outranked, or a
  404. Reported as `HeaderMatchOutranksRoute` when a plain route outranks it: under a plain root
  `/` with a method or a plain Exact `/` when it is on the root and names no method; under a more
  specific plain route without a method when it is on a longer prefix, or under any when it also
  names a method; under any more specific plain route to another backend on a route without
  hostnames; and above two plain routes to different backends whose copies Sōzu cannot order
  between themselves (a header match on the root above a plain Exact `/foo` and a plain prefix
  `/foo`: with the header, `GET /foo` would reach whichever copy Sōzu holds last). Reported
  as `HeaderMatchOverlap` when another header match outranks it: two on the root `/` (the one
  with fewer header matches loses, else the newer route: `version: two` loses to
  `version: two` + `color: orange`), two whose
  paths nest or are Exact and prefix on one path, an Exact path beside a prefix with a method —
  Sōzu serves the method one first whatever the order, against the Gateway API's Exact-first
  rule — and on a route without hostnames any two, whose frontends Sōzu searches first-match (so
  HTTPRouteHeaderMatching keeps `version: one`, `version: two` + `color: orange`, `color: blue`
  and `color: green` and skips `version: two`, `color: red` and `color: yellow`). Two header
  matches that cannot meet one request never compete: `version: one` and `version: two` on the
  root are both kept. Reported as `HeaderMatchCopyKeyTaken` when a regular-expression path
  elsewhere spells the Sōzu key the copy needs. `RegularExpression` paths are neither copied nor
  copied above, their precedence being implementation-specific: a header-matched one outranks
  every plain route on its hostname and is weighed against the other header matches like any.
  What is left to Sōzu's order is the order between overlapping plain routes, which header
  matches do not change: a request a header match or a copy can serve reaches the Gateway API's
  choice in every order, and any other request reaches the plain routes exactly as it would
  without header matches, where two that one request can match (plain `/api` and `/api/v2`)
  go to whichever Sōzu holds last (#80).
- **Hard limits.** Matching on query parameters, a weighted HTTP traffic split across several
  Services (weights are honoured — since Sōzu 2.3.2 by every policy — but a backend is selected
  per backend connection rather than per request, and there is no native `500` for an invalid
  backend's share; at layer 4 a weight is a share of connections, and `TCPRoute`/`UDPRoute`
  splits are programmed), and request mirroring are not expressible in Sōzu today, so they are out of
  scope rather than merely deferred. Header matching is not one of them: it is programmed, with
  the precedence caveats under [Header matches](#header-matches) above.
- **Standard channel only.** The Gateway API types are generated from the v1.7.0 standard
  channel. A field they do not name — any experimental-channel field, or a standard one added by a
  later release — is dropped when the object is read, without a report, and the object is served
  as if it were absent; a filter type they do not name is reported and its rule skipped.
  Installing the experimental-channel CRDs is therefore not supported: what they add is not
  honoured, and not refused either.
- **Listener isolation.** Gateway API asks an implementation without it to say so: this one has
  none. Every Gateway listener on one Sōzu listener (one `exposure` entry) shares its route table,
  and Sōzu 2.3 lets a request whose path or method misses on an exact host fall through to a
  covering `*.` host and then to the hostname-less routes, regardless of which listener each
  came from. Nor are hostnames taken away from a less specific listener: a route attached to a
  `*.example.com` listener that lists `abc.foo.example.com` also serves that name, and where it
  meets a route of an `abc.foo.example.com` listener on the same host, path and method, the older
  of the two keeps the key and the newer one, if it routes the request elsewhere, is reported
  `RouteCollision`. `GatewayHTTPListenerIsolation` is not claimed.

## Trust model and known limits

What an operator should know before putting several teams, or a sensitive path, behind one gateway.

### Overlapping paths on one host

When two path rules of one hostname match the same request (`/api` beside `/api/v2`, or beside an
`Exact` `/api/login`), Kubernetes and the Gateway API want the exact or the longest one. Sōzu ranks
neither above the other: which one it serves follows the order it holds them in
([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)). Adding `/api` for one Service after
`/api/v2` for another therefore sends `/api/v2/...` to the first one, with no Event and nothing in
status. The winner is not stable either: a Sōzu that starts afresh receives its routes in the order
of their Services' namespaces and names, and a worker re-forked under it holds them in route-key
order, so a restart can fix the routing or break it. The exception is an HTTPRoute pair of which
only one names the request's method: that one always wins, even with the shorter path.

The root `/` on a named host always gives way to a longer path, so `/` beside `/api` is safe. For a
request to `/` itself, though, an `Exact` `/` beside a `Prefix` `/` for another Service depends on
the order like the others, and so do two `/` prefixes of which one names the method.

Until Sōzu ranks path rules, send overlapping paths of one host, other than a catch-all `/`, to one
Service and split them behind it, or give each Service a hostname of its own. On a rule without a
hostname even `/` overlaps (see the catch-all row above).

### Paths are matched as received

Neither the controller nor Sōzu normalises a request path. `/%61dmin`, `//admin`, `/./admin`,
`/x/../admin`, `/admin%2Fx` and `/admin;x=1` do not match a rule on `/admin`: they go to whatever
else matches, usually the `/` rule, and are forwarded unchanged to a backend that may well read
them as `/admin`. Conversely `/admin/../y` matches it.

Never rely on a path rule for access control. Enforce it in the application, or put the
authenticating proxy in front of the whole hostname.

### Who can write EndpointSlices

The gateway dials whatever addresses a Service's EndpointSlices list. Whoever can write
EndpointSlices in a namespace (or Endpoints, which Kubernetes mirrors into slices for a Service
without a selector) and create an Ingress or a route there can make it forward to any address it
can reach: another tenant's Pod, one whose NetworkPolicy admits only the gateway, or the gateway's
own `/metrics`. A `ReferenceGrant` does not come into it, since the route names a Service of its own
namespace. This is Kubernetes' CVE-2021-25740, common to ingress controllers.

By default only cluster administrators and the control plane have that right: the built-in `edit`
and `admin` roles do not grant it, except on a cluster created before Kubernetes 1.22, which keeps
the old grant through upgrades. Check with
`kubectl auth can-i create endpointslices.discovery.k8s.io -n <namespace> --as <user>`, and the
same for `endpoints`. Where tenants need it, for a database outside the cluster for instance, a
ValidatingAdmissionPolicy (checked on Kubernetes 1.36; its address functions need 1.31 or later) can
hold them to approved addresses:

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: hand-written-endpoints
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
      - apiGroups: ["discovery.k8s.io"]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["endpointslices"]
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["endpoints"]
  matchConditions:
    # The control plane's own writers. They all use the first name when
    # kube-controller-manager runs without --use-service-account-credentials.
    - name: not-the-control-plane
      expression: >-
        !(request.userInfo.username in [
        'system:kube-controller-manager',
        'system:serviceaccount:kube-system:endpoint-controller',
        'system:serviceaccount:kube-system:endpointslice-controller',
        'system:serviceaccount:kube-system:endpointslicemirroring-controller',
        'system:serviceaccount:kube-system:generic-garbage-collector'])
  variables:
    # Ranges that hold no Pod, Service or node address.
    - name: approved
      expression: "['203.0.113.0/24']"
  validations:
    - expression: "request.resource.resource != 'endpoints'"
      message: write an EndpointSlice instead of an Endpoints object
    - expression: >-
        request.resource.resource != 'endpointslices' ||
        object.endpoints == null ||
        object.endpoints.all(e, e.addresses.all(a, isIP(a) &&
        variables.approved.exists(c, cidr(c).containsIP(a))))
      message: an EndpointSlice written by hand may only list approved addresses
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: hand-written-endpoints
spec:
  policyName: hand-written-endpoints
  validationActions: ["Deny"]
  matchResources:
    namespaceSelector:
      matchLabels:
        example.com/tenant: "true"   # the label your tenant namespaces carry
```

If another controller of yours writes slices in those namespaces, add its user to the exempt list
before binding the policy there.

### What the ServiceAccounts can reach

- **The controller reads the whole cluster.** It watches Ingresses, Services, EndpointSlices and
  `kubernetes.io/tls` Secrets in every namespace, and no setting limits it to some of them. RBAC
  cannot filter Secrets by type, so its ServiceAccount may read **every** Secret: treat its token,
  and the right to run Pods in the release namespace, as cluster-wide Secret access.
- **The Gateway provisioner can run Pods in the release namespace.** With
  `gatewayProvisioning.enabled` its ServiceAccount may not read Secrets itself, but it creates
  Deployments there, and a Pod can use any ServiceAccount, Secret or ConfigMap of its namespace,
  the controller's ServiceAccount included. It can also change every Deployment, Service and
  ConfigMap of that namespace. Give the release a namespace of its own: that keeps other
  applications out of its reach, though not the controller's own access.
- **Each provisioned Gateway costs the platform, not its tenant.** Every Gateway of the class gets
  a Deployment and a Service (a load balancer by default) in the release namespace, where the
  tenant's ResourceQuota does not count them, and there is no built-in maximum. Bound it with an
  object-count quota in each namespace allowed to create Gateways:

  ```yaml
  apiVersion: v1
  kind: ResourceQuota
  metadata:
    name: gateways
    namespace: team-a
  spec:
    hard:
      count/gateways.gateway.networking.k8s.io: "2"
  ```

### Platform

- **IPv4 only.** The proxy, health and metrics listeners bind `0.0.0.0`, so nothing answers on the
  Pod's IPv6 address: on an IPv6-only cluster the probes fail and the Pod never becomes ready.
  Backends may have IPv6 addresses.
- **amd64 only.** Neither the controller image nor `clevercloud/sozu` is published for arm64. On a
  cluster with mixed nodes, set `nodeSelector: {kubernetes.io/arch: amd64}` in the chart values.
- **No zone preference.** EndpointSlice zone hints are not read, so a Service's
  `trafficDistribution` has no effect on traffic entering through the gateway: every ready pod gets
  its share, whatever its zone. Allow for the cross-zone traffic.

### Sōzu's log on an idle gateway

The controller checks every 2 s (`controller.sozuProbeSecs`) that Sōzu has not restarted, and at
the default `sozu.logLevel: info` every worker logs each check twice: about 170,000 lines a day for
a Pod with two workers and no traffic. This silences them:

```yaml
sozu:
  logLevel: "info,sozu_lib::tcp=warn,sozu_lib::udp=warn"
```

HTTP access lines, those of TCPRoute sessions that reached a backend, and warnings and errors are
kept (checked on Sōzu 2.3.7). What it also hides is the rest of what those two modules log at `info`:
the `flow closed` line of each UDPRoute flow, which is the only one a flow leaves, the access line
of a TCPRoute session closed while still connecting to its backend, the notice that a TCP backend
is back up, and both modules' shutdown lines. Leave `sozu_lib::udp` at `info` if you need the UDP
lines, at half the saving. Changing the value rolls the Pods.

## Annotations

Cluster-level routing is tuned with annotations on the backing **Service** (a cluster is 1:1 with a
Service, so both an Ingress and a Gateway route to that Service share one configuration). A
weighted `TCPRoute`/`UDPRoute` rule is the exception: its cluster is the route's own, and takes
from its Services only what is described under [L4](#l4-tcpudp).

| Annotation | Values | Default | Effect |
| ---------- | ------ | ------- | ------ |
| `sozu.io/load-balancing` | `round-robin`, `random`, `least-loaded`, `power-of-two` | `round-robin` | Sōzu load-balancing algorithm for the cluster. Unknown values fall back to the default. |
| `sozu.io/sticky-sessions` | `"true"` / `"false"` | `"false"` | Pin a client to one backend via Sōzu's `SOZUBALANCEID` cookie. Its value is an opaque id, the same on every gateway replica; a client whose backend is gone — or, on Sōzu 2.3, in back-off after a single connect timeout — is load-balanced and re-pinned. Two sticky Services on different paths of one host share the cookie (`Path=/`) and can overwrite each other's pin. |
| `sozu.io/max-connections-per-ip` | integer | `sozu.maxConnectionsPerIp` (`0`, unlimited) | Cap simultaneous connections from one source IP to each port of this Service. Over the cap an HTTP request gets `429` and a TCPRoute session is closed; a UDPRoute gets no cap at all, and neither does an Ingress or HTTPRoute to the Service port entry a UDPRoute uses (a TCPRoute resolves the TCP entry, its own cluster, and keeps the cap). A non-numeric value is ignored. Rejections are counted per Service port: they show in `/metrics` only with `metrics.perCluster: true`, or in the access logs. |
| `sozu.io/retry-after` | integer (seconds) | `60` (Sōzu's default) | `Retry-After` header sent on that `429`; `0` omits it. |
| `sozu.io/health-check` | `tcp`, `off` | `sozu.healthCheck.mode` (`off`) | Active TCP-connect health check of every backend of this Service. |
| `sozu.io/health-check-interval`, `-timeout` | integer (seconds) | `sozu.healthCheck` (`3`, `2`) | Seconds between two probes of a backend, and that a probe may take to connect. Keep the timeout below the interval. |
| `sozu.io/health-check-healthy-threshold`, `-unhealthy-threshold` | integer | `sozu.healthCheck` (`2`, `2`) | Probes in a row that bring a backend back, and that take one out. |
| `sozu.io/health-check-port` | port number | the backend's own port | Port the probe dials on the backend's IP. Needs Sōzu 2.3.2: 2.3.0 and 2.3.1 have no such field (proto field 9), ignore it and probe the data port. |

Unlike the annotations above, which fall back to their default on a value they cannot use, the
`sozu.io/health-check*` annotations **report** one (`InvalidHealthCheck`, a Warning Event on every
object routing to the Service) and leave that Service with no check at all — neither the value
nor the default — because a silently replaced check reads as one that took. The tuning annotations
are read only when the check is on.

One annotation is read from the **Ingress** instead (it depends on that Ingress's TLS, not the Service):

| Annotation | Values | Default | Effect |
| ---------- | ------ | ------- | ------ |
| `sozu.io/ssl-redirect` | `"true"` / `"false"` | `"true"` | Redirect HTTP→HTTPS (`301`) for hosts that have a loaded cert. Auto-on; set `"false"` to keep serving plain HTTP. (Gateway API uses an explicit `RequestRedirect` filter instead.) |

## HTTP and HTTPS exposure

The chart accepts multiple HTTP and HTTPS entries in `exposure`. Each Gateway
listener selects its advertised `(protocol, port)` and gets the corresponding
bind; HTTPS certificate stores remain separate per bind. The first entry of each
protocol serves Ingress routes. Keep these entries first when adding ports.

Sōzu creates these listeners at boot. Updating the table rolls the gateway Pods
and interrupts connections that do not finish draining before termination.

## L4 (TCP/UDP)

UDP flow identity includes the client IP and source port; clients sharing an IP
keep separate reply destinations.

Raw TCP/UDP forwarding is a `TCPRoute` or a `UDPRoute` on a layer-4 `Gateway`
listener. There is no host multiplexing at layer 4: one port forwards to exactly
one route, to one Service or split by weight over several.

Declare the port in the chart's `exposure` table — only Helm can open a port on
the Service — then point a `Gateway` listener and a route at it:

```yaml
exposure:                        # values.yaml
  - { name: http,     port: 80,   bind: 8080, protocol: HTTP,  transport: TCP }
  - { name: https,    port: 443,  bind: 8443, protocol: HTTPS, transport: TCP }
  - { name: postgres, port: 5432, bind: 5432, protocol: TCP,   transport: TCP, owner: demo }
```

```yaml
listeners:                       # Gateway
  - { name: postgres, protocol: TCP, port: 5432 }
---
rules:                           # TCPRoute
  - backendRefs: [{ name: postgres, port: 5432 }]
```

A full example is in [`examples/api-gateway/l4-routes.yaml`](../examples/api-gateway/l4-routes.yaml).

- A socket carries exactly one route. Two routes claiming it are settled by
  oldest `creationTimestamp`, then `namespace/name`; the loser reports
  the winning route and port in its `Accepted` condition message and an
  `L4RouteConflict` Warning Event. All admitted routes remain `Accepted: True`
  and count toward the listener's `attachedRoutes`, including those whose
  backends are unresolved. A route counts once per listener even when several
  parentRefs select it. The conflict does not fail the reconcile.
- Only routes whose backend reference resolves to a Service and port contend
  for the socket (a weighted rule: every reference with a positive weight),
  and a single reference naming a port its Service exposes only over another
  protocol (see below). If the oldest route's Service disappears, a younger
  route with a resolved backend can receive traffic. A Service with no ready
  endpoints still holds its route's place, weighted or not. Reserve shared L4
  ports with `owner` when separate namespaces must not compete for them.
- The exposure entry's optional `owner` names the only namespace whose Gateways
  may declare that port. Down here there is no hostname to arbitrate with, so
  the alternative would be a race.
- The `backendRef` port resolves to the Service port carrying that number over
  the route's own protocol: TCP for a `TCPRoute`, UDP for a `UDPRoute`. A
  `UDPRoute` needs a Service port declaring `protocol: UDP`, since Kubernetes
  defaults it to TCP; to serve one number over both, list it twice, once per
  protocol, rather than switching an entry TCP clients still use (see
  [Upgrading](UPGRADING.md#a-layer-4-route-resolves-its-service-port-by-protocol)).
  A number the Service exposes only over another protocol resolves
  nothing (`ResolvedRefs: False` / `BackendNotFound`, and a
  `ServicePortProtocolMismatch` Warning Event): forwarding to that entry's pod
  port would reach a port the Service never declared for that transport. The
  route still holds its socket against younger routes, and the socket then
  forwards nothing: no listener is bound there, so a TCP connection is refused
  and a datagram dropped. Each reference of a weighted rule resolves the same
  way, but such a reference fails the rule instead (below). A number exposed
  over both protocols, DNS on `53/TCP` and `53/UDP`, is two clusters, one per
  entry, the first listed keeping the `namespace.service.port` id and the
  other getting its protocol appended.
- A rule naming several `backendRefs` splits its traffic among them by weight.
  Sōzu picks a backend once per TCP connection and once per UDP flow (a client
  address and port), which is what a weight means at layer 4: a long-lived
  connection, or a flow kept alive, stays where it landed.
  - The rule gets a cluster of its own, named `tcproute/<namespace>/<name>`
    (`udproute/…`) in Sōzu and in its per-cluster metrics. Its backends are the
    ready pods of every reference, each carrying its reference's weight divided
    by that reference's ready pods, so a Service with three pods does not draw
    three times its share. A pod two references select is one backend carrying
    both shares, and a `weight: 0` reference contributes no backend at all:
    Sōzu's random draw never picks a backend weighing 0 beside one that
    weighs more, but draws evenly among the backends it has left when they
    all weigh 0, which a health check holding the others down, or a refused
    connect retried elsewhere, can leave it with.
  - The cluster draws its backends at random by weight, Sōzu's `random`
    policy (weights honoured since Sōzu 2.3.2): every new connection, and every
    new UDP flow, lands on a reference's pods with the probability its share
    declares, whatever the pod counts and whatever was drawn before, so the
    split holds over any window of connections, within the draw's own
    variance (a standard deviation of about 2 points over 500 connections
    for a 70/30 split). Round robin would be exact only over long runs: Sōzu's
    smooth weighted round robin serves the heavier of many near-equal backends
    first and starts over at every backend update, so equal shares over 100
    and 101 pods would go about 300/200 over the first 500 connections after
    each. Each Sōzu worker of each gateway replica draws on its own, and a
    backend its health check holds down, or that Sōzu is backing off from
    after failed connects, is skipped, and a refused connect is retried on
    another backend, so those connections go to the others. Moving the weights, or a Service scaling,
    re-weights the backends in place, cutting no connection. Over 500 fresh
    TCP connections and as many UDP flows, weights 70/30/0 gave between
    345/155 and 364/136, before and after a pod was added to the first
    Service, 30/70/0 gave 158/342 and 151/349, and the weight-0 Service got
    nothing ([measured](probes/l4-weights_sozu-2.3.7_2026-12-03.txt) on
    2.3.7).
  - Adding a rule's second `backendRef`, or going back to a single one, is not
    in place: the route moves from its Service port's cluster to its own, or
    back. The listener's frontend is re-pointed, a removal then an add in one
    batch, and the cluster left behind is removed when no other route uses it.
    Until the add lands, the port has no cluster: a new TCP connection is
    closed, and every UDP datagram is dropped, those of established flows
    included. TCP sessions and UDP flows already established keep their
    backend (read in the upstream source, not measured). To roll out a canary
    without that gap, start it as a two-reference rule with the new version at
    weight `0` (`v1: 100`, `v2: 0`): every later step, up to `v1: 0`,
    `v2: 100`, is then a weight move.
  - Of its Services' annotations it takes only the TCP health check, and only
    when every Service with a positive weight resolves to the same one (its
    annotations or the default; a drained canary does not count), otherwise it
    runs none and reports `HealthCheckNotApplied`. It does not apply a
    `sozu.io/load-balancing` other than `random`, which would not keep the
    declared shares, nor `sozu.io/max-connections-per-ip`, which Sōzu counts
    per cluster and would bound a client's connections to all the Services
    together: a Service setting one is reported
    (`WeightedClusterIgnoresAnnotation`; the cap only on a TCP rule, since a
    UDP cluster never gets one). The chart-wide
    `sozu.maxConnectionsPerIp`, when not `0`, still applies to a TCP rule's
    cluster, as to any cluster whose Service sets no cap, and counts a client's
    connections to all of the rule's Services together. A UDP rule's cluster
    gets neither a check nor a cap, as for a single Service: the chart-wide
    default never reaches a UDP cluster.
  - Every reference is checked as a single one is, and an invalid one reads
    `ResolvedRefs: False`. The Gateway API asks for the share of a reference
    that cannot take traffic — invalid, or a Service with no ready pod — and
    only that share, to be rejected. Sōzu cannot do that: it has no backend
    that rejects, and a TCP connect a backend refuses is retried on another.
    Rather than hand that share to the other references, serving them more
    than declared, the rule **fails closed**, and says why
    (`WeightedRuleNotServed`, a Warning Event):
    - a reference with a positive weight that is invalid leaves the rule
      unprogrammed: no cluster, and no socket claimed, as a single invalid
      reference, so a younger route may take the port (TCP connects refused
      when none does, measured, same record); the route reads
      `ResolvedRefs: False`. A port number its Service exposes only over the
      other protocol is invalid here too (`ServicePortProtocolMismatch`):
      unlike a single reference, the rule keeps no socket for it, having held
      none before routes resolved their port by protocol;
    - a reference with a positive weight whose Service has no ready pod leaves
      the rule on its port with no backend: every new connection and new UDP
      flow is turned away until a pod is ready (measured, same record). The
      rule still contends for that port by age, so it takes it from a younger
      route that held it. A canary whose pods all fail therefore stops the
      whole rule; set its weight to `0` to serve the others, which only
      re-weights in place.

    An invalid reference at weight `0` carries no share: it reads
    `ResolvedRefs: False` and the rule is served. When no reference with a
    positive weight can take traffic for want of ready pods, or every weight
    is `0`, the cluster is empty: the rule keeps its socket and turns away
    every new TCP connection, closed with nothing forwarded, and every
    datagram of a new UDP flow — the rejection the weights ask for, so not
    reported as unserved. This turns away only what is new: a UDP flow
    established before its backends went keeps forwarding to the backend it
    had until it idles out (Sōzu's UDP front timeout; measured, same record),
    and an established TCP session is not cut (read in the upstream source).
    When not one reference resolves to a Service port, the rule routes
    nothing and claims no socket, as a single invalid reference does.
  - A weighted route that ends up with no socket, having lost it to an older
    route for instance, gets no cluster in Sōzu at all, and reports no
    `HealthCheckNotApplied`: none of its traffic goes unchecked, since it
    carries none.
- A single `backendRef` with `weight: 0` (a drain) is refused as on an
  HTTPRoute (`ZeroWeightBackendUnsupported`, `ResolvedRefs: False`): a lone
  reference routes to its Service port's cluster, which every other route to
  that port shares, so it cannot be emptied for this one. The rule then claims
  no socket, and a younger route may take the port. To drain a rule and keep
  its port, give it a second `backendRef`, at weight `0` as well: it gets a
  cluster of its own, empty, and Sōzu closes every connection, as above.
- A UDP client stays on the backend its flow started with, even once that
  backend is gone. Withdrawing a pod only stops new flows from reaching it:
  Sōzu ends a flow after 30 s without a datagram, and each one the client sends
  restarts that count. During a rollout, a client that keeps sending from one
  socket (syslog, statsd, a VPN) therefore loses everything from the moment its
  old pod exits until it falls silent for 30 s or opens a new socket, while new
  clients are served and status stays green. Have such clients reopen their
  socket when they get no answer, or restart them after a rollout.
- TCP half-close is not supported: a client that shuts down its write side
  after its request gets no reply, the session being closed once the request is
  flushed (measured on [2.2.0 and 2.2.1](probes/tcp-half-close_2026-09-10.md) and
  [2.3.2](probes/tcp-half-close_sozu-2.3.2_2026-10-19.txt) and
  [2.3.6](probes/tcp-half-close_sozu-2.3.6_2026-11-23.txt); upstream
  [sozu#1840](https://github.com/sozu-proxy/sozu/issues/1840), closed as not planned).
- A connect that times out closes the session, with no failover to another
  backend — unlike HTTP on Sōzu 2.3. Through 2.3.6 there was no back-off either,
  so a black-holed backend kept taking its share of new sessions until its
  endpoint was withdrawn. Sōzu 2.3.7, the chart's image, charges the timeout to
  the backend and backs it off (read in the upstream changelog, measured once on
  a local binary, not recorded under [probes](probes/)): new sessions go to the
  other backends for a window that grows with consecutive failures, and when it
  is the only one they are closed at once until the window ends, for a moment
  even after it accepts again.
- **The bind must be > 1024; the advertised `(port, transport)` must be one
  no other `exposure` entry holds.** Both containers run as uid 1000 with every
  capability dropped, so an entry's `bind` must be unprivileged; its `port`,
  what clients dial on the Service, may be low (`53` with bind `5353`). A
  Service cannot expose one `(port, protocol)` twice, so with the default
  entries a TCP route cannot take 80 (`http`) or 443 (`https`), while 443/UDP
  and any other port are free. The chart fails the render on either with that
  explanation rather than letting the apiserver reject it obscurely.
- **Check the Service after adding or removing the second transport of a port.**
  Helm 3 merges a Service's ports by number alone, so where `53/TCP` and
  `53/UDP` (or `443/TCP` and `443/UDP`) are both in `exposure`, an upgrade that
  adds one of the two can leave the live Service with a single entry, and one
  that removes either can drop **both**. Helm reports success and, for a missing
  addition, running the upgrade again changes nothing (measured with Helm 3.19;
  a fresh install is right). Nor does the Gateway's status show it, the
  controller being told its ports by the chart. Compare the live ports with
  `exposure`:

  ```sh
  kubectl -n sozu-system get service sozu-gateway \
    -o jsonpath='{range .spec.ports[*]}{.name} {.port}/{.protocol}{"\n"}{end}'
  ```

  To repair it, write the whole list, every `exposure` entry included
  (`targetPort` is the entry's `bind`); a merge patch replaces the list instead
  of merging it, and later upgrades keep the result:

  ```sh
  kubectl -n sozu-system patch service sozu-gateway --type=merge -p '{"spec":{"ports":[
    {"name":"http","port":80,"targetPort":8080,"protocol":"TCP"},
    {"name":"https","port":443,"targetPort":8443,"protocol":"TCP"},
    {"name":"dns-tcp","port":53,"targetPort":5353,"protocol":"TCP"},
    {"name":"dns-udp","port":53,"targetPort":5353,"protocol":"UDP"}]}}'
  ```

The cluster + backends resolve to pod IPs exactly like HTTP, so hot reload and
pruning work the same way.

> **Removed in this release:** the `tcp/udp-services` ConfigMaps. Layer-4
> routing now requires the Gateway API CRDs — see [UPGRADING.md](UPGRADING.md)
> for why, and how to migrate.
