<div align="center">

<h1>sozu-gateway</h1>

<p><em>A Kubernetes Ingress controller &amp; API gateway built on the <a href="https://github.com/sozu-proxy/sozu">Sōzu</a> reverse proxy.</em></p>

</div>

<div align="center">

<a href="https://github.com/CleverCloud/sozu-gateway/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/CleverCloud/sozu-gateway/ci.yml?branch=master&style=for-the-badge&logo=github&label=CI"></a>
<a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue?style=for-the-badge"></a>
<a href="https://github.com/CleverCloud/sozu-gateway/releases"><img src="https://img.shields.io/github/v/release/CleverCloud/sozu-gateway?style=for-the-badge&logo=github&label=release"></a>

</div>

<br><br>

**sozu-gateway** manages the [Sōzu](https://github.com/sozu-proxy/sozu) reverse proxy as a Kubernetes
Ingress controller and API gateway. It watches Kubernetes objects, compiles them into a neutral
intermediate representation (IR), and pushes the **minimal** set of mutations to a co-located Sōzu
instance over its command socket — so routes, backends and certificates are applied **hot, with no
proxy restarts**.

Two properties are load-bearing: traffic goes to **pod IPs** (resolved from `EndpointSlice`s, never
the Service ClusterIP), and reconciliation is **idempotent** (a single global reconcile rebuilds the
desired state and applies only the delta). Everything goes through the Kubernetes API and the local
command socket — there is no external dependency and no API token.

EndpointSlice changes for referenced Services bypass the ordinary watch debounce
(`controller.debounceMs`, 500 ms by default), so ready or withdrawn backends do not
wait for that timer. Events during an apply remain pending for the next rebuild.
When a rebuild is the first to use a Service, one more, debounced, follows it, for a
slice that arrived while it ran.
Kubernetes endpoint publication, watch delivery and an apply already in progress,
with the status writes that follow it, still contribute to convergence time.

---

## Features

**Ingress** and **Gateway API** (`GatewayClass` / `Gateway` / `HTTPRoute` / `GRPCRoute` / `TCPRoute` / `UDPRoute` /
`ReferenceGrant`, with `Accepted` / `Programmed` / `ResolvedRefs` / `PartiallyInvalid` status) routing through one shared
IR; exact + wildcard hosts; `Prefix` / `Exact` / regex paths; TLS termination from Secrets with SNI
and zero-gap rotation; pod-IP backends from `EndpointSlice`s; HTTPRoute filters (header edits,
redirects, and host and full-path rewrites); raw TCP / UDP (L4) forwarding; Prometheus `/metrics`; and idempotent
hot reload with no proxy restart.

> **Note:** Basic auth exists in Sōzu but has no core Gateway API filter, so it is not wired yet. Of
> Sōzu's per-client limits, the cap on connections per source IP is wired
> (`sozu.io/max-connections-per-ip`) and the per-subnet one is not; Sōzu has no request-rate
> limiter. See the full support matrix — supported / planned / not supported, with
> Sōzu's hard limits called out — in **[docs/features.md](docs/features.md)**.

---

## Installation

[Helm](https://helm.sh) v3.x and a cluster that can provision a `Service type=LoadBalancer` are
required. Each release publishes the chart to ghcr.io as an OCI artifact (and the matching controller
image), so no image settings are needed:

```console
helm upgrade --install sozu-gateway \
  oci://ghcr.io/clevercloud/sozu-gateway \
  --version <version> --namespace sozu-system --create-namespace --wait
```

Then expose an application by creating an `Ingress` (or `HTTPRoute`) of class `sozu`:

```console
kubectl create namespace sozu-demo
kubectl apply -f examples/ingress/demo-app.yaml
```

The step-by-step [installation guide](docs/getting-started/installation.md) covers verification,
enabling the Gateway API, installing from source, upgrades and uninstall. Runnable manifests live in
the [examples/](examples/README.md) catalog.

---

## Configuration

The controller is configured entirely through the Helm chart
([values.yaml](charts/sozu-gateway/values.yaml)). The most useful values:

| Value | Default | Description |
| ----- | ------- | ----------- |
| `replicaCount` | `2` | Data-plane replicas. `topologySpreadConstraints` prefers one per node, and per zone where nodes are labelled |
| `minReadySeconds` | `0` | Seconds a new Pod must stay Ready before a rollout takes down an old one. Set it to at least your load balancer's healthy threshold × check interval under `externalTrafficPolicy: Local`, so a rollout does not outrun it. At most 599 |
| `gatewayProvisioning.enabled` | `false` | Automatically create dedicated Deployments and Services for owned Gateways; keep the default instance for Ingress. [Configuration and migration](docs/UPGRADING.md#automatic-gateway-instances) |
| `image.sozu.tag` | the Sōzu release the controller is built against | Must name Sōzu 2.3.4 or later, or the render fails: `helm upgrade --reuse-values` from a chart up to v0.5.0 keeps its 2.1/2.2 tag, so upgrade with `--reset-then-reuse-values` instead (Helm ignores it beside `--reuse-values`). Read before an `@sha256:` digest; a tag naming no version (`latest`, a commit SHA) is not checked. [Details](docs/UPGRADING.md#the-chart-refuses-a-sōzu-image-older-than-234) |
| `ingressClass.name` | `sozu` | Name of the created `IngressClass`. The chart creates no `GatewayClass`: create one whose `controllerName` is `ingressClass.controllerValue` (`sozu.io/gateway-controller`) |
| `ingressClass.controllerValue` | `sozu.io/gateway-controller` | `spec.controller` of the created `IngressClass`, and the only one whose Ingresses are served |
| `ingressClass.default` | `false` | Make it the cluster's default `IngressClass` |
| `service.type` | `LoadBalancer` | How the proxy is exposed |
| `service.externalTrafficPolicy` | `""` | `Local` or `Cluster`, on a `LoadBalancer` or `NodePort` Service (ignored with another type). Empty means `Local` on a `LoadBalancer` and Kubernetes' default, `Cluster`, on a `NodePort`. `Local` preserves client addresses, but only nodes running a ready gateway Pod answer |
| `sozu.drain.delaySeconds` | `5` | Seconds the proxy keeps accepting after the Pod is marked for deletion, before it drains (Sōzu would otherwise stop accepting on the kubelet's SIGTERM, before the endpoint removal propagates). Raise it to your load balancer's depool time under `externalTrafficPolicy: Local`; `0` stops it at once |
| `exposure` | `80→8080` HTTP, `443→8443` HTTPS | Every port the gateway serves: advertised port, in-pod bind, listener protocol. Add a `TCP`/`UDP` entry to make a layer-4 `Gateway` listener possible. HTTP on 8080 and 8090 as well lets GatewayClass status claim `HTTPRouteParentRefPort`, whose conformance test declares listeners there |
| `rbac.allowStatusWrites` | `false` | Publish the gateway's LoadBalancer address into each Ingress's `.status.loadBalancer` (grants `ingresses/status`). Gateway addresses do not need it |
| `rbac.allowGatewayStatusWrites` | `true` | Write Gateway API status: conditions, and the gateway Service's address in each `Gateway.status.addresses` (`Programmed: False` / `AddressNotAssigned` while a LoadBalancer has none yet). They are the API's UX; off = least-privilege, degraded status for **every** route kind and no Gateway address, and no cluster-wide ConfigMap read (only `BackendTLSPolicy` status needs it) |
| `metrics.enabled` | `true` | Serve Prometheus `/metrics` (pulled from Sōzu over the command socket) |
| `metrics.perCluster` | `false` | Also export per-Service / per-backend Sōzu series. On a large gateway the answer can outgrow Sōzu's command buffer: the scrape first answers `503`, then, past a larger size, Sōzu up to 2.3.6 wedged the workers, where 2.3.7 answers `200` without those workers' series and nothing flags it — [read this first](docs/UPGRADING.md#metrics-exports-proxy-wide-sōzu-series-only) |
| `metrics.serviceMonitor.enabled` | `false` | Create a `ServiceMonitor`; needs the Prometheus Operator |
| `sozu.maxBuffers` | `20000` | Buffers per Sōzu worker: two per open HTTP/1 connection or TCP session, idle keep-alives included, so those reach each worker's 10,000-connection limit. An HTTP/2 connection holds one plus two per stream slot it has allocated, finished slots kept for reuse. Buffer-pool memory up to `maxBuffers × 16 KiB` per worker, with TLS and runtime headroom on top, plus Sōzu 2.3's replay captures (up to ~16.8 MB allocated per worker) and HTTP/2 receive windows (~6.25 MiB per stalled upload at 100 streams) |
| `sozu.maxConnectionsPerIp` | `0` | Default cap on simultaneous connections from one client IP to one Service port, per worker (`0` = unlimited); a Service overrides it with `sozu.io/max-connections-per-ip`. Never applied to a UDPRoute |
| `sozu.healthCheck.mode` | `"off"` | `"tcp"` turns an active TCP-connect health check on for every Service port entry not routed over UDP, which then leaves a backend that stops accepting out of rotation; a Service opts out or retunes it with the `sozu.io/health-check*` annotations. Each worker of each replica probes every backend. [Details](docs/features.md#annotations) |
| `sozu.healthCheck.serviceAnnotations` | `true` | Whether Services may turn a check on, off or retune it with those annotations, whatever `mode` says. `false`, for a gateway shared between tenants, ignores every one of them, leaving only the chart's settings. [Details](docs/features.md#annotations) |
| `sozu.h2cPriorKnowledge` | `false` | Serve cleartext HTTP/2 to clients that open with the HTTP/2 preface (prior knowledge, how gRPC speaks without TLS) on every HTTP listener, which then admits GRPCRoutes (off, they are served on HTTPS listeners only); other clients stay on HTTP/1.x. A client that sends nothing is then closed at the request timeout without a `408`. Also decides whether GatewayClass status claims `HTTPRouteBackendProtocolH2C`. Needs Sōzu ≥ 2.3.4, as the whole chart does (`image.sozu.tag`). [Details](docs/UPGRADING.md#cleartext-http2-by-prior-knowledge-opt-in) |
| `sozu.timeouts.connect` | `2` | Seconds Sōzu waits for a backend to accept, on the HTTP/HTTPS listeners, before backing it off and failing the request over to another backend (`503` once every attempt fails). Below Sōzu's own 3 so a silent backend costs each request less; TCPRoute is not affected |

A few behaviours worth knowing:

- **IngressClass** — only Ingresses selecting class `sozu` are reconciled (`spec.ingressClassName`, the legacy `kubernetes.io/ingress.class` annotation, or class-less when `ingressClass.default=true`). If the `IngressClass` of that name has another `spec.controller`, none is; if there is no such object, those naming the class still are.
- **TLS** — `spec.tls[]` Secrets are served by SNI; a host goes HTTPS-on only once its certificate loads, and rotation is applied in place (`ReplaceCertificate`) with no gap.
- **Metrics** — on by default: each scrape pulls `QueryMetrics` over the command socket and renders Prometheus text on a dedicated `ClusterIP` Service. Proxy-wide series only unless `metrics.perCluster` is set, because the per-cluster answer of a large gateway can outgrow Sōzu's command buffer: the scrape then answers `503` and, past a larger size, loses those workers' series without a sign on 2.3.7, where earlier versions wedged the workers. Best-effort — a socket error returns `503` — but not free: the scrape shares that socket with routing applies, so a slow one can delay them. With more than one replica, scrape the `ServiceMonitor` (per-Endpoint) rather than the Service, whose counters otherwise alternate between Pods.
- **Data plane** — the controller and Sōzu run as two containers in one Pod sharing the command socket; HTTP / HTTPS listeners are declared statically in Sōzu's [`config.toml`](deploy/sozu/config.toml).

---

## Docs

- [Feature matrix](docs/features.md) — supported / planned / not supported, with Sōzu's hard limits.
- [Installation guide](docs/getting-started/installation.md) — install, verify, Gateway API, source, upgrade, uninstall.
- [End-to-end results](docs/E2E-RESULTS.md) — what was validated on a live cluster, and how to reproduce it.
- [Upgrading](docs/UPGRADING.md) — breaking changes and how to migrate.
- [Examples](examples/README.md) — Ingress + Gateway API manifests (TLS, redirects, L4, header filters, …).
- [PROTOCOL.md](PROTOCOL.md) — the verified Sōzu command-socket wire protocol.

---

## Contributing

Issues and pull requests are welcome — open an [issue](https://github.com/CleverCloud/sozu-gateway/issues)
for bugs or feature requests. Tasks run with [`just`](https://github.com/casey/just); before opening a
PR, please make sure the CI gate is green (`protoc` is required to build — `sozu-command-lib`'s
`build.rs` runs `prost-build`):

```console
just lint   # cargo fmt --check + clippy -D warnings
just test   # unit + golden/snapshot tests
just conformance-test  # runner orchestration tests, no cluster needed
```

---

## License

Licensed under the [Apache License 2.0](LICENSE).

The controller links `sozu-command-lib` (LGPL-3.0) only for the command-socket protocol types, which
the LGPL permits from Apache-2.0 code. Sōzu itself (AGPL-3.0) runs as a separate process reached over
a socket, so its license does not extend to this controller.

Gateway API conformance uses the [pinned upstream runner](tests/conformance/README.md),
with focused CI checks and a full campaign available through workflow dispatch.
