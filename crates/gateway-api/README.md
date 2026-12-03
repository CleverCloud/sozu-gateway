# sozu-gw-gateway-api

Rust types for the [Gateway API](https://gateway-api.sigs.k8s.io/) CRDs
(`gateway.networking.k8s.io`), generated from the upstream **v1.7.0** standard channel.

The published `gateway-api` crate targets `kube` 3 / `k8s-openapi` 0.27, which conflicts with this
workspace's `kube` 4 / `k8s-openapi` 0.28 — so the types are generated locally against our exact
versions with [`kopium`](https://github.com/kube-rs/kopium) instead.

## Regenerate

Run from `crates/gateway-api/`. kopium records the command line in each file's
header, so the CRDs are read by bare name from a scratch directory: the header
then names the file, not a path on the machine that ran it.

```sh
GWVER=v1.7.0
out=$PWD
crds=$(mktemp -d)
base="https://raw.githubusercontent.com/kubernetes-sigs/gateway-api/$GWVER/config/crd/standard"
for f in gatewayclasses gateways httproutes grpcroutes referencegrants tcproutes udproutes \
         listenersets backendtlspolicies; do
  curl -sSfL "$base/gateway.networking.k8s.io_${f}.yaml" -o "$crds/${f}.yaml"
done

cargo install kopium --version 0.24.0 --locked
(
  cd "$crds"
  kopium -f gatewayclasses.yaml  > "$out/src/gatewayclass.rs"
  kopium -f gateways.yaml        > "$out/src/gateway.rs"
  kopium -f httproutes.yaml      > "$out/src/httproute.rs"
  # `v1` alone, served and stored since Gateway API v1.1: a cluster on v1.0
  # serves only `v1alpha2`, the probe takes a 404 there and GRPCRoute stays off.
  kopium -f grpcroutes.yaml      > "$out/src/grpcroute.rs"
  kopium -f tcproutes.yaml       > "$out/src/tcproute.rs"
  kopium -f udproutes.yaml       > "$out/src/udproute.rs"
  kopium -f listenersets.yaml    > "$out/src/listenerset.rs"
  # NOT bare: see "Pin the served version" below.
  kopium --api-version=v1beta1 -f referencegrants.yaml > "$out/src/referencegrant.rs"
  # Pinned to v1, the only version it serves (v1alpha3 is declared, not served).
  kopium --api-version=v1 -f backendtlspolicies.yaml > "$out/src/backendtlspolicy.rs"
)

# Required post-processing — see below. Not optional.
python3 scripts/add-unknown-variants.py
cargo fmt
```

Review the diff of the generated files against the release notes: from v1.6.1
to v1.7.0 the only change for these kinds is `HTTPRouteRules.retry`
(`attempts`, `backoff`, `codes`), which the builder reads and reports
(`Problem::RetryUnsupported`). A field the builder does not read is a field
the controller ignores in silence while the route reads `Accepted`.

## Pin the served version

Without `--api-version`, kopium generates from the **highest-priority** version
the CRD declares — not the one every supported cluster serves.

`referencegrants` is the one that bites. Up to Gateway API v1.4 it served only
`v1beta1`; v1.5 added `v1` as a non-storage version. The bare command therefore
silently emits `version = "v1"`, nothing fails to compile, and on any cluster
running Gateway API < v1.5 the controller's `crd_served::<ReferenceGrant>` probe
takes a genuine 404 — so the whole Gateway API path drops to Ingress-only mode
behind a single `warn!` line. `v1beta1` is served across the entire range and is
still the storage version at v1.7.0.

Check the `version = "…"` line of every regenerated file in review.

## Post-processing: `Unknown` variants

kopium turns a CRD's `enum: [...]` into a **closed** Rust enum. Kubernetes API
enums are not closed — v1.6.1 added `CORS` to HTTPRoute's filter types, for
instance — and the reflector decodes a *list*, not one object at a time. A
member the build does not know therefore fails the whole page: the store never
syncs, the sync gate fires, and the controller exits. One object in one
namespace takes down all routing for its kind.

`scripts/add-unknown-variants.py` gives every generated enum a `#[serde(other)]
Unknown` landing place, which the builder reports as an unsupported feature.
The script is idempotent, so re-running it after a regeneration is safe.

Adding the variant makes the compiler point at every `match` that must decide
what to do with it. Decide **fail-closed**: a value we cannot name is not a
value we may guess at.

Generated with default `kopium` settings (`--schema=disabled`): the types deserialize Gateway API
objects and derive `kube::Resource`, but carry no JSON schema (we consume the CRDs, we do not
publish them). Do not hand-edit the generated files — regenerate, then run the post-processing
script above.
