# Gateway API conformance runner

This runner calls the official Gateway API **v1.7.0** suite at
[`e26d183dbbc1bb782b78addbd26faba03955c152`](https://github.com/kubernetes-sigs/gateway-api/tree/e26d183dbbc1bb782b78addbd26faba03955c152/conformance).
Its fixtures and assertions are unchanged. The small Go wrapper sets Kubernetes client
QPS/Burst to **100/200**, validates exact upstream ShortNames, lists the cluster-scoped fixtures
the pinned manifests declare and the features of each upstream profile, and checks published
addresses from the runner Pod before starting the suite. Neither fixture addresses nor Gateway
status addresses are overridden. The one timeout raised is `DeleteTimeout`, from 30 s to
**120 s**: since v1.7.0 the suite waits for every fixture it deletes, and its base namespace,
holding several Deployments, outlasts 30 s on a real cluster, which fails the whole run in
cleanup. It bounds no wait on the controller, which sets no finalizers. The image is built with
Docker (Go 1.27, as the v1.7.0 module requires); no Go installation is needed locally or in CI.
`just conformance-image` builds it and tests the wrapper's selection validation and its fixture
and profile listings.

## Run against an existing test cluster

Requirements: Python 3, kubectl, an explicit context, standard Gateway API v1.7.0 CRDs (the
suite refuses to start on another bundle version; the v1.7.0 bundle also installs a
ValidatingAdmissionPolicy that refuses any older bundle afterwards), and a GatewayClass accepted
by the controller. On a cluster shared with the e2e suites, `GWAPI_VERSION` in
[scripts/e2e-lib.sh](../../scripts/e2e-lib.sh) must name v1.7.0 too: once this bundle is in, the
policy refuses an older one, so `just e2e*` fails installing its CRDs, and after an e2e run has
installed an older one, the suite refuses to start. The controller's publish Service must have
real LoadBalancer addresses reachable from a Pod and expose HTTP port 80. The suite reads them
from the Gateways' `status.addresses`, which the controller fills while
`rbac.allowGatewayStatusWrites` is on (the chart's default); [values.yaml](values.yaml) lists the
HTTP/HTTPS/TCP/UDP ports used by the suite, each on its own bind, and turns on `sozu.h2cPriorKnowledge` (Sōzu 2.3.4
or later) for the suite's h2c client. Review those values before applying them to an existing
deployment.

Use a dedicated test cluster. The official suite deletes entire fixture namespaces, including
its base namespaces. The script refuses any existing `gateway-conformance-*` or `gateway-api-*`
namespace (the latter are the ListenerSet tests') and uses a separate `sozu-gateway-conformance`
namespace as its runner and concurrency guard. The suite also deletes its cluster-scoped
`gatewayclass-observed-generation-bump` fixture; the script refuses that name when it already
exists. Both guards are checked again immediately before starting the suite, and the run stops
there if the runner's catalog lists a fixture namespace, or any other object the pinned
manifests declare without a namespace, that they do not cover. Objects the suite's Go code
creates are not in that listing; in v1.7.0 all of them are namespaced. The run also stops if
the core features of the selected profiles are not the ones the script selects tests by. The
runner's ClusterRole can also list ServiceAccounts and write the status of Gateways, routes,
BackendTLSPolicies and ListenerSets, never of GatewayClasses: v1.7.0 tests seed status the way
another controller would. It does not alter an existing gateway Deployment, Service, exposure
configuration or CRDs.

```sh
python3 tests/conformance/run.py \
  --context my-test-cluster --gateway-class sozu \
  --gateway-service sozu-system/sozu-gateway \
  --runner-image my-registry/gateway-conformance:v1.7.0 \
  --controller-revision <full-sha-of-built-controller-checkout> \
  --tests HTTPRouteSimpleSameNamespace,HTTPRouteExactPathMatching \
  --output results/focused-2026-12-01
```

By default the script builds and pushes the runner image. Use `--kind-name NAME` to load the
built image into Kind instead, or `--skip-build --runner-image registry/image@sha256:...` for
an image already built from this Dockerfile. The latter also works without local Docker.
`--controller-revision` identifies the checkout used to build the deployed controller, which may
differ from the harness checkout. By default the report's implementation version combines that
SHA with the Sōzu image actually selected by the publish Service. A release run passes its
semantic version instead, `--implementation-version v0.6.0` for example, the only form upstream
lists in its implementations table; the SHA and the Sōzu image stay in metadata. That version
must be the tag of every controller image the publish Service selects (with or without the
leading `v`), so deploy the release by tag rather than by digest; otherwise the run stops before
creating anything. A Service without a Pod selector, or Pods with mixed Sōzu image versions, is
rejected. Image references and runtime image IDs are retained in metadata. The output directory
must not exist; a second run cannot overwrite evidence from the first.

Omit `--tests` to run the complete HTTP/TCP/UDP campaign. It declares the extended features
whose every selected test passed against 7edc47b with the v1.7.0 suite on 2026-12-01: response
header modification, scheme redirect, host rewrite, named route rules, parentRef port, and the
WebSocket and h2c backend protocols. That campaign was a full run with h2c off, where every test
of those features passed but the h2c one, and a focused run with h2c on, where the h2c test
passed; a full campaign with this overlay, h2c on throughout, has not run yet. Method matching, declared until v1.6.2, is not
declared: it has never passed. A targeted run opts into every feature required by its requested
tests so a valid name cannot silently disappear behind feature selection. Unknown, misspelled,
empty and duplicate ShortNames are rejected. Targeted runs are regression checks, not full
conformance reports.

## Results and cleanup

Each output directory contains:

- `suite.log`: unfiltered Go output, including final subtest verdicts;
- `report.yaml` for full campaigns or `focused-report.yaml` for selected tests: the unmodified
  upstream report, when the suite reached report generation;
- `metadata.json`: suite SHA, exact command, selected tests, timestamps, Kubernetes version,
  published Service addresses/ports, controller and runner image identities, built controller SHA,
  reported implementation version, optional PR head SHA, report scope, exit and cleanup status;
- `catalog.json`: names and feature requirements compiled from the pinned upstream suite, the
  cluster-scoped fixtures its manifests declare and the features of each profile;
- `runner-resources.json` and `exit-code`: the runner/RBAC manifest and final process status.

Exit 1 means a selected assertion failed. Exit 2 means an orchestration or incomplete-execution
error with no recorded selected failure; the original suite process status is retained separately.
An interrupted run exits 130. A selected FAIL remains a failure. A selected SKIP, missing final
verdict, missing report or missing successful wrapper verdict cannot produce a successful exit. A full campaign currently
has known failures; this script does not waive them or convert an expected partial result into
CI success. Compare individual final Go verdicts with the latest recorded campaign
([run log](../../docs/E2E-RESULTS.md), reports under [docs/conformance](../../docs/conformance/))
to distinguish regressions from existing limits; the latest, of 2026-12-01, ran this v1.7.0 suite,
and the earlier rows ran v1.6.2, whose GATEWAY-HTTP core counts 37 tests where v1.7.0 counts 40.
A PASS alone does not prove assertions ran:
upstream `UDPRouteNotAllowedByListeners` can return without them when TLSRoute is absent.

The suite's standard `namespace-annotations` option records an execution UUID without changing
namespace selector labels. Normal fixture cleanup remains upstream. After interruption the
script stops its runner, then deletes only fixture namespaces bearing that UUID; deletion uses
UID preconditions so a replacement object cannot be removed. It also deletes only the runner
namespace and cluster RBAC objects it created. The namespace annotation does **not** establish
ownership of the GatewayClass fixture: only upstream normal cleanup removes it. If execution
stops before upstream cleanup, that class may remain. The script records its name and UID in
`retained_fixture_gateway_classes`, reports a cleanup error and leaves it for manual inspection;
it never adopts or deletes an unowned class. The next run refuses the remaining fixture.
Artifact collection does not request Secrets or kubeconfig credentials.
Review `cleanup_errors` after an aborted or disconnected run; cleanup
requires API access and cannot be guaranteed after a hard kill or machine loss.

## CI and local Kind

The workflow runs these baseline checks on every PR and master push:
`HTTPRouteSimpleSameNamespace`, `HTTPRouteExactPathMatching`, `HTTPRouteCrossNamespace`,
`TCPRouteParentRefPortAndSectionName` and `UDPRoute`. Their final Go verdicts passed against
master 431017f in the recorded v1.6.2 campaign, and against 7edc47b with the v1.7.0 suite on
2026-12-01. Workflow dispatch accepts exact `run_test` names, or `mode=full` with no test
selection. Full mode retains its real failing exit until the implementation meets every selected
assertion. Artifacts are uploaded even on failure. CI records the merge checkout SHA actually
used for the controller image and records the PR head SHA separately for traceability. It never substitutes the
PR head for a merge revision that was built. `kind.sh` requires a clean checkout before creating
the cluster so a SHA cannot silently describe a build with local modifications. The controller
image also carries that SHA in `org.opencontainers.image.revision`.

The initial Docker/Kind focused path passed in
[CI run 34479229109](https://github.com/CleverCloud/sozu-gateway/actions/runs/34479229109).
This records the five-test baseline run, not a full-profile pass.

[Kind 0.32.0](https://github.com/kubernetes-sigs/kind/releases/tag/v0.32.0) runs
Kubernetes 1.36.1 using the release's pinned node-image digest. The workflow installs
[kubectl 1.36.1](https://kubernetes.io/docs/tasks/tools/install-kubectl-linux/) and
[Helm 3.21.4](https://github.com/helm/helm/releases/tag/v3.21.4).
[MetalLB 0.16.0](https://github.com/metallb/metallb/releases/tag/v0.16.0) supplies actual
LoadBalancer VIPs on the Kind Docker network; the runner reaches those published addresses
from a Pod. The [standard CRD bundle](https://github.com/kubernetes-sigs/gateway-api/releases/tag/v1.7.0)
is installed server-side without alteration. Locally, after installing those tools:

```sh
bash tests/conformance/kind.sh conformance-local
python3 tests/conformance/run.py \
  --context kind-conformance-local --gateway-class sozu \
  --gateway-service sozu-system/sozu-gateway \
  --runner-image sozu-gateway-conformance:local --skip-build \
  --controller-revision <full-sha-of-built-controller-checkout> \
  --tests HTTPRouteSimpleSameNamespace --output results/local
kind delete cluster --name conformance-local
```

`kind.sh` refuses an existing cluster name. It builds the repository's controller Dockerfile and
the runner Dockerfile, loads both images and installs the repository chart. The workflow deletes
only its uniquely named Kind cluster. Beside HTTP 80 and HTTPS 443, the supplied `values.yaml`
exposes the other listener ports the suite declares: HTTP 5300 (next to UDP 5300, for
`TCPRouteInvalidNonTCPListener`), 8080 and 8090, and HTTPS 6443, 7443 and 8443. Each binds its
own port (15300, 18080, 18090, 16443, 17443, 18443): 8080 and 8443 already hold the first HTTP
and HTTPS listeners, and the controller refuses two entries on one bind number whatever their
transport. `just chart-lint` renders the overlay.

`just conformance-test` tests ShortName validation, final verdict classification, fixture guards,
profile drift, the release version check and namespace ownership without Docker or a cluster.
Docker builds additionally run the Go selection, fixture-listing and profile-listing tests.
