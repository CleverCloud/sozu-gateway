#!/usr/bin/env bash
# End-to-end test for layer-4 routing through the Gateway API: a TCPRoute and a
# UDPRoute attached to TCP/UDP Gateway listeners, forwarded by Sōzu to echo
# backends, probed by an in-cluster socat client (see `l4_probe`).
#
# It also exercises the conflict path: a second TCPRoute claiming the same port
# must lose, say so on its own status, and — the part that matters — leave every
# other route serving. Last, each route is re-pointed at another Service, whose
# old cluster leaves in the same reconcile: the new one must answer, and no
# reconcile may fail.
set -euo pipefail
source "$(dirname "$0")/e2e-lib.sh"

TCP_PORT=9000
UDP_PORT=9001

# Send one line to the gateway Service and echo the reply.
#
# An in-cluster client rather than `kubectl port-forward`: port-forward is
# TCP-only, so a UDPRoute cannot be exercised through it at all. Talking to the
# Service also covers the piece the exposure table exists for — the Service port
# mapping onto Sōzu's in-pod bind — which a port-forward to the pod bypasses.
l4_probe() {
  local proto="$1" port="$2" payload="$3" target input=-
  # Sōzu (2.2.0 through 2.3.6, upstream sozu#1840, not planned) closes TCP sessions on a
  # client half-close. Keep the write side open after printf finishes so the
  # echo can return; -T5 still bounds the probe if no reply arrives.
  if [ "$proto" = tcp ]; then input=-,ignoreeof; fi
  target="socat -T5 $input $( [ "$proto" = udp ] && echo UDP-SENDTO || echo TCP ):${RELEASE}.${NS}:${port}"
  printf '%s\n' "$payload" | kubectl -n "$DEMO_NS" run "probe-${proto}-$RANDOM" \
    --rm -i --quiet --restart=Never --image=alpine/socat:1.8.0.0 \
    --command -- sh -c "$target" | tr -d '\r'
}

# Release the ports this suite claims, pass or fail. The suites share the demo
# namespace and run in sequence, and this one is the only one that *claims a
# socket*: leaving its TCPRoute behind would make a later suite contend for
# port 9000 with it.
#
# Only the routing objects. The echo Deployments and Services are shared demo
# fixtures other suites also apply, and deleting them here would race their
# recreation.
cleanup() {
  kubectl -n "$DEMO_NS" delete --ignore-not-found \
    tcproute/echo-tcp tcproute/echo-tcp-intruder udproute/echo-udp gateway/l4 \
    >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "==> context: $(kubectl config current-context)"
ensure_image
ensure_gateway_api_crds

# Only Helm can open a port on the Service, so the layer-4 ports are declared in
# the exposure table. The whole list is restated: --set on a list replaces it.
ensure_addon --set-json "exposure=[
  {\"name\":\"http\",\"port\":80,\"bind\":8080,\"protocol\":\"HTTP\",\"transport\":\"TCP\"},
  {\"name\":\"https\",\"port\":443,\"bind\":8443,\"protocol\":\"HTTPS\",\"transport\":\"TCP\"},
  {\"name\":\"echo-tcp\",\"port\":${TCP_PORT},\"bind\":${TCP_PORT},\"protocol\":\"TCP\",\"transport\":\"TCP\"},
  {\"name\":\"echo-udp\",\"port\":${UDP_PORT},\"bind\":${UDP_PORT},\"protocol\":\"UDP\",\"transport\":\"UDP\"}]"
ensure_demo_ns

echo "==> apply the Gateway API layer-4 example"
kubectl apply -f "$ROOT/examples/api-gateway/l4-routes.yaml" >/dev/null
kubectl rollout status deploy/echo-tcp -n "$DEMO_NS" --timeout 120s
kubectl rollout status deploy/echo-udp -n "$DEMO_NS" --timeout 120s
sleep 8

echo "==> routes report Accepted + ResolvedRefs"
for kind in tcproute/echo-tcp udproute/echo-udp; do
  accepted="$(kubectl -n "$DEMO_NS" get "$kind" \
    -o jsonpath='{.status.parents[0].conditions[?(@.type=="Accepted")].status}')"
  assert_eq "$accepted" "True" "$kind Accepted"
  refs="$(kubectl -n "$DEMO_NS" get "$kind" \
    -o jsonpath='{.status.parents[0].conditions[?(@.type=="ResolvedRefs")].status}')"
  assert_eq "$refs" "True" "$kind ResolvedRefs"
done

echo "==> the status parentRef keeps its sectionName"
section="$(kubectl -n "$DEMO_NS" get tcproute/echo-tcp \
  -o jsonpath='{.status.parents[0].parentRef.sectionName}')"
assert_eq "$section" "echo-tcp" "TCPRoute status parentRef.sectionName"

echo "==> Gateway listeners are Programmed with their routes attached"
for name in echo-tcp echo-udp; do
  programmed="$(kubectl -n "$DEMO_NS" get gateway/l4 \
    -o jsonpath="{.status.listeners[?(@.name=='$name')].conditions[?(@.type=='Programmed')].status}")"
  assert_eq "$programmed" "True" "listener $name Programmed"
  attached="$(kubectl -n "$DEMO_NS" get gateway/l4 \
    -o jsonpath="{.status.listeners[?(@.name=='$name')].attachedRoutes}")"
  assert_eq "$attached" "1" "listener $name attachedRoutes"
done

echo "==> raw TCP echo through the gateway (TCPRoute)"
assert_eq "$(l4_probe tcp "$TCP_PORT" hello-tcproute)" "hello-tcproute" \
  "TCPRoute echo round-trip"

echo "==> raw UDP echo through the gateway (UDPRoute)"
assert_eq "$(l4_probe udp "$UDP_PORT" hello-udproute)" "hello-udproute" \
  "UDPRoute echo round-trip"

echo "==> backends that prefix each echoed line with b"
# The conflict check below points its intruder at them, and the re-pointing
# check moves each route onto them: a reply says which Service sent it.
kubectl apply -f - >/dev/null <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: echo-tcp-b
  namespace: $DEMO_NS
spec:
  replicas: 1
  selector:
    matchLabels: { app: echo-tcp-b }
  template:
    metadata:
      labels: { app: echo-tcp-b }
    spec:
      containers:
        - name: socat
          image: alpine/socat:1.8.0.0
          args: ["TCP-LISTEN:${TCP_PORT},fork,reuseaddr", "SYSTEM:while read l; do echo b \$l; done"]
          ports:
            - name: tcp
              containerPort: ${TCP_PORT}
          readinessProbe:
            tcpSocket:
              port: tcp
---
apiVersion: v1
kind: Service
metadata:
  name: echo-tcp-b
  namespace: $DEMO_NS
spec:
  selector: { app: echo-tcp-b }
  ports:
    - name: tcp
      port: ${TCP_PORT}
      targetPort: tcp
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: echo-udp-b
  namespace: $DEMO_NS
spec:
  replicas: 1
  selector:
    matchLabels: { app: echo-udp-b }
  template:
    metadata:
      labels: { app: echo-udp-b }
    spec:
      containers:
        - name: socat
          image: alpine/socat:1.8.0.0
          args: ["UDP-RECVFROM:${UDP_PORT},fork", "SYSTEM:while read l; do echo b \$l; done"]
          ports:
            - name: udp
              containerPort: ${UDP_PORT}
              protocol: UDP
---
apiVersion: v1
kind: Service
metadata:
  name: echo-udp-b
  namespace: $DEMO_NS
spec:
  selector: { app: echo-udp-b }
  ports:
    - name: udp
      port: ${UDP_PORT}
      protocol: UDP
      targetPort: udp
EOF
kubectl rollout status deploy/echo-tcp-b -n "$DEMO_NS" --timeout 120s
kubectl rollout status deploy/echo-udp-b -n "$DEMO_NS" --timeout 120s

echo "==> a second route claiming the same port loses, and the first keeps serving"
# An intruder to echo-tcp itself would be a benign duplicate, not a contender,
# and one whose backend does not resolve would forward nothing even if it won:
# a resolved backend that answers differently shows which route holds the port.
kubectl apply -f - >/dev/null <<EOF
apiVersion: gateway.networking.k8s.io/v1
kind: TCPRoute
metadata:
  name: echo-tcp-intruder
  namespace: $DEMO_NS
spec:
  parentRefs:
    - name: l4
      sectionName: echo-tcp
  rules:
    - backendRefs:
        - name: echo-tcp-b
          port: $TCP_PORT
EOF
sleep 8

for route in echo-tcp echo-tcp-intruder; do
  accepted="$(kubectl -n "$DEMO_NS" get tcproute/"$route" \
    -o jsonpath='{.status.parents[0].conditions[?(@.type=="Accepted")].status}')"
  assert_eq "$accepted" "True" "$route attaches to the listener"
  reason="$(kubectl -n "$DEMO_NS" get tcproute/"$route" \
    -o jsonpath='{.status.parents[0].conditions[?(@.type=="Accepted")].reason}')"
  assert_eq "$reason" "Accepted" "$route acceptance reason"
done
attached="$(kubectl -n "$DEMO_NS" get gateway/l4 \
  -o jsonpath="{.status.listeners[?(@.name=='echo-tcp')].attachedRoutes}")"
assert_eq "$attached" "2" "both routes count as attached"
# An intruder whose backend does not resolve forwards nothing and passes every
# check above, so make sure it does contend: its backend resolves, and it is
# told which route holds the port.
refs="$(kubectl -n "$DEMO_NS" get tcproute/echo-tcp-intruder \
  -o jsonpath='{.status.parents[0].conditions[?(@.type=="ResolvedRefs")].status}')"
assert_eq "$refs" "True" "echo-tcp-intruder ResolvedRefs"
message="$(kubectl -n "$DEMO_NS" get tcproute/echo-tcp-intruder \
  -o jsonpath='{.status.parents[0].conditions[?(@.type=="Accepted")].message}')"
holder="$(grep -oE 'claimed by route [^ ]+' <<<"$message" || true)"
[ -n "$holder" ] || echo "       echo-tcp-intruder Accepted message: '$message'"
assert_eq "$holder" "claimed by route $DEMO_NS/echo-tcp" \
  "echo-tcp-intruder loses the port to echo-tcp"

# The point of settling this in the builder: the losing route must not take the
# reconcile down with it, so unrelated traffic keeps flowing. An unprefixed
# reply also says it is still echo-tcp, not the intruder's echo-tcp-b, that
# answers on the port.
assert_eq "$(l4_probe tcp "$TCP_PORT" still-serving)" "still-serving" \
  "traffic survives a conflicting route, still served by the older one"

echo "==> re-pointing each route at another Service retires the old cluster cleanly"
# e2e.sh's Ingress switch, at layer 4. Since Sōzu 2.3.0 a RemoveCluster also
# drops the cluster's frontends, and the diff leaves their removal out: without
# the translator spelling it out again, the moved frontend is added while the
# old cluster still holds the address, and every reconcile fails with the old
# Service still serving (measured on Sōzu 2.3.2, TCP and UDP alike). The
# `b` backends prefix each echoed line, so a reply says which Service sent it.

# The intruder has served its purpose: release it before the swap.
kubectl -n "$DEMO_NS" delete tcproute/echo-tcp-intruder >/dev/null
for route in tcproute/echo-tcp udproute/echo-udp; do
  kubectl -n "$DEMO_NS" patch "$route" --type=json --field-manager=e2e-swap \
    -p "[{\"op\":\"replace\",\"path\":\"/spec/rules/0/backendRefs/0/name\",\"value\":\"${route#*/}-b\"}]" \
    >/dev/null
done
# The first patch's time bounds both.
swapped_at="$(changed_at "$DEMO_NS" tcproute/echo-tcp e2e-swap)"
wait_for "b swap-tcp" "TCPRoute answers from echo-tcp-b" l4_probe tcp "$TCP_PORT" swap-tcp
wait_for "b swap-udp" "UDPRoute answers from echo-udp-b" l4_probe udp "$UDP_PORT" swap-udp
assert_no_failed_reconcile_since "$swapped_at" "no reconcile failed since the swap"

echo "==> gateway l4 e2e DONE"
