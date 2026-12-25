# sozu-gateway — developer + release tasks.
#
# Container image + chart artifacts are published to ghcr.io under the
# CleverCloud org (see .github/workflows/release.yml). Override variables on the
# command line, e.g. `just IMAGE=my/repo TAG=v0.2.0 image`.

IMAGE := "ghcr.io/clevercloud/sozu-gateway-controller"
TAG := "dev"
# Helm chart SemVer derived from TAG (v0.2.0 -> 0.2.0; dev -> dev).
CHART_VERSION := trim_start_match(TAG, "v")
CHART := "charts/sozu-gateway"
HELM_RELEASE := "sozu-gateway"
HELM_NS := "sozu-system"

# List the available recipes.
default:
    @just --list

# Build + test.
all: build test

# `--locked` here and below: Cargo.lock holds the crate versions Sōzu validates
# tenant input with, so a lock that no longer matches the manifests fails the
# recipe instead of being re-resolved silently. After editing a Cargo.toml, run
# `cargo check` and commit the updated lock with it.

# Build the whole workspace.
build:
    cargo build --locked --workspace

# Unit + golden/snapshot tests.
test:
    cargo test --locked --workspace

# CI gate: fmt check + clippy -D warnings.
lint: fmt-check clippy

# Format the workspace (write).
fmt:
    cargo fmt

# Check formatting without writing.
fmt-check:
    cargo fmt --check

# Clippy with warnings denied.
clippy:
    cargo clippy --locked --workspace --all-targets -- -D warnings

# Build the controller container image ({{IMAGE}}:{{TAG}}).
image:
    docker build -t {{IMAGE}}:{{TAG}} .

# Lint + render the Helm chart (also with rbac.allowStatusWrites=true, both
# sides of the metrics switch + the ServiceMonitor path, and a digest-pinned
# image).
chart-lint:
    helm lint {{CHART}}
    helm template {{HELM_RELEASE}} {{CHART}} > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set rbac.allowStatusWrites=true > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set replicaCount=1 > /dev/null
    # The controller probes ListenerSet, GRPCRoute and BackendTLSPolicy at
    # startup (the last even without the core kinds) and a 403 there is fatal,
    # so the grants must ship with the watches; their status writes ride the
    # status flag.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml | grep -qx '      - listenersets'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml | grep -qx '      - listenersets/status'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml --set rbac.allowGatewayStatusWrites=false)" && ! printf '%s\n' "$out" | grep -q 'listenersets/status'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml | grep -qx '      - backendtlspolicies'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml | grep -qx '      - backendtlspolicies/status'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml --set rbac.allowGatewayStatusWrites=false)" && ! printf '%s\n' "$out" | grep -q 'backendtlspolicies/status'
    # ConfigMaps are read for policy status alone: no status write, no grant.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml | grep -qx '    resources: \["configmaps"\]'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml --set rbac.allowGatewayStatusWrites=false)" && ! printf '%s\n' "$out" | grep -q '"configmaps"'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml | grep -qx '      - grpcroutes'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml | grep -qx '      - grpcroutes/status'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/rbac.yaml --set rbac.allowGatewayStatusWrites=false)" && ! printf '%s\n' "$out" | grep -q 'grpcroutes/status'
    # Timeouts: non-default values, and the HSTS sub-table they share a file with.
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.timeouts.front=45 --set sozu.timeouts.request=8 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts.enabled=true > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.timeouts=null > /dev/null
    # An HSTS max-age of 0 is how browsers are told to forget the policy, so it
    # is rendered on presence: without the key Sōzu advertises a year. A removed
    # key still leaves Sōzu's default.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true | grep -qx '    max_age = 31536000'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set sozu.hardening.hsts.maxAge=0 | grep -qx '    max_age = 0'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set sozu.hardening.hsts.maxAge=null)" && printf '%s\n' "$out" | grep -qF '[listeners.hsts]' && ! printf '%s\n' "$out" | grep -q max_age
    # A quoted whole number is that number, in decimal, and an empty max-age is
    # an unset one: releases passing them (--set-string, quotes in a values file)
    # render as they did.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.maxAge=0 | grep -qx '    max_age = 0'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.maxAge=31536000 | grep -qx '    max_age = 31536000'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.maxAge=010 | grep -qx '    max_age = 10'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.maxAge=4294967295 | grep -qx '    max_age = 4294967295'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.maxAge=)" && printf '%s\n' "$out" | grep -qF '[listeners.hsts]' && ! printf '%s\n' "$out" | grep -q max_age
    # So does a switch whose spelling rendered what it says.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set-string sozu.hardening.hsts.enabled=true | grep -qF '[listeners.hsts]'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=yes | grep -qF '[listeners.hsts]'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=0)" && ! printf '%s\n' "$out" | grep -qF '[listeners.hsts]'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.includeSubdomains=true | grep -qx '    include_subdomains = true'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.includeSubdomains=false | grep -qx '    include_subdomains = false'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.preload=true | grep -qx '    preload = true'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.hardening.hsts.enabled=true --set-string sozu.hardening.hsts.preload=false | grep -qx '    preload = false'
    # A max-age Sōzu cannot parse stops it from starting, and a coerced string
    # would be another policy than the one asked for ("1y" reads as 0, "false"
    # as on), so each must fail the render, naming the value.
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts.maxAge=1y 2>&1 | grep -q 'sozu.hardening.hsts.maxAge must be a whole number of seconds, got 1y (string)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.maxAge=-5 2>&1 | grep -qF 'sozu.hardening.hsts.maxAge must be a whole number of seconds, got -5 (string)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.maxAge=+5 2>&1 | grep -qF 'sozu.hardening.hsts.maxAge must be a whole number of seconds, got +5 (string)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.maxAge=1.5 2>&1 | grep -qF 'sozu.hardening.hsts.maxAge must be a whole number of seconds, got 1.5 (string)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.maxAge=1e3 2>&1 | grep -qF 'sozu.hardening.hsts.maxAge must be a whole number of seconds, got 1e3 (string)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.maxAge=' 5' 2>&1 | grep -qF 'sozu.hardening.hsts.maxAge must be a whole number of seconds, got  5 (string)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-json sozu.hardening.hsts.maxAge=1.5 2>&1 | grep -q 'sozu.hardening.hsts.maxAge must be a whole number of seconds, got 1.5'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts.maxAge=-5 2>&1 | grep -q 'sozu.hardening.hsts.maxAge must be at least 0, got -5'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.maxAge=4294967296 2>&1 | grep -q 'sozu.hardening.hsts.maxAge is 4294967296, past the u32'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts.maxAge=4294967296 2>&1 | grep -q 'sozu.hardening.hsts.maxAge is 4294967296, past the u32'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.enabled=false 2>&1 | grep -q 'sozu.hardening.hsts.enabled must be true or false, got false (string)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.hardening.hsts.includeSubdomains=yes 2>&1 | grep -q 'sozu.hardening.hsts.includeSubdomains must be true or false'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts.preload=1 2>&1 | grep -q 'sozu.hardening.hsts.preload must be true or false'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts=true 2>&1 | grep -q 'sozu.hardening.hsts must be a mapping'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts=false 2>&1 | grep -q 'sozu.hardening.hsts must be a mapping'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.hsts=null 2>&1 | grep -q 'sozu.hardening.hsts must be a mapping'
    # A timeout Sōzu could not load must fail the render, not the proxy's boot.
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.timeouts.conect=1 > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.timeouts.front=true > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.timeouts.connect=5000000000 > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.timeouts=5 > /dev/null 2>&1
    # The buffer pool is always rendered — left to Sōzu it is 1000, about 500
    # connections per worker — and a removed key (as --reuse-values from a
    # pre-key release replays) still gets the chart default. A values-file
    # number is a float, so a large one must not reach TOML as `1e+06`.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml | grep -qx '    max_buffers = 20000'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.maxBuffers=null | grep -qx '    max_buffers = 20000'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set-json sozu.maxBuffers=1000000 | grep -qx '    max_buffers = 1000000'
    # The per-IP default keeps Sōzu's unlimited 0, is rendered on presence, and
    # an override reaches the file.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml | grep -qx '    max_connections_per_ip = 0'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.maxConnectionsPerIp=64 | grep -qx '    max_connections_per_ip = 64'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.maxConnectionsPerIp=null)" && ! printf '%s\n' "$out" | grep -q max_connections_per_ip
    # A value Sōzu cannot parse fails the whole config file and the proxy's
    # boot, so it must fail the render instead.
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.maxBuffers=1 > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.maxBuffers=20k > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set-json sozu.maxBuffers=1.5 > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.maxConnectionsPerIp=-1 > /dev/null 2>&1
    # A string must fail on its type: coerced, "abc" would become 0 and pass
    # the lower bound as "unlimited". The upper bound is the chart's sanity
    # ceiling, well below what Sōzu's u64 fields could parse.
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.maxConnectionsPerIp=abc > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.maxConnectionsPerIp=4294967296 > /dev/null 2>&1
    # Cleartext HTTP/2 by prior knowledge is off unless asked for, and off means
    # the key is absent, not false: a Sōzu older than 2.3.4 refuses to start
    # with it in its config. A removed key (as --reuse-values from a pre-key
    # release replays) is off too. On, it lands on every HTTP listener and no
    # HTTPS one (the multi-listener fixture below checks it per listener).
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml | python3 scripts/check-listener-config.py --h2c off
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.h2cPriorKnowledge=false | python3 scripts/check-listener-config.py --h2c off
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.h2cPriorKnowledge=null | python3 scripts/check-listener-config.py --h2c off
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --set sozu.h2cPriorKnowledge=true | python3 scripts/check-listener-config.py --h2c on
    # The value is a boolean or nothing. The Sōzu release it needs is the
    # chart's floor, checked below whatever this value is.
    # The conformance overlay renders, with h2c on each of its HTTP listeners.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml --values tests/conformance/values.yaml | python3 scripts/check-listener-config.py --h2c on
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.h2cPriorKnowledge=yes 2>&1 | grep -q 'sozu.h2cPriorKnowledge must be true or false'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.h2cPriorKnowledge=true 2>&1 | grep -q 'sozu.h2cPriorKnowledge must be true or false'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.h2cPriorKnowledge=1 2>&1 | grep -q 'sozu.h2cPriorKnowledge must be true or false'
    # The data plane must be Sōzu 2.3.4 or later, whatever else is set: the
    # controller sends REGEX_PATH rules, which older releases refuse, and
    # `helm upgrade --reuse-values` from a chart up to v0.5.0 replays a 2.1 or
    # 2.2 tag. The message names that trap and its fix. A tag is read with or
    # without a `v`, before a digest (`tag@sha256:…` is how this chart pins
    # Sōzu by digest) or a suffix, and compared as a version, not as text; one
    # that names no version (`latest`, a commit SHA) is taken on trust.
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=2.2.1 2>&1 | grep -q 'image.sozu.tag is "2.2.1", but this chart needs Sōzu 2.3.4 or later.*--reuse-values.*--reset-then-reuse-values (Helm 3.14+) in its place.*drop the pin or move it to the release this chart ships.*never below 2.3.4'
    # Checked before `exposure`: a `--reuse-values` replay of a release that
    # predates that key (v0.1.0, v0.2.0) must get this message, whose fix also
    # brings the key's default back, not the exposure error.
    helm template {{HELM_RELEASE}} {{CHART}} --set exposure=null --set image.sozu.tag=2.1.0 2>&1 | grep -q 'needs Sōzu 2.3.4 or later'
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=2.3.3 2>&1 | grep -q 'needs Sōzu 2.3.4 or later'
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=v2.3.3 2>&1 | grep -q 'needs Sōzu 2.3.4 or later'
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=2.3.3-rc.1 2>&1 | grep -q 'needs Sōzu 2.3.4 or later'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string image.sozu.tag=2.2.1@sha256:0000000000000000000000000000000000000000000000000000000000000000 2>&1 | grep -q 'needs Sōzu 2.3.4 or later'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.h2cPriorKnowledge=true --set image.sozu.tag=2.3.2 2>&1 | grep -q 'needs Sōzu 2.3.4 or later.*With sozu.h2cPriorKnowledge on, an older Sōzu does not even start'
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=2.3.4 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=2.3.7 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=v2.3.7 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set image.sozu.tag=2.10.0 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set-string image.sozu.tag=2.3.7@sha256:0000000000000000000000000000000000000000000000000000000000000000 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.h2cPriorKnowledge=true --set image.sozu.tag=2.3.4 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.h2cPriorKnowledge=true --set image.sozu.tag=latest > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set-string image.sozu.tag=026a1fb8709f47928f1696cca54b81caca96ce64 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set metrics.serviceMonitor.enabled=true > /dev/null
    # The controller refuses header matches on what Sōzu sets before routing,
    # so the listener options that change it must reach the controller too.
    ! helm template {{HELM_RELEASE}} {{CHART}} | grep -qE 'SOZU_GW_SOZU_(ID_HEADER|X_REAL_IP)'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.sozuIdHeader=X-Trace-Id | grep -A1 SOZU_GW_SOZU_ID_HEADER | grep -q '"X-Trace-Id"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.sendXRealIp=true | grep -q SOZU_GW_SOZU_X_REAL_IP
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.hardening.elideXRealIp=true | grep -q SOZU_GW_SOZU_X_REAL_IP
    # GatewayClass status claims h2c, and HTTP listeners admit GRPCRoutes, only
    # with prior knowledge on, so the controller hears the same value Sōzu's
    # listeners are rendered from.
    ! helm template {{HELM_RELEASE}} {{CHART}} | grep -q SOZU_GW_SOZU_H2C_PRIOR_KNOWLEDGE
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.h2cPriorKnowledge=null | grep -q SOZU_GW_SOZU_H2C_PRIOR_KNOWLEDGE
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.h2cPriorKnowledge=true | grep -A1 SOZU_GW_SOZU_H2C_PRIOR_KNOWLEDGE | grep -q '"true"'
    # Both sides of the metrics switch, asserted rather than merely rendered.
    helm template {{HELM_RELEASE}} {{CHART}} | grep -q SOZU_GW_METRICS_LISTEN
    ! helm template {{HELM_RELEASE}} {{CHART}} --set metrics.enabled=false | grep -q SOZU_GW_METRICS_LISTEN
    # Per-cluster metrics can wedge Sōzu workers, so they stay off unless asked
    # for, and never ride along when the endpoint itself is off.
    ! helm template {{HELM_RELEASE}} {{CHART}} | grep -q SOZU_GW_METRICS_PER_CLUSTER
    helm template {{HELM_RELEASE}} {{CHART}} --set metrics.perCluster=true | grep -A1 SOZU_GW_METRICS_PER_CLUSTER | grep -q '"true"'
    ! helm template {{HELM_RELEASE}} {{CHART}} --set metrics.perCluster=true --set metrics.enabled=false | grep -q SOZU_GW_METRICS_PER_CLUSTER
    # The watch bound is rendered on presence, not truthiness: the binary
    # defaults to 60 and reads 0 as the opt-out, so an explicit 0 must reach
    # the container, while an absent key (`null` removes it, as
    # --reuse-values from a pre-key release would) leaves the binary default.
    helm template {{HELM_RELEASE}} {{CHART}} | grep -A1 SOZU_GW_WATCH_TIMEOUT_SECS | grep -q '"60"'
    helm template {{HELM_RELEASE}} {{CHART}} --set controller.watchTimeoutSecs=0 | grep -A1 SOZU_GW_WATCH_TIMEOUT_SECS | grep -q '"0"'
    ! helm template {{HELM_RELEASE}} {{CHART}} --set controller.watchTimeoutSecs=null | grep -q SOZU_GW_WATCH_TIMEOUT_SECS
    # The log format is text unless asked for, also when the key is absent (as
    # --reuse-values from a pre-key release replays), and one the controller
    # would refuse at startup must fail the render instead. The provisioner and
    # its Gateway template are checked in test_gateway_instances.py.
    helm template {{HELM_RELEASE}} {{CHART}} | grep -A1 SOZU_GW_LOG_FORMAT | grep -q '"text"'
    helm template {{HELM_RELEASE}} {{CHART}} --set controller.logFormat=null | grep -A1 SOZU_GW_LOG_FORMAT | grep -q '"text"'
    helm template {{HELM_RELEASE}} {{CHART}} --set controller.logFormat=json | grep -A1 SOZU_GW_LOG_FORMAT | grep -q '"json"'
    helm template {{HELM_RELEASE}} {{CHART}} --set controller.logFormat=yaml 2>&1 | grep -q 'controller.logFormat must be "text" or "json", got yaml'
    # Health checks are off unless asked for, and the whole block is always
    # rendered from the chart's defaults — also when it is absent, as
    # --reuse-values from a release predating it replays values. A value the
    # controller would refuse at startup must fail the render instead.
    helm template {{HELM_RELEASE}} {{CHART}} | grep -A1 SOZU_GW_DEFAULT_HEALTH_CHECK | grep -q '"off"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.mode=false | grep -A1 SOZU_GW_DEFAULT_HEALTH_CHECK | grep -q '"off"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck=null | grep -A1 SOZU_GW_HEALTH_CHECK_INTERVAL_SECS | grep -q '"3"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.mode=tcp --set sozu.healthCheck.timeoutSeconds=null | grep -A1 SOZU_GW_HEALTH_CHECK_TIMEOUT_SECS | grep -q '"2"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.mode=tcp | grep -A1 SOZU_GW_DEFAULT_HEALTH_CHECK | grep -q '"tcp"'
    helm template {{HELM_RELEASE}} {{CHART}} --set-json sozu.healthCheck.intervalSeconds=1000000 | grep -A1 SOZU_GW_HEALTH_CHECK_INTERVAL_SECS | grep -q '"1000000"'
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.mode=http > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.intervalSeconds=0 > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.timeoutSeconds=2s > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.interval=3 > /dev/null 2>&1
    # The traffic policy: Local on a LoadBalancer Service unless set, only what is
    # set on a NodePort one, and never on a type that has none, where the apiserver
    # refuses the field and an older chart's replayed default must still render.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/service.yaml | grep -qx '  externalTrafficPolicy: Local'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/service.yaml --set service.externalTrafficPolicy=Cluster | grep -qx '  externalTrafficPolicy: Cluster'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/service.yaml --set service.type=NodePort)" && ! printf '%s\n' "$out" | grep -q externalTrafficPolicy
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/service.yaml --set service.type=NodePort --set service.externalTrafficPolicy=Local | grep -qx '  externalTrafficPolicy: Local'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/service.yaml --set service.type=NodePort --set service.externalTrafficPolicy=Cluster | grep -qx '  externalTrafficPolicy: Cluster'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/service.yaml --set service.type=ClusterIP --set service.externalTrafficPolicy=Local)" && ! printf '%s\n' "$out" | grep -q externalTrafficPolicy
    # Services choose their own check unless the operator says no, which only a
    # real `false` does: a quoted one must fail the render, not be ignored.
    # Instances provisioned per Gateway follow the same value.
    helm template {{HELM_RELEASE}} {{CHART}} | grep -A1 SOZU_GW_HEALTH_CHECK_SERVICE_ANNOTATIONS | grep -q '"true"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck=null | grep -A1 SOZU_GW_HEALTH_CHECK_SERVICE_ANNOTATIONS | grep -q '"true"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.serviceAnnotations=null | grep -A1 SOZU_GW_HEALTH_CHECK_SERVICE_ANNOTATIONS | grep -q '"true"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.healthCheck.serviceAnnotations=false | grep -A1 SOZU_GW_HEALTH_CHECK_SERVICE_ANNOTATIONS | grep -q '"false"'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/gateway-provisioner.yaml --set gatewayProvisioning.enabled=true --set sozu.healthCheck.serviceAnnotations=false | grep -q '"name":"SOZU_GW_HEALTH_CHECK_SERVICE_ANNOTATIONS","value":"false"'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.healthCheck.serviceAnnotations=false 2>&1 | grep -q 'sozu.healthCheck.serviceAnnotations must be true or false'
    helm template {{HELM_RELEASE}} {{CHART}} --set replicaCount=2 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set replicaCount=3 > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set rbac.allowGatewayStatusWrites=false > /dev/null
    helm template {{HELM_RELEASE}} {{CHART}} --set-json 'exposure=[{"name":"http","port":80,"bind":8080,"protocol":"HTTP","transport":"TCP"},{"name":"https","port":443,"bind":8443,"protocol":"HTTPS","transport":"TCP"},{"name":"pg","port":5432,"bind":5432,"protocol":"TCP","transport":"TCP"},{"name":"dns","port":5353,"bind":5353,"protocol":"UDP","transport":"UDP"}]' > /dev/null
    # A budget with neither bound is accepted by the apiserver and then blocks
    # every drain, so it must fail the render instead.
    ! helm template {{HELM_RELEASE}} {{CHART}} --set pdb.maxUnavailable=null > /dev/null 2>&1
    # A drain that cannot fit inside the grace period, or that is not a whole
    # number of seconds, must fail the render rather than the Pod's shutdown.
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.drain.enabled=false > /dev/null
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.drain.delaySeconds=40 > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.drain.delaySeconds=-1 > /dev/null 2>&1
    ! helm template {{HELM_RELEASE}} {{CHART}} --set sozu.drain.gracePeriodSeconds=30s > /dev/null 2>&1
    # An explicit 0 delay is a delay of 0, not the default: it reaches the hook,
    # and the whole grace period is left to the drain. A removed key gets 5.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set sozu.drain.delaySeconds=0 | grep -A2 -x '                  - drain' | tr -d ' \n' | grep -qxF -- '-drain-"0"-"40000"'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set sozu.drain.delaySeconds=null | grep -A2 -x '                  - drain' | tr -d ' \n' | grep -qxF -- '-drain-"5"-"35000"'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.drain.delaySeconds=5s 2>&1 | grep -q 'sozu.drain.delaySeconds must be a whole number of seconds, got 5s'
    # A quoted whole number is that number, in decimal, and bound by the grace
    # period however long it is.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set-string sozu.drain.delaySeconds=0 | grep -A2 -x '                  - drain' | tr -d ' \n' | grep -qxF -- '-drain-"0"-"40000"'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set-string sozu.drain.delaySeconds=12 | grep -A2 -x '                  - drain' | tr -d ' \n' | grep -qxF -- '-drain-"12"-"28000"'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set-string sozu.drain.delaySeconds=08 | grep -A2 -x '                  - drain' | tr -d ' \n' | grep -qxF -- '-drain-"8"-"32000"'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.drain.delaySeconds=-1 2>&1 | grep -q 'sozu.drain.delaySeconds must be a whole number of seconds, got -1'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.drain.delaySeconds=1.5 2>&1 | grep -q 'sozu.drain.delaySeconds must be a whole number of seconds, got 1.5'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.drain.delaySeconds=40 2>&1 | grep -qF 'must exceed sozu.drain.delaySeconds (40)'
    helm template {{HELM_RELEASE}} {{CHART}} --set-string sozu.drain.delaySeconds=99999999999999999999 2>&1 | grep -q 'must exceed sozu.drain.delaySeconds'
    # Quoted switches keep the hook they rendered; one that asks for the hook in
    # any other word than true would switch it off without a word.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set-string sozu.drain.enabled=true | grep -A2 -x '                  - drain' | tr -d ' \n' | grep -qxF -- '-drain-"5"-"35000"'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set-string sozu.drain.enabled=false)" && ! printf '%s\n' "$out" | grep -qx '                  - drain'
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set-string sozu.drain.enabled=no)" && ! printf '%s\n' "$out" | grep -qx '                  - drain'
    helm template {{HELM_RELEASE}} {{CHART}} --set sozu.drain.enabled=yes 2>&1 | grep -q 'sozu.drain.enabled must be true or false, got yes (string)'
    # The wait between two Pods of a rollout is absent unless asked for, also
    # when the key is (as --reuse-values from a pre-key release replays). The
    # apiserver refuses one that reaches the Deployment's progress deadline
    # (600 by default), and a fraction or a unit: those must fail the render.
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml)" && ! printf '%s\n' "$out" | grep -q minReadySeconds
    out="$(helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set minReadySeconds=null)" && ! printf '%s\n' "$out" | grep -q minReadySeconds
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set minReadySeconds=30 | grep -qx '  minReadySeconds: 30'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/deployment.yaml --set-json minReadySeconds=599 | grep -qx '  minReadySeconds: 599'
    helm template {{HELM_RELEASE}} {{CHART}} --set minReadySeconds=600 2>&1 | grep -q 'minReadySeconds must be a whole number of seconds from 0 to 599'
    helm template {{HELM_RELEASE}} {{CHART}} --set minReadySeconds=-1 2>&1 | grep -q 'minReadySeconds must be a whole number of seconds from 0 to 599'
    helm template {{HELM_RELEASE}} {{CHART}} --set minReadySeconds=30s 2>&1 | grep -q 'minReadySeconds must be a whole number of seconds from 0 to 599'
    helm template {{HELM_RELEASE}} {{CHART}} --set-json minReadySeconds=1.5 2>&1 | grep -q 'minReadySeconds must be a whole number of seconds from 0 to 599'
    helm template {{HELM_RELEASE}} {{CHART}} -f {{CHART}}/ci/multiple-listeners.yaml --show-only templates/configmap.yaml | python3 scripts/check-listener-config.py
    # Backends are told the advertised port in X-Forwarded-Port, not the Pod's
    # bind, which no client can dial: in the default render and in the static
    # file kept in sync with it by hand.
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml | grep -A1 -x '    address = "0.0.0.0:8080"' | grep -qx '    public_address = "0.0.0.0:80"'
    helm template {{HELM_RELEASE}} {{CHART}} --show-only templates/configmap.yaml | grep -A1 -x '    address = "0.0.0.0:8443"' | grep -qx '    public_address = "0.0.0.0:443"'
    grep -A1 -x 'address = "0.0.0.0:8080"' deploy/sozu/config.toml | grep -qx 'public_address = "0.0.0.0:80"'
    grep -A1 -x 'address = "0.0.0.0:8443"' deploy/sozu/config.toml | grep -qx 'public_address = "0.0.0.0:443"'
    helm template {{HELM_RELEASE}} {{CHART}} --set image.controller.digest=sha256:0000000000000000000000000000000000000000000000000000000000000000 > /dev/null

    # Provisioning renders, their inheritance and every rejected option (with
    # the message the user sees) are asserted here rather than as bare renders,
    # and so is what each combination of the two rbac status switches publishes
    # against what the ClusterRole grants. An exposure table that cannot work
    # must fail the render, not the apiserver: each of those cases is there
    # too, holding one fault only and checked against that fault's message.
    python3 scripts/test_gateway_instances.py

# Package the Helm chart into dist/ (use TAG=v<semver>).
chart-package:
    mkdir -p dist
    helm package {{CHART}} --version {{CHART_VERSION}} --app-version {{TAG}} --destination dist

# Full in-cluster end-to-end on the current kube-context (build+push image,
# install the add-on, deploy the demo app, verify HTTP/HTTPS through Sōzu).
# Defaults to an ephemeral ttl.sh image so no registry credentials are needed.
e2e:
    bash scripts/e2e.sh

# Gateway API + HTTPRoute filters (header / rewrite / redirect) end-to-end.
e2e-gateway:
    bash scripts/e2e-gateway.sh

# Layer-4 routing through the Gateway API (TCPRoute + UDPRoute) end-to-end.
e2e-l4-routes:
    bash scripts/e2e-l4-routes.sh

# Run every e2e suite, sharing one freshly-built, digest-pinned image.
e2e-all:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/e2e-lib.sh
    ensure_image
    bash scripts/e2e.sh
    bash scripts/e2e-gateway.sh
    bash scripts/e2e-l4-routes.sh

# Build the pinned official Gateway API conformance runner (Docker only).
conformance-image:
    docker build -t sozu-gateway-conformance:local tests/conformance

# Verify runner selection, verdict handling and resource ownership without a cluster.
conformance-test:
    python3 -m unittest discover -s tests/conformance -p 'test_*.py' -v

# Tear down e2e resources + cargo clean.
clean:
    -helm uninstall {{HELM_RELEASE}} -n {{HELM_NS}}
    -kubectl delete -f examples/ingress/demo-app.yaml
    rm -rf dist
    cargo clean
