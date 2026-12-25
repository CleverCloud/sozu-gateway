{{- define "sozu-gateway.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "sozu-gateway.baseFullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "sozu-gateway.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "sozu-gateway.fullname" -}}
{{- if .gatewayInstance -}}
{{- printf "%s-%s" (include "sozu-gateway.baseFullname" .) .gatewayInstance.name -}}
{{- else -}}
{{- include "sozu-gateway.baseFullname" . -}}
{{- end -}}
{{- end -}}

{{- define "sozu-gateway.instanceLabel" -}}
{{- if .gatewayInstance -}}
{{- /* Helm release names cannot contain underscores. Keep instance Pods out
     of every historical default selector, including a release named x-y. */ -}}
{{- printf "%s_gateway" .Release.Name -}}
{{- else -}}
{{- .Release.Name -}}
{{- end -}}
{{- end -}}

{{- define "sozu-gateway.labels" -}}
app.kubernetes.io/name: {{ include "sozu-gateway.name" . }}
app.kubernetes.io/instance: {{ include "sozu-gateway.instanceLabel" . }}
{{- if .gatewayInstance }}
sozu.io/gateway-instance: {{ .gatewayInstance.name }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: sozu-gateway
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "sozu-gateway.selectorLabels" -}}
app.kubernetes.io/name: {{ include "sozu-gateway.name" . }}
app.kubernetes.io/instance: {{ include "sozu-gateway.instanceLabel" . }}
{{- if .gatewayInstance }}
sozu.io/gateway-instance: {{ .gatewayInstance.name }}
{{- end }}
{{- end -}}

{{/*
Blocks shared by the controller and the provisioner. Both run the same image
with the same hardening and the same health endpoints, so these are one
decision each, not one per workload.
*/}}
{{- define "sozu-gateway.controllerImage" -}}
{{- if .Values.image.controller.digest -}}
{{ .Values.image.controller.repository }}@{{ .Values.image.controller.digest }}
{{- else -}}
{{ .Values.image.controller.repository }}:{{ .Values.image.controller.tag | default .Chart.AppVersion }}
{{- end -}}
{{- end -}}

{{- define "sozu-gateway.controllerSecurityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}

{{- define "sozu-gateway.controllerProbes" -}}
readinessProbe:
  httpGet:
    path: /readyz
    port: health
  periodSeconds: 5
  failureThreshold: 3
livenessProbe:
  httpGet:
    path: /healthz
    port: health
  initialDelaySeconds: 10
  periodSeconds: 10
  failureThreshold: 3
{{- end -}}

{{/*
The projected token volume both workloads mount. Its expiry and mode are one
decision; each call site says why that Pod hand-rolls it.
*/}}
{{- define "sozu-gateway.kubeApiAccessVolume" -}}
- name: kube-api-access
  projected:
    defaultMode: 0444
    sources:
      - serviceAccountToken:
          path: token
          expirationSeconds: 3607
      - configMap:
          name: kube-root-ca.crt
          items:
            - key: ca.crt
              path: ca.crt
      - downwardAPI:
          items:
            - path: namespace
              fieldRef:
                fieldPath: metadata.namespace
{{- end -}}

{{/*
The provisioner is a singleton manager, never a proxy. Its Pods must stay out
of every proxy selector, hence the same underscore trick as instanceLabel.
*/}}
{{- define "sozu-gateway.provisionerSelectorLabels" -}}
app.kubernetes.io/name: {{ include "sozu-gateway.name" . }}
app.kubernetes.io/instance: {{ printf "%s_manager" .Release.Name }}
{{- end -}}

{{- define "sozu-gateway.serviceAccountName" -}}
{{ include "sozu-gateway.baseFullname" . }}
{{- end -}}

{{/*
Reject an exposure table that cannot work, with a message that says why.

Every failure below otherwise surfaces as something far less legible: a raw
apiserver validation error on the Service, a Sōzu listener that never binds, or
a reconcile that fails as a whole. In particular a layer-4 entry on 443 is not
"unsupported", it is impossible — the Service already publishes 443/TCP for
`https`, and a Service cannot expose one (port, protocol) twice — so it is
caught here rather than left to `helm install` to reject obscurely.
*/}}
{{- define "sozu-gateway.validateExposure" -}}
{{- /* The Pod's other listeners are seeded into the bind map, so an exposure
     entry cannot quietly land on one. They are bound by the controller at
     startup, before the first reconcile: Sōzu's ActivateListener then fails
     EADDRINUSE in the first tier, which fails every reconcile including HTTP,
     and readiness never turns green. */ -}}
{{- $binds := dict -}}
{{- if .Values.metrics.enabled -}}
  {{- $_ := set $binds (printf "%s/TCP" (toString .Values.metrics.port)) "the metrics endpoint" -}}
{{- end -}}
{{- $_ := set $binds (printf "%s/TCP" (toString .Values.controller.healthPort)) "the controller's health endpoint" -}}
{{- /* Reserved names: the metrics Service resolves `targetPort` by name, and a
     name is looked up across every container in Pod order — Sōzu first. An
     exposure entry called `metrics` would silently point the endpoint at a Sōzu
     listener. */ -}}
{{- $reserved := list "metrics" "health" -}}
{{- $ports := dict -}}
{{- $l7 := dict "HTTP" 0 "HTTPS" 0 -}}
{{- range $i, $e := .Values.exposure -}}
  {{- if not $e -}}
    {{- fail (printf "exposure[%d] is empty: `--set exposure[N].x` replaces the whole list, so every entry has to be re-stated (use --set-json or a values file)" $i) -}}
  {{- end -}}
  {{- if or (not $e.name) (not $e.port) (not $e.bind) (not $e.protocol) -}}
    {{- fail (printf "exposure[%d] needs name, port, bind and protocol; got %s" $i (toJson $e)) -}}
  {{- end -}}
  {{- if has $e.name $reserved -}}
    {{- fail (printf "exposure entry %d is named %q, which the Pod already uses for a container port — the metrics Service resolves its target by name across every container, Sōzu first, so this would point it at a Sōzu listener. Pick another name" $i $e.name) -}}
  {{- end -}}
  {{- $transport := $e.transport | default "TCP" -}}
  {{- if lt (int $e.bind) 1025 -}}
    {{- fail (printf "exposure entry %q binds %d: nothing in the Pod can bind a privileged port — both containers run as uid %v with every capability dropped. Advertise the low port and bind a high one (the defaults map 80 -> 8080 and 443 -> 8443)" $e.name (int $e.bind) $.Values.runAsUser) -}}
  {{- end -}}
  {{- $bindKey := printf "%s/%s" (toString $e.bind) $transport -}}
  {{- if hasKey $binds $bindKey -}}
    {{- fail (printf "exposure entry %q binds %d/%s, already taken by %s — one socket cannot serve two" $e.name (int $e.bind) $transport (get $binds $bindKey)) -}}
  {{- end -}}
  {{- $_ := set $binds $bindKey $e.name -}}
  {{- $portKey := printf "%s/%s" (toString $e.port) $transport -}}
  {{- if hasKey $ports $portKey -}}
    {{- fail (printf "exposure entries %q and %q both advertise %d/%s — a Service cannot expose one (port, protocol) twice. Layer-4 routing on 443 is impossible for exactly this reason: `https` already holds it" (get $ports $portKey) $e.name (int $e.port) $transport) -}}
  {{- end -}}
  {{- $_ := set $ports $portKey $e.name -}}
  {{- if hasKey $l7 $e.protocol -}}
    {{- $_ := set $l7 $e.protocol (add1 (get $l7 $e.protocol)) -}}
  {{- end -}}
{{- end -}}
{{- if or (.Values.l4).tcpServices (.Values.l4).udpServices -}}
  {{- fail "l4.tcpServices/l4.udpServices are removed — layer-4 routing is a TCPRoute or a UDPRoute now. Helm ignores unknown values, so this check exists to stop an upgrade from silently dropping your layer-4 routes. Migration: docs/UPGRADING.md" -}}
{{- end -}}
{{- range $proto, $count := $l7 -}}
  {{- if lt (int $count) 1 -}}
    {{- fail (printf "exposure must hold at least one %s entry: the first HTTP and HTTPS entries serve Ingress routes; additional entries serve Gateway API listeners" $proto) -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
The first exposure entry for a protocol, as JSON. Ingress and health probes
use the first listener; Gateway API listeners select their advertised port.
*/}}
{{- define "sozu-gateway.exposureFor" -}}
{{- $proto := .proto -}}
{{- $first := dict -}}
{{- range .root.Values.exposure -}}
{{- if and (eq .protocol $proto) (not $first) -}}
{{- $_ := set $first "entry" . -}}
{{- end -}}
{{- end -}}
{{- with $first.entry -}}{{ toJson . }}{{- end -}}
{{- end }}

{{/*
The timeout keys this chart exposes, in the order they are rendered. One list
feeds both the renderer and the validator, so the two cannot drift.

`sozu.timeouts.<name>` maps onto `<name>_timeout` in Sōzu's config. These four
are not everything `ListenerBuilder` understands — `sni_preread_timeout` and the
H2 deadlines exist too — they are the ones a gateway operator has a reason to
turn. Read that struct, not this list, for the full schema.
*/}}
{{- define "sozu-gateway.timeoutKeys" -}}
connect front back request
{{- end -}}

{{/*
Timeouts as top-level TOML keys. An empty entry is omitted, leaving Sōzu's own
default in force.

Emitted once at the root rather than inside each `[[listeners]]` block:
`assign_config_timeouts` applies a file-level timeout to every listener that
does not override it, so one copy covers both listeners and there is no second
copy to drift — nor any risk of a scalar landing after a sub-table like
`[listeners.hsts]` and being parsed into the wrong table.
*/}}
{{- define "sozu-gateway.timeouts" -}}
{{- $values := .Values.sozu.timeouts | default dict -}}
{{- range $key := splitList " " (include "sozu-gateway.timeoutKeys" $) -}}
{{- with get $values $key }}
{{ $key }}_timeout = {{ int . }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
Reject, while rendering, a timeout Sōzu could not use.

Two different failures are being headed off. A value the TOML cannot represent —
a fraction, or anything past `u32` — fails `FileConfig`'s whole-file parse, and
`sozu start` exits rather than serving: a CrashLoopBackOff, not a proxy missing a
listener. An unknown key is the quieter one: nothing at the file's top level
denies unknown fields, so a typo is dropped in silence and the operator's intent
simply never happens.
*/}}
{{- define "sozu-gateway.validateTimeouts" -}}
{{- $known := splitList " " (include "sozu-gateway.timeoutKeys" .) -}}
{{- $values := .Values.sozu.timeouts | default dict -}}
{{- if not (kindIs "map" $values) -}}
  {{- fail (printf "sozu.timeouts must be a mapping of %s, got %v" (join "/" $known) $values) -}}
{{- end -}}
{{- range $key, $value := $values -}}
  {{- if not (has $key $known) -}}
    {{- fail (printf "sozu.timeouts.%s is not a timeout this chart exposes — it renders %s. Nothing at the top level of Sōzu's config rejects an unknown key, so this would be dropped in silence rather than reported" $key (join ", " $known)) -}}
  {{- end -}}
  {{- if not (kindIs "invalid" $value) -}}
    {{- if or (kindIs "bool" $value) (kindIs "string" $value) (kindIs "map" $value) (kindIs "slice" $value) -}}
      {{- fail (printf "sozu.timeouts.%s must be a whole number of seconds, got %v (%s)" $key $value (kindOf $value)) -}}
    {{- end -}}
    {{- if ne (printf "%v" $value) (printf "%v" (int $value)) -}}
      {{- fail (printf "sozu.timeouts.%s must be a whole number of seconds, got %v — Sōzu's timeouts have one-second resolution and the fraction would be dropped without a word" $key $value) -}}
    {{- end -}}
    {{- if lt (int $value) 1 -}}
      {{- fail (printf "sozu.timeouts.%s must be at least 1 second, got %v — leave it empty to keep Sōzu's own default" $key $value) -}}
    {{- end -}}
    {{- if gt (int $value) 4294967295 -}}
      {{- fail (printf "sozu.timeouts.%s is %v, past the u32 Sōzu parses it into — the config would fail to load and the proxy would not start" $key $value) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Sōzu's buffer pool and its default per-source-IP connection cap, as top-level
TOML keys.

`max_buffers` is always rendered. Left to Sōzu it is 1000 per worker, and every
HTTP/1 connection or TCPRoute session holds two buffers while it stays open, so
each worker stalls near 500 connections although `max_connections` says 10,000.
An absent or null key — which is also what `helm upgrade --reuse-values` from a
release predating it replays — therefore renders the chart default rather than
falling back to Sōzu's. Rendered through `int64` because a number read from a
values file is a float, and `%v` spells 1000000 as `1e+06`, which is not TOML.

`max_connections_per_ip` is rendered only when set, 0 included; absent or null
leaves Sōzu's own default (0, unlimited).
*/}}
{{- define "sozu-gateway.connectionLimits" -}}
{{- $sozu := .Values.sozu | default dict -}}
{{- $buffers := get $sozu "maxBuffers" -}}
{{- if or (not (hasKey $sozu "maxBuffers")) (kindIs "invalid" $buffers) -}}
max_buffers = 20000
{{- else -}}
max_buffers = {{ int64 $buffers }}
{{- end -}}
{{- if and (hasKey $sozu "maxConnectionsPerIp") (not (kindIs "invalid" $sozu.maxConnectionsPerIp)) }}
max_connections_per_ip = {{ int64 $sozu.maxConnectionsPerIp }}
{{- end -}}
{{- end -}}

{{/*
Reject, while rendering, a pool size or per-IP cap Sōzu could not use. Both are
parsed as unsigned integers from the config file, and a value that does not
parse fails the whole file: `sozu start` exits and the Pod crash-loops instead
of serving. Validated on the raw value, not its `int64` coercion, which would
turn "20k" into 0 and 1.5 into 1 and hide the mistake.
*/}}
{{- define "sozu-gateway.validateConnectionLimits" -}}
{{- $sozu := .Values.sozu | default dict -}}
{{- range $key, $min := dict "maxBuffers" 2 "maxConnectionsPerIp" 0 -}}
  {{- $value := get $sozu $key -}}
  {{- if and (hasKey $sozu $key) (not (kindIs "invalid" $value)) -}}
    {{- if not (or (kindIs "int" $value) (kindIs "int64" $value) (kindIs "float64" $value)) -}}
      {{- fail (printf "sozu.%s must be a whole number, got %v (%s)" $key $value (kindOf $value)) -}}
    {{- end -}}
    {{- if ne (float64 $value) (float64 (int64 $value)) -}}
      {{- fail (printf "sozu.%s must be a whole number, got %v" $key $value) -}}
    {{- end -}}
    {{- if lt (int64 $value) (int64 $min) -}}
      {{- fail (printf "sozu.%s must be at least %d, got %v%s" $key $min $value (ternary " — every connection holds two buffers; leave it empty for the chart default" "" (eq $key "maxBuffers"))) -}}
    {{- end -}}
    {{- if gt (int64 $value) 4294967295 -}}
      {{- fail (printf "sozu.%s is %v, far past anything a worker could hold — likely a typo" $key $value) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Whether the HTTP listeners serve cleartext HTTP/2 by prior knowledge
(`sozu.h2cPriorKnowledge`). Presence, then value: an absent or null key, which
is what `helm upgrade --reuse-values` from a release predating it replays, is
off, as every release before the key was. `get` on a missing key yields "", not
nil, hence the `hasKey`; anything but a boolean `true` is off here and refused
by the validator below.
*/}}
{{- define "sozu-gateway.h2cPriorKnowledge" -}}
{{- $sozu := .Values.sozu | default dict -}}
{{- if and (hasKey $sozu "h2cPriorKnowledge") (kindIs "bool" (get $sozu "h2cPriorKnowledge")) (get $sozu "h2cPriorKnowledge") -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{/*
Reject, while rendering, an `h2cPriorKnowledge` that is not a boolean. A
string "true" is refused rather than read as on: `--set-string` or a quoted
value in a values file is a mistake worth a message, as for
`gatewayProvisioning.enabled`. The Sōzu release the key needs is
`validateSozuImage`'s floor, below: one check for the whole chart.
*/}}
{{- define "sozu-gateway.validateH2cPriorKnowledge" -}}
{{- $sozu := .Values.sozu | default dict -}}
{{- $value := get $sozu "h2cPriorKnowledge" -}}
{{- if and (hasKey $sozu "h2cPriorKnowledge") (not (kindIs "invalid" $value)) (not (kindIs "bool" $value)) -}}
  {{- fail (printf "sozu.h2cPriorKnowledge must be true or false, got %v (%s)" $value (kindOf $value)) -}}
{{- end -}}
{{- end -}}

{{/*
Reject, while rendering, an HSTS policy other than the one that was meant.
Browsers remember it long after the config is fixed, and a coerced string is
another policy: "1y" would read as 0, and a quoted "false" as on. A max-age
that is not a u32 fails Sōzu's whole config file instead, and the proxy does
not start. 0 is a policy too, the one that makes browsers forget the host, so
it is accepted; an absent, null or empty key leaves Sōzu's own default.

A quoted value is accepted wherever it renders what it says, since releases
pass them: a whole number for the max-age, and for the switches the spellings
the config template turns into the setting they name.
*/}}
{{- define "sozu-gateway.validateHsts" -}}
{{- $hsts := ((.Values.sozu | default dict).hardening | default dict).hsts -}}
{{- /* Not defaulted: the config template reads `hsts.enabled` on every HTTPS
     listener, so a null or false here would end in a Go template trace. */ -}}
{{- if not (kindIs "map" $hsts) -}}
  {{- fail (printf "sozu.hardening.hsts must be a mapping, got %v — to turn HSTS off, set its enabled to false" $hsts) -}}
{{- end -}}
{{- /* `enabled` is read for its truthiness, so any non-empty string is on; the
     two others are written as they are, and TOML knows only true and false.
     A falsy value, 0 or "", is off for all three. */ -}}
{{- range $key, $words := dict "enabled" (list "true" "yes" "on" "1") "includeSubdomains" (list "true" "false") "preload" (list "true" "false") -}}
  {{- $value := get $hsts $key -}}
  {{- $word := toString $value -}}
  {{- if eq $key "enabled" -}}{{- $word = lower $word -}}{{- end -}}
  {{- if and $value (not (has $word $words)) -}}
    {{- fail (printf "sozu.hardening.hsts.%s must be true or false, got %v (%s)" $key $value (kindOf $value)) -}}
  {{- end -}}
{{- end -}}
{{- $maxAge := get $hsts "maxAge" -}}
{{- if not (or (kindIs "invalid" $maxAge) (eq (toString $maxAge) "")) -}}
  {{- $quoted := and (kindIs "string" $maxAge) (regexMatch "^[0-9]+$" (toString $maxAge)) -}}
  {{- if not (or $quoted (kindIs "int" $maxAge) (kindIs "int64" $maxAge) (kindIs "float64" $maxAge)) -}}
    {{- fail (printf "sozu.hardening.hsts.maxAge must be a whole number of seconds, got %v (%s)" $maxAge (kindOf $maxAge)) -}}
  {{- end -}}
  {{- /* As a float, which is how it is rendered: `int64` reads "010" as octal. */ -}}
  {{- $seconds := float64 $maxAge -}}
  {{- if ne $seconds (floor $seconds) -}}
    {{- fail (printf "sozu.hardening.hsts.maxAge must be a whole number of seconds, got %v" $maxAge) -}}
  {{- end -}}
  {{- if lt $seconds 0.0 -}}
    {{- fail (printf "sozu.hardening.hsts.maxAge must be at least 0, got %v — 0 makes browsers forget the policy" $maxAge) -}}
  {{- end -}}
  {{- if gt $seconds 4294967295.0 -}}
    {{- fail (printf "sozu.hardening.hsts.maxAge is %v, past the u32 Sōzu parses it into — the config would fail to load and the proxy would not start" $maxAge) -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
The oldest Sōzu this chart's controller can drive. It sends every `Exact`
path, every `Prefix` path but the root `/`, and every HTTPRoute
`RegularExpression` path as `REGEX_PATH`, a rule kind Sōzu added in 2.3.4;
only an Ingress `ImplementationSpecific` regex and a literal holding a `?` stay
`REGEX` (`path_only` in the builder). The main process of 2.3.0–2.3.3 refuses
each `REGEX_PATH` frontend (measured on 2.3.2,
docs/probes/regex-path_sozu-2.3.2_2026-11-23.txt), and a 2.2.x worker does not
know the kind either (`InvalidPathRule`, read in the 2.2.1 source).
`sozu.h2cPriorKnowledge` needs the same release: an older one exits at startup
on its key, as its listener table denies unknown fields (measured on 2.3.2,
docs/probes/h2c-prior-knowledge_sozu-2.3.2_2026-11-23.txt; 2.3.3 has the same
table, read in the upstream source).
*/}}
{{- define "sozu-gateway.sozuFloor" -}}2.3.4{{- end -}}

{{/*
The release `image.sozu.tag` names, as MAJOR.MINOR.PATCH, or nothing.

The image renders as `repository:tag`, so a tag carrying a digest
(`2.3.7@sha256:…`) is the only way to pin Sōzu by digest here: the digest is
dropped, and the version in front of it is the operator's own statement of what
the digest holds. A leading `v` is dropped too, and whatever follows the three
numbers (`-debug`, `-rc.1`) is ignored: the release a tag starts with decides,
so `2.3.4-rc.1` reads as 2.3.4 although SemVer orders it before (Sōzu's release
workflow pushes no image for a release candidate). A number too large for SemVer
fails the render with SemVer's own error. A tag that does not start with one —
`latest`, a commit SHA, a floating `2.3`, a build of your own — yields nothing
and is taken on trust: the chart cannot tell what it holds, and every released
chart that `--reuse-values` can replay defaulted to a plain version.
*/}}
{{- define "sozu-gateway.sozuImageVersion" -}}
{{- $tag := toString ((.Values.image | default dict).sozu | default dict).tag -}}
{{- regexReplaceAll "@.*$" $tag "" | trimPrefix "v" | regexFind "^[0-9]+\\.[0-9]+\\.[0-9]+" -}}
{{- end -}}

{{/*
Reject, while rendering, a Sōzu image older than the floor above, whatever
else is set.

The trap this closes: `helm upgrade --reuse-values` replays the previous
release's values in place of this chart's, `image.sozu.tag` included, and the
charts released up to v0.5.0 defaulted to Sōzu 2.1 or 2.2. The new controller
then drives an old data plane that refuses its routes: once one is a
`REGEX_PATH` rule (above), every reconcile fails, so new gateway Pods never
turn Ready and the rollout stalls, or, if none was then, the first one added
later fails every reconcile. `--reset-then-reuse-values` takes this
chart's default instead, unless the operator's own values pin the tag, which
earlier upgrade notes told `--reuse-values` users to do: hence both in the
message. It cannot name the release this chart ships: under `--reuse-values`
`.Values` holds the previous release's values, this chart's default gone, so it
points at `helm show values` and keeps the floor as the lower bound. Helm
ignores `--reset-then-reuse-values` beside `--reuse-values`, so it says to
replace the flag, not add one. A tag that names no version is let through
(`sozuImageVersion`).
*/}}
{{- define "sozu-gateway.validateSozuImage" -}}
{{- $floor := include "sozu-gateway.sozuFloor" . -}}
{{- $version := include "sozu-gateway.sozuImageVersion" . -}}
{{- /* Nested, not `and`: semverCompare fails the render on a string that is
     not a version, so it must not be reached for an empty one. */ -}}
{{- if $version -}}
  {{- if semverCompare (printf "<%s" $floor) $version -}}
    {{- $tag := toString .Values.image.sozu.tag -}}
    {{- $h2c := "" -}}
    {{- if eq (include "sozu-gateway.h2cPriorKnowledge" .) "true" -}}
      {{- $h2c = " With sozu.h2cPriorKnowledge on, an older Sōzu does not even start: it refuses that key in its config." -}}
    {{- end -}}
    {{- fail (printf "image.sozu.tag is %q, but this chart needs Sōzu %s or later. Its controller sends Exact paths, Prefix paths other than the root / and HTTPRoute RegularExpression paths as REGEX_PATH rules, which an older Sōzu refuses, so from the first such path on every reconcile fails and new gateway Pods never turn Ready.%s If this is a helm upgrade --reuse-values, that flag replayed the previous release's tag over this chart's default: upgrade with --reset-then-reuse-values (Helm 3.14+) in its place, as Helm ignores it beside --reuse-values. If your own values pin image.sozu.tag, drop the pin or move it to the release this chart ships (image.sozu.tag in helm show values for this chart version), never below %s" $tag $floor $h2c $floor) -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
The drain's effective settings, defaulted here rather than read straight from
values: `helm upgrade --reuse-values` replays the previous release's values over
the new chart and does not pick up keys the chart has since added, so an existing
user upgrading into this feature arrives with `sozu.drain` absent. Reading it
blind is a nil dereference and a Go template trace; defaulting makes that upgrade
simply work. The delay is defaulted on presence, because `default` would also
replace an explicit 0, which asks for no wait at all. It is written in decimal
through a float: `int` reads a quoted "010" as octal, and "08" as 0.
*/}}
{{- define "sozu-gateway.drainDelay" -}}
{{- $drain := .Values.sozu.drain | default dict -}}
{{- if and (hasKey $drain "delaySeconds") (not (kindIs "invalid" $drain.delaySeconds)) -}}{{ printf "%.0f" (float64 $drain.delaySeconds) }}{{- else -}}5{{- end -}}
{{- end -}}

{{- define "sozu-gateway.drainGrace" -}}
{{- (.Values.sozu.drain | default dict).gracePeriodSeconds | default 40 -}}
{{- end -}}

{{/*
Whether the hook is rendered at all. `default true` would be wrong here — it
treats `false` as unset — so the key's presence is what decides.
*/}}
{{- define "sozu-gateway.drainEnabled" -}}
{{- $drain := .Values.sozu.drain | default dict -}}
{{- if hasKey $drain "enabled" -}}{{ $drain.enabled }}{{- else -}}true{{- end -}}
{{- end -}}

{{/*
The drain has to fit inside the grace period, or the kubelet SIGKILLs mid-drain
and the hook has bought nothing.

Validated on the raw values, not on their coercion: `int` turns "30s" into 0 and
5.7 into 5, so validating the coerced form both hides the mistake and reports a
number the user never wrote.
*/}}
{{- define "sozu-gateway.validateDrain" -}}
{{- $drain := .Values.sozu.drain | default dict -}}
{{- /* `drainEnabled` is compared with "true", so any other value, "yes"
     included, would drop the hook in silence. Those that ask for that, quoted
     or not, are accepted. */ -}}
{{- if and (hasKey $drain "enabled") (ne (toString $drain.enabled) "true") (not (has (lower (toString $drain.enabled)) (list "false" "no" "off" "0" ""))) -}}
  {{- fail (printf "sozu.drain.enabled must be true or false, got %v (%s)" $drain.enabled (kindOf $drain.enabled)) -}}
{{- end -}}
{{- range $key := list "delaySeconds" "gracePeriodSeconds" -}}
  {{- $value := get $drain $key -}}
  {{- /* Absent is fine — the defaults above cover it, which is what makes
       `--reuse-values` work. `get` on a missing key yields "", not nil, so the
       test is on the key's presence. */ -}}
  {{- if and (hasKey $drain $key) (not (kindIs "invalid" $value)) -}}
    {{- if not (regexMatch "^[0-9]+$" (printf "%v" $value)) -}}
      {{- fail (printf "sozu.drain.%s must be a whole number of seconds, got %v — it is rendered into a shell command and into terminationGracePeriodSeconds, neither of which takes a fraction or a unit suffix" $key $value) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- /* Compared as floats: `int` makes 0 of a delay too long for it. */ -}}
{{- $d := include "sozu-gateway.drainDelay" . -}}
{{- $g := int (include "sozu-gateway.drainGrace" .) -}}
{{- if le (float64 $g) (float64 $d) -}}
  {{- fail (printf "sozu.drain.gracePeriodSeconds (%d) must exceed sozu.drain.delaySeconds (%s), otherwise the kubelet SIGKILLs the proxy before it has begun draining" $g $d) -}}
{{- end -}}
{{- end -}}

{{/*
Reject, while rendering, a `minReadySeconds` the apiserver would refuse: it must
be an integer below the Deployment's progressDeadlineSeconds, which the chart
leaves at Kubernetes' default of 600. An absent or null key is 0, the
Kubernetes default. Validated on the raw value, for the reason given above.
*/}}
{{- define "sozu-gateway.validateMinReadySeconds" -}}
{{- $value := .Values.minReadySeconds -}}
{{- if not (kindIs "invalid" $value) -}}
  {{- if not (regexMatch "^(0|[1-9][0-9]?|[1-5][0-9][0-9])$" (printf "%v" $value)) -}}
    {{- fail (printf "minReadySeconds must be a whole number of seconds from 0 to 599, got %v — Kubernetes takes no fraction or unit suffix, and refuses a value that reaches the Deployment's progress deadline (600 s)" $value) -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
The health-check keys the chart exposes, with their defaults, and the
controller variable each one is rendered into.
*/}}
{{- define "sozu-gateway.healthCheckTimingKeys" -}}
{{- toJson (dict
  "intervalSeconds" (list 3 "SOZU_GW_HEALTH_CHECK_INTERVAL_SECS")
  "timeoutSeconds" (list 2 "SOZU_GW_HEALTH_CHECK_TIMEOUT_SECS")
  "healthyThreshold" (list 2 "SOZU_GW_HEALTH_CHECK_HEALTHY_THRESHOLD")
  "unhealthyThreshold" (list 2 "SOZU_GW_HEALTH_CHECK_UNHEALTHY_THRESHOLD")) -}}
{{- end -}}

{{/*
`sozu.healthCheck` as the controller's environment, every key defaulted here
rather than read straight from values: `helm upgrade --reuse-values` from a
release predating the block replays values without it, and the render must
still succeed and leave checks off, as they were. Always rendered, so the
container's settings never depend on the binary's own defaults agreeing with
the chart's. An unquoted `off` in a values file reaches here as `false`.
`serviceAnnotations` is off only on an explicit `false`: absent or null, the
annotations stay honoured, as before the key.
*/}}
{{- define "sozu-gateway.healthCheckEnv" -}}
{{- $hc := (.Values.sozu | default dict).healthCheck | default dict -}}
{{- /* `get` on a missing key yields "", not nil: test presence. */ -}}
{{- $mode := "off" -}}
{{- if and (hasKey $hc "mode") (kindIs "string" $hc.mode) -}}
{{- $mode = $hc.mode -}}
{{- end -}}
- name: SOZU_GW_DEFAULT_HEALTH_CHECK
  value: {{ $mode | quote }}
{{- range $key, $spec := fromJson (include "sozu-gateway.healthCheckTimingKeys" .) }}
{{- $value := index $spec 0 }}
{{- if and (hasKey $hc $key) (not (kindIs "invalid" (get $hc $key))) }}
{{- $value = get $hc $key }}
{{- end }}
- name: {{ index $spec 1 }}
  value: {{ $value | int64 | quote }}
{{- end }}
{{- $annotations := true -}}
{{- if and (hasKey $hc "serviceAnnotations") (kindIs "bool" $hc.serviceAnnotations) -}}
{{- $annotations = $hc.serviceAnnotations -}}
{{- end }}
- name: SOZU_GW_HEALTH_CHECK_SERVICE_ANNOTATIONS
  value: {{ $annotations | quote }}
{{- end -}}

{{/*
Reject, while rendering, a health-check default the controller would refuse:
it validates the timing with Sōzu's own rules at startup and exits, so a value
let through here is a CrashLoopBackOff rather than a message. Validated on the
raw values, not their coercion (`int64` turns "3s" into 0). An absent key is
fine — the defaults above cover it — and so is an unquoted `off`, which YAML
reads as `false`; an unquoted `on` is not, since nothing says it meant "tcp".
`serviceAnnotations` must be a boolean: a quoted "false" is refused rather than
read as leaving the annotations honoured.
*/}}
{{- define "sozu-gateway.validateHealthCheck" -}}
{{- $hc := (.Values.sozu | default dict).healthCheck | default dict -}}
{{- if not (kindIs "map" $hc) -}}
  {{- fail (printf "sozu.healthCheck must be a mapping, got %v" $hc) -}}
{{- end -}}
{{- $timing := fromJson (include "sozu-gateway.healthCheckTimingKeys" .) -}}
{{- range $key, $value := $hc -}}
  {{- if not (or (has $key (list "mode" "serviceAnnotations")) (hasKey $timing $key)) -}}
    {{- fail (printf "sozu.healthCheck.%s is not a key this chart reads — it reads mode, serviceAnnotations, %s" $key (join ", " (keys $timing | sortAlpha))) -}}
  {{- end -}}
{{- end -}}
{{- if hasKey $hc "mode" -}}
  {{- $mode := $hc.mode -}}
  {{- if not (or (kindIs "invalid" $mode) (and (kindIs "bool" $mode) (not $mode)) (has $mode (list "off" "tcp"))) -}}
    {{- fail (printf "sozu.healthCheck.mode must be \"off\" or \"tcp\", got %v" $mode) -}}
  {{- end -}}
{{- end -}}
{{- if hasKey $hc "serviceAnnotations" -}}
  {{- $annotations := $hc.serviceAnnotations -}}
  {{- if not (or (kindIs "invalid" $annotations) (kindIs "bool" $annotations)) -}}
    {{- fail (printf "sozu.healthCheck.serviceAnnotations must be true or false, got %v (%s)" $annotations (kindOf $annotations)) -}}
  {{- end -}}
{{- end -}}
{{- range $key, $spec := $timing -}}
  {{- $value := get $hc $key -}}
  {{- if and (hasKey $hc $key) (not (kindIs "invalid" $value)) -}}
    {{- if not (or (kindIs "int" $value) (kindIs "int64" $value) (kindIs "float64" $value)) -}}
      {{- fail (printf "sozu.healthCheck.%s must be a whole number, got %v (%s)" $key $value (kindOf $value)) -}}
    {{- end -}}
    {{- if ne (float64 $value) (float64 (int64 $value)) -}}
      {{- fail (printf "sozu.healthCheck.%s must be a whole number, got %v" $key $value) -}}
    {{- end -}}
    {{- if lt (int64 $value) 1 -}}
      {{- fail (printf "sozu.healthCheck.%s must be at least 1, got %v — Sōzu refuses a zero interval, timeout or threshold" $key $value) -}}
    {{- end -}}
    {{- if gt (int64 $value) 4294967295 -}}
      {{- fail (printf "sozu.healthCheck.%s is %v, past the u32 Sōzu reads it into" $key $value) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Whether `controller.watchTimeoutSecs` is set at all — presence, not truthiness.
The binary defaults the watch bound to 60 and reads `0` as the opt-out, so an
explicit `0` has to reach the container as `SOZU_GW_WATCH_TIMEOUT_SECS=0`; a
truthiness test would drop it and the container would inherit 60. An absent key
(an old values file replayed by `--reuse-values`) renders nothing, and the
binary's default applies. `hasKey` on nil is a template error, hence the
`default dict`.
*/}}
{{- define "sozu-gateway.watchTimeoutSet" -}}
{{- $controller := .Values.controller | default dict -}}
{{- if and (hasKey $controller "watchTimeoutSecs") (not (kindIs "invalid" $controller.watchTimeoutSecs)) -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{/*
`controller.logFormat`, "text" when the key is absent (an old values file
replayed by `--reuse-values`). The controller exits at startup on any other
value than these two, so it is refused here, with a message.
*/}}
{{- define "sozu-gateway.logFormat" -}}
{{- $format := (.Values.controller | default dict).logFormat -}}
{{- if kindIs "invalid" $format -}}
  {{- $format = "text" -}}
{{- end -}}
{{- if not (has $format (list "text" "json")) -}}
  {{- fail (printf "controller.logFormat must be \"text\" or \"json\", got %v" $format) -}}
{{- end -}}
{{- $format -}}
{{- end -}}

{{/* Automatic provisioning is opt-in so an upgrade does not move existing
     Gateway addresses. Old unreleased static entries must not disappear silently. */}}
{{- define "sozu-gateway.gatewayProvisioningEnabled" -}}
{{- $settings := .Values.gatewayProvisioning | default dict -}}
{{- if hasKey $settings "enabled" -}}{{ $settings.enabled }}{{- else -}}false{{- end -}}
{{- end -}}

{{- define "sozu-gateway.validateGatewayProvisioning" -}}
{{- if .Values.gatewayInstances -}}
  {{- fail "gatewayInstances has been replaced by gatewayProvisioning.enabled: automatic provisioning creates an instance for each managed Gateway; migrate existing addresses before enabling it" -}}
{{- end -}}
{{- $settings := .Values.gatewayProvisioning | default dict -}}
{{- if not (kindIs "map" $settings) -}}{{- fail "gatewayProvisioning must be a mapping" -}}{{- end -}}
{{- if and (hasKey $settings "enabled") (not (kindIs "bool" $settings.enabled)) -}}
  {{- fail "gatewayProvisioning.enabled must be a boolean" -}}
{{- end -}}
{{- if and (hasKey $settings "service") (not (kindIs "map" $settings.service)) -}}
  {{- fail "gatewayProvisioning.service must be a mapping" -}}
{{- end -}}
{{- if not (kindIs "invalid" $settings.replicaCount) -}}
  {{- if or (not (regexMatch "^[1-9][0-9]*$" (printf "%v" $settings.replicaCount))) (gt (int $settings.replicaCount) 2147483647) -}}
    {{- fail "gatewayProvisioning.replicaCount must be a positive integer or null" -}}
  {{- end -}}
{{- end -}}
{{- if eq (include "sozu-gateway.gatewayProvisioningEnabled" .) "true" -}}
  {{- if gt (len (include "sozu-gateway.baseFullname" .)) 46 -}}
    {{- fail "automatic Gateway provisioning requires fullnameOverride shorter than 47 characters so its template and metrics resource names fit Kubernetes limits" -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/* Helm owns the existing default instance. Gateway instances are created at
     runtime from the template below, without a predeclared list of Gateways. */}}
{{- define "sozu-gateway.gatewayTemplateName" -}}
{{ include "sozu-gateway.baseFullname" . }}-gateway-template
{{- end -}}

{{- define "sozu-gateway.provisionerName" -}}
{{ include "sozu-gateway.baseFullname" . }}-provisioner
{{- end -}}

{{/* Typed Kubernetes resource templates retain every release-level setting.
     Names and selectors here are placeholders: the provisioner replaces them
     with the installation and Gateway identities before creating resources. */}}
{{- define "sozu-gateway.gatewayTemplate" -}}
{{- $values := deepCopy .Values -}}
{{- $settings := .Values.gatewayProvisioning | default dict -}}
{{- $service := deepCopy .Values.service -}}
{{- range $key, $value := $settings.service | default dict -}}
  {{- $_ := set $service $key $value -}}
{{- end -}}
{{- $_ := set $values "service" $service -}}
{{- if not (kindIs "invalid" $settings.replicaCount) -}}
  {{- $_ := set $values "replicaCount" $settings.replicaCount -}}
{{- end -}}
{{- $context := deepCopy . -}}
{{- $_ := set $context "Values" $values -}}
{{- $_ := set $context "gatewayInstance" (dict "name" "template") -}}
{{- $config := dict "namespace" .Release.Namespace "template_config_map" (include "sozu-gateway.gatewayTemplateName" .) -}}
{{- range $key, $template := dict "deployment" "deployment" "service" "service" "config_map" "configmap" "pod_disruption_budget" "pdb" "metrics_service" "metrics-service" "service_monitor" "servicemonitor" -}}
  {{- $rendered := include (printf "sozu-gateway.%s" $template) $context -}}
  {{- if trim $rendered -}}
    {{- $resource := fromYaml $rendered -}}
    {{- if hasKey $resource "Error" -}}{{- fail (get $resource "Error") -}}{{- end -}}
    {{- $_ := set $config $key $resource -}}
  {{- end -}}
{{- end -}}
{{ toJson $config }}
{{- end -}}
