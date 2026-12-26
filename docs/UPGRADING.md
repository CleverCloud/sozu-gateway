# Upgrading

Breaking changes, what they cost, and what to do about them. Newest first.

---

## An IngressClass of another controller is no longer served

Ingresses used to be selected on the name of their class alone. When an
IngressClass has the configured name (`ingressClass.name`, `--class-name`), the
controller now also reads its `spec.controller`, and serves none of its
Ingresses unless that is its own controller name (`ingressClass.controllerValue`,
`--controller-name`, `sozu.io/gateway-controller` by default). That covers
Ingresses naming the class in `spec.ingressClassName` or in the legacy
`kubernetes.io/ingress.class` annotation, and class-less ones when the class is
the cluster's default. GatewayClasses were already checked this way, and
Gateways are selected as before. One thing can still change for a Gateway on
an instance that also serves Ingresses: a route hostname deeper than its HTTPS
listener's wildcard (`a.b.example.com` on `*.example.com`) is served only with
a certificate registered for that name, and one that only the `tls` entry of
such an Ingress supplied goes with the Ingress. The route then loses that
hostname, and reads `Accepted: False` / `HostnameWithoutCertificate` when it
has no other. Provisioned per-Gateway instances serve no Ingress, so nothing
changes for them.

The chart gives the IngressClass it creates and the controller the same value,
so a chart install is not affected unless its class was recreated by hand.
**If you created or recreated the IngressClass yourself, check it before
upgrading**, or its Ingresses may stop being served, and with them the Gateway
route hostnames that only their certificates cover:

```bash
kubectl get ingressclass sozu -o jsonpath='{.spec.controller}{"\n"}'
```

If it prints anything but your controller name, find out whether another
controller answers to what it prints:

- **One does:** the class is that controller's, and this gateway is right to stop
  serving it. Do not give this gateway the other's name, or both serve the class
  again.
- **None does:** recreate the class with your controller name, since
  `spec.controller` is immutable. Setting `ingressClass.controllerValue` (or
  `--controller-name`) to what it prints works too, but the gateway then stops
  serving the GatewayClasses that carry its former name, and with
  `gatewayProvisioning` on it removes the Deployments and Services generated
  for their Gateways, and their addresses with them
  ([automatic Gateway instances](#automatic-gateway-instances)).

Whatever the class says:

- **Without an IngressClass of that name, Ingresses are still served by name**,
  as before, since some installs have none. Deleting the class therefore does
  not take the gateway out of use (only class-less Ingresses stop, as before).
  To hand the class over, recreate it with the other controller's value; to
  stop serving, uninstall the gateway.
- **The routes go away on the next reconcile** after the class is recreated,
  and the controller logs a warning naming the controller it found on every
  pass. The Ingresses get no Event, and the gateway's address stays in their
  status until the other controller writes its own: this controller no longer
  touches them.
- **Changing `ingressClass.controllerValue` on a running install now interrupts
  its Ingresses.** The class has to be deleted for Helm to create it with the
  new value, and the Pods still running with the old value stop serving them as
  soon as it is back, before the new Pods are ready.

---

## Service health-check annotations can be turned off

Nothing changes until you ask. A Service owner can turn active health checks on
with `sozu.io/health-check: tcp`, whatever `sozu.healthCheck.mode` says: `"off"`
is only the default for Services that do not choose. On a gateway shared
between tenants, `sozu.healthCheck.serviceAnnotations: false`
(`--health-check-service-annotations=false`,
`SOZU_GW_HEALTH_CHECK_SERVICE_ANNOTATIONS=false`) now leaves that choice to you
alone. Before setting it:

- **Every `sozu.io/health-check*` annotation is ignored**, and each Service gets
  exactly the chart's `sozu.healthCheck` settings. With `mode: "off"`, Services
  that turned a check on lose it. With `mode: "tcp"`, Services that opted out
  with `sozu.io/health-check: off` are probed, so a backend that logs every
  probe starts doing so. To list the annotated Services:
  `kubectl get services -A -o json | jq -r '.items[] | select(any(.metadata.annotations // {} | keys[]; startswith("sozu.io/health-check"))) | .metadata.namespace + "/" + .metadata.name'`.
- **Each Ingress and route to an annotated Service gets a
  `HealthCheckAnnotationsIgnored` Warning Event.** Its `Accepted` and
  `ResolvedRefs` conditions stay as they are.
- **It needs the controller image that ships with the value.** An older
  `image.controller` tag or digest ignores the variable without a word and keeps
  honouring the annotations.

---

## `X-Forwarded-Port` carries the advertised port

Backends behind an HTTP or HTTPS listener now receive the port the Service
advertises (`exposure[].port`) in `X-Forwarded-Port`: `80` and `443` with the
default values. They used to receive the port Sōzu binds inside the Pod, `8080`
and `8443`, which no client can reach, so an application that builds absolute
URLs from that header sent its users to `https://app.example.com:8443/…`.

Most applications need nothing. Look for one that worked around the old value:
a rule mapping `8443` back to `443`, or a check that the header reads `8080` or
`8443`. An `HTTPRoute` that `set`s `X-Forwarded-Port` itself still wins. Keep
that edit where it does more than correct the old value: it also replaces a
header the request already carries, which Sōzu otherwise passes on as it came
(below), so dropping it hands the port the application reads back to the
client; and it is still needed to name a port other than the Service's.

What stays the same:

- An `X-Forwarded-Port` already on the request, from the client or from a load
  balancer in front of the gateway, still reaches the backend as it came. Sōzu's
  `http.trusting.x_port.diff` counter, which counts such a header when it
  differs from the listener's port, now compares it with the advertised port.
- `Forwarded` is unchanged, `by=0.0.0.0` included, and so is the `Location` of
  the redirects Sōzu answers itself.
- Where something in front of the Service publishes another port (a NodePort, a
  load balancer mapping `8000` to `80`), backends still receive the Service's
  port, not that one.

The chart sets this as `public_address` on each listener of Sōzu's config, so the
upgrade rolls the gateway Pods, the provisioned per-Gateway ones included. A Sōzu
config of your own needs the same line; Sōzu refuses to start with it on a
listener that also sets `expect_proxy`. The IR and the shadow file are unchanged,
and a downgrade brings the old value back.

---

## Statuses are written several objects at a time

The controller used to read and write the status of one object after another
before it took the next change. A change that touched many statuses, such as
deleting a Service hundreds of routes point to, could hold back every other
route and endpoint change by more than a minute. It now handles up to 16
objects at a time, in the same order of kinds, and with the same requests for
each object.

Nothing needs to be done. What the apiserver sees is the same number of
requests in shorter bursts: at most 16 status requests in flight, and as many
connections, per controller. Each replica, and each instance provisioned for a
Gateway, is a controller of its own. `--status-write-concurrency`
(`SOZU_GW_STATUS_WRITE_CONCURRENCY`) changes the bound, and `1` restores the
former behaviour; `0` is refused at startup. It is a setting of the controller
binary, with no chart value.

---

## `service.externalTrafficPolicy` applies to NodePort Services

The chart used to ignore a `service.externalTrafficPolicy` set with
`service.type: NodePort`; it now applies it, to the Services of
[provisioned Gateways](#automatic-gateway-instances) too. A `NodePort` install
that sets none renders as before, without the field, so Kubernetes applies
`Cluster`. The exception is `helm upgrade --reuse-values` from an older chart:
it replays that chart's default, `Local`, as if you had set it, and the Service
now gets it. A node without a ready gateway Pod then drops the connections it
receives on the node port instead of forwarding them to another node. To avoid
it, upgrade with `--reset-then-reuse-values` (Helm 3.14+) instead, or add
`--set service.externalTrafficPolicy=Cluster`. A values file that copies the old
`Local` default counts as setting it too: remove the line, or set `Cluster`.
The same replay reaches a release that keeps a `LoadBalancer` Service and gives
its provisioned Gateways `gatewayProvisioning.service.type: NodePort`: set
`gatewayProvisioning.service.externalTrafficPolicy=Cluster` there, which leaves
the release's own Service alone.

On a `LoadBalancer` Service an empty `service.externalTrafficPolicy` now means
`Local`, the chart's default. A release that had set it to `""` or `null` got a
Service without the field, which Kubernetes read as `Cluster`: set `Cluster`
explicitly to keep that.

---

## An explicit 0 is honoured for the HSTS max-age and the drain delay

Two chart values treated `0` as unset. Check them before upgrading if you set
either to `0`:

- **`sozu.hardening.hsts.maxAge: 0`** rendered no `max_age`, and Sōzu then
  advertised its default of one year. It now reaches Sōzu, which answers with
  `Strict-Transport-Security: max-age=0` (measured on 2.3.7): browsers forget
  the policy on their next HTTPS visit. That is how to withdraw HSTS; with
  `hsts.enabled: false` the header is only no longer sent, and browsers keep
  the policy they learnt until it expires. Browsers that visited while the `0`
  was ignored learnt a year, so leave `enabled: true` with `maxAge: 0` in place
  long enough for them to come back.
- **`sozu.drain.delaySeconds: 0`** rendered the default of 5. The proxy now
  stops accepting as soon as its Pod is deleted, before the endpoint removal
  has propagated, so new connections are refused meanwhile. Set `5`, or remove
  the key, to keep the delay you had.

The render also fails, naming the value, where a wrong one used to change the
setting or stop Sōzu from starting: `hsts.maxAge` must be a whole number from 0
to 4294967295, even with HSTS off, `drain.delaySeconds` a whole number, and
`hsts.enabled`, `hsts.includeSubdomains`, `hsts.preload` and `drain.enabled`
booleans. Whole numbers may be quoted, `--set-string` included, and are read in
decimal (a delay of `"010"` is 10; it was read as octal, 8); a sign, a fraction
or an exponent in quotes is refused. A quoted switch is accepted where it
rendered what it says, and refused where it did not: a quoted
`hsts.enabled: "false"` used to turn HSTS on, and a `drain.enabled` of `"yes"`
dropped the `preStop` hook. Other values render as before.

---

## Controller logs lose their colour codes, and can be JSON

The controller used to colour its log lines whatever stdout was, so container
logs carried terminal escape sequences around the timestamp, the level and the
field names. It now colours them only when stdout is a terminal; a log pipeline
whose pattern matches or strips those sequences should be checked against lines
without them. The text is otherwise the same, but for the warning "sozu still
routes this key for another cluster; removed the stored route", which now names
Sōzu's reply `answer=` where it only appended it.

`controller.logFormat: json` (`--log-format`, `SOZU_GW_LOG_FORMAT`; `text` by
default) writes one JSON object per line instead, with `timestamp`, `level` and
`target`, and the message and each structured field as keys of `fields`:

```json
{"timestamp":"…","level":"WARN","fields":{"message":"…","namespace":"…"},"target":"sozu_gw_controller"}
```

It applies to the controller, the provisioner and the Gateway instances it
creates. Three things stay as they are: Sōzu's container keeps its own log
format; an error that stops the controller is printed on stderr as plain text;
and so is, on stdout, the rare error of the Sōzu client library about a reply it
cannot read (too large or undecodable), which has a logger of its own. A
pipeline must therefore tolerate a line that is not JSON on either stream. A
`helm upgrade --reuse-values` from an older release renders `text`.

---

## Hostnames served with Sōzu's default certificate are reported

A Gateway HTTPS listener without a `hostname` takes every hostname a route
brings, but its certificates answer only for the names they carry. For any
other name Sōzu completes the handshake with its built-in default certificate,
which clients refuse, and nothing said so. Such an HTTPRoute or GRPCRoute now
gets a `DefaultCertificateServed` Warning Event naming the listener and the
first few hostnames, and the same text in the message of its `Accepted: True`
condition.

Nothing is routed differently: those names are still served, the route stays
accepted and still counts in `attachedRoutes`. To clear the report, add a
certificate naming the hostname to the listener, or to another one on the same
port, or remove the hostname from the route. A certificate counts when it is
registered at the same Sōzu listener for that exact name or for a `*.` one
label above it. A wildcard hostname (`*.example.com`) is reported unless a
certificate is registered for that wildcard, even when names under it have
certificates of their own: the others get the default one. A route without
hostnames is not reported.

---

## Unread GatewayClass parameters and listener TLS options are reported

`GatewayClass.spec.parametersRef` and a Gateway listener's `tls.options` have
never been read, and nothing said so. They still are not, and nothing changes
in what is served or accepted, but on the first reconcile after the upgrade:

- a GatewayClass with a `parametersRef` keeps `Accepted: True`, its message now
  naming the reference and saying it is not read. While old and new Pods run
  side by side, that message flips between the two wordings;
- a Gateway listener with `tls.options` gets a `ListenerTlsOptionsUnsupported`
  Warning Event on its Gateway, and the message of its `Programmed` condition,
  whose status does not change, ends with the names of the options (the first
  three, the others counted). When several listeners of a Gateway set some,
  one Event may stand for all of them and name only the first: read each
  listener's `Programmed` message. **If you set a minimum TLS version or a
  cipher list this way, it was never enforced.**

Remove the fields to clear the reports.

---

## A namespace selector with an invalid label key or value admits nothing

The Gateway API CRDs take any string as a label key or value in a Gateway's
`from: Selector` namespace selectors, so a typo (`yes!`, or a key with a space)
is stored without an error. Kubernetes refuses such a selector as a whole; the
controller evaluated it. No namespace can carry that label, so a `NotIn` or a
`DoesNotExist` on it held for **every** namespace, and the listener took routes
from the ones its owner meant to keep out, with nothing reported.

Keys and values are now checked against Kubernetes' label syntax, in
`matchLabels` and `matchExpressions` alike, and one that fails makes the whole
selector unevaluable, as an unknown `operator` already did. On the first
reconcile after the upgrade:

- **A listener whose `allowedRoutes.namespaces.selector` holds one admits no
  route**, from the namespaces its valid terms name either (`In` with `prod`
  and `yes!` used to admit `prod`). It reads `Programmed: False` / `Invalid`, as
  does the Gateway when no other listener of it is programmed, its certificates
  are not loaded, its routes read `Accepted: False` / `NotAllowedByListeners` on
  it, and a `NamespaceSelectorInvalid` Warning Event on the Gateway names the
  key or value. What it served stops being served there, or is answered by
  another Ingress or Gateway of the instance that covers the same hostname.
- **A Gateway whose `allowedListeners.namespaces.selector` holds one admits no
  ListenerSet**, and its `AllowedListenersUnsupported` Warning Event says why.
  Nothing is routed differently, since ListenerSets are never attached.

Find these Gateways, whatever their class, before upgrading, and correct each
key or value listed:

```sh
kubectl get gateways -A -o json | jq -r '
  def name: test("\\A[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?\\z");
  def dns: length <= 253 and test("\\A[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*\\z");
  def key: (. / "/") as $p | ($p | length) as $n
    | ($n == 1 and ($p[0] | name)) or ($n == 2 and ($p[0] | dns) and ($p[1] | name));
  .items[] | . as $gw
  | (.spec.allowedListeners, .spec.listeners[].allowedRoutes) | .namespaces?
  | select(.from? == "Selector") | .selector
  | ((.matchLabels // {} | keys[]), .matchExpressions[]?.key | select(key | not)),
    ((.matchLabels // {} | .[]), .matchExpressions[]?.values[]? | select(. != "" and (name | not)))
  | "\($gw.metadata.namespace)/\($gw.metadata.name) \(tojson)"'
```

The IR and the shadow file are unchanged, so a downgrade needs no Sōzu restart;
an older controller evaluates these selectors again.

---

## An Ingress certificate that does not cover its hosts is reported

An Ingress `tls` entry whose Secret holds a certificate for other names (the
wrong Secret, a staging certificate) used to be served without a word, its
plain HTTP redirecting to an HTTPS endpoint that clients refuse. It is still
served exactly as before, since self-signed and proxied setups rely on it, but
the Ingress now gets a `CertificateHostMismatch` Warning Event naming the
Secret and the first few hosts it does not cover, by the certificate's DNS
SANs (its CN when it has none), a wildcard covering one label. When several
Secrets of one Ingress are in that state, the Event may show only one of them;
the controller log lists them all.

**What to do:** nothing to upgrade. The first reconcile publishes the Event for
the Ingresses already in that state, which an alert on Warning Events will
pick up: `kubectl get events -A --field-selector reason=CertificateHostMismatch`
lists them. Point the entry at the right Secret, or ignore the Event where
clients are known not to check the name.

---

## The Ingress HTTPS redirect names the advertised port

The automatic HTTP→HTTPS redirect of a TLS-enabled Ingress host now sends
clients to the port the first HTTPS `exposure` entry advertises (`port`, the
one clients dial). With `port: 8443` there, the `Location` reads
`https://<host>:8443/…`; it used to name no port, which sent clients to 443,
where the gateway serves no Ingress. With HTTPS advertised on 443, the default,
nothing changes and no frontend is re-sent.

**Check one setup before upgrading**: a load balancer or port forward of your
own that takes clients on 443 and passes them to the Service on another port.
The redirect without a port was right there, and now names the Service's port,
which those clients may not reach. `exposure[].port` is the port clients dial:
advertise HTTPS on 443 (`bind` stays unprivileged) and point the load balancer
at the Service's 443, moving with it any Gateway HTTPS listener declared at
the former port. Otherwise, set `sozu.io/ssl-redirect: "false"` on the
Ingresses and redirect in front of the gateway.

Where the port is not 443, a new controller resuming beside a running Sōzu
removes and adds again each of these redirects in one batch, the removal
first. Sōzu then holds them after every rule it added before, which can change
the one it serves where two rules of a hostname match one request
([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)), as after any
edit of the Ingress. A chart upgrade that rolls the Pods starts Sōzu afresh.
A downgrade needs no Sōzu restart.

## Header edits naming one header twice keep the first entry

Header names are case-insensitive, and when several entries of a
`RequestHeaderModifier` or `ResponseHeaderModifier` `set` or `add` name one
header, the Gateway API uses the first and ignores the others. The CRD compares
the names as written, so it admits `X-User` beside `x-user`, and the controller
used to program both: the backend, or the client for a response edit, received
every value. From the first reconcile after the upgrade it receives the first
entry's only, on a rule and on its only `backendRef` alike; for `Host`, of
which Sōzu forwards one value, that is the first where it was the last. A
later entry is ignored whole and without a report, so a rule that was dropped
only for what such an entry carries (an empty value, for example) is served
again. An `add` of a header the same filter `set`s still appends to it.

To list the HTTPRoutes this affects (run it on `grpcroute` too where that CRD
is installed):

```sh
kubectl get httproute -A -o json | jq -r '
  def repeats: [.[]? | (.name? // .) | ascii_downcase]
    | length > (unique | length);
  .items[]
  | select(any(.spec.rules[]? | (.filters[]?, .backendRefs[]?.filters[]?)
      | (.requestHeaderModifier, .responseHeaderModifier) | .set?, .add?;
      repeats))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

To send several values, put them in one entry, separated by commas, where the
header is a list. A header that cannot be joined, such as `Set-Cookie`, still
gets two lines from an `add` in the rule's filter and another in the filter of
its only `backendRef`, or from a `set` and an `add` in one filter; the `set`
also drops the lines the backend itself sent.

The IR and the shadow format are unchanged: a downgraded controller programs
every entry again on its first reconcile.

---

## Routes to an `ExternalName` Service read `ResolvedRefs: False`

The external name of an `ExternalName` Service has never been followed: the
controller sends traffic to the pod IPs of a Service's EndpointSlices, and
Kubernetes gives this type none. It was reported as a Service with no ready
endpoints, or without the port when it declared none, neither of which could be
fixed as told. An Ingress or Gateway API route naming one now gets an
`ExternalNameServiceUnsupported` Warning Event in place of `NoReadyEndpoints`
or `ServicePortNotFound`, and a route reads `ResolvedRefs: False` /
`InvalidKind` on its parents, where it read `True` when the Service declared
the port, or `BackendNotFound` when it did not. A reference refused whatever
the Service's type, such as an HTTPRoute split over several `backendRefs`,
keeps the report it had.

Traffic does not change: requests answered `503`, layer-4 connections closed
and rules left out stay so. EndpointSlices labelled with the Service's name
(written by hand, or left from before it changed type) still serve, but the
route is told all the same, since the external name itself is not followed.
That name is not resolved, and will not be: it would let anyone who can write a
Service send the gateway's traffic to any host it can reach. To find these
Services:
`kubectl get services -A --field-selector spec.type=ExternalName`.

---

## An Ingress path shadowed by an earlier one is reported

When one Ingress lists the same match twice on one host, the first path serves
it. A later one naming another Service or port gets none of those requests,
and nothing said so. It is easy to miss, since `Prefix` paths `/foo` and
`/foo/` are one match. Such an Ingress now gets a Warning Event,
`DuplicateMatch`, naming the backend that serves and the one that does not.

Routing is unchanged, so an Ingress that gets the Event after the upgrade was
already served this way. Remove the later path, or give it a match of its own.
Repeating a path with the same Service port is still not reported, and neither
is an HTTPRoute whose rules repeat a match: the Gateway API gives it to the
first one.

---

## A `RouteCollision` names the object that holds the route

An Ingress, HTTPRoute or GRPCRoute that loses a host and path to an older
object was told the cluster that serves it (`demo.web.80`), or `<redirect>`
when the holder answers with a redirect. A team moving a TLS host from an
Ingress to an HTTPRoute, the route applied first, thus read `already served by
<redirect>`, with nothing to say the old Ingress was in the way.

The message, in the Warning Event and in a route's `Accepted` condition, now
gives the holder's kind and `namespace/name` when it lives in the loser's own
namespace (`already served by Ingress demo/web`). For a holder in another
namespace it says only that and the kind (`already served by another
namespace's HTTPRoute`): the cluster shown before gave away that namespace and
its Service. An operator finds the full identity in the controller's log,
in the `winner` of the `RouteCollision`. A hostname over 200 bytes is cut in the
message, and a long path to the room left, so the holder always shows.

Which object wins is unchanged, and so are the reasons. On the first reconcile
after the upgrade, a route in collision gets one status write for the new
text. Adjust anything that parses the old one. The IR and the shadow format
are unchanged.

---

## `lastTransitionTime` moves only when a condition's status changes

The Gateway API conditions this controller writes used to get a new
`lastTransitionTime` whenever their reason or message changed: a route
`ResolvedRefs: False` for days read as if it had just failed once a second
backend went missing, or once an upgrade reworded a message. The time now moves
only when `status` itself changes, as Kubernetes defines the field, so the age
of a condition says how long its status has held.

Times already stored are kept, those an earlier build renewed included. If
something you run reads `lastTransitionTime` to notice a new reason or message,
compare those fields instead. Otherwise, nothing to do.

## Changes to Ingresses of another class no longer trigger a reconcile

Any change to any Ingress of the cluster used to run a complete rebuild, another
controller's Ingresses included. An Ingress now wakes the controller only when
it is of our class before or after the change (`spec.ingressClassName`, the
legacy annotation, or no class while ours is the cluster default), so one
entering or leaving the class, or deleted, is still picked up at once. Nothing
is routed differently. On such a cluster `sozu_gw_controller_reconciles_total`
grows more slowly.

With the periodic resync disabled (`controller.resyncSecs: 0`; the default is
60), those passes used to stand in for it by accident, and no longer do. Other
controllers' Ingresses no longer refresh
`sozu_gw_controller_last_successful_reconcile_timestamp_seconds`, so an alert on
its age needs the resync. They no longer retry a status write that failed,
which waits for the next pass. With `controller.sozuProbeSecs: 0` as well, they
no longer trigger the check for a restarted Sōzu that follows a reconnection to
its command socket (by a metrics scrape, for instance).

---

## A Service only unserved routes name is no longer in Sōzu

A route that programs nothing used to leave its Service in Sōzu all the same: a
cluster holding every ready pod, updated each time they changed, that no
request could reach. That covered an Ingress, HTTPRoute or GRPCRoute beaten to
its route key (`RouteCollision`), a TCPRoute or UDPRoute beaten to its port
(`L4RouteConflict`), a rule whose every match is dropped or skipped, and a
refused GRPCRoute. The controller now sends Sōzu only the clusters a programmed
route names.

No route changes, and neither do statuses and Events. What you may notice:

- **Those clusters disappear from `sozu` state listings, and their series from
  `/metrics` when `metrics.perCluster` is on.** An alert or a dashboard that
  reads such a series to tell a Service exists stops seeing it.
- **A controller restarted alone removes them on its first reconcile**, with
  `RemoveBackend` and `RemoveCluster` requests and nothing else. A Pod rollout,
  as a chart upgrade does, starts Sōzu without them.
- **A route that loses its key or its port later has its backends removed with
  it**, as when the route is deleted, unless another route is served through
  the same Service port.

The IR and the shadow format are unchanged, and a downgrade needs no Sōzu
restart: the older controller adds the clusters back.

---

## The controller logs a problem once, when it appears

Every reconcile used to log every problem of every Ingress, Gateway and route
again, whole: at each watch event, each resync and each retry of a failed
apply, one line per object as long as what its author wrote. One broken object
could push everything else out of the controller's log. Nothing changes in
routing, status or Events; what reads the log may need adjusting:

- **A problem is logged at `warn` on the pass where it appears**, not on every
  pass while it stays; one that clears and comes back is logged again, and a
  restarted controller logs them all once. An alert counting these lines no
  longer tells what is broken *now*: read the objects' status and Events. With
  the chart's `controller.logLevel: debug`, each pass logs how many problems
  are unchanged.
- **One line per problem.** The texts (`ingress has problems`,
  `gateway has problems`, `route has problems`) and the `namespace` and `name`
  fields are the same; the `problems` list is replaced by `reason` (the Event's
  reason) and `problem` (its message, on one line, at most 900 bytes). `kind`
  is now on all three, and a route's line adds `gateway_namespace` to
  `gateway`. The lines' target is now `sozu_gw_controller::problem_log`, not
  `sozu_gw_controller`: a `RUST_LOG` filter on the latter still covers them, a
  text filter matching the target right before the text does not.
- **At most 10 new problems are logged per object and per pass.** The others
  are counted on one more line (`… has more new problems than are logged`,
  field `not_logged`) and are not logged later.

---

## Terminating endpoints that still serve are the last resort

A Service whose only pods were being deleted lost all its backends the moment
they were marked terminating: Sōzu answered `503` (a TCPRoute or UDPRoute
turned new connections away) while the pods could still accept requests for
their whole grace period and in-cluster clients of the Service kept being
served. When a Service port has no ready endpoint, the controller now uses the
endpoints that are `serving: true` and `terminating: true`, as kube-proxy does,
on every route kind. One ready endpoint is enough to keep them out, so a
rolling update that always has a ready pod sees no difference.

- **Scaling a Service to zero, or deleting its last pods, no longer cuts its
  traffic at once.** The pods keep receiving new requests until they stop
  passing their readiness probe or are gone, and the `NoReadyEndpoints`
  Warning Event comes only then. To take a Service out of the gateway
  immediately, remove its route instead.
- **A pod that closes its port on SIGTERM while still reported as serving is
  dialled until its endpoint is withdrawn.** Its clients got a `503` before
  and still get an error for that time: until its readiness probe has failed
  often enough or, without a readiness probe, until its containers exit, which
  can take the whole grace period.
- **A weighted TCPRoute or UDPRoute rule keeps splitting** while the last pods
  of one of its Services drain, where it used to stop as a whole
  (`WeightedRuleNotServed`).

Nothing to change before upgrading.

## GRPCRoute is served

GRPCRoutes used to be ignored without a word: no status, no Event. The
controller now watches them (an optional CRD, like TCPRoute and UDPRoute) and
programs them into Sōzu next to HTTPRoutes, on the same listeners. What you
may notice on the first reconcile after the upgrade:

- **The chart's ClusterRole grants `grpcroutes` and `grpcroutes/status`.**
  Upgrade the chart with the controller. The controller probes the kind at
  startup and reads only a `404` as "not installed": run against a ClusterRole
  without the grant, on a cluster whose Gateway API CRDs include GRPCRoute (the
  standard channel has since v1.1), it exits with a `403` and is restarted
  until the grant is there.
- **HTTPS listeners list `GRPCRoute` in `status.listeners[].supportedKinds`**,
  next to `HTTPRoute`: one status write per Gateway once the rollout is over.
  While old and new Pods run side by side, each writes the list it knows, so
  the listener status flips between them, as the GatewayClass status does;
  changing `sozu.h2cPriorKnowledge` flips HTTP listeners the same way until
  its rollout ends. An HTTP listener
  lists it only when `sozu.h2cPriorKnowledge` is on, because a gRPC client
  without TLS speaks nothing but HTTP/2 by prior knowledge, which Sōzu answers
  with a `400` otherwise. The controller reads that value from
  `SOZU_GW_SOZU_H2C_PRIOR_KNOWLEDGE`, which the chart renders from the same
  value ([GatewayClass status](#gatewayclass-status-lists-the-features-measured-passing)).
- **An HTTP listener whose `allowedRoutes.kinds` names `GRPCRoute` while
  `sozu.h2cPriorKnowledge` is off now reads `Accepted: False` /
  `UnsupportedProtocol`** and carries no route — **its HTTPRoutes included**,
  which it used to serve (it read `InvalidRouteKinds` only). The GRPCRoute API
  requires that refusal of a listener that cannot take HTTP/2 by prior
  knowledge. Before upgrading, either turn `sozu.h2cPriorKnowledge` on or
  remove `GRPCRoute` from that listener's `kinds`. To find them:
  `kubectl get gateways -A -o json | jq -r '.items[] | .metadata.namespace + "/" + .metadata.name + " " + (.spec.listeners[] | select(.protocol == "HTTP" and any(.allowedRoutes.kinds[]?; .kind == "GRPCRoute")) | .name)'`.
- **An HTTPRoute and a GRPCRoute are never merged on one Gateway listener.**
  When they share a name there that Sōzu would serve for both (the same name,
  a catch-all, or a wildcard and a name one label under it), the older route
  keeps the listener and the newer one is not attached to it, with a
  `RouteKindConflict` Warning Event naming the listener and the winner. The
  newer route keeps the other listeners its parentRef reaches, the parent
  reading `Accepted: True` with the conflict in that condition's message, and
  reads `Accepted: False` / `RouteKindConflict` when none is left:
  an HTTPRoute created after a GRPCRoute for the same hostname stops being
  served on that listener, even when one rule of the older route is dropped
  ([`PartiallyInvalid`](#a-route-with-dropped-rules-stays-accepted-partiallyinvalid))
  or the older route is rejected for a value the controller does not know,
  while its other rules are served. Serve REST and gRPC on one hostname from
  one route kind, or give them separate hostnames or listeners. GRPCRoutes
  still contend for Sōzu route keys with Ingresses, and with routes of other
  Gateways, or other listeners of the Gateway, sharing the instance's address:
  the oldest object keeps a contested key (`RouteCollision` on the newer one).
  Age settles identical keys only. On a hostname shared that way, a newer
  route's more specific match, or its header match, is served ahead of an older
  route's broader one, so an HTTPRoute can take calls from an older GRPCRoute.
- **A GRPCRoute's status follows the HTTPRoute conventions**: a rule whose
  filter cannot be honoured, or a match Sōzu cannot hold, is dropped and
  listed in `PartiallyInvalid` while another rule is served
  ([dropped rules](#a-route-with-dropped-rules-stays-accepted-partiallyinvalid)),
  the route reading `Accepted: False` / `UnsupportedValue` when none is left;
  a filter `type`, or a header or method match `type`, the controller does not
  know rejects the whole route. Its filters, on the rule and on its only
  backendRef, are read and checked as an HTTPRoute's
  ([`backendRef` filters](#httproute-backendref-filters-are-applied),
  [framing headers](#header-edits-may-no-longer-touch-framing-or-connection-headers)),
  and a name more than one label under an HTTPS wildcard listener is withheld
  ([deep names](#httproute-hostnames-meet-wildcard-listeners-at-any-depth)).
- **A GRPCRoute rule nothing can serve is answered `UNAVAILABLE`.** A rule
  whose backendRefs cannot be served (a missing Service or port, a kind other
  than Service, a cross-namespace reference without a grant, a weighted split
  or a `weight: 0` drain, none at all) or that carries an `ExtensionRef`
  filter keeps its matches, sent to a cluster without backends,
  `sozu-gateway.unavailable`, which Sōzu answers with `503`; such calls no
  longer fall through to another rule. That holds even when the rule also
  carries a filter the controller cannot honour, which otherwise takes the
  rule out (it is still listed as dropped). The route reads
  `ResolvedRefs: False` and gets an `AnsweredUnavailable` Warning Event. Such
  a match is never skipped alone:
  - where it cannot be programmed at all (a header match on a method named
    alone or a `RegularExpression`, or a header or method match Sōzu
    refuses), nothing of the route is programmed on that parent, every rule
    of it dropped: `Accepted: False` / `UnsupportedValue`, with an
    `UnavailableMatchRefused` Warning Event;
  - where Sōzu could not keep it in the GRPCRoute order (where a match to a
    backend would be skipped, next bullet), the whole route is refused on that
    hostname, every rule of it there: `Accepted: False` / `UnsupportedValue`,
    with an `UnavailableMatchUnordered` Warning Event. The match that outranks
    it can belong to any route on that hostname, a newer one or another
    namespace's included, so one `UNAVAILABLE` match — a Service missing for a
    moment — takes every rule of an older route offline there while a higher
    match meets it. When refusals keep bringing back matches that unsettle
    others, after three rounds every route answering `UNAVAILABLE` on that
    hostname is refused there, including ones nothing skipped. A route
    refused on a hostname this way no longer counts in its listener's
    `attachedRoutes`, and drops each `AnsweredUnavailable` Event whose
    matches are answered `UNAVAILABLE` nowhere any more (as it does for a
    rule an older route's identical match beats to its Sōzu route key), but
    it still holds the listener against a newer route of the other kind,
    not attached there (`RouteKindConflict`): neither serves that hostname
    there until the `UNAVAILABLE` match is fixed or removed. A route refused
    whole (`UnavailableMatchRefused`) holds nothing.
- **Some GRPCRoute matches are skipped** where Sōzu could not keep the
  GRPCRoute order in every order it holds routes in: a method named alone or a
  `RegularExpression` beside a higher match to another backend or with other
  filters on the same hostname (`GrpcMatchUnordered`), any two matches one
  call can meet on a route without hostnames, a header match naming no method
  below a plain method named alone or `RegularExpression`
  (`HeaderMatchOutranksRoute`), and the lower of two header matches with the
  same method match that one call can meet, to another backend or with other
  filters, on every hostname: Sōzu never serves the GRPCRoute's "more header
  matches wins" (`HeaderMatchOverlap`, #80). These leave the route's status
  as it is, as on an HTTPRoute. A header match on a method named alone or a
  `RegularExpression` is refused (`GrpcMethodMatchRefused`), a dropped match.
  On a rule to a backend each is reported and the route's other matches are
  served; on a rule answered `UNAVAILABLE`, see the previous bullet. An
  `Exact` service and method matches `POST` only, which every gRPC call is.
- **`status.listeners[].attachedRoutes` no longer counts a route parent
  that loses a Sōzu route key** (`Accepted: False` / `RouteCollision`), an
  HTTPRoute's included, nor a GRPCRoute refused on a hostname: the Gateway
  API counts only routes `Accepted` on the listener. A Gateway whose
  listeners carry such losers sees its counts drop on the first reconcile,
  one status write.
- **The controller's warning for a route with problems reads
  `route has problems`, with a `kind` field**; it read
  `httproute has problems` for every route kind. Adjust a log filter matching
  the old text.
- **A GRPCRoute to a Service port without `appProtocol: kubernetes.io/h2c`
  gets a cluster of its own**, `namespace.service.port.h2c`, over the same
  pods, speaking HTTP/2 to them; the port's own cluster, and every Ingress or
  HTTPRoute to it, keeps HTTP/1.1. The Service's `sozu.io/*` annotations apply
  to both, each counting on its own: a per-IP connection cap is a cap per
  cluster, a health check probes each pod once per cluster, and per-cluster
  metrics are split between the two. A `BackendTLSPolicy` targeting the port
  closes that cluster, and the port's own too when an Ingress or HTTPRoute
  reaches it
  ([BackendTLSPolicy](#a-backendtlspolicy-closes-the-service-ports-it-targets)):
  the GRPCRoute's calls are answered `UNAVAILABLE`, it reads
  `ResolvedRefs: False` / `UnsupportedProtocol`, and its Gateway becomes one of
  the policy's ancestors.
- **A GRPCRoute with an explicit `hostnames: []`** attaches as if the field
  were absent, as an HTTPRoute does
  ([`hostnames: []`](#an-httproute-with-hostnames--attaches)).
- **Every Warning Event's message fits the apiserver's limit.** Each problem
  message is cut to 900 bytes, on a character boundary, before it reaches an
  Event or a condition: one built from long service names, regular
  expressions or route names keeps its head and loses its end.
  The reports of a skipped match and of a lost route key cut each long
  hostname, path, header value and route name instead (marked `…`), so they
  still name the competing route or the object holding the route, and why.

The IR and the shadow format are unchanged: a downgraded controller removes
the GRPCRoute frontends and their clusters, `sozu-gateway.unavailable`
included, from Sōzu on its first reconcile, and Sōzu needs no restart. It does
not watch GRPCRoutes, so their `status.parents` keep what this version last
wrote until you remove them.

---

## A `BackendTLSPolicy` closes the Service ports it targets

Sōzu cannot open TLS to a backend
([sozu#1218](https://github.com/sozu-proxy/sozu/issues/1218)). A
`BackendTLSPolicy` used to be ignored altogether: the controller did not watch
the kind, so a route to a Service a policy targets was served as before, in
cleartext, to a port that expects TLS — measured, the backend answered `400` —
and the policy never got a status. The Gateway API forbids exactly that: an
implementation that cannot honour a policy must not fall back to plaintext,
and the client must receive a 5xx.

The controller now watches `BackendTLSPolicy` wherever its `v1` CRD is served
(Gateway API v1.4 and later), whether or not the rest of the Gateway API is
installed: an Ingress to a targeted port is closed too. On the first reconcile
after the upgrade:

- **Requests to a targeted port are answered `503`, by Sōzu.** A TCP port of
  the Service a policy targets — the one its `sectionName` names, or every TCP
  port without one — that an Ingress or HTTPRoute (or a GRPCRoute, since
  [GRPCRoute is served](#grpcroute-is-served)) proxies to keeps its routes,
  and the cluster each of them reaches it through is programmed with no
  backends: the port's own, or a GRPCRoute's `.h2c` cluster of the port. Its routes are not dropped, so no other
  rule (`/` beside `/api`) answers in their place. Every policy closes what it
  targets, valid or not: none can be honoured. A client connection already
  open when the policy lands gets the `503` on its next request too (measured
  on a local Sōzu 2.3.7 with an HTTP/1.1 keep-alive connection: the
  connection to the removed backend is not reused).
- **Layer 4 is left alone, mostly.** A port only TCPRoutes reach keeps its
  backends: a TCPRoute forwards the client's own bytes, TLS included, and the
  Gateway opens no TLS for it. Closing goes by cluster, though: a TCPRoute
  with a single backendRef shares the port's own cluster, so it loses its
  backends too when an Ingress or HTTPRoute (or a GRPCRoute to a port
  declaring `kubernetes.io/h2c`) reaches that port; beside only GRPCRoutes,
  which reach the port through its `.h2c` cluster, it keeps forwarding. A weighted TCPRoute or UDPRoute rule forwards
  through a cluster of its own, which pools the endpoints of its Services'
  ports ([weighted backendRefs](#tcproute-and-udproute-rules-split-traffic-over-weighted-backendrefs)),
  so it keeps forwarding, even to a port the policy closes for HTTP routes,
  and is not told. UDP ports are never closed: a policy covers none, and a
  UDPRoute resolves its Service's UDP entry, a cluster of its own
  ([by protocol](#a-layer-4-route-resolves-its-service-port-by-protocol)).
- **Routes say why.** An HTTPRoute (or GRPCRoute) to a closed port, and a
  single-backendRef TCPRoute sharing one, reads `ResolvedRefs: False` / `UnsupportedProtocol`; it and an Ingress
  get a `BackendTlsPolicyUnsupported` Warning Event.
- **The policy gets a status.** `status.ancestors` has an entry per Gateway
  whose routes reach a closed port (a single-backendRef TCPRoute sharing one
  included), with
  `Accepted: False` — `NoValidCACertificate` when no `caCertificateRefs` entry
  is usable, `Conflicted` for the newer of two policies on one target,
  `Invalid` otherwise, which here means "cannot be honoured by Sōzu" for a
  policy that is itself valid (the message says so) — and `ResolvedRefs`,
  `False` / `InvalidKind` for a reference that is not a core ConfigMap or
  `InvalidCACertificateRef` for a ConfigMap that is missing or holds no
  parseable PEM `ca.crt` (under `data` or `binaryData`). A target that
  attaches to nothing closes nothing and is reported to every Gateway whose
  routes reach its Service (a weighted layer-4 rule's through any reference
  with a positive weight): `Invalid` when it covers only UDP ports (the
  policy applies to TCP only), `TargetNotFound` when its `sectionName` names
  no port; a target covering both TCP and UDP ports closes the TCP ones and
  warns of the others. Entries of other controllers and other instances, and
  conditions of other types in this controller's own entries, are written
  back exactly as read, in their place
  ([conditions of other controllers](#status-conditions-written-by-other-controllers-are-kept)).
  Without the rest of the Gateway API there is no Gateway to name, so a policy
  gets no status there; the Ingress Events still say why.

List what changes with `kubectl get backendtlspolicies -A`. A Service that must
keep serving through this gateway needs its policy removed (or retargeted):
there is no way to keep the policy and the traffic, short of Sōzu learning
backend TLS.

**RBAC.** The chart grants `backendtlspolicies` `get`/`list`/`watch`, and,
under `rbac.allowGatewayStatusWrites`, `backendtlspolicies/status`
`update`/`patch` and `configmaps` `get`/`list`/`watch` cluster-wide: any
ConfigMap may hold a policy's CA, so all are watched, but only their `ca.crt`
key is kept, and only one a policy names wakes a rebuild. Only policy status
reads them: with `rbac.allowGatewayStatusWrites=false` the chart does not grant
them and the controller does not watch them, while the targeted ports are
closed and the Warning Events sent all the same. A ClusterRole of your own
needs the same grants, the `configmaps` one unless the controller runs with
`SOZU_GW_GATEWAY_STATUS_WRITES=false`. Without the `BackendTLSPolicy` grant the
controller stops at startup, on a cluster without the rest of the Gateway API
too (a 403 on its probe is fatal, by design: reading it as "not installed"
would serve those ports in cleartext). Without the `configmaps` grant, and with
status writes on, it runs and still closes the ports, but logs a watch error on
every retry and never writes a policy status.

**ConfigMap list cost.** Where the `BackendTLSPolicy` CRD and the rest of the
Gateway API are served, each controller Pod that serves Gateways (each Gateway
instance in provisioning mode; not an `--ingress-only` one, nor one with
Gateway API status writes off) lists every ConfigMap of the cluster when it
starts and whenever its watch has to relist. The list runs in pages of 50, and
each ConfigMap is trimmed to its `ca.crt` as it arrives, so what stays in
memory is the CA bundles; the transient cost is a page of full objects (up to 1
MiB each) and the apiserver work of the list. Neither the first reconcile nor
`/readyz` waits for it: routing never reads a ConfigMap, and policy status is
written once the list is in.

**What is not covered.** A cluster serving `BackendTLSPolicy` only as
`v1alpha3` (the experimental channel before Gateway API v1.4) still has its
policies ignored: install current CRDs. A CRD installed under a running
controller is picked up by the re-probe of the next resync, which restarts it
(as for TCPRoute); with `controller.resyncSecs: 0`, by a restart only.

The IR and the shadow file are unchanged — a closed port is a cluster without
backends — so a downgrade needs no Sōzu restart: an older controller adds the
backends back on its first reconcile, and serves them in cleartext again.

---

## ListenerSets are answered with a refusal

ListenerSets are still not supported: a Gateway serves only the listeners it
declares itself. What changes is that a ListenerSet naming one of this
controller's Gateways now gets a status, where it used to keep the CRD's
`Pending` defaults for good:

- `Accepted: False` and `Programmed: False`, reason `NotAllowed`, when the
  Gateway's `spec.allowedListeners` does not admit it. That is the default:
  no field, or `namespaces.from: None`. A `Selector` that cannot be evaluated,
  or a `from` value this controller does not know, admits nothing.
- The same two conditions with reason `ListenersNotValid` when the Gateway
  admits it, and every listener in its `status.listeners` reads
  `Accepted: False` / `TooManyListeners`. It is refused all the same.

A Warning Event on the ListenerSet says which, and why. A Gateway whose
`allowedListeners` is anything but `None` gets an `AllowedListenersUnsupported`
Warning Event (with why its selector cannot be evaluated, when that is so);
the `GatewaySpecUnsupported` one it used to get for `spec.allowedListeners`,
whatever its value, is gone (`spec.tls.backend` keeps its own). The statuses and
reasons of the Gateway's conditions do not change, and nothing is routed
differently. Their messages can change wherever they list the Gateway's
problems: `Accepted` whenever its reason is not `Accepted`, which includes a
partially valid Gateway (`Accepted: True`, reason `ListenersNotValid`), and
`Programmed` when its reason is `Invalid`. There the `GatewaySpecUnsupported` line for
`spec.allowedListeners` leaves the message, and an
`AllowedListenersUnsupported` line joins it when `from` is not `None`. Where
the cluster serves ListenerSet, a Gateway's status also reports
`attachedListenerSets: 0` from its next status write on (absent means the
same).

ListenerSet status is written by the default controller instance only, for
every Gateway of this controller, including those it leaves to other
instances (`--exclude-gateway`, or the per-Gateway instances of
`gatewayProvisioning.enabled`). A deployment made only of `--gateway-scope`
instances writes none. The refusal's message ends with
`; refused by <controllerName>`. It goes back to the CRD's own
`Unknown`/`Pending` pair as soon as this controller no longer answers the
ListenerSet: its Gateway deleted or moved to another class, or its
`parentRef` moved to a missing Gateway, another class's or something that is
no Gateway. A refusal written under another controller name, by another
sozu-gateway deployment for instance, is left alone.

**Check your RBAC first if you do not use the chart's.** The controller now
lists and watches `listenersets` and patches `listenersets/status`. Like
`tcproutes`, the kind is optional, but only a 404 reads as "not installed":
on a cluster whose Gateway API CRDs serve ListenerSet (v1.5 and later, the
v1.7.0 standard channel included), a ClusterRole without `get`/`list`/`watch` on
`listenersets` answers the startup probe with 403, and the controller exits
on it rather than run without the kind. The chart grants both;
`listenersets/status` comes with `rbac.allowGatewayStatusWrites`, like the
other status grants. For the same reason, upgrade the chart together with the
controller image: a new image under the previous chart's ClusterRole (for
instance `helm upgrade --reuse-values --set image.controller.tag=…` on the old
chart version) exits on that 403 and the rollout stalls. Installing the CRD
under a running controller restarts it once, so that it watches the kind, as
for `tcproutes`.

On every object, a Warning Event note is now clipped to the 1 KiB the
apiserver accepts, the cut marked `…`. A longer note used to be refused and,
remembered as published, was never sent again.

---

## HTTPRoute `backendRef` filters are applied

Filters on a rule's only `backendRef` (`rules[].backendRefs[].filters`) used
to be reported (`FilterUnsupported`, a Warning Event on the route) while the
rule was served **without** them. That backendRef receives every request the
rule matches, so on the first reconcile after the upgrade its filters are
programmed as the rule's own, run after the rule's: header edits,
`URLRewrite`, `RequestRedirect`. Some filter orders a rule's own list
holds are refused as well (below). A refused rule is dropped as any other
(a `FilterUnsupported` Warning Event on the route, `PartiallyInvalid: True` /
`UnsupportedValue` while another rule of the route is served, `Accepted:
False` / `UnsupportedValue` when none is, see
[dropped rules](#a-route-with-dropped-rules-stays-accepted-partiallyinvalid))
and is no longer programmed. To list the routes this may affect, those with a
rule whose only backendRef carries filters or whose own filters hold one of
those orders:

```sh
kubectl get httproute -A -o json | jq -r '
  def edits_host($verbs): .type == "RequestHeaderModifier"
    and any(.requestHeaderModifier[$verbs[]]?[]?;
      (.name? // .) | ascii_downcase == "host");
  def newly_refused: . as $f
    | any(range(length) as $i | range($i + 1; length) as $j | [$f[$i], $f[$j]];
        (.[0].type == "URLRewrite" and .[0].urlRewrite.hostname != null
          and (.[1] | edits_host(["set", "add"])))
        or ((.[0] | edits_host(["set", "add", "remove"]))
          and .[1].type == "RequestRedirect"
          and .[1].requestRedirect.hostname == null))
      or ([.[] | select(.type == "RequestRedirect")] | length) > 1;
  .items[]
  | select(any(.spec.rules[]?;
      ([.backendRefs[]?] | length == 1 and (.[0].filters // [] | length) > 0)
      or ([.filters[]?] | newly_refused)))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

- **Some of those rules are now dropped** where they used to be served
  without the filters: a backendRef filter that a rule's own would be refused
  for (`CORS`, an empty header value or one holding a control character, an
  edit of a framing or connection header, a `303` or `307` redirect, a
  redirect beside a `ResponseHeaderModifier`, a rewrite or
  redirect target Sōzu would misread), and a `URLRewrite` on both the rule and
  its backendRef, or a `RequestRedirect` on one beside a `URLRewrite` on the
  other, which the CRD, checking each list alone, admits. So are two
  `RequestRedirect`s in one rule, where the last used to win (only past the
  CRD, which refuses them within a list). A filter type or a redirect
  `scheme` this build does not know rejects the whole route
  (`Accepted: False` / `UnsupportedValue`, no `PartiallyInvalid`), on the
  backendRef as on the rule.
- **One header edited on both levels follows the order.** A header the
  backendRef's filter `set`s or `remove`s loses the values the rule's filter
  appended to it; Sōzu, which applies every deletion before it appends any
  value, would otherwise have kept them. `Host` is the exception: Sōzu
  forwards a `URLRewrite` hostname over any `Host` edit and never removes
  `Host`. A `set` or `add` of `Host` that runs after a `URLRewrite`
  hostname drops the rule, including in the rule's own list, which used to be
  served with the rewritten host. A `remove` of `Host` still does nothing, and
  keeps the value an earlier filter gave it.
- **A `Host` edit before a `RequestRedirect` that names no `hostname` drops
  the rule**, on either level and in a redirect rule's own list, which used to
  be served (the [redirect section](#a-redirect-beside-response-header-edits-is-refused)
  below kept a `RequestHeaderModifier` beside a redirect, and still does for
  any other edit). The Gateway API takes such a redirect's host from the
  request as the filters before it left it, but Sōzu builds the `Location`
  from the host the client sent and answers before it applies any request
  header edit
  ([measured on 2.3.7](probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt)):
  the client was sent back to its own host. Give the redirect the `hostname`
  the `Host` edit meant, and drop the edit.
- **The filters now count in what a route does**, as a rule's do: another
  object with the identical match (host, path, method, headers) to the same
  Service is no longer folded into it silently; the newer is reported
  `RouteCollision` and the oldest claimant's filters serve that key. Where
  Sōzu's order would decide between a header match and a route ranked above
  it that now differ by those filters, the header match is skipped
  (`HeaderMatchOverlap` or `HeaderMatchOutranksRoute`).
- **A rule dropped for its filters still has its backendRef checked**, on
  either level: a missing Service, a cross-namespace reference without a
  `ReferenceGrant` or an unsupported kind, and a weighted split or a single
  `weight: 0` reference (`BackendNotFound`), now also reads `ResolvedRefs:
  False` with its reason, where a rule dropped for a rule-level filter used
  to leave `ResolvedRefs: True`. The rule is still not programmed, and its
  Service gets no cluster.
- **A `ResponseHeaderModifier` beside a `RequestRedirect`** was already
  refused in a rule's own list
  ([below](#a-redirect-beside-response-header-edits-is-refused)): Sōzu answers
  the redirect itself and never applies the response edits to it. It is now
  refused the same way when either filter is on the backendRef, the report
  naming it ("on backendRef …", or "across the rule and backendRef …").
- **Unchanged:** `RequestMirror` and `ExtensionRef` on a backendRef are still
  reported and the rule served without them, as on a rule, and so is a
  `URLRewrite` `ReplacePrefixMatch`. A rule with several backendRefs is still
  not programmed, reported in `ResolvedRefs` alone; filters on any of them are
  now reported as well.

The IR and the shadow format are unchanged. A downgraded controller re-adds
those frontends without the backendRef's filters on its first reconcile.

---

## A route with dropped rules stays accepted (`PartiallyInvalid`)

What Sōzu serves does not change but for values the controller does not
know (the bullet on them below); the HTTPRoute status does, on the first
reconcile after the upgrade, as the Gateway API specifies (a route is
accepted when at least one of its rules is implemented):

- **A route some of whose rules are dropped reads `Accepted: True`**, with a
  `PartiallyInvalid: True` / `UnsupportedValue` condition on each parent whose
  message starts with `Dropped Rule` and lists the rules (or matches) dropped
  and why. It used to read `Accepted: False` / `UnsupportedValue` whenever one
  rule carried a filter the controller cannot honour (a CORS filter, a `303`
  or `307` redirect, a `ReplacePrefixMatch` redirect, a header edit with an
  empty value or a control character, or of a framing or connection header,
  a redirect beside a response header edit, …) or a `retry` with
  `attempts: 0`, while its other rules were served. It now also counts toward
  its listeners' `attachedRoutes`.
- **A match refused on its own is reported in the status too.** A query match,
  a refused header match or a `RegularExpression` Sōzu cannot compile was
  skipped with only a Warning Event, the route reading fully valid; it is now
  listed in `PartiallyInvalid`.
- **A route with no rule left reads `Accepted: False` / `UnsupportedValue`**,
  including one whose only matches are refused that way, which used to read
  `Accepted: True` while nothing of it was programmed. It no longer counts
  toward `attachedRoutes`.
- A `backendRef` problem is unchanged, whether the reference is unresolved or
  asks for what Sōzu cannot do (several `backendRefs`, a single `weight: 0`):
  `ResolvedRefs: False`, the route still `Accepted`, and no `PartiallyInvalid`.
  (The filters of a rule's only `backendRef` are the rule's since
  [`backendRef` filters are applied](#httproute-backendref-filters-are-applied).)
- **A value the controller does not know still rejects the whole route**
  (`Accepted: False` / `UnsupportedValue`, as the Gateway API asks), whatever
  its other rules, and now wherever it sits: a filter `type`, a header match
  `type`, a `URLRewrite` or `RequestRedirect` path `type`, a redirect
  `scheme` and a redirect `statusCode` did so already; a match's path `type`,
  `method` or query `type` now do too. Only CRDs newer than the controller
  can carry one. Its match is no longer guessed at: an unknown path type was
  served as a prefix, an unknown method sent as a literal word; neither is
  programmed now (`UnknownMatchValue`, a Warning Event).
- **A `retry.backoff` still rejects the whole route** (`Accepted: False` /
  `UnsupportedValue`, no `PartiallyInvalid`), whatever its other rules: the
  Gateway API asks exactly that, on the route, of an implementation that
  retries with no backoff. Its rule is not programmed, as before.

Nothing to do unless something reads route status: an alert or a rollout
check that treats `Accepted: False` as "something in this route is not
served" should also look for `PartiallyInvalid`. To list the HTTPRoutes it
affects after the upgrade:

```sh
kubectl get httproutes -A -o json | jq -r '.items[]
  | select(any(.status.parents[]?.conditions[]?; .type == "PartiallyInvalid"))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

---

## Gateway `spec.addresses` is checked

A Gateway's `spec.addresses` used to be ignored without a word: the Gateway
read `Programmed: True` whatever it requested. The controller still assigns
no address — a Gateway has the addresses of the Service in front of its proxy
(the publish Service, shared by every Gateway of the instance, or a
provisioned instance's own Service) and no other — but it now checks each
request against them and says when one cannot be met, as the Gateway API
requires. On the first reconcile after the upgrade:

- **A type other than `IPAddress` or `Hostname` rejects the Gateway**
  (`Accepted: False` / `UnsupportedAddress`, a `GatewayAddressUnsupported`
  Warning Event). `NamedAddress` and domain-prefixed types name nothing this
  controller can look up. Like a Gateway with an unsupported `parametersRef`,
  it programs no routes or certificates any more, so its traffic stops: remove
  the entry first.
- **A value the Service does not publish reads `Programmed: False` /
  `AddressNotUsable`**, the message naming it and the addresses the gateway
  has. An entry with no value is met by any published address of its type,
  and reads `Programmed: False` / `AddressNotAssigned` when there is none
  (asking for a `Hostname` from a Service with only IPs). These Gateways stay
  served on the published addresses when their listeners are programmed, and
  `status.addresses` keeps listing them: only the condition changes. Request a
  published address, or leave the value empty.
- **`status.addresses` lists a load-balancer hostname next to its IP.** A
  load-balancer ingress point that carries both an IP and a hostname used to
  be published as its IP only; it now publishes both, as the Ingress status
  already did, so a Gateway may request either. Tools reading
  `status.addresses`, such as external-dns, see the hostname from then on.
- **`status.addresses` holds at most 16 addresses, the requested ones
  first.** That is the Gateway CRD's limit, and the apiserver refuses a longer
  list together with the rest of the status, conditions included, so a
  Service publishing more than 16 addresses left every Gateway's status
  unwritten; now that an ingress point with both an IP and a hostname counts
  twice, nine such points reach it. The list starts with an address meeting
  each `spec.addresses` entry, in the order requested, then the others in the
  Service's order, up to 16, and the `Programmed` message says when it was
  cut. On a Gateway that requests addresses, they move to the front of its
  list (one status write).
- **Without a published address, any request reads `Programmed: False`**,
  with the reasons above: the controller then knows of no address to check it
  against. That is the case without a publish Service (`--publish-service`)
  and with one whose type carries no address. The chart publishes its own
  Service whenever Gateway status writes are on (see
  [Gateway addresses no longer need `rbac.allowStatusWrites`](#gateway-addresses-no-longer-need-rbacallowstatuswrites)),
  so on a chart install only a `NodePort` Service type (`service.type`, or
  `gatewayProvisioning.service.type` for a provisioned Gateway) leaves nothing
  to check against: a Gateway with `spec.addresses` there reads `Programmed: False`
  until its request is removed. While a `LoadBalancer` Service waits for its
  address, every Gateway reads `Programmed: False` / `AddressNotAssigned`
  whatever it requests, as it already did, the message naming the Service
  waited for.

To list the Gateways that request addresses, with what they request (set
`controller` to the chart's `ingressClass.controllerValue` if you changed it;
Gateways of other controllers' classes are left out):

```sh
controller=sozu.io/gateway-controller
classes=$(kubectl get gatewayclass -o json | jq -c --arg c "$controller" \
  '[.items[] | select(.spec.controllerName == $c) | .metadata.name]')
kubectl get gateway -A -o json | jq -r --argjson classes "$classes" '.items[]
  | select(.spec.gatewayClassName | IN($classes[]))
  | select((.spec.addresses // []) != [])
  | "\(.metadata.namespace)/\(.metadata.name) \(.spec.addresses | map("\(.type // "IPAddress")=\(.value // "")") | join(","))"'
```

The IR and the shadow format are unchanged.

---

## A Gateway HTTPS listener that asks for client certificates is no longer served

A Gateway's `spec.tls.frontend` asks its HTTPS listeners to validate client
certificates (mTLS), by `default` or for a port (`perPort`). This controller
has never enforced it: such a Gateway read `Accepted`/`Programmed`, its HTTPS
listeners served **every client without asking for a certificate**, and only a
`GatewaySpecUnsupported` Warning Event said `spec.tls` was ignored. An owner
who required client certificates had none of the protection asked for. On the
first reconcile after the upgrade:

- **An HTTPS listener that `spec.tls.frontend` asks to validate client
  certificates is refused, in either mode**: `Accepted: False` /
  `UnsupportedValue`, `Programmed: False`, and a
  `ClientCertificateValidationUnsupported` Warning Event on the Gateway. Its
  routes no longer attach to it and its certificates are no longer loaded, so
  its HTTPS hostnames stop being served by that Gateway. The Gateway's other
  listeners — HTTP ones, and HTTPS ones on a port whose `perPort` entry asks
  for no validation — are served as before, and so are other Gateways and
  every Ingress on the same Sōzu listener.
  - Under `AllowValidOnly` — the default mode, and how a mode this release
    does not know is read — serving the listener would admit the clients its
    owner shut out.
  - `AllowInsecureFallback` requests a client certificate and admits a client
    whatever it presents. Sōzu cannot do that (its optional client
    authentication refuses a certificate it cannot verify), and serving the
    listener without requesting one is not what the mode asks either, so it is
    refused too. The Gateway still reads `InsecureFrontendValidationMode:
    True` / `ConfigurationChanged`, the condition the Gateway API sets on that
    configuration, and **a Gateway already in this mode loses those listeners
    as well**.
- **The refused listener's hostnames become free on the shared HTTPS
  listener.** The Gateways and Ingresses of an instance share Sōzu's HTTPS
  listener on a port, where a hostname's routes and SNI name go to the oldest
  object still serving them. A refused listener serves neither, so another Ingress or
  Gateway that declares the same hostname, however recent, now answers it with
  its own backend and certificate. Another object's wildcard host
  (`*.example.com`) that covers it, or another Gateway's hostname-less HTTPS
  listener, answers it too, under whichever certificate Sōzu then serves for
  the name (Sōzu passes a request whose exact host has no route to a covering
  wildcard host, then to the hostname-less routes). The refused listener's
  clients then reach that other backend instead of an error, as they would if
  the Gateway were deleted. Check for such overlaps before upgrading. Its
  certificate, no longer loaded, no longer serves other listeners' names
  either: a name several labels under another HTTPS wildcard listener at
  that Sōzu listener, which only the refused listener's certificate was
  registered for, is no longer programmed there, and its route reports
  `HostnameWithoutCertificate`, again as if the Gateway were deleted (see
  [the deeper-name rule](#httproute-hostnames-meet-wildcard-listeners-at-any-depth)).
- **The CA references never read `ResolvedRefs: True`**, even on a listener
  already refused for its port or its hostname, which keeps that `Accepted`
  reason otherwise. One invalid on its
  face — a kind other than a core `ConfigMap`, or a ConfigMap in another
  namespace that no `ReferenceGrant` opens to the Gateway — sets the
  listener's `ResolvedRefs: False` / `InvalidCACertificateKind` or
  `RefNotPermitted` (`CACertificateRefInvalid` Event), and when every entry
  is, the listener is refused `NoValidCACertificate`, whatever else refuses
  it. A ConfigMap that may resolve sets `ResolvedRefs: False`
  / `CACertificateRefNotResolved`, a reason of this controller's: it
  validates no client certificate, so it never looks the ConfigMap up or
  checks its `ca.crt`, and never reports it as resolved.
- `spec.tls.backend` is reported as before (now named `spec.tls.backend`):
  Sōzu never opens TLS to a backend, so that certificate is never presented,
  and the Gateway is served as before.

Find the Gateways of this controller with a validation block:

```sh
classes=$(kubectl get gatewayclasses -o json | jq -c '[.items[]
  | select(.spec.controllerName == "sozu.io/gateway-controller") | .metadata.name]')
kubectl get gateways -A -o json | jq -r --argjson classes "$classes" '.items[]
  | select(.spec.gatewayClassName as $c | $classes | index($c))
  | select(any(.spec.tls.frontend | (.default, .perPort[]?.tls) | .validation; . != null))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

The list is a superset: a block that covers no HTTPS listener (a `perPort`
entry for a port only HTTP listeners use, a `default` every HTTPS port
overrides) is listed although nothing is refused. After the upgrade, the
listeners' `Accepted` condition is authoritative.

Nothing in what reached your backends changes for a listener that keeps being
served. To serve a refused one again, authenticate clients elsewhere (in the
backend, or in front of Sōzu) and remove the validation from
`spec.tls.frontend`, for its port or by default: the listener is then served
as before, without client certificates. Downgrading serves the refused
listeners again, without client authentication.

---

## Status conditions written by other controllers are kept

The controller wrote each `conditions` list of a GatewayClass, a Gateway and
its listeners back with its own conditions only, so a condition of another
type — set by a policy controller, an audit tool or the Gateway API
conformance suite — was deleted the next time the controller updated that
object's status, which the Gateway API forbids. It now writes back the list it
read: the condition types the Gateway API defines at that level (`Accepted`,
`Programmed`, `ResolvedRefs`, and the ones it does not write, such as `Ready`
or `SupportedVersion`) are its own, updated in place or removed when it does
not set them, and every other condition, domain-prefixed or unknown to the
API, is written back exactly as it was read, in its place, `lastTransitionTime`
spelling included; the same holds inside one of its own route
`status.parents[]` entries, including one whose `parentRef` leaves out the
group, kind or namespace the Gateway API defaults, and for the entries of other
controllers.

A domain-prefixed or unknown condition that a previous controller left on an
object is therefore no longer cleared. To drop one, remove it by hand, giving
its position in the list:

```sh
kubectl patch gateway <name> -n <namespace> --subresource=status --type=json \
  -p '[{"op":"remove","path":"/status/conditions/<index>"}]'
```

When other controllers' conditions leave no room for the controller's own
under the CRD's limit of eight per list, its status write is refused with a
warning naming them, instead of being sent.

No entry of `status.parents[]` is moved any more either: the controller
rewrites its own where they stand and appends the new ones. It used to put its
own last, so two releases with a different `ingressClass.controllerValue` each,
serving one route through a Gateway of their own, swapped their entries on
every pass: routing was right, but both kept patching the route and
reconciling. Upgrading either of the two releases stops it, and with more than
two, all but one must be upgraded. Do not rely on the position of an entry in
the list; select it by `controllerName` and `parentRef`.

The GatewayClass write is now conditional on the version it read, like the
Gateway and route writes already were. When another writer, another replica of
this controller included, updates that status in between, the controller reads
it again and merges into it, up to three attempts. Beyond removing leftovers
you do not want, nothing to do.

## A `RequestRedirect` naming only its status is programmed

An HTTPRoute `RequestRedirect` that sets none of `scheme`, `hostname`, `path`
and `port` (only `statusCode`, or nothing) used to be refused as a redirect
to itself: `Accepted: False` / `UnsupportedValue`, and its rule not
programmed, so the requests it matched went to whatever else matched them on
the host, or got a `404`. The Gateway API defines each unset field as the
request's own value, and its conformance suite checks that such a route
answers with its status and the request's URL as `Location`
(`HTTPRoute308Redirect`). The route is now accepted, and Sōzu answers its
requests `301`, `302` or `308` with the request's scheme, host, path and
query, and the port of the listener it came in on, as for any redirect that
sets neither `scheme` nor `port` (next entry): none on a listener declared at
80 (HTTP) or 443 (HTTPS), `:8080` on an HTTP listener declared at 8080
([measured on 2.3.7](probes/redirect-status-only_sozu-2.3.7_2026-12-03.txt)).
A client that follows redirects comes back to the same route until it gives
up. `303` and `307` stay refused.

Such a rule now also takes part in route arbitration. Where it is the older
object, it takes the hostname and path of a newer route that serves them
today: that route turns `Accepted: False` / `RouteCollision`, and its
requests are redirected to themselves. Header matches on the same hostname
weigh it like any other plain route: one it outranks gets a copy of it, or is
skipped where Sōzu could not order the two. Fix or remove the filter before
upgrading if it was not meant to answer. To list the HTTPRoutes this turns on:

```sh
kubectl get httproute -A -o json | jq -r '.items[]
  | select(any(.spec.rules[]?; any(.filters[]?; .type == "RequestRedirect"
      and (.requestRedirect | (.scheme // .hostname // .path // .port) == null
        and ((.statusCode // 302) | IN(301, 302, 308))))))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

A `scheme` this build does not know, which only a newer CRD than the one the
chart ships could admit, is refused with `Accepted: False` /
`UnsupportedValue`, as the Gateway API asks, beside a `hostname`, `path` or
`port` target too. Such a redirect used to keep the request's scheme.

## A redirect keeps the port of its listener

A `RequestRedirect` that sets neither `scheme` nor `port` now sends the client
back to the port of the Gateway listener the request came in on, as the
Gateway API requires: on an HTTP listener declared at 8080, the `Location`
names `:8080`. It used to name no port at all, which sent the client to 80
(443 on an HTTPS listener). Every other redirect is programmed exactly as
before: those on listeners declared at 80 (HTTP) and 443 (HTTPS), and those
that set a `scheme` or a `port`.

Nothing to do. On the first reconcile after the upgrade, each redirect that
changes — no `scheme`, no `port`, on a listener declared at another port — is
removed and added again in one batch, the removal first. Sōzu then holds it
after every rule it added before: where its path and another rule without a
method on the same hostname and listener both match a request (a
`PathPrefix /foo` redirect and an `Exact /foo/bar` route, say), which of the
two Sōzu serves follows the order it added them
([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)), as after any
edit of that redirect. A downgrade re-sends them the other way and needs no
Sōzu restart.

## HTTPRoute hostnames meet wildcard listeners at any depth

A Gateway API wildcard matches one or more labels, and an HTTPRoute now
attaches to a listener by that rule. A route hostname two or more labels
under a wildcard listener (`a.b.example.com` on `*.example.com`) is
programmed as it is, and a route wildcard shallower than its listener's
hostname (`*.com` on `*.example.com`, or on `abc.example.com`) is narrowed to
the listener's. Both used to be taken for names the route did not share with
the listener, a `*.` covering one label only, and dropped. What changes on the
first reconcile after the upgrade:

- **A route whose every hostname was dropped is attached.** It used to read
  `Accepted: False` / `NoMatchingListenerHostname` and serve nothing; it now
  reads `Accepted`, counts toward the listener's `attachedRoutes`, and serves
  those names.
- **An attached route also serves the names it lost.** They were dropped
  silently beside the ones that matched.
- **On an HTTPS listener, a deeper name needs a certificate of its own.** The
  listener's certificate is registered under the listener's hostname,
  `*.example.com`, which covers one label, and a SAN naming a deeper name
  does not count beside it. A name such as `a.b.example.com` or
  `*.b.example.com` is served there only when a certificate at the same Sōzu
  listener is registered for it: another listener whose `hostname` is that
  name or a `*.` one label above it, a listener without a `hostname` whose
  certificate names it, or an Ingress `tls.hosts` entry. Otherwise it is not
  programmed on that listener, rather than served with Sōzu's default
  certificate, and the route reports `HostnameWithoutCertificate`; a route
  left with no other name reads `Accepted: False` with that reason (it read
  `NoMatchingListenerHostname` before the upgrade). To serve such a name over
  HTTPS, give it a listener with its own `hostname` and certificate.
- **Those names contend for route keys like any other.** Where one meets
  another route on the same host, path and method, the oldest claimant keeps
  the key, and a newer one sending it elsewhere is reported
  `RouteCollision`. That newer route can be attached to a more specific
  listener that declares the name, since listener isolation is not
  implemented: an older route on a `*.example.com` listener that lists
  `api.prod.example.com` now takes `/` on that host from a newer route
  attached to an `api.prod.example.com` listener.

What Sōzu matches is unchanged: a wildcard still reaches it as written and
matches exactly one label ([#82](https://github.com/CleverCloud/sozu-gateway/issues/82)),
and a certificate for `*.example.com` still covers one label. To list the
HTTPRoutes this touches (it reads every Gateway, whatever its class, and
lists a route on an HTTPS listener whether a certificate serves the name or
not):

```sh
kubectl get gateway -A -o json > gateways.json
kubectl get httproute -A -o json | jq -r --slurpfile gws gateways.json '
  def deeper($w; $h): ($w | startswith("*.")) and ($h | endswith($w[1:]))
    and ($h[:-($w | length) + 1] | contains("."));
  .items[] as $r | ($r.spec.parentRefs // [])[] as $p
  | select(($p.group // "gateway.networking.k8s.io") == "gateway.networking.k8s.io"
      and ($p.kind // "Gateway") == "Gateway")
  | $gws[0].items[]
  | select(.metadata.name == $p.name
      and .metadata.namespace == ($p.namespace // $r.metadata.namespace))
  | .spec.listeners[]
  | select(($p.sectionName // .name) == .name and ($p.port // .port) == .port)
  | .hostname // empty | . as $l
  | ($r.spec.hostnames // [])[]
  | select(deeper($l; .) or deeper(.; $l))
  | "\($r.metadata.namespace)/\($r.metadata.name)"' | sort -u
```

## Gateway addresses no longer need `rbac.allowStatusWrites`

The gateway's Service address now goes into `status.addresses` of every
Gateway the release's instance programs whenever Gateway status writes are on
(`rbac.allowGatewayStatusWrites`, `true` by default). It used to be published
only under `rbac.allowStatusWrites`, the Ingress status switch, which is off by
default: a default install reported its Gateways `Programmed: True` with no
address, where the Gateway API requires one (GEP-1762), and nothing reading Gateway
addresses — external-dns's gateway sources, the conformance suite — found any.
`rbac.allowStatusWrites` keeps governing Ingress status alone, and still
defaults to off. No RBAC grant is added: the controller already reads every
Service. Gateways under `gatewayProvisioning` always got their own Service's
address and still do; only the wording of their `AddressNotAssigned` message
changes, as below.

On a release with the default status switches the upgrade rolls the gateway
Pods, since the controller's environment changes. After it:

- **Gateways carry an address**: a `LoadBalancer` Service's ingress IPs or
  hostnames, a `ClusterIP` Service's cluster IPs. A `NodePort` Service
  publishes none, as before.
- **A Gateway whose `LoadBalancer` has no address yet reads
  `Programmed: False` / `AddressNotAssigned`** instead of `Programmed: True`,
  with a message naming the Service it waits for and what would give it an
  address. Routing is not held back: its routes are programmed into Sōzu as
  before, and the condition turns `True` once the load balancer assigns an
  address. On a cluster that never assigns one, it stays `False`: give the
  Service an address, or set `service.type: ClusterIP`, whose cluster IPs are
  published instead. Anything that waits on the condition
  (`kubectl wait --for=condition=Programmed`, a GitOps health check) waits for
  the address too.
- **external-dns with a Gateway source starts managing records** for the
  routes attached to these Gateways, which it skipped while they had no
  address. Check what it would create before upgrading if it runs against this
  class.

`rbac.allowGatewayStatusWrites=false` still stops every Gateway API status
write, addresses included; there is no switch for the address alone. Turning
it off, or rolling the chart back, leaves the addresses already written in
place, as the controller never removes them: clear them by hand if nothing
should read them any more.

## Gateway API v1.7.0: HTTPRoute `retry` is read

The controller's Gateway API types are generated from v1.7.0, whose standard channel adds
`HTTPRoute.spec.rules[].retry` (`attempts`, `backoff`, `codes`). Standard-channel CRDs older than
v1.7.0 drop the field. v1.7.0 CRDs store it, and so do the experimental channel's since v1.2; the
previous controller ignored it while the route read `Accepted`. It is now read, and none of it is
honoured: Sōzu retries on every route the same way, whatever the route says — at once, a refused
or timed-out backend connection only (plus an idempotent request whose idle backend connection was
closed), up to 5 attempts, the first included — and never on a response status.

- **A rule with `backoff`, or with `attempts: 0`, is no longer programmed**, and the route gets a
  `RetryUnsupported` Warning Event. With `backoff`, the route reads `Accepted: False` /
  `UnsupportedValue` whatever its other rules: the Gateway API asks for exactly this status from
  an implementation that retries with no backoff. `attempts: 0` must disable retries, which Sōzu
  cannot do for one route: its rule is a dropped rule, told in `PartiallyInvalid` while another
  rule of the route is served, `Accepted: False` / `UnsupportedValue` when none is
  ([dropped rules](#a-route-with-dropped-rules-stays-accepted-partiallyinvalid)).
  The requests that rule matched now go to whichever other rule matches them, or get Sōzu's
  `404`. To serve it again, remove `backoff`, or remove the `retry` block that holds
  `attempts: 0` (Sōzu's own retries then apply, as they did before). A `RequestRedirect` rule (on
  the rule, or on its only `backendRef`) is the exception for all but `backoff`:
  Sōzu answers it without a backend, so it makes no retry, stays served with `attempts: 0`, and
  its `codes` and `attempts` are not reported.
- **`codes`, and `attempts` of 1 or more, are reported**: a `RetryUnsupported` Warning Event, and
  the same text in the route's `Accepted: True` message, which stays while the gap does (the Event
  expires). The rule is served as before: no response status is retried, and the attempt budget is
  Sōzu's.
- An unset `attempts`, which only experimental-channel CRDs before v1.7.0 allow (they leave the
  number of retries to the implementation), is not reported.
- Nothing changes for a route without `retry`, nor on a cluster with standard-channel CRDs older
  than v1.7.0. Under experimental-channel CRDs from v1.2 to v1.6, rules with `backoff` stop being
  served and `codes` and `attempts` are reported, as above.

Find the routes whose rules stop being served before upgrading:

```sh
kubectl get httproutes -A -o json | jq -r '.items[]
  | select([.spec.rules[]? | select(.retry != null)
      | (.retry | has("backoff"))
        or (.retry.attempts == 0 and (.backendRefs // [] | length > 0)
            and ([.filters[]?, (.backendRefs | select(length == 1) | .[0].filters[]?)
                  | select(.type == "RequestRedirect")] | length == 0))]
    | any)
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

**Gateway API CRDs.** Upgrading them is optional: the controller works with an older standard bundle
as it did. The install docs and the e2e scripts now apply v1.7.0. Since v1.5, every standard bundle
installs or updates the `ValidatingAdmissionPolicy` `safe-upgrades.gateway.networking.k8s.io`,
which refuses the CRDs of any bundle older than itself (v1.7.0's refuses v1.0 to v1.6; v1.6's,
v1.0 to v1.5). Going back to an older bundle, or running the e2e scripts with an older
`GWAPI_VERSION`, works only on a cluster that never had a newer bundle, or once the policy and its
binding are deleted.

Nothing is persisted differently: downgrading the controller needs no Sōzu restart, and the older
build ignores `retry` again.

## The chart refuses a Sōzu image older than 2.3.4

The render now fails, whatever else is set, when `image.sozu.tag` names a
Sōzu release below 2.3.4. It used to fail only with `sozu.h2cPriorKnowledge`
on, and an older image was otherwise deployed under a controller that cannot
drive it.

**Why.** Since [path rules match the path without its query
string](#path-rules-match-the-path-without-its-query-string), the controller
sends every `Exact` path, every `Prefix` path but the root `/`, and every
HTTPRoute `RegularExpression` path as a `REGEX_PATH` rule, which Sōzu added in
2.3.4; only an Ingress `ImplementationSpecific` regex and a path holding a
literal `?` stay `REGEX`. An older data plane refuses each
`REGEX_PATH` route: the main process of 2.3.0–2.3.3 ([measured on
2.3.2](probes/regex-path_sozu-2.3.2_2026-11-23.txt)), the workers of 2.2.x
(read in the 2.2.1 source, not measured). From the first such route on, every
reconcile fails, for every tenant, so a new gateway Pod never turns Ready: a
rolling upgrade stalls on its first one while the old Pods keep serving what
they had, and an install never gets a Ready Pod at all.

**Who is hit.** `helm upgrade --reuse-values` replays the previous release's
values in place of the new chart's, `image.sozu.tag` included, and every chart
released up to v0.5.0 defaulted to Sōzu 2.1 or 2.2 (2.2.0 for v0.3.x, 2.2.1 for
v0.4.0 and v0.5.0). Such an upgrade would keep that image and stall; it now
fails before anything is applied, with a message that names the flag. So does an
upgrade whose own values pin the tag below 2.3.4, which earlier notes here told
`--reuse-values` users to do.

**What to do.** If the upgrade fails with `image.sozu.tag is "2.2.1", but this
chart needs Sōzu 2.3.4 or later`, nothing was applied. Upgrade again with
`--reset-then-reuse-values` (Helm 3.14+): it starts from the new chart's values
and puts only the values you set yourself on top. Use it in place of
`--reuse-values`, not beside it: Helm ignores it when `--reuse-values` is given
too.

```sh
helm get values sozu-gateway -n sozu-system   # what you set yourself
helm upgrade sozu-gateway oci://ghcr.io/clevercloud/sozu-gateway -n sozu-system \
  --version <chart version> --reset-then-reuse-values --wait
```

If what you set yourself pins `image.sozu.tag`, move it to the release the new
chart names (`--set-string image.sozu.tag=…`) or drop the pin.

**What is checked.** The tag is read without a leading `v` and before an
`@sha256:…` digest (`2.3.7@sha256:…` is how this chart pins Sōzu by digest),
and only up to its third number: `v2.3.3`, `2.3.3-rc.1` and `2.2.1@sha256:…`
are refused, `2.3.4`, `2.3.7@sha256:…` and `2.10.0` accepted. What follows that
number is not weighed, so a suffix on 2.3.4 itself passes (`2.3.4-rc.1` reads
as 2.3.4; Sōzu's release workflow pushes no image for a release candidate). A
tag that names no version (`latest`, a commit SHA such as the ones
`clevercloud/sozu` publishes for branch builds, a build of your own) is taken
on trust: the chart cannot tell what it holds, so make sure it is 2.3.4 or
later. There is no switch to turn the check off: the controller cannot drive an
older Sōzu.

---

## A redirect beside response header edits is refused

An HTTPRoute rule with a `RequestRedirect` and a `ResponseHeaderModifier` used
to be programmed whole, and Sōzu answered its redirect **without** the response
edits: the `301`/`302`/`308` is Sōzu's own answer, and the frontend's response
header edits apply only to a response a backend sends
([measured on 2.3.7](probes/redirect-response-headers_sozu-2.3.7_2026-12-03.txt),
on both listeners and over HTTP/2). Such a rule is now refused instead (a
`FilterUnsupported` Warning Event on the route, and a dropped rule:
`PartiallyInvalid: True` / `UnsupportedValue` while another rule of the route
is served, `Accepted: False` / `UnsupportedValue` when none is, see
[dropped rules](#a-route-with-dropped-rules-stays-accepted-partiallyinvalid))
and **no longer programmed**: from the first reconcile after the upgrade, its
requests get no redirect and fall to whatever else matches them — another rule
or route, or Sōzu's `404`. The route's other rules keep routing.
A `ResponseHeaderModifier` that names no header asks for nothing and is not
refused; a `RequestHeaderModifier` beside a redirect is programmed as before
(no request is forwarded for it to edit), but for an edit of `Host` before a
redirect naming no `hostname`, dropped since
[`backendRef` filters are applied](#httproute-backendref-filters-are-applied).
To list the routes this affects before upgrading:

```sh
kubectl get httproute -A -o json | jq -r '.items[]
  | select(any(.spec.rules[]?;
      any(.filters[]?; .type == "RequestRedirect")
      and any(.filters[]?; .type == "ResponseHeaderModifier"
        and ([.responseHeaderModifier | .set, .add, .remove | .[]?] | length > 0))))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

Remove the `ResponseHeaderModifier` from those rules to keep the redirect:
clients get exactly the answer they got before, since the edits never reached
it. The IR and the shadow format are unchanged; a downgraded controller
programs such a rule again, without its edits.

---

## TCPRoute and UDPRoute rules split traffic over weighted backendRefs

A `TCPRoute` or `UDPRoute` rule naming several `backendRefs` used to be
refused (`WeightedBackendsUnsupported`, `ResolvedRefs: False`): nothing was
programmed and its port was never bound. It is now programmed on the first
reconcile after the upgrade, its connections (UDP flows) split by weight — so
such a route starts taking traffic, and takes its socket from a younger route
that was serving it meanwhile. One with an invalid reference at a positive
weight stays unprogrammed and leaves the port alone, but one whose Service at
a positive weight has no ready pod, or whose every weight is `0`, takes the
port all the same and turns new connections and UDP flows away there
(below). A rule with a single `backendRef` is unchanged.
See [features](features.md#l4-tcpudp) for the whole behaviour; what an operator
sees differently:

- **A cluster per weighted route.** It is named `tcproute/<namespace>/<name>`
  or `udproute/<namespace>/<name>`, and that is the name its per-cluster
  metrics carry (`metrics.perCluster: true`), not the Services'.
- **Its Services' annotations mostly do not apply.** The cluster draws its
  backends at random by weight and takes a TCP health check only when every
  Service the rule gives a positive weight resolves to the same one. A Service
  of the rule setting `sozu.io/load-balancing` (other than `random`) or, on a
  TCP rule, `sozu.io/max-connections-per-ip` is reported
  (`WeightedClusterIgnoresAnnotation`), and Services disagreeing on a check
  are reported (`HealthCheckNotApplied`): Warning Events on the route. A
  non-zero chart-wide `sozu.maxConnectionsPerIp` still applies to a TCP rule's
  cluster, counting a client's connections to all of its Services together.
- **One reference that cannot take its share stops the whole rule.** The
  Gateway API asks for that share alone to be rejected; Sōzu cannot, and
  handing it to the other references would serve them more than declared, so
  the rule fails closed and the route reports `WeightedRuleNotServed`. A
  reference with a positive weight that is invalid leaves the rule
  unprogrammed (no port claimed), one naming a port number its Service
  exposes only over the other protocol included (`ServicePortProtocolMismatch`,
  next section: each reference resolves the Service port of the route's own
  protocol, as a single one does, but a single one keeps its port where this
  rule claims none); one whose Service has no ready pod leaves
  the port turning every new connection away until a pod is ready. That port
  is claimed as any other, by age: an older such route takes it from a
  younger route serving it today, whose new connections then stop at once.
  Before upgrading, fix the reference, scale its Service up, or set its
  weight to `0`.
- **Scaling re-weights.** The weights follow the ready pods, so a Service
  scaling re-weights every backend of the rule, in place.
- **Going from one `backendRef` to two, or back, re-points the port.** The
  route moves between its Service port's cluster and its own, so its frontend
  is removed and added again in one batch. In between, new TCP connections are
  closed and UDP datagrams dropped, established flows' included; established
  TCP sessions and UDP flows keep their backend. A canary that starts as a
  two-reference rule with the new version at weight `0` (`v1: 100`, `v2: 0`)
  only ever moves weights, in place.

The routes this concerns (each kind on its own, so a cluster with only one of
the two CRDs installed prints an error for the other and lists the rest):

```sh
for kind in tcproutes udproutes; do kubectl get "$kind" -A -o json; done |
  jq -r '.items[]
  | select([.spec.rules[]?.backendRefs[]?] | length > 1)
  | "\(.kind) \(.metadata.namespace)/\(.metadata.name)"'
```

Downgrading needs nothing more than before: an older controller refuses the
rule again and removes its cluster and listener.

---

## A layer-4 route resolves its Service port by protocol

A `TCPRoute` or `UDPRoute` `backendRef` port now resolves to the Service port
carrying that number over the route's own protocol, TCP for a `TCPRoute` and
UDP for a `UDPRoute`, wherever the Service lists it. It used to take the first
entry carrying the number, whatever its protocol: with `53/TCP` listed before
`53/UDP`, a `UDPRoute` sent its datagrams to the TCP entry's pod port, and
shared that entry's cluster with every TCP route to it. What changes on the
first reconcile after the upgrade:

- **A route to a number its Service exposes only over another protocol stops
  forwarding.** It reads `ResolvedRefs: False` / `BackendNotFound` and gets a
  `ServicePortProtocolMismatch` Warning Event. It keeps its socket, so a
  younger route claiming the same port does not take it over, and the socket
  refuses TCP connections and drops datagrams until the Service gives the
  number an entry of the route's protocol. The usual case is a
  `UDPRoute` to a Service port that leaves `protocol` out, which Kubernetes
  defaults to TCP. Give that Service a `protocol: UDP` entry for the number
  before upgrading, one of two ways, both of which the previous version
  routes as before:
  - **When anything reaches the port over TCP, add an entry, do not switch
    the existing one.** Keep the TCP entry and list a second one after it for
    the same number with `protocol: UDP`, naming both, as Kubernetes requires
    of a Service with several ports. A DNS Service written as a single `53`
    over pods serving both is the typical case: switching its protocol would
    stop kube-proxy forwarding TCP on the ClusterIP, and here a `TCPRoute` to
    the number would resolve nothing while an Ingress or HTTPRoute to it would
    share the `UDPRoute`'s cluster. The previous version keeps the `UDPRoute`
    on the first entry; after the upgrade it moves to the new one,
    `namespace.service.53.udp` (next point).
  - **When nothing does, switch the port to `protocol: UDP`.** It stays the
    first entry carrying the number, so its cluster id does not change.
- **A route to a number exposed over both protocols, the other one listed
  first, moves to its own entry**: a `UDPRoute` to `namespace.service.53.udp`,
  a `TCPRoute` to `namespace.service.53.tcp`, the cluster HTTP routes to that
  number already use. Its traffic then reaches its own entry's `targetPort`,
  which only differs from before when the two entries' ports differ. Its
  frontend moves to the new cluster as when a route is re-pointed at another
  Service, and with `metrics.perCluster` its series come back under new
  `cluster_id` and `backend_id` labels. A chart upgrade replaces the gateway
  Pods, whose Sōzu starts afresh, so every flow they receive takes the new
  port. On a Sōzu that keeps running across the move (its controller
  container restarted alone onto the new image), a `UDPRoute` flow already
  open keeps the backend it had until it stays idle for 30 s, the flow
  timeout of these listeners: a client sending from one source port with no
  such pause keeps reaching the old pod port (read in Sōzu 2.3.7's source,
  not measured).
- **The TCP routes such a `UDPRoute` shared a cluster with get their health
  check and connection cap back.** Sōzu treats a cluster any UDP frontend
  names as a UDP one, so a `TCPRoute`, Ingress or HTTPRoute to the TCP entry
  listed first ran no health check (`HealthCheckNotApplied`) and no
  `sozu.io/max-connections-per-ip` cap while a `UDPRoute` to the same number
  took that entry too. The `UDPRoute` now has a cluster of its own, and the
  TCP one runs the check and enforces the cap its Service asks for.

To list the routes the first two points touch, before or after upgrading (each
kind on its own, so a cluster with only one of the two CRDs installed prints
an error for the other and lists the rest; rules with a single `backendRef`
only, since a weighted one was refused before, see the section above):

```sh
kubectl get services -A -o json > services.json
for kind in tcproutes udproutes; do kubectl get "$kind" -A -o json; done |
  jq -r --slurpfile svc services.json '
  ($svc[0].items | map({key: "\(.metadata.namespace)/\(.metadata.name)",
      value: [.spec.ports[]? | "\(.port)/\(.protocol // "TCP")"]}) | from_entries) as $ports
  | .items[] | .metadata.namespace as $ns
  | (if .kind == "UDPRoute" then "UDP" else "TCP" end) as $want
  | "\(.kind) \($ns)/\(.metadata.name)" as $route
  | .spec.rules[]?.backendRefs | select(length == 1) | .[]
  | "\(.namespace // $ns)/\(.name)" as $service | "\(.port)/" as $n | ($n + $want) as $own
  | [($ports[$service] // [])[] | select(startswith($n))]
  | select(length > 0 and .[0] != $own)
  | "\($route) -> \($service) \(join(" ")): "
    + (if any(.[]; . == $own) then "moves to its \($want) entry" else "resolves nothing" end)'
```

The IR is unchanged: downgrading needs no Sōzu restart, and puts these routes
back on the first entry.

---

## Header edits may no longer touch framing or connection headers

An HTTPRoute `RequestHeaderModifier` or `ResponseHeaderModifier` that names
`Content-Length`, `Transfer-Encoding`, `Trailer`, `Connection`, `Keep-Alive`,
`Proxy-Connection`, `TE` or `Upgrade`, in any case, in `set`, `add` or
`remove`, or `Expect` in a request `set` or `add`, is now refused: a
`FilterUnsupported` Warning Event, and the rule carrying it is no longer
programmed, a dropped rule (`PartiallyInvalid: True` / `UnsupportedValue`
while another rule of the route is served, `Accepted: False` /
`UnsupportedValue` when none is, see
[dropped rules](#a-route-with-dropped-rules-stays-accepted-partiallyinvalid)).
The route's other rules keep serving, and the requests that rule matched go to
whatever else matches them on that hostname — a shorter prefix or `/` of the
same route, another route or an Ingress — or get Sōzu's 404 when nothing does,
until the entry is removed from the filter. Such an edit used to be
programmed, and Sōzu writes it as given while it frames the body as it
received it
([measured on 2.3.7](probes/framing-headers_sozu-2.3.7_2026-12-03.txt)):

- after a response `set Content-Length: 5` Sōzu still sends the whole body,
  so the client reads the rest of it as the answer to its next request on
  that connection: in the record, a forged response sits ahead of the answer
  to a request for another host. Behind an intermediary that pools client
  connections, that next request can be another user's;
- after a request `set Content-Length: 0` or `remove Content-Length` the
  backend reads the body as a request of its own; after the removal, the
  client's next request on the connection got that smuggled request's answer;
- an added `Transfer-Encoding: chunked` goes out beside the `Content-Length`
  of a body that is not chunked, and a removed response `Content-Length`
  leaves a keep-alive response with no length at all;
- `Connection`, `Keep-Alive`, `Proxy-Connection`, `TE` and `Upgrade` belong
  to one connection, and RFC 9110 has an intermediary remove them before
  forwarding: a response `Connection: close` went out while Sōzu kept the
  connection open, and `Connection: Upgrade` with `Upgrade: websocket` reached
  the backend on a plain `GET`. `Trailer` announces a trailer section the
  framing may not have.

`Expect` is refused fail-closed, not on a measurement (the recorded backend
ignored it): a `100-continue` the client never sent tells the backend the body
waits for an interim answer, while Sōzu has already forwarded it, so a backend
that answers before reading the body and keeps the connection would read the
body as the next request. `remove: [Expect]`, a common workaround for a backend
that mishandles `100-continue`, is still programmed, and so is any edit of it
on a response, where it means nothing.

The list is the one Sōzu itself refuses in a health check's headers, but for
`Host`, whose `set` and `add` keep replacing the host the backend receives
(Sōzu ≥ 2.3.4). A `set` or `add` name that is not an RFC 9110 token is refused
the same way, since Sōzu writes the name unchecked; the CRD's `HeaderName`
pattern already rejects one, so only a route admitted past a CRD without that
pattern meets it. A `remove` name, which the CRD leaves unconstrained, is not
held to a token: Sōzu never writes it, and it is programmed as before. There
is no replacement: these headers are Sōzu's to write, so drop the entry from
the filter. To list the HTTPRoutes affected, non-token `set` and `add` names
included:

```sh
kubectl get httproute -A -o json | jq -r '
  ["content-length", "transfer-encoding", "trailer", "connection", "keep-alive",
   "proxy-connection", "te", "upgrade"] as $framing
  | .items[]
  | select(any(.spec.rules[]?.filters[]?;
      (.requestHeaderModifier // {}) as $q | (.responseHeaderModifier // {}) as $r
      | any(($q, $r) | (.set // [])[].name, (.add // [])[].name, (.remove // [])[];
            ascii_downcase | IN($framing[]))
        or any(($q.set // [])[].name, ($q.add // [])[].name;
            ascii_downcase == "expect")
        or any(($q, $r) | (.set // [])[].name, (.add // [])[].name;
            test("\\A[-A-Za-z0-9!#$%&\\x27*+.^_`|~]+\\z") | not)))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

The IR and the shadow format are unchanged: a downgraded controller programs
those rules again on its first reconcile.

---

## GatewayClass status lists the features measured passing

`GatewayClass.status.supportedFeatures` used to be published empty. It now
lists the features whose every Gateway API v1.7.0 conformance test passed in
the recorded run of 2026-12-01 on Sōzu 2.3.7, each only where the deployment
offers what its tests needed in that run:

- always `HTTPRouteBackendProtocolWebSocket`, `HTTPRouteHostRewrite`,
  `HTTPRouteNamedRouteRule`, `HTTPRouteResponseHeaderModification` and
  `HTTPRouteSchemeRedirect`;
- `HTTPRouteParentRefPort` when `exposure` advertises HTTP on 8080 and 8090
  as well, the ports its test declares listeners on (it does not change how
  `parentRef.port` is honoured, which is the same on any exposure);
- `HTTPRouteBackendProtocolH2C` when `sozu.h2cPriorKnowledge` is on, which
  the chart now also passes to the controller
  (`SOZU_GW_SOZU_H2C_PRIOR_KNOWLEDGE`).

Nothing to do. The list is written on the first reconcile, by the default
instance only, and only with Gateway status writes on
(`rbac.allowGatewayStatusWrites`, the default); with them off nothing is
published, and a conformance run without feature flags still stops before
its first test. Tools that read the field (that run infers its features from
it, as GEP-2162 asks) now see these claims.

While old and new Pods run side by side during the rollout, each writes back
the list it knows, and each write wakes every replica's reconcile: a full
rebuild (which changes nothing in Sōzu), after which an old Pod reads every
Gateway and route back from the apiserver and a new one only the GatewayClass,
as often as every debounce (`controller.debounceMs`, 500 ms by default). The
GatewayClass status flips back and forth, and that load lasts until the last
old Pod is gone. The same happens while `sozu.h2cPriorKnowledge` or `exposure` is being changed.

## An HTTPRoute with `hostnames: []` attaches

An HTTPRoute whose spec carries an explicit empty list, `hostnames: []`, was
read as sharing no hostname with any listener: every parent it could otherwise
bind to read `Accepted: False` / `NoMatchingListenerHostname`, no listener
counted it in `attachedRoutes`, and nothing was programmed, so its requests got
Sōzu's `404` (measured on the test cluster against Sōzu 2.3.7, on a listener
without hostname; the same route without the field was served). The apiserver
keeps such an explicit empty array, and a chart rendering
`hostnames: {{ toYaml .Values.hostnames }}` from an empty value writes one.
The Gateway API defines attachment for routes that "have not specified any
hostnames", and an empty list specifies none, so such a route is now read
exactly as if the field were absent: it inherits its listener's hostname, or,
on a listener without one, serves the requests no route naming their host
matches. On the first reconcile after the upgrade it attaches and starts
serving.

A route that starts serving also starts competing, on what it inherits from
its listener:

- **Behind a listener with a hostname**, it competes on that hostname. Routes
  on one Sōzu route key (listener, hostname, path, method, header conditions)
  are arbitrated by age, oldest `creationTimestamp` first, so such a route
  older than one serving the same hostname and path today takes that key over.
  The newer route, when it routes elsewhere or with other filters, turns
  `Accepted: False` / `RouteCollision` (an Ingress gets a Warning Event); one
  with the same match, backend and filters is folded in silently.
- **Behind a listener without hostname**, its key names no hostname. It
  competes the same way, but only with the other hostname-less routes on the
  same port (HTTPRoutes without hostnames behind such a listener, Ingress
  rules without `host`), never with a route naming a host. What changes for every host is the fallback: a
  request that no route for its host matches, which got `404` until now, is
  answered by this route.

Header matches are weighed on that same ground, the hostname or the
hostname-less routes: a header match there may now be skipped where Sōzu's
order would decide between it and this route (`HeaderMatchOverlap` or
`HeaderMatchOutranksRoute`), and an older such route's header matches count
first towards the 64 weighed per hostname, so a newer route's may now read
`HeaderMatchLimit`. Such a route also holds its listener's name against
GRPCRoutes ([GRPCRoute is served](#grpcroute-is-served); `*` behind a listener
without hostname, which meets every name), so a newer GRPCRoute is not
attached to that listener (`RouteKindConflict`) for any name Sōzu would serve
for both: every name behind a listener without hostname, the listener's own
name and the names one label under it behind a wildcard listener. List these
routes before upgrading, with their age and parents, and check each against the
routes it will compete with; delete one you do not want served, or give it
the hostnames it should serve:

```sh
kubectl get httproute -A -o json | jq -r '.items[]
  | select(.spec.hostnames == [])
  | .metadata.namespace as $ns
  | "\($ns)/\(.metadata.name) \(.metadata.creationTimestamp) \([.spec.parentRefs[]?
      | "\(.namespace // $ns)/\(.name)\(if .sectionName then "/" + .sectionName else "" end)"]
      | join(","))"'
```

The IR and the shadow format are unchanged. A downgraded controller removes
those routes' frontends again on its first reconcile.

---

## Sōzu 2.3.7

The chart deploys Sōzu 2.3.7 and the controller links the matching command library.
If you pin the image or use Helm’s `--reuse-values`, set `--set-string image.sozu.tag=2.3.7` when upgrading. Building the controller from source requires Rust 1.95.0. The upstream command protobuf schema is identical to 2.3.6.

## Path rules match the path without its query string

Every compiled `Prefix` and `Exact` path but the root prefix `/`, Ingress and
HTTPRoute alike, and every HTTPRoute `RegularExpression` path now goes to
Sōzu as a `REGEX_PATH` rule (2.3.4), which matches the request path up to its
first `?`, instead of a `REGEX` rule, which matches the whole request target,
query string included. An Ingress `ImplementationSpecific` regex and a path
holding a literal `?` stay `REGEX`. The patterns themselves are unchanged. On
`REGEX_PATH` Sōzu also carries the request's query over to a rewritten path or
a redirect `Location` that has no `?` of its own, which it does on no other
rule ([measured on 2.3.6](probes/regex-path_sozu-2.3.6_2026-11-23.txt)). What
changes on the first reconcile after the upgrade:

- **An HTTPRoute `RegularExpression` path no longer sees the query string.**
  `^/api/v2$` now matches `/api/v2?x=1` too, as the Gateway API matches a
  path, and a pattern written to read the query (`^/search\?q=.*$`) matches
  nothing any more: a path never holds a `?`. Reading the query was a
  deviation from the specification.
- **A `RequestRedirect` `path.replaceFullPath` keeps the query.** The
  `Location` carries the request's `?query` after the new path — except on a
  rule matching the root prefix `/`, Sōzu's own `Prefix "/"` rule, where it is
  still dropped, as before.
- **A `URLRewrite` `path.replaceFullPath` is applied**, with the rewrite's
  `hostname` if it has one: the backend receives the new path followed by the
  request's query. It used to be reported (`FilterUnsupported`) and its rule
  served without any rewrite, hostname included. That is still what happens
  to a rule matching the root prefix `/` (a rule without `matches` included),
  where Sōzu cannot keep the query, and to `ReplacePrefixMatch`.
- **The path rewrite now counts in what a route does.** It used to be
  dropped, so a rule carrying one had the effect of a plain rule to the same
  Service, and another object with the identical match (host, path, method,
  headers) to that Service was folded into it silently. The two now differ:
  the newer object is reported `RouteCollision` (`Accepted: False` on an
  HTTPRoute, a Warning Event on an Ingress) and the oldest claimant's filters
  serve that key — rewritten or not, whichever object is older. Likewise a
  header match and a route ranked above it that differ only by the rewrite no
  longer serve alike, so where Sōzu's order would decide between them the
  header match is now skipped (`HeaderMatchOverlap` or
  `HeaderMatchOutranksRoute`). Check the routes the command below prints
  against your other HTTPRoutes and Ingresses on the same hosts.
- **Path targets are admitted only as plain literal paths.** A
  `replaceFullPath` value, redirect or rewrite, is refused
  (`Accepted: False` / `UnsupportedValue`, the rule not programmed) when it is
  empty or does not start with `/`; when it contains `$`, which Sōzu reads as
  a rewrite template; when it contains `?` or `#`; or when it holds anything
  outside the path character set the Gateway API admits in a path match
  (RFC 3986's, a `%` only as a percent-encoding): an ASCII control character,
  whitespace, a non-ASCII byte, `"`, `<`, `>`, `\`, `^`, `` ` ``, `{`, `|`
  or `}`. For a redirect this is stricter than before:
  - a `?` or `#` target used to be programmed as written, and answered with
    exactly the `Location` its author wrote, the request's query dropped as
    for any path target. A `ReplaceFullPath` replaces the path and keeps the
    request's query, which Sōzu cannot do with either: given a `?` it keeps
    the target's own query and drops the request's
    ([measured](probes/regex-path_sozu-2.3.6_2026-11-23.txt)), and after a
    `#` the query it appends would land in the fragment. Refused on every
    rule, the root prefix included, so one value means one thing on every
    match. There is no equivalent: drop the query part, or write a literal
    `?` or `#` as path data, percent-encoded (`%3F`, `%23`);
  - a CR/LF, whitespace, an empty or a relative target was programmed too,
    and written into the `Location` unchecked — a CR/LF writes a response
    header of its own
    ([measured](probes/rewrite-redirect_sozu-2.3.6_2026-11-23.txt));
  - the other characters were written as they are, into a `Location` that
    is no valid URI reference; Sōzu's own parser answers `400` to a client
    sending a non-ASCII byte in a target
    ([measured](probes/regex-path_sozu-2.3.6_2026-11-23.txt)). Write them
    percent-encoded.

  A redirect `hostname` with a control character or whitespace is refused
  too; the CRD pattern already excludes those. So is a `URLRewrite` hostname
  outside the hostname grammar beside a `path` the rule is served without
  (on the root prefix, or `ReplacePrefixMatch`), which went unchecked there.
- **A header edit value holding a control character is refused.** A
  `RequestHeaderModifier` or `ResponseHeaderModifier` `set` or `add` whose
  value holds an ASCII control character other than a tab (a CR/LF, a NUL,
  DEL) is refused like an empty one: `Accepted: False` / `UnsupportedValue`,
  the rule not programmed. It used to be programmed, and Sōzu wrote it raw
  into the header, where a CR/LF writes header lines of its own
  ([measured](probes/rewrite-redirect_sozu-2.3.6_2026-11-23.txt) for a
  request edit). RFC 9110 keeps those characters out of a field value; the
  CRD sets no pattern on it.
- **Ingress `Prefix` and `Exact` paths accept the same requests**: they go
  out as `REGEX_PATH` with the same pattern, which matches a target exactly
  when it matches the target's path. `ImplementationSpecific` keeps `REGEX`,
  the pattern against the request target with its query, and so does a
  `Prefix` or `Exact` path containing a literal `?`, which a path alone never
  holds. **What moves is the order a re-forked worker serves overlaps in.**
  Where an `ImplementationSpecific` regex and a `Prefix` or `Exact` path
  without a method, Ingress or HTTPRoute, both match a request on one host,
  the one Sōzu serves is the one it added last
  ([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)), and a worker
  Sōzu forks again adds them in route-key order. That order used to put the
  regex first (`R/…` before `R^…`), so a re-forked worker served the
  `Prefix`/`Exact` path; it now puts the regex last (`Q^…` before `R/…`), so a
  re-forked worker serves the regex. An `ImplementationSpecific` `/.*`
  catch-all, for instance, now takes `/api/x` from `Prefix /api` on a
  re-forked worker. A worker programmed incrementally still serves the one
  its batches added last, as before. That is on a named host, whose rules
  Sōzu ranks in a tree where the last one added wins. A route without a
  hostname sits in Sōzu's first-match list instead, so there the change runs
  the other way: a re-forked worker used to serve the regex and now serves
  the compiled path — a hostname-less `ImplementationSpecific` `/.*` beside a
  hostname-less `Prefix /api` now gives `/api/x` to the `Prefix` (read in the
  upstream source, not measured).
- **Two regexes whose Sōzu keys differ only by that kind still have one
  owner.** An Ingress `ImplementationSpecific` regex and an HTTPRoute
  `RegularExpression` of the same text on one host used to be one Sōzu
  route; they are now two, read differently, which Sōzu would order by
  insertion. They are still arbitrated as one, as is an Ingress regex ending
  in `;GET` against the same HTTPRoute regex restricted to `GET`: the oldest
  claimant keeps it and the other is reported `RouteCollision`
  (`Accepted: False` on an HTTPRoute, a Warning Event on an Ingress). Two of
  the same text are reported now even when both send the requests to the same
  Service, where they used to be folded silently.

To list the HTTPRoutes these touch:

```sh
kubectl get httproute -A -o json | jq -r '.items[]
  | select(any(.spec.rules[]?;
      any(.matches[]?; .path.type == "RegularExpression")
      or any(.filters[]?; (.type == "URLRewrite" and .urlRewrite.path != null)
        or (.type == "RequestRedirect" and .requestRedirect.path != null))))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

**It needs Sōzu 2.3.4 or later**, already the floor since the 2.3.6 bump
below: Sōzu 2.3.2 refuses every `REGEX_PATH` frontend
([measured](probes/regex-path_sozu-2.3.2_2026-11-23.txt)), and the reconcile
then fails on every pass.

**Upgrade by rolling the Pods**, which a chart upgrade does: the new image
replaces the Pod, and its Sōzu and shadow start empty. A controller container
restarted alone onto this version, over a Sōzu still holding the routes it
sent as `REGEX`, re-sends each of them as a removal of its `R…` key then an
add of its `Q…` key, removals first, in one batch: those routes are absent
together while that batch applies, and their requests go to whatever else on
the host matches them — the root prefix, typically, or a covering wildcard
host — and an incremental worker may rank overlapping ones in another order
until Sōzu forks it again. Measured on 2.3.6 with the previous controller's own
shadow: every migrated route ended under its `Q…` key with none left under `R…`; right
after the batch, 70 of 72 probed targets answered as on a fresh start, the two
others being an `ImplementationSpecific` regex overlapping a prefix, still
served by the prefix on the incrementally fed workers; once both workers were
forked again, all 72 matched
([record](probes/regex-path-live_sozu-2.3.6_2026-11-23.txt)).

**Downgrading the controller requires restarting Sōzu.** The IR gains a field:
the shadow file records each such frontend as `path_only` (skipped when
false, so a shadow without any is written as before). An older build ignores
the field, computes `R…` keys for routes Sōzu holds under `Q…` keys, and never
removes them. Restart the Sōzu container (or roll the Pods) after a
downgrade; see [Downgrading the controller](#downgrading-the-controller).

---

## HTTPRoute `URLRewrite.hostname` is applied

A `URLRewrite` filter with a `hostname` and no `path` used to be reported
(`FilterUnsupported`, a Warning Event on the route) while its rule was served
**without** it: the backend got the `Host` the client sent. It is now
programmed as Sōzu's `rewrite_host`, so on the first reconcile after the
upgrade such a route's backend receives the rewritten host instead, as its one
`Host` line or as `:authority` to an HTTP/2 backend
([measured](probes/rewrite-host-go_sozu-2.3.6_2026-11-23.txt)). The backend
dialled does not change: still the route's own Service. To list the routes
this affects before upgrading, with their hostnames:

```sh
kubectl get httproute -A -o json | jq -r '.items[]
  | select(any(.spec.rules[]?.filters[]?; .type == "URLRewrite"
      and .urlRewrite.hostname != null and .urlRewrite.path == null))
  | "\(.metadata.namespace)/\(.metadata.name) \(.spec.hostnames // ["*"] | join(","))"'
```

- **`X-Forwarded-Host` appears.** On a host rewrite Sōzu sends the backend
  `X-Forwarded-Host` carrying the host the client sent, in place of any the
  client sent itself, under the default `forwarded_headers = "both"` the chart
  keeps. Read in the upstream 2.3.6 source, not measured here. A backend that
  builds absolute URLs from that header now gets the public host.
- **The rewrite now counts in what a route does.** It used to be dropped, so a
  rule carrying one had the effect of a plain rule to the same Service, and
  another object with the identical match (host, path, method, headers) to
  that Service was folded into it silently. The two now differ: the newer
  object is reported `RouteCollision` (`Accepted: False` on an HTTPRoute, a
  Warning Event on an Ingress) and the oldest claimant's filters serve that
  key: rewritten, when the rewriting route is the older, although the newer
  object asked for those same requests as they are; not rewritten at all on
  that key when the plain object is the older.
  Likewise a header match and a route ranked above it that differ only by the
  rewrite no longer serve alike, so where Sōzu's order would decide between
  them the header match is now skipped (`HeaderMatchOverlap` or
  `HeaderMatchOutranksRoute`). Check the hostnames the command above prints
  against your other HTTPRoutes and Ingresses.
- **A few rules are now refused** (`Accepted: False` / `UnsupportedValue`, the
  rule no longer programmed): a hostname rewrite beside a
  `RequestHeaderModifier` that `set`s or `remove`s `X-Forwarded-Host`, which
  Sōzu's own header would defeat; a rewrite hostname outside the Gateway API
  hostname grammar (`$`, a CR/LF, uppercase, a port); and a `URLRewrite`
  repeated or paired with a `RequestRedirect` in either order, where only a
  redirect listed first was refused before. The CRD already refuses all but
  the first.
- **A `URLRewrite` with a `path` is unchanged:** still reported, and its rule
  still served without the rewrite, hostname included. (Applied since, see
  above.)
- **It needs Sōzu 2.3.4 or later**, already the floor since the 2.3.6 bump
  below: before upstream 026a1fb8 an HTTP/1 backend receives two `Host` lines,
  which a strict server (Go's `net/http`) answers `400`
  ([measured on 2.3.2](probes/rewrite-host-go_sozu-2.3.2_2026-11-23.txt)).

The IR and the shadow format are unchanged by this change alone (the path
rules above add a field since). A downgraded controller re-adds those
frontends without `rewrite_host` on its first reconcile.

---

## Cleartext HTTP/2 by prior knowledge, opt-in

New and off by default, so nothing changes until you ask: the rendered Sōzu
config is the same as before. `sozu.h2cPriorKnowledge: true` makes every HTTP
entry of `exposure` serve HTTP/2 to a client that opens its connection with
the HTTP/2 preface ("prior knowledge"), which is how a gRPC client without TLS
speaks. HTTPS listeners are not touched: they serve HTTP/2 through ALPN
already. A `helm upgrade --reuse-values` from an older release renders it off.

What it does, measured on Sōzu 2.3.6
([record](probes/h2c-prior-knowledge_sozu-2.3.6_2026-11-23.txt)):

- **A connection opening with the preface is served HTTP/2**; every other one
  stays HTTP/1.x on the same port. `curl --http2-prior-knowledge` got
  `HTTP/2 200` where it got a protocol error without the option, which answers
  the preface with an HTTP/1.1 `400`.
- **The request stays `http`.** The backend gets `:scheme` (to an HTTP/2
  backend) and `X-Forwarded-Proto` set to `http`.
- **What Sōzu speaks to the pods does not change**: HTTP/2 to a Service port
  declaring `appProtocol: kubernetes.io/h2c`, HTTP/1.1 to any other, both
  measured behind the option on clusters set up as that mapping sets them up
  (`http2` on, and unset). Cleartext gRPC needs the two together, the value
  on the gateway and `kubernetes.io/h2c` on the backend port, routed by an
  Ingress or an HTTPRoute; GRPCRoute was not implemented yet (it is now, and
  needs only the value: [GRPCRoute is served](#grpcroute-is-served)). A gRPC
  client was not part of the measurement: curl's HTTP/2 `GET` was.
- **`Upgrade: h2c` is still not honoured**: an HTTP/1.1 request offering it is
  answered over HTTP/1.1.
- Sōzu counts the connections it serves this way (`http.h2c.prior_knowledge`).
  `/metrics` should show it, merged across workers, as
  `sozu_http_h2c_prior_knowledge` — the renderer's naming rule, not yet seen on
  a scrape.

What it costs:

- **A client that says nothing gets no answer.** A connection that sends
  nothing, or stops partway through the 24-byte preface, is closed at the
  request timeout (`sozu.timeouts.request`, Sōzu's 10 s when unset) with
  nothing sent back and no access log line. Without the option, nothing sent
  gets a `408`, and the preface's first 16 bytes (an HTTP/1 request line with a
  bad version) an immediate `400`, both logged; those two cases are the ones
  measured, and a shorter piece of the preface is an incomplete HTTP/1 request
  that waits for its `408`. A partial HTTP/1.1 request still
  gets its `408`, so an alert counting `408`s sees fewer of them.
- **A Sōzu older than 2.3.4 cannot boot with it.** The option is a key in
  Sōzu's config file, and Sōzu 2.3.2 exits at startup on a key it does not
  know ([measured](probes/h2c-prior-knowledge_sozu-2.3.2_2026-11-23.txt));
  2.3.3 refuses unknown listener keys the same way (read in the upstream
  source). The new gateway Pods would crash-loop: a rolling upgrade stalls on
  the first one while the old ones keep serving (one whose Sōzu restarts reads
  the same ConfigMap and fails too), and a fresh install never gets one Ready.
  The render fails when `image.sozu.tag` is a version below 2.3.4, one pinned
  by digest (`2.3.2@sha256:…`) included, and since the [chart-wide
  floor](#the-chart-refuses-a-sōzu-image-older-than-234) whatever this value. A
  tag that names no version (`latest`) is not checked: do not combine one that
  may point below 2.3.4 with this value.
- Sōzu wants a `buffer_size` of at least 16 393 bytes on such a listener (read
  in the upstream source); the chart always renders that.

To turn it on, or off again with `false`:

```sh
helm upgrade sozu-gateway oci://ghcr.io/clevercloud/sozu-gateway -n sozu-system \
  --version <chart version> --reset-then-reuse-values --set sozu.h2cPriorKnowledge=true
```

`--version` names the chart you run, or one you move to that has this value:
without it Helm pulls the newest chart, so a toggle becomes a chart upgrade.
`--reset-then-reuse-values` rather than `--reuse-values`, as in the
[installation guide](getting-started/installation.md#upgrade): the latter
replays the previous release's values instead of the chart's, so any other key
a newer chart adds never takes effect.

The value changes Sōzu's ConfigMap, so the gateway Pods roll; keep at least two
replicas. (A running Sōzu 2.3.6 also takes the option over its command socket,
measured in the same record, but the controller never sends it: the listeners
are the chart's.)

---

## Sōzu 2.3.6

The controller now links `sozu-command-lib` 2.3.6 and the chart defaults to
`clevercloud/sozu:2.3.6` (was 2.3.2). The controller sends what it sent before;
the IR and the persisted shadow format are unchanged. Changing the image rolls
the gateway Pods; keep at least two replicas. If your values pin
`image.sozu.tag`, or you upgrade with `--reuse-values`, set
`--set image.sozu.tag=2.3.6`. To downgrade, move both images back together.

**Keep the image at 2.3.4 or later under this controller.** Sōzu 2.3.4 parses
hostnames with Unicode 18 data (ICU4X 2.4), and the controller admits hostnames
with the same data, so the two agree. A 2.3.0–2.3.3 image still uses Unicode 17:
it refuses a name this controller admits, `xn--pc7f.example.com` for instance
([measured](probes/idna-hostnames_sozu-2.3.2-vs-2.3.6_2026-11-23.txt)), and
since translation is all-or-nothing, one such Ingress or route fails every
reconcile of the shared instance.

### What changes for tenants

- **Hostnames follow Unicode 18.** A name using a code point new in Unicode 18
  is admitted, where it was reported `InvalidHostname`. A right-to-left label
  holding a Balinese vowel sign whose direction Unicode 18 changed to
  left-to-right is refused and reported, where it was programmed. Both measured
  on the data plane, the second with U+1B3A; U+1B3C and U+1B42 changed the same
  way in the data and were not tried.
- **An HTTPRoute `RequestHeaderModifier` on `Host` takes effect.** `set` and
  `add` of `Host` now replace the Host the backend receives: one line, or
  `:authority` to an HTTP/2 backend. On 2.3.2 the backend got a second, different
  `Host` line, which a strict server (Go's `net/http`) answers `400`, and an
  HTTP/2 backend got nothing. `remove` of `Host` still does nothing. Routing is
  not affected: Sōzu routes before it applies edits
  ([measured](probes/rewrite-host-go_sozu-2.3.6_2026-11-23.txt)).

### What changes in the data plane

From the upstream changelog; not re-measured here.

- **Large HTTP transfers are no longer cut.** A transfer whose two peers kept up
  for 10,000 loop iterations in one turn (about 160 MiB at 16 KiB buffers) was
  closed mid-body. It now yields to the event loop (2.3.4), counted by
  `sozu_http_mux_loop_budget_yield`. A response waiting on one peer is no
  longer cut by the other peer's timeout.
- **Two HTTP/2 fixes upstream files under security** (2.3.5). A request answered
  `504` by a timeout no longer leaves its backend connection able to deliver its
  late response to the client connection's next request. A stream Sōzu resets
  gives its slot back at once: about 500 provoked resets on one connection used
  to empty a worker's buffer pool until that connection closed.
- **The image's zlib** moves past RUSTSEC-2026-0544 (2.3.6). The controller does
  not link zlib; its own lock moves rustls-webpki to 0.103.16, past
  RUSTSEC-2026-0382, with the Sōzu release that ships it.

### What does not change

Re-measured on 2.3.6 (records `docs/probes/*_2026-11-23.txt`):

- the per-cluster metrics wedge below. The fix is on Sōzu's main branch, not in
  a release, so keep `metrics.perCluster` off on a large gateway;
- TCP half-close: a client that shuts its write side gets no reply;
- everything the controller relies on and probes: owner eviction, the
  failed-batch replay, the certificate rotation fallback and in-place name
  changes, the SNI ownership races, header predicates, h2c backends and TCP
  health checks. The e2e suites pass.

---

## HTTPRoute header matches are honoured

A match with `headers` used to be skipped and reported
(`HeaderOrQueryMatchUnsupported`); requests it should have matched fell through
to the route's other matches or got a 404. It is now programmed as a Sōzu 2.3
header predicate — `Exact` and `RegularExpression`, the name case-insensitive,
the first occurrence of the header tested — so that traffic **moves to the
header-matched backends** on the first reconcile after the upgrade. Query
parameter matches are still skipped, now reported as `QueryMatchUnsupported`;
an alert or dashboard keyed on the old reason must follow.

A header match the gateway cannot honour as written is skipped and reported as
`HeaderMatchRefused`, with the route still `Accepted`: `Host`, `Cookie`, a name
that is not a token, an `Exact` value that is empty, carries a control
character or has surrounding whitespace, a regex Sōzu cannot compile, and the
headers Sōzu sets before it routes (`X-Forwarded-For`, `-Proto`, `-Port`,
`Forwarded`, `X-Request-Id`, the `sozu.hardening.sozuIdHeader` header, and
`X-Real-IP` with `sendXRealIp` or `elideXRealIp`). An unknown match `type`
reads `Accepted: False` / `UnsupportedValue`. The chart hands the last two
options to the controller as well; a deployment that configures Sōzu by other
means sets `--sozu-id-header` and `--sozu-x-real-ip` to match.

Sōzu ranks a frontend whose header conditions hold above every frontend
without any, whatever their paths or methods, and settles the rest partly by
the order it added them, which a worker restart changes
([#80](https://github.com/CleverCloud/sozu-gateway/issues/80)); the Gateway API
ranks path, method, header count, then route age. At most 64 header matches
are weighed per hostname and listener; past them, the oldest routes' first,
the rest are skipped (`HeaderMatchLimit`). The builder copies each route
that outranks a header match on its hostname above it, so the frontend count
grows (at most 64 added copies per hostname; past that the header match is
skipped, `HeaderMatchPrecedenceLimit`). A header match is then programmed only
where Sōzu orders it the Gateway API's way, whatever order it holds them in,
against every route, every other header match and every copy one request can
meet together with it on a different backend. Where it cannot, the lower-ranked
header match is skipped on that hostname, the route still `Accepted`, and its
traffic goes where it went before the upgrade, or to a header match it
outranked:

- `HeaderMatchOutranksRoute`, a plain route outranks it: on a route without
  hostnames, any more specific route to another backend; on the root `/` of a
  hostname, a plain `/` with a method or a plain Exact `/`, unless the header
  match names a method; on a longer prefix, a plain path below it that names
  no method (any, if the header match names one); and above two overlapping
  plain routes to different backends whose copies Sōzu cannot order (a plain
  Exact `/foo` and a plain prefix `/foo` under a header match on the root).
- `HeaderMatchOverlap`, another header match outranks it: two on the root `/`
  (fewer header matches, else the newer route, loses), nested prefixes, an
  Exact path and a prefix on one path, an Exact path beside a prefix with a
  method (Sōzu would serve the method one, every time), and on a route without
  hostnames any two one request can meet. Header matches on one header with
  different exact values never meet and are all kept. HTTPRouteHeaderMatching
  loses `version: two`, `color: red` and `color: yellow` this way.
- `HeaderMatchCopyKeyTaken`, a `RegularExpression` path elsewhere spells the
  Sōzu route key a needed copy takes.

What is left to Sōzu's order is the order between overlapping plain routes,
which header matches do not change: a request a header match or a copy can
serve reaches the Gateway API's choice, and any other request reaches the
plain routes as it did before the upgrade; see
[features](features.md#header-matches).

**A Sōzu older than 2.3 cannot serve them.** Header-matched frontends travel on
the dedicated verbs (66-69), which Sōzu 2.2.1 never answers: the reconcile
fails, and keeps failing, rather than routing every request for the host to the
header-matched backend (measured, `docs/probes/header-matches_sozu-2.2.1_2026-10-19.txt`).

**Downgrading the controller requires restarting Sōzu.** The shadow file now
records each frontend's header matches; an older build drops that field, takes
the header-matched frontends and their copies for frontends without
conditions, and never removes them from Sōzu. Restart the Sōzu container (or
roll the Pods) after a downgrade.

---

## Active TCP health checks, opt-in

New and off by default, so nothing changes until you ask: `sozu.healthCheck`
in the chart (`mode: "tcp"`, interval 3 s, timeout 2 s, thresholds 2/2) turns
a TCP-connect check on for every Service not routed over UDP, and the
`sozu.io/health-check` annotations turn it on, off or retune it per Service
(see [features](features.md#annotations)). At that timing a backend that stopped
answering was out of rotation 6.3 to 9.4 s later in the runs recorded on Sōzu
2.3.2, where a TCPRoute otherwise loses about one connection in N for as long
as a black-holed pod IP stays listed
([probe](probes/health-check_sozu-2.3.2_2026-10-19.txt)). A
`helm upgrade --reuse-values` from an older release renders it off.

Two things to know before turning it on:

- **It needs the Sōzu image the chart pins (2.3.6).** A Sōzu older than 2.3.0
  ignores the TCP mode and sends `GET /` instead, which marks every backend
  that does not answer HTTP 2xx down — measured on 2.2.1, a TCP backend went
  down and the cluster fell back to routing to all of its backends
  ([probe](probes/health-check_sozu-2.2.1_2026-10-19.txt)). Do not combine
  checks with an overridden `image.sozu.tag`.
- **An invalid annotation is reported, not ignored.** Unlike the other
  `sozu.io/*` annotations, a `sozu.io/health-check*` value Sōzu would refuse
  becomes an `InvalidHealthCheck` Warning Event, and that Service runs no check
  at all.

Downgrading is safe for the shadow file: the check is an optional field, not a
new variant, so an older controller reads it and ignores it. It does not
remove a check from Sōzu, though: the check stays active until that Service's
cluster next changes, or until Sōzu restarts.

---

## A Service port declaring `kubernetes.io/h2c` gets HTTP/2

The controller now reads a backend Service port's `appProtocol` on HTTP routes
(Ingress and HTTPRoute), as Gateway API GEP-1911 asks. `kubernetes.io/h2c`
makes Sōzu speak HTTP/2 with prior knowledge to that port's pods
(`Cluster.http2`). Before, every backend got HTTP/1.1: a server that speaks
only h2c, a grpc-go server for one, could not answer it, clients got `502`
([measured](probes/h2c-backend_sozu-2.3.2_2026-10-19.txt); with grpc-go,
`grpch1` in [this record](probes/grpc-errors_sozu-2.3.2_2026-10-19.txt)), and
the HTTPRoute still read `ResolvedRefs: True`.

**What changes for a Service that already declares `kubernetes.io/h2c`.** The
first reconcile after the upgrade sends one `AddCluster` per such port, and the
next request, even on an open keep-alive connection, reaches the pods as
HTTP/2: from HTTP/2 clients on the HTTPS listener (ALPN h2) and from HTTP/1.1
clients on either listener, which Sōzu converts
([measured](probes/h2c-backend_sozu-2.3.2_2026-10-19.txt); the open
keep-alive connection [here](probes/grpc-http2-flip_sozu-2.3.2_2026-10-19.txt),
where `sozu cluster h2` flipped the flag with an `AddCluster` of its own).
Removing the `appProtocol` switches the port back the same way. Two things are
lost on such a port, both measured on 2.3.2
([record](probes/h2c-backend_sozu-2.3.2_2026-10-19.txt)):

- **A pod that does not speak h2c fails.** Sōzu opens HTTP/2 to it, gets
  nothing it can use back, and clients get `503` where they used to be served
  over HTTP/1.1. Declare `kubernetes.io/h2c` only on ports that speak it.
- **HTTP/1.1 upgrades stop working, silently.** Sōzu does not carry an
  `Upgrade` onto an HTTP/2 backend connection: it forwards a WebSocket
  handshake as a plain HTTP/2 `GET` with `Upgrade` and `Connection` removed. A
  pod that serves both protocols on one port, as Go h2c servers do, answers
  `200`, and the client gets `200` where it used to get `101`, with no error
  anywhere ([again](probes/grpc-verify_sozu-2.3.2_2026-10-19.txt), `W`).
  Serve WebSockets from a port that does not declare h2c. (WebSocket over
  HTTP/2 from clients is not an alternative: Sōzu advertises no RFC 8441
  extended CONNECT — read from Sōzu 2.3.2's source, whose SETTINGS always
  carry `SETTINGS_ENABLE_CONNECT_PROTOCOL` as 0,
  `lib/src/protocol/mux/h2.rs:679` and `2018-2021`.)

**`kubernetes.io/wss` is reported, and still programmed as before.** Sōzu has
no TLS towards a backend, so a route cannot speak the declared protocol. An
HTTPRoute to such a port now reads `ResolvedRefs: False` /
`UnsupportedProtocol`, where it read `True`, and gets an
`UnsupportedAppProtocol` Warning Event; an **Ingress** gets the Warning Event.
Neither is taken out: both keep sending cleartext HTTP/1.1 to the TLS port, as
they did, which fails there. Dropping the rule's match would let another rule
answer its requests instead — with `/ws` to such a port next to `/` to another,
`/ws` would reach the `/` backend. Nor is it pointed at an empty cluster for
Sōzu's `503`: every other invalid `backendRef` drops its match today, and an
error answer of Sōzu's own, for all of them, is
[#78](https://github.com/CleverCloud/sozu-gateway/issues/78). TCPRoute and
UDPRoute ignore `appProtocol`: a layer-4 route to a TLS port is passthrough and
keeps working.

**Every other value is unchanged:** unset, `http`, `kubernetes.io/ws`, and
free-form values such as `grpc`, `http2`, `h2c`, `tcp` or mesh-specific ones
keep HTTP/1.1. So does `https`, which would need backend TLS too, but it is not
a Kubernetes standard value and is neither honoured nor refused.

**A port number a Service exposes over both UDP and TCP** (`53/UDP` and
`53/TCP`, say) now resolves, for an HTTP route, to the TCP entry — its
`appProtocol` and its pod port — wherever the Service lists it. An HTTPRoute
or a numeric Ingress backend used to take whichever entry was listed first, so
a UDP entry listed first sent HTTP to the UDP entry's pod port. Each such entry
is now its own cluster: the first one listed keeps the `namespace.service.port`
id and a later one gets its protocol appended (`namespace.service.53.tcp`), so
an HTTP route and a UDPRoute to one number no longer pool their pod ports. An
Ingress naming the later entry by name moves to the suffixed cluster on the
first reconcile, as does an HTTP route by number when the UDP entry is listed
first. That changes its backend ids (`cluster#address`) too: on a Service
annotated `sozu.io/sticky-sessions`, the sticky id is a hash of the backend id,
so its clients are re-pinned once, and with `metrics.perCluster` its series
come back under new `cluster_id` and `backend_id` labels. Reordering the two
entries in the Service later moves the bare id to the other one, with the same
effects on both. TCPRoute and UDPRoute still took the first entry listed, until
[they chose by protocol too](#a-layer-4-route-resolves-its-service-port-by-protocol).

**A single-port EndpointSlice feeds only the Service port it can belong to.**
The EndpointSlice controller gives pods that resolve only one port's named
`targetPort` a slice carrying that port alone, and a slice's sole port used to
be taken for every port of the Service, whatever its name or protocol: the two
entries of a TCP/UDP twin pooled each other's pods, and so did two TCP ports.
A sole port that does not carry the Service port's name is now used only when
it has none (`""` included, how the controller spells an unnamed Service port)
and the Service port's protocol. A hand-written slice whose port names differ
from the Service's stops feeding it: name them as the controller does.

**This needs Sōzu 2.3.** On 2.2.1, HTTP/1.1 clients of an h2c cluster wait
for the 30 s back timeout and get `504`
([measured](probes/h2c-backend_sozu-2.2.1_2026-10-19.txt)), and large HTTP/2
streams to one were cut short
([measured](probes/grpc-quick-interop_sozu-2.2.1_2026-10-19.txt), `Q7`/`Q7b`;
with grpc-go, `client-stream` in
[this record](probes/grpc-streams_sozu-2.2.1_2026-10-19.txt)). The chart's
image is 2.3.6; do not run this controller against a data plane older than
2.3.4 (see [Sōzu 2.3.6](#sōzu-236)).

**gRPC** reaches an h2c port through an HTTPRoute or an Ingress on the
**HTTPS** listener. Sōzu's cleartext listener, as the chart configures it by default, refuses
HTTP/2 with prior knowledge, which is how gRPC clients speak without TLS
([measured](probes/grpc-quick-interop_sozu-2.3.2_2026-10-19.txt) on 2.3.2, where it was
deliberate upstream: `lib/src/http.rs:764-782`), so gRPC over `http://` fails before routing.
Sōzu 2.3.4 made it an opt-in listener option (`h2c_prior_knowledge`, upstream 2c3b43e3), which
the chart now renders with `sozu.h2cPriorKnowledge`, see
[Cleartext HTTP/2 by prior knowledge](#cleartext-http2-by-prior-knowledge-opt-in). A TCPRoute,
which forwards bytes, could still carry it without L7 routing; that was not measured. What else
to expect, measured on 2.3.2 with grpc-go 1.75.0 unless marked otherwise:

- A stream with no DATA or HEADERS for **30 s** is reset; HTTP/2 PINGs do not
  count as activity ([measured](probes/grpc-streams_sozu-2.3.2_2026-10-19.txt)).
  Send application-level heartbeats more often than that (a stream exchanging
  a message every 10 s outlived 80 s, same record), or raise
  `sozu.timeouts.back` and `sozu.timeouts.front`, which apply to every route on
  the listener: with both at 300 s, a 70 s silence went through
  ([measured](probes/grpc-idle-timeouts_sozu-2.3.2_2026-10-19.txt)).
- At most **100 concurrent streams** per client connection, Sōzu's default
  (`lib/src/protocol/mux/h2.rs:173`); a channel opening more queues them on the
  client side: 300 calls holding their stream 1 s each, on one channel, all
  succeeded, in 3.04 s
  ([measured](probes/grpc-streams_sozu-2.3.2_2026-10-19.txt)).
- RPCs are balanced **per client connection**, not per RPC: every call on one
  gRPC channel goes to the same pod until that connection ends, the pod sends
  GOAWAY, or it leaves the endpoints; four channels opened together each stayed
  on one pod ([measured](probes/grpc-backend-changes_sozu-2.3.2_2026-10-19.txt)).
  Few long-lived clients leave the load skewed across pods.
- A pod that stops gracefully (GOAWAY) or leaves the endpoints while streams
  are open loses nothing when the Service has at least two ready endpoints
  ([measured](probes/grpc-backend-changes_sozu-2.3.2_2026-10-19.txt), with two).
- A Sōzu soft stop closes HTTP/2 client connections on the HTTPS listener, and
  any gRPC stream still open on them, **5 s** after it starts, whatever the
  drain budget — unless the listener sets
  `h2_graceful_shutdown_deadline_seconds`, whose default that is. Read from
  Sōzu 2.3.2's source (`lib/src/https.rs:1478-1484`), not measured.
- Sōzu's own error answers map onto gRPC codes by HTTP status: `502`, `503`
  and `504` become `UNAVAILABLE`, `404` becomes `UNIMPLEMENTED`
  ([measured](probes/grpc-errors_sozu-2.3.2_2026-10-19.txt)).

**Downgrading the controller** keeps working (`http2` is a plain field an older
build ignores), but Sōzu keeps speaking HTTP/2 to such a port until its cluster
is re-sent for another reason or Sōzu restarts: an older controller never
re-sends it for this one.

---

## A contested SNI name is served by its oldest claimant's certificate

When objects at one HTTPS listener named the same host with different
certificates, Sōzu served the certificate that expires last, so a tenant in
any namespace could take over a hostname's TLS identity with a far-future
certificate of its own (shown live on 2026-09-21). The name now stays only on
the certificate(s) of its **oldest claimant** — the claiming object's
`creationTimestamp`, then `namespace/name`, the rule that already settles a
`RouteCollision` — whether it was claimed through an Ingress `tls[].hosts`
entry, a Gateway listener `hostname` or the names a hostname-less listener
infers. It is dropped from every other certificate (one left with no name is
not loaded), and each certificate that lost names is reported once as
`CertificateNameClaimed`, naming the first few: a Warning Event on the Ingress
or Gateway, and on a Gateway also in that listener's `Programmed` message.
Copies of one certificate in several namespaces are not a conflict.

**Age is the object's, not the claim's.** A tenant owning an Ingress or a
Gateway older than the victim's takes a name by adding it to that object,
whatever either certificate's expiry — as it takes a route key since
[#92](https://github.com/CleverCloud/sozu-gateway/issues/92). The takeover is
closed against tenants whose objects are all newer than the victim's; before,
any tenant could do it with a later expiry.

**What changes:** where two namespaces each brought their own certificate for
one host, the oldest one is served from the first reconcile after the upgrade,
whichever expires later. To hand a host over, remove the older claim; the name
then moves without a gap. That is a single `ReplaceCertificate` only when the
old holder's certificate leaves and the new holder's arrives with exactly the
same names (a rotation); otherwise it takes two requests, the new holder's
`AddCertificate` or `ReplaceCertificate` landing before the old holder's
`ReplaceCertificate` or `RemoveCertificate`.

**Needs Sōzu 2.3.2 to take effect live.** Taking a name off a certificate that
stays loaded is a same-fingerprint `ReplaceCertificate`, which Sōzu 2.2.1
acknowledges and ignores ([#81](https://github.com/CleverCloud/sozu-gateway/issues/81));
only a freshly started Sōzu would serve the right certificate. Within one batch
the winner gains the name before the loser drops it, so the name does not fall
back to the default certificate in between ([measured on 2.3.2](probes/sni-ownership-race_sozu-2.3.2_2026-10-19.txt):
none of 5,016 handshakes did, against 41 of 3,912 with only that order
reversed; the loser's request alone serves the default certificate). That
holds along a chain of transfers too — one certificate gaining a name another
drops while dropping one a third gains: the requests run recipient before
donor. The exception is transfers that form a cycle, certificates swapping
names, each gaining one another on the cycle drops: no order gives every name
first, so those requests keep a fixed order and one name on the cycle can fall
back until the request giving it lands.

Not covered: a wildcard and an exact name (`*.example.com` against
`app.example.com`) are different names, and a hostless catch-all route still
answers for another object's hostname on the paths that object does not route;
see [features](features.md). The IR and shadow format are unchanged.

---

## Certificate chain changes are pushed live

A Secret whose intermediates changed while its leaf stayed the same — a missing
intermediate added, a CA re-issuing its intermediate — produced no request: a
loaded certificate is identified by its leaf's fingerprint, and only its names
were compared. Clients kept getting the old chain until Sōzu restarted. The
controller now sends the new chain as a same-fingerprint `ReplaceCertificate`,
which Sōzu 2.3.2 applies in place on every worker (measured on the test cluster).
The chain is compared as Sōzu serves it, decoded and without copies of the
leaf, so a re-encoded bundle, intermediates split differently across PEM
blocks, or a copy of the leaf added or dropped is not a change; intermediates
in a different order are. When several Secrets carry the same leaf with
different chains, the one with the most intermediates is served, whatever
order the Secrets are read in. Nothing to do.

---

## Sōzu 2.3.2

The controller now links `sozu-command-lib` 2.3.2 and the chart defaults to
`clevercloud/sozu:2.3.2` (was 2.2.1). **The controller and the Sōzu image move
together.** The builder now refuses tenant input the way the 2.3.2 main process
does (below), and the translator spells out what a 2.3 cluster removal does
implicitly. An older controller in front of a 2.3 data plane admits
certificates and path regexes that 2.3.2 refuses (measured), and translation is
all-or-nothing, so one such object fails every reconcile of the shared instance.
Pinning `image.sozu.tag` below 2.3.0 under this controller is unsupported too:
route moves and teardowns were measured to converge on that pairing, nothing
else was tested, and everything below describes 2.3.

Changing the image rolls the gateway Pods; keep at least two replicas. If your
values pin `image.sozu.tag`, or you upgrade with `--reuse-values`, set
`--set image.sozu.tag=2.3.2`. The IR and the persisted shadow format are
unchanged.

### What you must check

**Certificates 2.3.2 refuses.** Sōzu now pairs a certificate with its key
through rustls before loading it, in the main process and in every worker, and
the controller runs the same check: a leaf that rustls-webpki cannot parse as an
end-entity certificate, or whose SubjectPublicKeyInfo is not byte-for-byte the
one derived from `tls.key`, is refused. That is the rule, not a list; measured
refused by 2.3.2 and served by 2.2.1, for instance: an X509v1 leaf, an EC leaf
carrying a compressed point, an RSA key whose algorithm parameters are absent
instead of `NULL`, an outer signatureAlgorithm that differs from the signed
one, an unknown critical extension, and a leaf over 64 KiB of DER. Such
a Secret is reported (`InvalidCertificate`; a Gateway listener goes
`ResolvedRefs: False`) and programs nothing: the hosts it covered **lose their
HTTPS frontend**, and an Ingress host its automatic HTTP→HTTPS redirect, while
plain HTTP keeps routing. An HTTPRoute `RequestRedirect` on the HTTP listener is
built without looking at certificates, so it keeps redirecting to a host that no
longer has an HTTPS frontend (read from the code, not measured).
Re-issue those certificates, and check
`kubectl get events -A --field-selector reason=InvalidCertificate` after the
upgrade.

**User path regexes are anchored.** Sōzu 2.3.0 compiles every `Regex` path rule
as `\A(?:…)\z` and matches it against the whole request target, query string
included (upstream 47eb07c). The rules the controller generates for `Prefix` and
`Exact` were already full-span and route as before. An `ImplementationSpecific`
path or HTTPRoute `RegularExpression` written as a substring or a suffix changes
meaning — measured on 2.3.2: `/api/v[0-9]+` no longer matches `/api/v1/x` or
`/api/v1?q=1`, `\.js$` matches nothing, `/q` no longer matches `/q?x=1`. Rewrite
them full-span as the [path-rule entry](#path-rules-are-written-for-sōzu-23s-anchored-router-as-well-as-221)
below shows. A pattern that compiles bare but not once wrapped — an `(?x)`
comment that swallows the closing group, nesting within two levels of the
parser's limit (248 or 249 nested groups) — was accepted by 2.2.1 and is
refused by 2.3.2; the controller now reports it
(`InvalidPathRegex`) and skips that match instead of failing every reconcile.

**Host matching moves traffic.** Two router changes from 2.3.0, measured on both
versions with frontends laid out as the controller emits them:

- The `Host` header is matched case-insensitively. On 2.2.1,
  `Host: FOO.EXAMPLE.COM` matched no host route: it went to the hostname-less
  catch-all (an Ingress rule without `host`, a hostname-less HTTPRoute) when one
  existed, and was answered `404` when none did. It now reaches
  `foo.example.com`'s routes. A `Host` with a trailing dot still matches no
  host, on either version.
- An exact host whose rules miss the request's path or method now falls through
  to a covering one-label `*.` wildcard host before the catch-all. With
  `foo.example.com` serving `/api` and `*.example.com` serving `/bar`,
  `GET foo.example.com/bar` went on 2.2.1 to the catch-all when there was one
  and got a `404` when there was none; on 2.3.2 it reaches the wildcard's
  Service. A method miss falls through the same way.

A catch-all backend therefore loses its uppercase-`Host` and exact-host-miss
traffic. This is fall-through, not isolation: routes of different Gateway
listeners sharing one Sōzu listener still answer each other's misses (see
[features.md](features.md)). It also widens a known Gateway API deviation
([#78](https://github.com/CleverCloud/sozu-gateway/issues/78)): an HTTPRoute
rule dropped for an invalid `backendRef` on an exact host, which the spec
answers `500`, now falls through to a covering `*.` route and gets a `200` from
another Service, where 2.2.1 went to the catch-all or answered `404` (inferred
from the measured fall-through).

**HTTP connect timeouts fail over, and exhaustion is `503`.** On the HTTP and
HTTPS listeners, a backend that does not accept within `sozu.timeouts.connect`
(2 s) is now a failed connect like a refused one (upstream e959838e): the
backend enters back-off and the request moves to a backend it has not tried,
within `max_connection_attempts` (default 5; 2.2.1 retried only refusals, 3
times). Measured locally (the chart's Sōzu config, one worker) with one live
and one black-holed backend: 2.2.1
answered half the requests `504` after ~2 s each; 2.3.2 answered all of them
`200`, only the first to touch the dead backend paying ~2 s. When every attempt
fails the answer is `503`, no longer `504` — a `504` remains possible when an
HTTP/1 request's front timeout fires mid-failover, while on an HTTP/2
connection the bound is attempts × connect timeout (10 s here).

- An alert that reads `504` as "backend unreachable" has to watch `503` instead
  (`sozu_http_503_errors`, `sozu_backend_connect_retries_exhausted`; both
  per-cluster, so `metrics.perCluster` or the access logs).
- A back-off window reopens: each time it expires the dead backend is tried
  again, and every request load-balanced to it meanwhile pays the connect
  timeout before failing over — repeated latency bursts, not a single hit.
- A Service with one ready backend gets runs of immediate `503`s while that
  backend is in back-off, even if it recovered in between; 2.2.1 simply dialled
  again. Measured on 2.3.2 with every backend black-holed: the first request
  took 10 s (5 × 2 s), the second 6.2 s, later ones failed in ~0.3 ms.
- A sticky client is re-pinned after a single connect timeout of its backend
  (two lost SYNs, a briefly full accept queue), not only when the backend is
  gone.
- **TCPRoute is unchanged.** A connect timeout still closes the session, with
  no failover and no back-off, and the backend is never marked down (measured
  identical on both versions).

**Idempotent requests can run twice.** A request written onto a pooled
keep-alive backend connection that the backend closed before sending a byte got
a `502` on 2.2.1. Sōzu 2.3 re-sends it on another backend connection when its
method is idempotent (`GET`, `HEAD`, `PUT`, `DELETE`, `OPTIONS`, `TRACE` —
never `POST` or `PATCH`), up to four more times (`max_connection_attempts`, 5),
to the same backend or another: selection runs again and nothing excludes the
stale one. Measured with a single backend: `GET` and `PUT` got `200` on 2.3.2
where 2.2.1 answered `502`; `POST` still got `502`. A `PUT` or `DELETE` the
first backend processed before dropping the connection runs twice. It happens
whenever a backend closes a pooled keep-alive before Sōzu reuses it — a backend
idle timeout shorter than Sōzu's reuse, or a rolling update (inferred; no
rollout was measured).

**SIGTERM now stops Sōzu.** 2.2.x ignored SIGTERM, which is why the chart's
`preStop` hook runs `sozu shutdown`. 2.3.0 soft-stops on SIGTERM (upstream
57c92699), and a second SIGTERM while the workers are still stopping hard-stops
them. Measured with `docker stop`: ~15.8 s ending in SIGKILL on 2.2.1, ~0.16 s
and a clean exit on 2.3.2, an in-flight HTTP/1 request still answered. With the
default chart little changes: the hook still waits `sozu.drain.delaySeconds` so
the Pod leaves the endpoints before the listeners close, then soft-stops; a 2.3
`sozu shutdown` waits for the drain itself and ignores `-t` (still passed,
inert), so the grace period is the only bound, and if it runs out the kubelet's
SIGTERM hard-stops the workers (measured locally; expect a `FailedPreStopHook`
Event, as the 2.2.1 timeout gave). **`sozu.drain.enabled: false` changes
meaning:** deleting a
Pod is now fast and in-flight HTTP/1 requests drain, but the listeners close at
once, so new connections are refused while the endpoint removal propagates —
that delay is what the hook still buys.

**The per-IP cap never reaches a UDPRoute.** Sōzu 2.3.0 applies a cluster's
`max_connections_per_ip` to UDP as a cap on concurrent flows per source address
(upstream 99e6aee2), silently dropping new flows over it, and counts each client
source port as a flow, so clients behind a NAT — or behind the node SNAT of
`externalTrafficPolicy: Cluster` — would lose new flows. The controller
therefore never sends the cap on a UDP cluster: `sozu.io/max-connections-per-ip`
keeps capping HTTP requests and TCPRoute sessions and does nothing on a
UDPRoute, as on 2.2.1. The edge case: the cap is per cluster, one per Service
port, so a Service port that a UDPRoute also uses loses the cap for its TCPRoute,
HTTPRoute and Ingress traffic too (read from the code, not measured), until
[layer-4 routes chose their Service port by protocol](#a-layer-4-route-resolves-its-service-port-by-protocol):
since then only an Ingress or HTTPRoute resolving the UDP entry itself shares
its cluster.

### What changes on its own

- **`power-of-two` spreads load.** Under equal load, 2.2.1 sent every request to
  the last two backends it scanned and none to the rest; measured locally
  (docker, one worker, four backends, 400 sequential requests): 0/0/208/192 on
  2.2.1, 106/100/107/87 on 2.3.2 (upstream a4f09532). Such Services rebalance
  across all their Pods on upgrade.
- **Weights.** Every policy now honours a backend's weight, and a weight of `0`
  counts as `1` (`random` reads the raw value). The controller sets none, so
  selection is unchanged.
- **Certificate name changes apply in place** ([#81](https://github.com/CleverCloud/sozu-gateway/issues/81),
  fixed upstream in 0bc160b7): a same-fingerprint `ReplaceCertificate` whose
  names changed now updates every worker's SNI table (measured). The translator
  already sends it, so name changes on an unchanged certificate no longer need
  a Pod roll.
- **Repeated UDP listener activation keeps live flows.** On 2.2.1, re-sending
  `ActivateListener` for an active UDP listener answered `OK` and silently cut
  every established flow (measured); the controller re-sends it when it retries
  a failed batch that had added a UDP listener, or reconciles from an unreadable
  shadow against a running Sōzu. 2.3.2 keeps the flows (measured).
- **HTTP/1 smuggling hardening.** A request with neither `Content-Length` nor
  `Transfer-Encoding` no longer swallows the request pipelined behind it (on
  2.2.1 that request reached the first one's backend unrouted and unedited,
  measured); a signed `Content-Length` (`+5`) is answered `400` from a client
  and `502` from a backend; forbidden and spoofed trailer fields (`Host`,
  `Content-Length`, `Authorization`, `X-Forwarded-For`, …) are elided, and more
  than 128 trailer fields is a `400`. A response sent while the request body is
  still arriving now closes the client connection.
- **HTTP/2.** PINGs no longer extend the front timeout: a client sending only
  PINGs is closed at `front` (2.2.1 kept it open, measured), and a request
  still waiting for its first response byte when `front` expires gets `504`
  even if the client PINGs — keep `sozu.timeouts.front` ≥ `back` (the defaults,
  60 and 30, are). Flood thresholds are 20× higher, an answer Sōzu generates
  (`404`, `429`, `503`) ends only its stream instead of the connection, and a
  client `GOAWAY` no longer cuts in-flight responses.
- **Forwarding headers.** 2.3 adds a forwarded-header mode whose default,
  `both`, keeps 2.2.1's headers, but a client
  `Forwarded` line that is not well-formed RFC 7239 is now removed instead of
  extended, and HTTP/2 request trailers drop `X-Forwarded-Proto`, `-Port` and
  `-Host`. A backend that parses `Forwarded` sees the difference.
- **Smaller ones.** The `Sozu-Id` header and a generated `X-Request-Id` now
  change on every request of a keep-alive connection (measured; they were per
  connection). An HTTPRoute `method` match is case-sensitive on the wire: `get`
  no longer matches `GET` (measured, `404`). A non-persistent HTTP/1.0 backend
  now closes the client connection after each response. During a soft stop, an
  HTTP/1.1 response still in flight carries `Connection: close`.
- **Memory outside the buffer pool grows** (read from the source, not
  measured): idempotent-request replay captures take up to 512 × 16 400 bytes
  per worker, about 8.4 MB carried and up to about 16.8 MB allocated — at the
  chart's `max_buffers` of 20000 that ceiling, not the pool, is what binds; and
  the default HTTP/2 connection window is now 16 MiB (was 1 MiB), so a stalled
  HTTP/2 upload can hold about 6.25 MiB of kernel receive buffer at 100 streams,
  against about 1 MiB before (bounded by `net.ipv4.tcp_rmem`). Leave headroom
  above the pool budget.
- **Metrics.** The default scrape exports the same 49 families as on 2.2.1
  (measured on both, [2.3.2 run](probes/metrics-no-clusters_sozu-2.3.2_2026-10-19.txt)).
  Separately, `sozu_socket_read_infinite_loop_error`, which appeared only once it
  had fired, no longer exists — an alert on it now reads "no data". New proxy counters appear
  once they first fire (TCP and TLS read/write resets,
  `sozu_h2_flood_stream_refused`, the trailer counters,
  `sozu_http_close_request_incomplete`, `sozu_backend_retry_captures_*`).
  `metrics.perCluster` adds `sozu_backend_header_time` (and `_histogram`) and
  `sozu_backend_retry_stale_upstream`. The per-cluster worker wedge described
  [below](#metrics-exports-proxy-wide-sōzu-series-only) is **still present on
  2.3.2** ([measured](probes/metrics-no-clusters_sozu-2.3.2_2026-10-19.txt), the
  message about 12% larger), so `perCluster` stays off by default.
- **The image** runs on Alpine 3.24 instead of Alpine edge; the entrypoint, the
  paths and the shell the `preStop` hook uses are unchanged (checked), and
  `/tmp` still needs its volume.
- **Stale watches.** `--watch-timeout-secs` stays required. The 14.7–19.7% loss
  quoted [below](#watch-blindness-is-bounded-by-default) was measured on Sōzu
  2.2.1, where every failure was a `504` against a withdrawn backend. On 2.3.2
  the same blindness is expected to show as failover latency bursts and `503`s
  instead; that is not measured.

### Downgrading

Move both images back together. The image change rolls the Pods, which
restarts Sōzu, as [the downgrade procedure](#downgrading-the-controller)
requires; the shadow format is unchanged.

---

## `sozu.io/sticky-sessions` pins clients, with an opaque cookie

The annotation never pinned anyone. Sōzu writes the backend's `sticky_id` into
the `SOZUBALANCEID` cookie, or its backend id when there is none, but looks a
returning cookie up by `sticky_id` alone; no backend carried one, so every
request was load-balanced as usual and the cookie was re-issued whenever the
backend changed. The cookie also exposed `<namespace>.<service>.<port>#<pod IP>:<port>`
to every client. Each backend of a sticky Service now carries a 16-hex-character
id, an HMAC of its backend id keyed by the Service UID: identical on every
replica and across restarts, unique among the backends of one Service port, and
opaque to a client, which never learns the UID. Pods joining or leaving leave
the other backends' ids alone, barring a truncated-HMAC collision (odds around
n²/2⁶⁵ per Service port), where the uniqueness rule can move one backend's id.

The first reconcile after the upgrade re-sends every backend of a sticky
Service once. Sōzu applies it in place (measured on 2.2.1 and 2.3.2), in the
main process and in each worker, keeping connections and retry state, so the
change needs no Sōzu restart of its own; a chart upgrade that ships it rolls the
gateway Pods anyway. The cookie follows more slowly: Sōzu issues it when it
selects a backend, and a request on a connection whose backend connection is
still open reuses that backend without selecting again, so such a client can
keep its old cookie until that connection closes (on Sōzu 2.2.x an HTTP/1
keep-alive client could also be re-sent it, a later response on the connection
repeating the earlier `Set-Cookie`; fixed in 2.3). The next request that
does select a backend load-balances an old cookie, which no longer matches
anything, and sets the new one. The id changes when the Service is deleted and
recreated, which re-pins its clients the same way. Two sticky Services on
different paths of one hostname share the single `SOZUBALANCEID` cookie
(`Path=/`): switching between them can overwrite a client's pin and trigger
fresh load balancing. Non-sticky Services are untouched.

---

## Sōzu's buffer pool is sized to its connection limit

Sōzu's config set `max_connections = 10_000` per worker but left `max_buffers`
at Sōzu's default of 1000, and every HTTP/1 connection or TCPRoute session
holds two buffers for as long as it is open, idle keep-alives included. A
worker therefore stopped near 500 connections: past that, a new connection was
accepted and closed at once while the Pod stayed Ready. Measured on 2.2.1 with
two workers: 1,000 idle keep-alive clients made every fresh request fail; at
the new default, 6,000 were held and fresh requests were still served.

The chart now renders `max_buffers` from **`sozu.maxBuffers`, default 20000**
(twice the connection limit), so for HTTP/1 and TCP traffic `max_connections`
is the limit that binds. HTTP/2 needs more: a connection holds one buffer plus
two per stream slot it has allocated, and a finished stream's slot is kept for
reuse, so a connection that once ran N concurrent streams can keep holding
1 + 2N. Raise `sozu.maxBuffers` if many clients speak HTTP/2.

**What it costs: memory under load.** A buffer is ~16 KiB, committed the first
time it is used and kept until the worker restarts, so the buffer pool can now
grow to `workerCount × maxBuffers × 16 KiB` — about 630 MiB with the defaults;
the previous buffer-pool capacity was about 32 MiB. That is the pool's budget,
not Sōzu's ceiling: TLS sessions and other connection state are allocated
outside it and need headroom on top. Idle memory is unchanged. If
`resources.sozu` carries a memory limit, size it against your real peak or
lower `sozu.maxBuffers`; otherwise a connection surge becomes an OOM kill.

Sōzu reads the value only at boot. The rendered config changes, so
`helm upgrade` rolls the gateway Pods; `--reuse-values` from an older release
gets the new default too.

`sozu.maxConnectionsPerIp` is new as well: the default for the per-(Service
port, client IP) cap that the `sozu.io/max-connections-per-ip` annotation
overrides.
It defaults to `0`, unlimited — Sōzu's own default — so nothing changes unless
you set it. An HTTP request over the cap is answered `429`, which Sōzu counts
per Service port: the default `/metrics` (proxy-wide series only) does not show
these rejections; the access logs do, and so does `metrics.perCluster: true`.
Neither the default nor the annotation reaches a UDPRoute: since the move to
Sōzu 2.3.2 the controller sends no cap on a UDP cluster, which 2.3 would apply
as a silent per-source flow cap (see [Sōzu 2.3.2](#sōzu-232)).

---

## `/metrics` exports proxy-wide Sōzu series only

A scrape used to ask every Sōzu worker for all of its per-cluster and
per-backend metrics, in one message per worker. On Sōzu 2.2.1 a worker whose
message exceeds `max_command_buffer_size` (1 638 400 bytes in the chart)
requeues it forever: it stops serving traffic and commands and spins a core,
while `/readyz`, the container probes and `reconcile_failures_total` all stay
green, until the Pod is restarted. It also logs an error on every requeue —
1.6 million lines in about 20 s on 2.2.1; on 2.3.2 and 2.3.6 tens of thousands
within a minute, counted in a log capped at 20 MB — which the chart's
`log_target = "stdout"` writes to the node's container logs. This is not new in
2.3, and Sōzu 2.3.2 and 2.3.6 still do all of this
([2.3.2](probes/metrics-no-clusters_sozu-2.3.2_2026-10-19.txt),
[2.3.6](probes/metrics-no-clusters_sozu-2.3.6_2026-11-23.txt); the upstream fix,
#1931, ships in Sōzu 2.3.7, see below), and the 2.3 message is
about 12% larger: 63 984 bytes at 80 clusters against 56 889 on 2.2.1,
same probe and buffers. The message grows
with every routed Service port that has received traffic. On a laptop, on
2.2.1, with the chart's
buffers, two workers and traffic on every cluster, the full query still
answered at 2 000 clusters and wedged both workers at 2 500 and at 3 000
([runs 3–5](probes/metrics-no-clusters_sozu-2.2.1_2026-09-23.txt)), which
puts each cluster's share at 650–820 bytes with the probe's short cluster
names. Take that as an order of magnitude, not a limit: longer
`namespace.service.port` names, backend detail and how traffic spreads over
the workers all move it, and no production gateway was measured. A routine
scrape could therefore take a large gateway down.
Filtering the query by cluster does not bound it either: at backend detail,
which `sozu top` switches on at runtime, one cluster grows with its backends.
Scrapes now ask for process-level metrics only
([measured](probes/metrics-no-clusters_sozu-2.2.1_2026-09-23.txt)).

**On Sōzu 2.3.7**, the image the chart now ships, a worker no longer wedges: it
logs one error, drops an answer larger than the buffer and keeps serving (read
in the 2.3.7 changelog and source, measured once on a local binary with the
2.3.6 record's settings, not recorded under [probes](probes/)). The per-cluster
scrape still breaks as the gateway grows, in two steps. First the merged answer
of every worker outgrows the buffer: the main process refuses to send it and
the scrape answers `503` (the refusal measured, the `503` read in the
controller). Then a worker's own answer does: the main process answers without
that worker and the scrape answers `200` without its series. Measured with
every worker past the limit, only the controller's own series and the main
process's configuration gauges remain, every Sōzu proxy and per-cluster series
missing, and nothing in `/metrics` flags it.

**What disappears by default** — every series labelled `cluster_id`. At Sōzu's
default detail level these families go entirely:

- `sozu_requests`, and the status counters of *routed* requests:
  `sozu_http_status_2xx`, `…_5xx`, per-code `sozu_http_status_<code>`,
  `sozu_http_<code>_errors` (502, 503, 504, …);
- `sozu_backend_response_time`, `sozu_backend_connection_time` (and their
  `_histogram`), `sozu_backend_connections_error`,
  `sozu_connections_per_backend`;
- `sozu_cluster_available_backends`, `sozu_cluster_total_backends`;
- `sozu_frontend_matching_time` (and `_histogram`).

`sozu_bytes_in`/`_out`, `sozu_request_time`, `sozu_service_time` (and their
`_histogram`) and `sozu_access_logs_count` keep their unlabelled proxy series
and lose the per-cluster ones. What stays: the proxy series (connections,
`sozu_http_requests`, buffers, event loop, and the 404s Sōzu answers itself as
`sozu_http_status_404`), the `process="main"` configuration gauges, and every
`sozu_gw_controller_*` signal. **An alert or dashboard built on the removed
series now reads "no data", not zero** — a 5xx-rate alert on
`sozu_http_status_5xx` goes silent. A side effect: the endpoint no longer
lists every tenant's `namespace.service.port`.

**To opt back in**, knowing the risk above, set `metrics.perCluster: true`
(`--metrics-per-cluster`, `SOZU_GW_METRICS_PER_CLUSTER=true`). There is no
safe Service count to aim for: the figures above only say that hundreds of
Services are far from the edge and a few thousand are at it. If you enable it
on a gateway that routes more than a few hundred, split the Services across
Gateway instances rather than tuning against a number.

---

## Routes are arbitrated on the key Sōzu stores them under

Sōzu 2.2.1 stores an HTTP(S) route under the unescaped string
`{address};{hostname};{rule}[;{method}]`, so a regex path containing `;` can
spell another route's method: an HTTPRoute `RegularExpression` `/x;GET` with no
method and a `/x` match restricted to `GET` on the same host are two routes to
the gateway but one to Sōzu. Such a pair used to reach the translator
unarbitrated and fail **every** reconcile of the shared instance — no route,
endpoint or certificate change applied for any tenant — until one of the two
was deleted. The collision identity is now that exact string: the oldest
claimant wins, as for any `RouteCollision`, and the loser is reported
(`Accepted: False`, reason `RouteCollision`, plus a Warning Event). Two
matches of **one** route that only share the key are reported the same way,
since the second is not served.

Nothing to do unless such a pair exists; on upgrade the stuck instance
converges and the loser shows up in its status. A regex that needs a literal
`;` without clashing can write it `[;]` or `\x3B`. The IR and shadow format
are unchanged.

---

## Hostnames Sōzu cannot parse are refused per object

Kubernetes checks a hostname against the RFC 1123 label grammar only; Sōzu also
runs it through IDNA (UTS #46) and rejects the frontend when that fails. An
apiserver-valid name such as `xn--a.example.com`, or a digit-led label in a
domain with a right-to-left label (`0.xn--4gbrim.example.com`), therefore used
to fail **every** reconcile, which prevented the shared instance from
converging, and a new or restarted Pod never became Ready, until the object
was deleted.

Such a name is now refused in the controller, with a Warning Event
`InvalidHostname` on the object that carries it, and only the frontends that
would carry it are skipped. On an Ingress, the rule with that `host` is
skipped. On an HTTPRoute, the hostname is dropped and the route stays
`Accepted`, as with an uncompilable regex. A Gateway listener whose own
`hostname` cannot be parsed is `Accepted: False` / `UnsupportedValue`, and
routes attach to it no more than to any other refused listener. One subtlety
follows Sōzu exactly: in a right-to-left domain the `*` label itself fails, so a
`*.xn--4gbrim.example.com` listener keeps serving the names beneath it, and
only a frontend carrying the wildcard is refused.

Nothing to do on upgrade. These names never served traffic; fix them to a
valid A-label (for example, `xn--bcher-kva.example.com` for `bücher`).
Certificate names are not affected: Sōzu loads them without IDNA processing.

---

## Path rules are written for Sōzu 2.3's anchored router as well as 2.2.1

Sōzu 2.2.1 matches a `Regex` path rule unanchored; 2.3.0 and later wrap every
such rule in `\A(?:…)\z` (upstream 47eb07c, marked BREAKING), so a rule must
span the whole request target, query string included. (Written when that was
still unreleased; the anchoring is in effect since the
[move to 2.3.2](#sōzu-232).) The rules a
`Prefix` and an `Exact` path compile to were written for the first behaviour
only — `^/foo(/|\?|$)` stops at the boundary — and would have matched neither
`/foo/bar` nor `/v1?x=1` on the new router: a data-plane bump would have turned
most routes into 404s. They are now **full-span**, `^/foo(?:[/?](?-u:.*))?$` and
`^/v1(?:\?(?-u:.*))?$`, which mean the same thing under both routers; the tail
is raw bytes (`-u`) so a target holding a byte that is not valid UTF-8 is not
narrower than before (defensive on 2.3.7, which routes no such target; kawa's
tolerant HTTP/1 parser, which admits such bytes, is Sōzu's opt-in
`tolerant-http1-parser` build feature, off in the stock image). Routing on
2.2.1 is unchanged for every request one rule decides. Where a user regex
overlaps a `Prefix` or `Exact` on the same host — both match `/foo` — 2.2.1
applies whichever rule was added last, the add order follows the rule text, and
the text changed, so such a pair can swap winners. That precedence was never
defined here; a configuration that leans on it should give one of the two a
path the other does not match.

**Roll the gateway Pods after upgrading**, for the reason the `Exact` entry
below gives: the persisted state holds the Kubernetes path, not the compiled
rule, so an unchanged route produces no migration request and keeps its old
spelling in Sōzu. That spelling still routes on 2.2.1 — but a later removal
is issued in the new spelling, finds nothing, and is tolerated as already
gone, leaving the old rule serving. A fresh Sōzu starts clean.

**User regexes are handed to Sōzu verbatim and change meaning with it.** An
`ImplementationSpecific` path or an HTTPRoute `RegularExpression` match written
for 2.2.1 as `/api` (substring) or `\.js$` (suffix) stops matching on 2.3.
Full-span patterns — `^/api(?:[/?](?-u:.*))?$`,
`^(?-u:.*)\.js(?:\?(?-u:.*))?$` — behave identically on both; `(?-u:.*)` rather
than `.*` so a remainder that is not valid UTF-8 reads the same both ways too.
An Ingress path must start with `/`; a regex still anchors its start behind a
slash matched zero times, `/{0}^/api…`, which the apiserver accepts. See
[features.md](features.md).

One consequence of the new spelling: a user regex that spelled the *previous*
internal form of an `Exact` or `Prefix` rule (`^/foo(?:\?|$)`, `^/foo(/|\?|$)`)
was one Sōzu route with that path and arbitrated as a `RouteCollision`; it is
now a second, overlapping route, and which one answers `/foo` is Sōzu's rule
order rather than the collision policy. Rewrite it as the plain `Exact` or
`Prefix` path it meant.

Inferred certificate names (a Gateway listener without `hostname`) are now
stored **lowercase**, as rustls presents the SNI: a SAN spelled
`MiXeD.Example.COM` was previously programmed verbatim and selected by no
handshake on 2.2.1 (Sōzu 2.3.0 lowercases names at load the same way, 704b60d;
the controller keeps doing it so the main process's record is lowercase too).
The name set of such a certificate changes, so its `ReplaceCertificate` is
emitted on the first reconcile after the upgrade — a same-fingerprint replace,
which 2.2.1's worker ignores, so on 2.2.1 the mapping takes effect on the Pod
roll above; 2.3.2 applies it in place.

---

## `pathType: Exact` is an anchored regex, no longer Sōzu's `Equals`

Measured on Sōzu 2.2.1: an `Equals` rule is compared against the request
target with its query string, so `/get?x=1` did not match an `Exact /get`
route (404); and the worker's rule equality has no `Equals` arm, so a
`RemoveHttpFrontend` for such a route was acknowledged while the rule kept
matching — a deleted `Exact` route stayed reachable. `Exact` now compiles to
a whole-path regex (`^<escaped path>(?:\?(?-u:.*))?$` since the entry above),
which has neither defect. The trailing slash is
kept literal (Exact means exact). Because the rule is now a regex, an `Exact`
path long enough to exceed the regex engine's compiled-size limit (a few
hundred kilobytes, which Kubernetes does not bound) is refused and reported
(`InvalidPathRegex`) rather than forwarded — the same guard a non-root `Prefix`
gets, since it always compiled to a regex.

**Roll the gateway Pods after upgrading.** The diff renders both sides through
the new mapping, so an unchanged `Exact` route produces no migration request,
and the `Equals` rules already loaded in 2.2.x workers cannot be removed by any
request anyway; only a fresh Sōzu starts clean. (This is 2.2.x history: Sōzu
2.3.0 can remove an `Equals` rule, 795b95d, but still compares it against the
query-bearing target, so `Exact` stays a regex, and the move to 2.3.2 restarts
Sōzu regardless.) An `ImplementationSpecific`
regex that spells the same anchored pattern as an `Exact` or `Prefix` path on
the same host is now reported as a `RouteCollision` instead of being silently
dropped by the translator. The winner is decided exactly as for any route-key
clash — for two Ingresses, the existing lexicographic cluster-id order; for
HTTPRoutes, oldest `creationTimestamp` then name — this change only makes the
two spellings recognise each other as the same Sōzu route.

---

## Invalid keys and regex paths are reported, not applied

Two tenant inputs used to reach Sōzu unchecked and were measured to fail every
reconcile of the shared instance until the offending object was removed — a
new route created during the freeze stayed 404: a `tls.key` whose PEM body is
not a private key, and a regex path (Ingress `pathType: ImplementationSpecific`,
HTTPRoute `type: RegularExpression`) that Sōzu cannot compile.

Both are now refused in the builder and reported on the object that carries
them — `InvalidCertificate` (Ingress Event, listener `ResolvedRefs: False` with
`InvalidCertificateRef`) and `InvalidPathRegex` (a Warning Event on the owning
object). A rejected certificate programs nothing for that Secret; an
uncompilable regex match is dropped like an unsupported header/query match, so
the rule's other matches, the route's other rules and every other object still
program, and the route stays `Accepted`.

Two inputs that used to load now stop: a `tls.key` that is a valid key but does
not belong to `tls.crt` (Sōzu 2.2.x never checked the pair, and every handshake
for those names failed; 2.3.2 refuses it, see [Sōzu 2.3.2](#sōzu-232)), and an
HTTPRoute rule with an uncompilable regex match,
which is skipped whole — its other matches included — rather than half-applied.
Check `kubectl get events` and route status after upgrading for either reason.
## The watch bound is the controller's default, not only the chart's

`--watch-timeout-secs` (`SOZU_GW_WATCH_TIMEOUT_SECS`) now defaults to `60` in
the binary; `controller.watchTimeoutSecs: 60` in the chart merely mirrors it.
Until now the binary defaulted to `0` and the chart rendered the env var only
for a truthy value, so any release whose values predate the key — every
`helm upgrade --reuse-values` from such a release, which was the documented
upgrade command — silently ran unbounded, with the
[14.7–19.7% loss measured on Sōzu 2.2.1](#watch-blindness-is-bounded-by-default)
that the setting exists to prevent. An install that never set the key now gets the
bound on its next image roll, with no values change.

**`0` still opts out.** It keeps kube-rs's own default of 290 s, in both the
routing controller and the provisioner (which used to read `0` as `60`). The
chart renders the env var whenever the key is *set*, zero included, so
`controller.watchTimeoutSecs: 0` reaches the container; only an absent key
leaves the binary's default in force.

**`295` and above are refused at startup.** kube-rs rejects a watch
`timeoutSeconds` of 295 or more on every watch *start* — after the initial
LIST has already filled the cache — and the controller's watch loop only
warned about it, so such a value did not crash: every cache froze on its LIST
snapshot behind a green `/readyz`, the exact blindness the flag bounds. The
controller now exits with an error naming the limit instead.
## Teardown failures are no longer all tolerated

The agent used to skip *any* `Failure` on a `Remove*`/`DeactivateListener`,
so a removal Sōzu refused for a real reason — a request it could not
interpret, a worker that could not act — still advanced the shadow over an
object Sōzu kept serving. Only the "no longer held" answers are skipped now
(`Did not find`, `did not bring any change`, `found no listener`, `the
listener is not activated`, `no TCP|UDP listener to remove`, `Could not
remove route`), checked per worker so one worker's benign answer cannot hide
another's failure — and an aggregate in which every worker says `OK` is a
worker timeout, not an absent object, so it fails too. Any other teardown failure fails the reconcile, which is
then retried from the unchanged shadow.

Two related changes in the same release: a command-socket connection is
dropped after *every* channel error, including one on the reconnect-and-retry
(the protocol has no request ids, so a late reply on a kept connection would
be read as the next request's ack), and a batch the controller has given up
on stops between two requests instead of landing its remainder on the socket.
The agent's per-read deadline is 20 s (was 30 s) so that a request's usual
worst case stays under the controller's 60 s apply deadline and the real
error is what gets logged.
## The persisted shadow carries Sōzu's restart generation

`/run/sozu/shadow.json` is now `{"generation": …, "ir": …}` — the last-applied
IR together with the command-socket identity and worker PIDs of the Sōzu it
was applied to. At startup the file is resumed only when the Sōzu found
answers with the same socket identity; a Sōzu that restarted while the
controller was down is otherwise indistinguishable from one that kept its
state, because with the static HTTP/HTTPS listeners a fresh Sōzu already dumps
four records to `save_state` — the previous emptiness probe could never say
"empty". A file in the old bare-`Ir` format carries no such proof and is
ignored. On a controller-only restart that discards a legacy file, the new
empty baseline can only emit *adds*, so anything deleted from Kubernetes while
the old controller was down stays in Sōzu until an unrelated change re-diffs
it. **Roll the gateway Pods (both containers) when upgrading onto this format**,
so Sōzu starts empty and the first apply is authoritative; a controller-only
restart is safe on every later start, once a file in the new format exists.

Two behaviours changed with it. The shadow advances and is persisted the
moment the socket apply succeeds, before the status and Event calls that
follow: a failing apiserver could otherwise leave Sōzu ahead of the baseline
and every later pass re-emitting the same delta (each frontend answered
`Exists`, then removed and re-added — a routing gap per route). And a worker
that restarts on the same socket no longer resets the shadow: the main
process re-feeds its state to the new worker, and a reset diffs `empty →
desired`, which emits only adds — an object that left the desired state in
between would never be removed. On a reset the Pod also leaves the Service
(`/readyz` drops) until the re-apply succeeds, so a Sōzu that came back with
only its static listeners does not keep taking traffic it would answer 404/503. A new liveness
tick (`--sozu-probe-secs` / `controller.sozuProbeSecs`, default 2 s, `0` disables) runs the
generation check on a timer so an idle cluster notices a restart in ~2 s rather than at the next
resync; it does one `Status` round-trip and reconciles only when it finds a change —
or when a previous reconcile failed and its work is still pending: a transient
socket error during an apply is then retried on the next tick that reaches Sōzu,
rather than waiting for an unrelated Kubernetes event (which, with the resync
disabled, might never come).

---

## Automatic Gateway instances

Enable automatic provisioning once for the Helm release:

```yaml
gatewayProvisioning:
  enabled: true
  # Optional: otherwise inherit replicaCount and Service settings.
  replicaCount: 2
  service:
    type: LoadBalancer
```

Every Gateway whose GatewayClass names this controller then gets a dedicated
controller + Sōzu Deployment, Service and ConfigMap in the release namespace.
Enabled disruption budgets and metrics resources are provisioned with it. Adding
a Gateway requires no Helm change. The original Deployment and Service continue
serving Ingress; they remain the only writers of Ingress, GatewayClass and
ListenerSet status.
There is no list of Gateway names. The earlier, unreleased `gatewayInstances`
setting is rejected so it cannot silently stop isolating configured Gateways.
The Gateway API CRDs must already be installed. Remove any manually scoped
Gateway deployments before enabling provisioning to avoid duplicate workers for
the same Gateway. Creating a Gateway on this class allocates workloads and,
with the default Service type, a LoadBalancer in the release namespace; grant
Gateway creation rights with that infrastructure cost in mind.

Provisioning is disabled by default to preserve existing addresses and routing
on upgrade. Enabling it moves all owned Gateways to new Services; disabling it
moves their routes back to the shared instance. Neither migration is atomic.
Allow for LoadBalancer provisioning, watch `Programmed` and update DNS or clients
before relying on the new addresses. Private `ClusterIP` Services publish their
internal addresses. Pending LoadBalancers never publish their ClusterIP as an
external address. NodePort address publication is not implemented.

The provisioner runs separately with one replica and a `Recreate` update strategy.
Its write permissions cover infrastructure only in the release namespace;
workers retain their existing routing permissions and cannot create workloads.
Each worker still keeps its own Kubernetes caches and programs its co-located
Sōzu through the local command socket. This change automates infrastructure; a
shared routing controller and remote configuration transport are separate work.

Instances inherit images, resources, exposure, scheduling, `minReadySeconds`,
drain, TLS hardening, timeouts and metrics settings from the release.
`gatewayProvisioning.replicaCount` and `gatewayProvisioning.service` override
the generated instances only. An explicit Service field replaces that field,
including maps: `annotations: {}` clears inherited annotations. Listener ports
still use the chart's `exposure` table; automatic provisioning does not add
support for arbitrary HTTP binds.

Names and ownership distinguish the installation UID and Gateway UID. Recreating
a Gateway under the same namespace/name creates a new instance; an old worker
cannot claim the replacement. The provisioner reconciles on Gateway/Class changes
and checks infrastructure drift every `controller.resyncSecs` (60 by default;
0 disables periodic checks). Failed operations retry after five seconds. It
checks current API identity before updating or removing resources and refuses
to adopt a foreign object with a colliding name.
Gateway deletion or loss of class ownership removes that Gateway's generated
resources. The Helm-managed template ConfigMap owns them within the release
namespace, so uninstalling the release also triggers Kubernetes garbage
collection. An absent provisioner delays Gateway cleanup until it returns.
Recreating the template ConfigMap, including a `fullnameOverride` change,
changes the installation UID: its old instances are collected and replacements
receive new names and addresses. Preserve that ConfigMap's identity during
ordinary upgrades.
Edit the template through Helm. Direct ConfigMap edits leave the running
provisioner NotReady until a Helm upgrade or a restart of the provisioner
Deployment reloads the template; it does not reload mounted changes in place.

Each Pod has its own command socket and persisted shadow. Route status updates
preserve the full parent references and entries from other instances. Service
addresses are published only by the worker that owns the corresponding Gateway.
The shadow format is unchanged. Existing NetworkPolicies and monitors selecting
only the default Deployment's labels need selectors for generated Pods too;
`sozu.io/installation-uid` and `sozu.io/gateway-uid` identify those instances.

---

## Gateway certificate name inference

HTTPS listeners sharing a certificate now retain the DNS names inferred by a
listener without `hostname`, alongside the explicit names of other listeners.
Invalid or empty inferred names reject only the listener requesting inference.

On Sōzu 2.2.1, roll the gateway Pods when adopting this change so Sōzu loads
the corrected name set. Restarting only the controller cannot repair the names
of an already loaded certificate there: 2.2.1 acknowledges replacement of the
same fingerprint without updating its SNI names. The same held for adding or
removing a hostname-less listener, or changing explicit listener hostnames,
while retaining the same certificate.

Sōzu 2.3.2 applies such a same-fingerprint `ReplaceCertificate` in place
([#81](https://github.com/CleverCloud/sozu-gateway/issues/81), fixed upstream
in 0bc160b7), and the controller already sends it, so since the
[move to 2.3.2](#sōzu-232) none of these changes needs a Pod roll. Rotation to a
certificate with a different fingerprint was never affected.

---

## HTTPRoute collision precedence

For HTTPRoute rules that emit frontends with the same protocol, listener,
hostname, path kind/value and method, the oldest route wins, then the first
alphabetical `namespace/name` on a timestamp tie. For these identical matches
within one route, the first rule wins without rejecting that route for its
own overlap. Backend names and redirects do not influence which HTTPRoute
wins. Prefixes such as `/api` and `/api/` share one collision key, as their
trailing slash is insignificant; exact paths retain that distinction.

A previously colliding route may therefore change backend at the first
reconcile. **Ingress candidates now use the same policy** — oldest
`creationTimestamp`, then `namespace/name` — instead of the old lexicographic
cluster-id order, and it applies uniformly across Ingress and HTTPRoute. This
closes a cross-namespace host takeover: a tenant could previously win another
namespace's `host+path` just by having a backend whose cluster id
(`{namespace}.{service}.{port}`) sorted earlier. The winner is now whoever
claimed the route first. Two consequences on upgrade: an install relying on
the old cluster-id order may see a different Ingress win a contested
`host+path` (the loser is reported with `RouteCollision`), and the winner no
longer depends on the backend Service's namespace.

Rules skipped because of unsupported or unresolved configuration do not reserve
a route key. Collisions between different objects still report the final winner
on the losing object's own parent or Ingress result; prefix paths in those
reports use their canonical spelling. The IR and persisted shadow format are
unchanged.

This correction selects between frontends sharing one key. Matching precedence
between different keys and the translator's incremental update strategy remain
unchanged. Native path precedence and route update limitations are tracked in
[#80](https://github.com/CleverCloud/sozu-gateway/issues/80).

---

## UDP client identity

UDP routes now use both the client IP and source port as the Sōzu flow key.
Clients behind the same IP can use separate sockets without receiving another
socket's replies. Backend selection remains stable for the lifetime of each flow;
a new source port starts a separate flow.

Roll out the complete gateway Pods when upgrading. A controller-only restart
with an unchanged persisted IR does not replace an already installed cluster's
UDP settings. A Pod rollout recreates the UDP listeners and drops existing flows.
The persisted IR format is unchanged.

---

## Gateways with infrastructure parameters

A Gateway that sets `spec.infrastructure.parametersRef` is now rejected with
`Accepted: False` / `InvalidParameters`. No parameter kinds are supported by this
controller. Earlier versions silently ignored the reference and served its routes
without applying the requested configuration.

The rejected Gateway contributes no routes or certificates to Sōzu, and its
listeners report `Programmed: False` with no attached routes. Other Gateways
continue to be configured. Omit `parametersRef` only when the deployment's
existing controller and chart configuration is the configuration you intend.

---

## Sōzu 2.2.1

The chart now defaults to `clevercloud/sozu:2.2.1` (was `2.2.0`). The controller's
`sozu-command-lib` was already pinned to `2.2.1` and stays there. The protobuf
schema, channel framing and routing diff are unchanged between these versions;
no controller configuration or persisted-shadow migration is needed.

[Upstream 2.2.1](https://github.com/sozu-proxy/sozu/releases/tag/2.2.1) fixes
frontend validation and command failure handling, and redacts sensitive debug
and error output. Existing header and rewrite limitations are unchanged.

Changing the image rolls the gateway Pods. Keep at least two replicas during
the rollout. If your values pin `image.sozu.tag`, or you use `--reuse-values`,
set `--set image.sozu.tag=2.2.1` to adopt the new image.

See the [upgrade validation](E2E-RESULTS.md#sozu-221-upgrade-validation-2026-09-10)
for the measured results and coverage limits.

---

## The data plane defaults to two replicas

`replicaCount` was `3`. It is now `2`. Nothing else changes: the same hard
hostname spread, the same `maxUnavailable: 1` budget.

Three was chosen so that losing a Pod never empties the Service. Two does that
already, and the difference was measured rather than assumed. Forcing the loss of
one gateway Pod — which is what a rolling node replacement does, one worker at a
time — cost a single replica **4.8%** and **8.0%** of fresh connections in two
trials, and cost two and three replicas **nothing**, on the same cluster with the
same probes. The third replica earned its keep only when a *second* loss
overlapped the first: two Pods destroyed at once cost the two-replica deployment
3.2% while the three-replica one stayed clean.

So the third replica buys tolerance of a concurrent second failure, not
protection against ordinary maintenance. It is worth keeping if you want that
margin, and worth its capacity to say so:

```yaml
replicaCount: 3
```

Two replicas are also the safer default on small clusters, where the hard
hostname spread has fewer domains to work with.

**Nothing needs doing on upgrade** unless you set `replicaCount` yourself, in
which case your value still wins. A release that adopts the new default rolls one
Pod out; the budget and the drain keep that gap-free.

---

## Sōzu is drained on shutdown, and the grace period grows to 40s

The data-plane container gets a `preStop` hook and
`terminationGracePeriodSeconds: 40` (was Kubernetes' default 30).

Sōzu 2.2.x registers no signal handler, and a signal with no handler is
discarded when it reaches PID 1 of a container — so SIGTERM did nothing and
every Pod deletion sat out the full grace period before being SIGKILLed, losing
the response to whatever was in flight. Measured on a three-node cluster, on
2.2.x: **31–32s to delete a gateway Pod before, 6–7s after**, the difference
being the 5s delay plus about a second of draining. Sōzu 2.3.0 soft-stops on
SIGTERM; the hook is still what delays the stop until the Pod has left the
endpoints, see [Sōzu 2.3.2](#sōzu-232).

**The first upgrade is not drained.** The outgoing Pod is the old spec, so it
still waits out its own grace period; only Pods created from this chart onwards
drain.

**`--reuse-values` needs care.** Helm replays the previous release's values over
the new chart and does not pick up keys the chart has since added. The chart
defaults `sozu.drain` internally so this no longer fails, but
`--reset-then-reuse-values` is the flag that actually gives you the new defaults.

**Sizing under `externalTrafficPolicy: Local`** — the chart's default. The 5s
delay covers kube-proxy and the CNI, not an external load balancer, which stops
sending only once its own health check fails (often 10–30s). Before this change
Sōzu kept accepting for the whole 30s grace and covered that window by accident;
now the listener closes at 5s and connections arriving after that are refused.
If you depend on an external LB, raise `sozu.drain.delaySeconds` to at least its
depool time, and `minReadySeconds` (0 by default) to at least the time it takes
to admit a node, so that a rollout does not outrun it.

**What is drained** is HTTP/1 exchanges in progress, for the whole budget.
HTTP/2 streams are force-closed 5 s into the soft stop (Sōzu's default
`h2_graceful_shutdown_deadline_seconds`, which the chart does not set; measured
on 2.2.1 and 2.3.2). TCPRoute and UDPRoute sessions, WebSockets, TLS handshakes
in progress and idle keep-alives are cut once the delay elapses.

Set `sozu.drain.enabled: false` to opt out entirely; the grace period then
returns to Kubernetes' default too. On 2.3 the kubelet's SIGTERM then
soft-stops Sōzu at once, without the delay: the listeners close at SIGTERM, so
connections arriving while the endpoint removal propagates are refused, and
in-flight HTTP/1 exchanges still drain.

## Prometheus metrics are served by default

`metrics.enabled` now defaults to `true`. A `helm upgrade` with unchanged values
therefore adds a `ClusterIP` Service, opens a container port, and rolls the Pod.

**What it exposes.** The endpoint has no authentication and no NetworkPolicy, and
the series carry `cluster_id` as `namespace.service.port` — so any Pod that can
reach the Service can enumerate the routed Services of every tenant. Backend Pod
IPs are not exposed at Sōzu's default detail level. (Since
[the entry above](#metrics-exports-proxy-wide-sōzu-series-only), the `cluster_id`
series and the per-Service counters below exist only with
`metrics.perCluster: true`.) On a shared cluster, put a NetworkPolicy in front
of it or turn it off:

```yaml
metrics:
  enabled: false
```

**What it costs.** A scrape is a `QueryMetrics` on the same command socket that
carries routing applies, and that socket is served by a single worker in order.
A slow scrape can therefore delay — and in the worst case fail — a reconcile.
Two known limits, neither of which the chart can fix on its own:

- the scraper stops waiting after 10s and returns `503`, but the query it started
  keeps the socket busy for longer than that;
- an `AggregatedMetrics` payload larger than `max_command_buffer_size`
  (1 638 400 bytes) is rejected by Sōzu, which closes the connection instead of
  answering. Large clusters will see scrapes fail deterministically. (Worse,
  through Sōzu 2.3.6 a single worker's share over that limit wedged the worker;
  on 2.3.7 the worker drops it and the scrape silently lacks that worker's
  series — see [the entry above](#metrics-exports-proxy-wide-sōzu-series-only),
  which made the per-cluster query opt-in.)

**What it is good for.** The controller's own signals — the
last-successful-reconcile timestamp above all — plus Sōzu's request counters and
status codes. Note what it was *not* good for on Sōzu 2.2.x:
`cluster.available_backends` against `cluster.total_backends` only moves when
Sōzu's passive circuit breaker trips, and 2.2.x arms it only on a *refused*
connection, so a backend that has gone silent is still counted available. From
2.3.0 an HTTP connect timeout counts as a failure too, and repeated timeouts
mark a silent backend down. Behind a TCPRoute that holds only from 2.3.7, the
chart's image, which charges a TCP connect timeout to the backend the same way
(read in the upstream changelog, measured once on a local binary, not recorded
under [probes](probes/)); through 2.3.6 a silent TCPRoute backend was never
marked down.
## The backend connect timeout drops to 2 seconds

The chart used to set no timeouts, so Sōzu's own applied — including **3 seconds
to connect to a backend**. It now renders `connect_timeout = 2`.

A `helm upgrade` picks this up like any other config change — unless you
upgrade with `--reuse-values`, which replays the previous release's values in
place of the new chart's and so never sees a key the chart has since added
(`sozu.timeouts.connect` included); use `--reset-then-reuse-values`, as
[above](#sōzu-is-drained-on-shutdown-and-the-grace-period-grows-to-40s).
**On Sōzu 2.2.x, a backend that legitimately takes longer than 2 seconds to
accept a connection — a cold runtime, a saturated accept queue — starts being
answered `504` where it previously waited.**

The change is there so that a backend which has gone *silent* fails inside the
proxy, where it is answered and logged, instead of consuming the caller's
entire budget and being recorded on the client as an unexplained hang. On 2.2.x
it buys attribution, not recovery: a connect that times out is logged as
`backend_timeout`, counted in `http.status.504`, and gets no retry and no
failover.

From Sōzu 2.3.0 it buys recovery too, on the HTTP and HTTPS listeners: a
connect that times out is a failed connect, the backend enters back-off, and
the request moves to a backend it has not tried; `503` answers a request whose
every attempt failed. The 2 seconds are now what each attempt waits before
failing over, what each back-off re-trial of a dead backend costs, and what
re-pins a sticky client — see [Sōzu 2.3.2](#sōzu-232). The reason for 2 rather
than 1 is unchanged: Linux retransmits a lost SYN at 1 s.

If it cuts off a backend that was merely slow, raise it:

```yaml
sozu:
  timeouts:
    connect: 5   # or null, to return to Sōzu's own default of 3
```

This reaches the HTTP and HTTPS listeners only. Layer-4 listeners are created by
the controller over the command socket and keep their own fixed budgets, so a
TCPRoute or UDPRoute is unaffected either way — and on 2.3.2 too, a TCPRoute
connect that times out still closes the session with no failover.

---

## The data plane moved from one replica to three, one per node

`replicaCount` was `1`. It is now `3`, spread hard across nodes
(`kubernetes.io/hostname`, `maxSkew: 1`, `whenUnsatisfiable: DoNotSchedule`), and
a PodDisruptionBudget with `maxUnavailable: 1` is rendered alongside — it appears
only above one replica, since over a single Pod a budget can only block every
disruption or permit every one of them.

A single replica has no one to fail over to: while its Pod is rescheduled the
Service holds no endpoint at all, so callers get a connection error rather than a
slower answer. A cluster upgrade triggers exactly that, by design, because the
platform drains and replaces every worker in turn.

Spreading hard rather than preferring is what makes that hold: a preference
measurably does not — a soft constraint put two replicas on one node and left
another empty on every rollout of a three-node cluster, and nothing moves a
running Pod afterwards.

**An earlier version of this note claimed that with fewer nodes than replicas the
surplus Pods stay `Pending` and `helm upgrade --wait` never completes. That is
wrong.** `maxSkew: 1` permits an uneven-by-one distribution; it does not demand a
node per Pod. Tested directly: five replicas on a four-node cluster all reached
`Running`, spread 2,1,1,1. A Pod that does stay `Pending` under this constraint is
short of a node for another reason — taints, resources — not short of skew.

Lowering the count on a smaller cluster is still reasonable, for capacity rather
than for schedulability:

```yaml
replicaCount: 2
```

or keep the count and relax the placement, accepting that replicas may share a
node — which is the wrong shape behind `externalTrafficPolicy: Local`, where a
Pod on every node is what matters rather than a count of Pods:

```yaml
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
```

Both defaults rely on `matchLabelKeys`, honoured from Kubernetes 1.27 and a hard
rejection under strict field validation before it, so the chart now declares
`kubeVersion: ">=1.27.0-0"` rather than leaving that to be discovered.

This buys survival of a Pod or a node going away. It does **not** make a cluster
upgrade lossless on its own — see the reconcile-loop limitation in
[CLAUDE.md](../CLAUDE.md): a controller whose watches stop delivering keeps
serving the routes it last saw, and every replica is then equally stale.

---

## Watch blindness is bounded by default

`controller.watchTimeoutSecs` now defaults to `60`, where the controller
previously inherited kube-rs's own bound. A `helm upgrade` with unchanged values
therefore rolls the Pod and changes how the controller talks to the apiserver.

**What it fixes.** A control plane replaced underneath the controller does not
close the connections its watches ride on: nothing errors, no event arrives, and
the reflectors stop advancing while every reconcile keeps *succeeding* against a
frozen cache. Sōzu then serves routes for backends that moved minutes ago, with
`reconcile_failures_total` at `0` and `/readyz` green. Measured across two
upgrades of a managed cluster, with Sōzu 2.2.1, **17.1% and 14.7% of fresh HTTP
requests through the gateway failed** for the duration of node replacement —
every one an HTTP `504` from Sōzu against a withdrawn backend, while bare TCP,
DNS and the application's own Service stayed clean. With this setting the same
two upgrades measured `0.000%`. Sōzu 2.3 fails a timed-out connect over to
another backend, so the same blindness is expected to show there as failover
latency bursts and `503`s rather than these `504`s; that is not measured, and
the setting stays required either way.

**What it costs.** One watch reconnect per watch per minute. The watcher resumes
from the stored `resourceVersion` rather than re-listing, so a quiet cluster pays
one request per watched kind per minute and nothing else. Set it back to `0` to
restore the previous behaviour:

```yaml
controller:
  watchTimeoutSecs: 0
```

**What the number means.** `60` is `timeoutSeconds` on every watch, which is also
what kube-rs derives its client-side idle timeout from. Both are nominal: cutting
controllers off from the apiserver and timing each to its first logged watch
error gave **336–364s at the default and 117–132s at 60**. Idle expiry logs only
at `DEBUG`, so those figures include the failed reconnect that follows it, and
why they exceed their nominal bound is not established — only that they do. Size
any staleness alert on the measured figures.

**What it does not fix.** This bounds a controller going blind to the
*apiserver* (a stale watch): `/readyz` still stays green in that case — the Pod
serves the last-known routes correctly, it just stops learning — and no
`sozu_gw_controller_*` series moves while it is blind. The setting bounds how
long that lasts; it does not make it visible. (A Sōzu *data-plane* restart is a
different case and now drops `/readyz` until the re-apply, see the shadow entry
above.)

**A restart is not a substitute.** v0.3.0 suggested rolling the gateway once the
control plane had been replaced. That was measured on the next upgrade and does
not work: an arm whose three controllers were restarted on the provider's
control-plane step — confirmed restarted, one Pod at a time — still lost
**16.53%**, indistinguishable from the untreated control, because the fresh
watches attach to an apiserver that is itself about to be withdrawn. Restarting
is only safe once the *new* apiserver is serving, which the provider's step event
does not tell you.

## Downgrading the controller

Upgrades need nothing special. **Downgrades do**, and this is the procedure.

The controller persists its last-applied state to `/run/sozu/shadow.json` as
`{generation, ir}`, where `ir` is a bare `Ir` with no version field. Forward
compatibility is covered — every field
added since is `#[serde(default)]`, and a frozen fixture test
(`crates/controller/tests/fixtures/shadow-v0.2.json`) keeps it that way, so a
new controller reads an old file.

Backwards is the hard direction, and it cannot be fixed by defaulting: an older
build has no variant for an enum value a newer one wrote. `RedirectStatus`
gained `PermanentRedirect`, so a shadow holding it is unreadable to anything
older. serde fails the **whole** parse, not the field, and
[`shadow.rs`](../crates/controller/src/shadow.rs) then starts from an empty
`Ir`.

That is not a crash, which is the problem: diffing from empty produces only
*adds*. Clusters and backends upsert, duplicate frontends are repaired — but
anything in Sōzu that the desired state no longer wants is never removed,
because nothing in the diff asks for it. You get **orphaned routes serving
traffic nobody declared**, and the only trace is one line:

```
WARN persisted shadow is unreadable; will re-apply
```

### The procedure

**Restart the Sōzu container as part of the downgrade.** That is the operative
step: an empty Sōzu makes the controller ignore the persisted shadow outright
(it probes `save_state` first) and re-apply the full desired state against a
clean data plane, so there is nothing left to orphan.

```sh
# roll the whole Pod — both containers share the socket and the volume anyway
kubectl -n sozu-system rollout restart deploy/sozu-gateway
```

Delete `/run/sozu/shadow.json` too if the volume outlives the Pod. It is not
what fixes the orphans, but it stops the next start from parsing a file it
cannot read and logging a warning that no longer means anything.

**Do not** downgrade the controller alone and leave Sōzu running. That is
exactly the case where the shadow is unreadable *and* the data plane is
non-empty, which is the orphan path above.

---

## The `tcp/udp-services` ConfigMaps are removed

**What went away**

| Removed | Replacement |
| ------- | ----------- |
| Helm `l4.tcpServices` / `l4.udpServices` | a `TCPRoute` / `UDPRoute` |
| `--tcp-services-configmap` / `--udp-services-configmap` (`SOZU_GW_TCP_SERVICES`, `SOZU_GW_UDP_SERVICES`) | — |
| the rendered `*-tcp-services` / `*-udp-services` ConfigMaps and their namespaced `Role`/`RoleBinding` | — |

A `helm upgrade` that still sets `l4.tcpServices` or `l4.udpServices` **fails**
rather than silently dropping the routes: unknown values are ignored by Helm, so
the chart checks for them explicitly.

**Read this before upgrading**

Layer-4 routing now requires the **Gateway API CRDs** (v1.6.1 standard channel,
which is where `tcproutes`/`udproutes` live from v1.6 on). On a cluster without
them, the controller runs in Ingress-only mode and there is no way to forward a
TCP or UDP port at all. That is a functional regression, deliberately taken:
the ConfigMap path was cluster-global with no admission control whatsoever —
anyone able to edit the map routed any port to any Service in any namespace,
with no ReferenceGrant and no Gateway to consent — and keeping a second,
weaker way to do the same thing is exactly the kind of quiet approximation this
project refuses.

If you need layer 4 and cannot install the Gateway API CRDs, stay on the
previous release.

**Migrating**

A mapping like

```yaml
l4:
  tcpServices:
    "5432": "demo/postgres:5432"
```

becomes an exposure entry (only Helm can open a port on the Service) plus a
route. The exposure entry was already required in the previous release, so this
half is likely done:

```yaml
# values.yaml
exposure:
  - { name: http,     port: 80,   bind: 8080, protocol: HTTP,  transport: TCP }
  - { name: https,    port: 443,  bind: 8443, protocol: HTTPS, transport: TCP }
  - { name: postgres, port: 5432, bind: 5432, protocol: TCP,   transport: TCP, owner: demo }
```

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata: { name: l4, namespace: demo }
spec:
  gatewayClassName: sozu
  listeners:
    - { name: postgres, protocol: TCP, port: 5432 }
---
apiVersion: gateway.networking.k8s.io/v1
kind: TCPRoute
metadata: { name: postgres, namespace: demo }
spec:
  parentRefs: [{ name: l4, sectionName: postgres }]
  rules:
    - backendRefs: [{ name: postgres, port: 5432 }]
```

The optional `owner` on the exposure entry restricts which namespace's Gateways
may claim that port — the map had no equivalent, so adding it is the point.

Apply the route **before** removing the values: where both named one socket, the
route already won, so there is no gap.

A full worked example is in
[examples/api-gateway/l4-routes.yaml](../examples/api-gateway/l4-routes.yaml).

**Problems that no longer exist**

`InvalidL4Mapping`, `L4PortDuplicate`, `L4PortNotExposed`, `L4PortNotOwned` and
`L4PortClaimedByRoute` are gone with the path that raised them. Their
equivalents on the route path are `PortNotExposed` and `ListenerPortNotOwned`
(on the Gateway listener) and `L4RouteConflict` (on the losing route) — and
unlike a ConfigMap entry, every one of them lands on an object you can
`kubectl describe`.

**Also**

`scripts/e2e-l4.sh` and `examples/ingress/l4-tcp.yaml` are removed;
`scripts/e2e-l4-routes.sh` (`just e2e-l4-routes`) covers layer 4.
