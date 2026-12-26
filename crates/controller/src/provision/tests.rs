use super::*;
use std::sync::Mutex;

use http_body_util::BodyExt;
use kube::client::Body;

const ANCHOR_UID: &str = "11111111-2222-3333-4444-555555555555";
const GATEWAY_A: &str = "aaaaaaaa-bbbb-cccc-dddd-111111111111";
const GATEWAY_B: &str = "aaaaaaaa-bbbb-cccc-dddd-222222222222";

fn config() -> ProvisionConfig {
    serde_json::from_value(json!({
        "namespace":"sozu-system", "template_config_map":"release-gateway-template",
        "deployment":{
            "apiVersion":"apps/v1", "kind":"Deployment", "metadata":{"name":"template","labels":{"app.kubernetes.io/managed-by":"Helm"}},
            "spec":{"replicas":2,"selector":{"matchLabels":{"app":"sozu","app.kubernetes.io/instance":"release"}},
                "template":{"metadata":{"labels":{"app":"sozu","app.kubernetes.io/instance":"release","app.kubernetes.io/managed-by":"Helm"}},"spec":{
                    "serviceAccountName":"worker", "automountServiceAccountToken":false,
                    "securityContext":{"runAsUser":1000}, "terminationGracePeriodSeconds":120,
                    "containers":[
                        {"name":"sozu","image":"clevercloud/sozu:2.3.7","resources":{"requests":{"cpu":"100m"}},"lifecycle":{"preStop":{"exec":{"command":["sozu","shutdown"]}}}},
                        {"name":"controller","image":"controller:test","env":[{"name":"SOZU_GW_EXPOSURE","value":"[]"},{"name":"SOZU_GW_PROVISION_TEMPLATE","value":"/template.json"},{"name":"SOZU_GW_INGRESS_ONLY","value":"true"}]}
                    ],
                    "volumes":[{"name":"sozu-config","configMap":{"name":"template-sozu"}}],
                    "topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"kubernetes.io/hostname","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"sozu","app.kubernetes.io/instance":"release"}}}],
                    "affinity":{"podAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":[{"topologyKey":"zone","labelSelector":{"matchLabels":{"other":"application"}}}]}}
                }}}
        },
        "service":{"apiVersion":"v1","kind":"Service","metadata":{"name":"template"},"spec":{"type":"LoadBalancer","selector":{"app":"sozu"},"ports":[{"name":"http","port":80,"targetPort":8080}]}},
        "config_map":{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"template-sozu"},"data":{"config.toml":"worker_count = 2\n"}}
    })).unwrap()
}

fn gateway(uid: &str, name: &str) -> Arc<Gateway> {
    Arc::new(serde_json::from_value(json!({
        "apiVersion":"gateway.networking.k8s.io/v1", "kind":"Gateway",
        "metadata":{"namespace":"tenant", "name":name, "uid":uid, "resourceVersion":"1", "generation":1},
        "spec":{"gatewayClassName":"sozu", "listeners":[{"name":"http","port":80,"protocol":"HTTP"}]}
    })).unwrap())
}

fn class() -> Arc<GatewayClass> {
    Arc::new(serde_json::from_value(json!({
        "apiVersion":"gateway.networking.k8s.io/v1", "kind":"GatewayClass", "metadata":{"name":"sozu","uid":"class-uid"},
        "spec":{"controllerName":"sozu.io/gateway-controller"}
    })).unwrap())
}

fn gateway_path(name: &str) -> String {
    format!("/apis/gateway.networking.k8s.io/v1/namespaces/tenant/gateways/{name}")
}

const EVENTS: &str = "/apis/events.k8s.io/v1/namespaces/tenant/events";
const SERVICES: &str = "/api/v1/namespaces/sozu-system/services";

#[derive(Default)]
struct Mock {
    objects: BTreeMap<String, Value>,
    requests: Vec<(String, String, Value)>,
    forbidden: BTreeSet<String>,
    /// Paths that answer 404 exactly once, then exist again.
    vanish_once: BTreeSet<String>,
    replace_on_patch: Option<(String, Value)>,
    conflict_all_patches: bool,
    /// The message of a 403, when a test needs it to say something.
    refusal: Option<String>,
    normalize_quantities: bool,
    next_uid: usize,
}

impl Mock {
    /// Writes to the generated infrastructure, what is told on the Gateways
    /// left out (see `events` and `status_writes`).
    fn mutations(&self) -> Vec<&(String, String, Value)> {
        self.requests
            .iter()
            .filter(|(method, path, _)| {
                method != "GET" && path != EVENTS && !path.ends_with("/status")
            })
            .collect()
    }

    fn events(&self) -> Vec<&Value> {
        self.requests
            .iter()
            .filter(|(_, path, _)| path == EVENTS)
            .map(|(_, _, body)| body)
            .collect()
    }

    fn status_writes(&self) -> usize {
        self.requests
            .iter()
            .filter(|(_, path, _)| path.ends_with("/status"))
            .count()
    }

    /// The live `Programmed` condition of a Gateway.
    fn programmed(&self, name: &str) -> Value {
        self.objects[&gateway_path(name)]["status"]["conditions"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|c| c["type"] == "Programmed")
            .cloned()
            .unwrap_or_default()
    }

    /// Write a Gateway's `Programmed` as its own instance would.
    fn instance_reports(&mut self, name: &str, status: &str, reason: &str) {
        let live = self.objects.get_mut(&gateway_path(name)).unwrap();
        live["status"]["conditions"] = json!([
            {"type":"Accepted","status":"True","reason":"Accepted","message":"","lastTransitionTime":"2026-01-01T00:00:00Z","observedGeneration":1},
            {"type":"Programmed","status":status,"reason":reason,"message":"from the instance","lastTransitionTime":"2026-01-01T00:00:00Z","observedGeneration":1},
        ]);
        let version: u64 = live["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        live["metadata"]["resourceVersion"] = json!((version + 1).to_string());
    }

    fn insert_gateway(&mut self, gateway: &Gateway) {
        self.objects.insert(
            gateway_path(&gateway.name_any()),
            serde_json::to_value(gateway).unwrap(),
        );
    }
}

fn status(code: u16) -> Value {
    json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":match code {404=>"NotFound",409=>"Conflict",403=>"Forbidden",_=>"Unknown"},"message":"mock API failure","code":code})
}

fn merge(target: &mut Value, patch: &Value) {
    if let Value::Object(fields) = patch {
        if !target.is_object() {
            *target = json!({});
        }
        for (key, value) in fields {
            if value.is_null() {
                target.as_object_mut().unwrap().remove(key);
            } else {
                merge(&mut target[key], value);
            }
        }
    } else {
        *target = patch.clone();
    }
}

fn omit_null_fields(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.retain(|_, value| !value.is_null());
            for value in fields.values_mut() {
                omit_null_fields(value);
            }
        }
        Value::Array(values) => {
            for value in values {
                omit_null_fields(value);
            }
        }
        _ => {}
    }
}

// Model API-server Quantity canonicalisation without using a production-side
// parser: the reconciler must accept the representation returned by a write.
fn normalize_server_quantities(value: &mut Value) {
    let Some(containers) = value
        .pointer_mut("/spec/template/spec/containers")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    for container in containers {
        for field in ["requests", "limits"] {
            let Some(resources) = container
                .get_mut("resources")
                .and_then(|v| v.get_mut(field))
                .and_then(Value::as_object_mut)
            else {
                continue;
            };
            for (name, quantity) in resources {
                let canonical = match (name.as_str(), quantity.as_str()) {
                    ("cpu", Some("0.5")) => Some("500m"),
                    ("cpu", Some("1000m")) => Some("1"),
                    ("memory", Some("1024Mi")) => Some("1Gi"),
                    _ => None,
                };
                if let Some(canonical) = canonical {
                    *quantity = json!(canonical);
                }
            }
        }
    }
}

fn mock_client(gateways: &[Arc<Gateway>]) -> (Client, Arc<Mutex<Mock>>) {
    let mut initial = Mock::default();
    initial.objects.insert("/api/v1/namespaces/sozu-system/configmaps/release-gateway-template".into(), json!({"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"release-gateway-template","namespace":"sozu-system","uid":ANCHOR_UID,"resourceVersion":"1"},"data":{"template.json":serde_json::to_string(&config()).unwrap()}}));
    initial.objects.insert(
        "/apis/gateway.networking.k8s.io/v1/gatewayclasses/sozu".into(),
        serde_json::to_value(class().as_ref()).unwrap(),
    );
    for gateway in gateways {
        initial.insert_gateway(gateway);
    }
    let state = Arc::new(Mutex::new(initial));
    let shared = state.clone();
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let shared = shared.clone();
        async move {
            let method = request.method().as_str().to_string();
            let path = request.uri().path().to_string();
            let query = request.uri().query().unwrap_or_default().to_string();
            let bytes = request.into_body().collect().await.unwrap().to_bytes();
            let body: Value = if bytes.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&bytes).unwrap()
            };
            let (code, response) = {
                let mut state = shared.lock().unwrap();
                state
                    .requests
                    .push((method.clone(), path.clone(), body.clone()));
                // The status subresource lives on the object itself, but may be
                // refused alone.
                let requested = path;
                let path = requested
                    .strip_suffix("/status")
                    .unwrap_or(&requested)
                    .to_string();
                if state.forbidden.contains(&requested) || state.forbidden.contains(&path) {
                    let mut refused = status(403);
                    if let Some(message) = &state.refusal {
                        refused["message"] = json!(message);
                    }
                    (403, refused)
                } else if method == "GET" && state.vanish_once.remove(&path) {
                    (404, status(404))
                } else {
                    match method.as_str() {
                        "GET" if query.contains("labelSelector") => {
                            if path.ends_with("/servicemonitors")
                                && !state
                                    .objects
                                    .keys()
                                    .any(|p| p.starts_with(&(path.clone() + "/")))
                            {
                                (404, status(404))
                            } else {
                                let items: Vec<_> = state
                                    .objects
                                    .iter()
                                    .filter(|(p, _)| {
                                        p.strip_prefix(&(path.clone() + "/"))
                                            .is_some_and(|s| !s.contains('/'))
                                    })
                                    .map(|(_, v)| v.clone())
                                    .collect();
                                (
                                    200,
                                    json!({"apiVersion":"v1","kind":"List","metadata":{"resourceVersion":"1"},"items":items}),
                                )
                            }
                        }
                        "GET" => state
                            .objects
                            .get(&path)
                            .cloned()
                            .map(|v| (200, v))
                            .unwrap_or((404, status(404))),
                        "POST" => {
                            let object_path =
                                format!("{}/{}", path, body["metadata"]["name"].as_str().unwrap());
                            if state.objects.contains_key(&object_path) {
                                (409, status(409))
                            } else {
                                state.next_uid += 1;
                                let mut object = body;
                                object["metadata"]["uid"] =
                                    json!(format!("resource-{}", state.next_uid));
                                object["metadata"]["resourceVersion"] = json!("1");
                                if object["kind"] == "Service" {
                                    object["spec"]["clusterIP"] =
                                        json!(format!("10.0.0.{}", state.next_uid));
                                    object["spec"]["ipFamilies"] = json!(["IPv4"]);
                                    if object["spec"]["type"] == "LoadBalancer" {
                                        object["spec"]["ports"][0]["nodePort"] =
                                            json!(30000 + state.next_uid);
                                    }
                                }
                                omit_null_fields(&mut object);
                                if state.normalize_quantities {
                                    normalize_server_quantities(&mut object);
                                }
                                state.objects.insert(object_path, object.clone());
                                (201, object)
                            }
                        }
                        "PATCH" => {
                            if state
                                .replace_on_patch
                                .as_ref()
                                .is_some_and(|(p, _)| *p == path)
                            {
                                let (_, replacement) = state.replace_on_patch.take().unwrap();
                                state.objects.insert(path.clone(), replacement);
                            }
                            let reject = state.conflict_all_patches;
                            let normalize = state.normalize_quantities;
                            match state.objects.get_mut(&path) {
                                Some(live)
                                    if !reject
                                        && body["metadata"]["uid"] == live["metadata"]["uid"]
                                        && body["metadata"]["resourceVersion"]
                                            == live["metadata"]["resourceVersion"] =>
                                {
                                    let before = live.clone();
                                    let next = live["metadata"]["resourceVersion"]
                                        .as_str()
                                        .unwrap()
                                        .parse::<u64>()
                                        .unwrap()
                                        + 1;
                                    merge(live, &body);
                                    if normalize {
                                        normalize_server_quantities(live);
                                    }
                                    // A successful no-op PATCH need not produce a
                                    // new resourceVersion on the real API server.
                                    if *live != before {
                                        live["metadata"]["resourceVersion"] =
                                            json!(next.to_string());
                                    }
                                    (200, live.clone())
                                }
                                Some(_) => (409, status(409)),
                                None => (404, status(404)),
                            }
                        }
                        "DELETE" => {
                            if let Some(live) = state.objects.get(&path) {
                                if body["preconditions"]["uid"] != live["metadata"]["uid"]
                                    || body["preconditions"]["resourceVersion"]
                                        != live["metadata"]["resourceVersion"]
                                {
                                    (409, status(409))
                                } else {
                                    state.objects.remove(&path);
                                    (
                                        200,
                                        json!({"apiVersion":"v1","kind":"Status","status":"Success","code":200}),
                                    )
                                }
                            } else {
                                (404, status(404))
                            }
                        }
                        _ => panic!("unexpected request {method} {path}"),
                    }
                }
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(code)
                    .body(Body::from(serde_json::to_vec(&response).unwrap()))
                    .unwrap(),
            )
        }
    });
    (Client::new(service, "sozu-system"), state)
}

async fn reconcile(provisioner: &Provisioner, gateways: &[Arc<Gateway>]) -> ProvisionOutcome {
    provisioner
        .reconcile(gateways, &[class()], "sozu.io/gateway-controller")
        .await
        .unwrap()
}

fn anchor_config(state: &Arc<Mutex<Mock>>, config: &ProvisionConfig) {
    state
        .lock()
        .unwrap()
        .objects
        .get_mut("/api/v1/namespaces/sozu-system/configmaps/release-gateway-template")
        .unwrap()["data"]["template.json"] = json!(serde_json::to_string(config).unwrap());
}

#[tokio::test]
async fn gateways_created_after_startup_receive_isolated_resources_and_settle_without_writes() {
    let a = gateway(GATEWAY_A, "a");
    let b = gateway(GATEWAY_B, "b");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    let first = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(first.failures.is_empty(), "{:?}", first.failures);
    state.lock().unwrap().insert_gateway(&b);
    let second = reconcile(&provisioner, &[a.clone(), b.clone()]).await;
    assert!(second.failures.is_empty(), "{:?}", second.failures);
    assert_eq!(second.instances.len(), 2);
    assert_ne!(
        second.instances[GATEWAY_A].name,
        second.instances[GATEWAY_B].name
    );
    {
        let state = state.lock().unwrap();
        assert_eq!(state.mutations().len(), 6);
        for instance in second.instances.values() {
            assert!(format!("{}-metrics", instance.name).len() <= 63);
            let deployment = &state.objects[&format!(
                "/apis/apps/v1/namespaces/sozu-system/deployments/{}",
                instance.name
            )];
            let pod = &deployment["spec"]["template"];
            assert_eq!(
                deployment["metadata"]["ownerReferences"][0]["uid"],
                ANCHOR_UID
            );
            assert_eq!(
                deployment["metadata"]["ownerReferences"][0]["blockOwnerDeletion"],
                false
            );
            assert_eq!(
                deployment["metadata"]["labels"]["app.kubernetes.io/managed-by"],
                "sozu-gateway"
            );
            assert_eq!(
                pod["metadata"]["labels"]["app.kubernetes.io/managed-by"],
                "sozu-gateway"
            );
            assert_eq!(pod["metadata"]["labels"][GATEWAY_UID], instance.gateway_uid);
            assert!(pod["metadata"]["labels"]["app.kubernetes.io/instance"]
                .as_str()
                .unwrap()
                .contains('_'));
            assert_eq!(pod["spec"]["securityContext"]["runAsUser"], 1000);
            assert_eq!(pod["spec"]["terminationGracePeriodSeconds"], 120);
            assert_eq!(
                pod["spec"]["containers"][0]["lifecycle"]["preStop"]["exec"]["command"],
                json!(["sozu", "shutdown"])
            );
            assert_eq!(
                pod["spec"]["topologySpreadConstraints"][0]["labelSelector"],
                deployment["spec"]["selector"]
            );
            assert_eq!(
                pod["spec"]["affinity"]["podAffinity"]
                    ["requiredDuringSchedulingIgnoredDuringExecution"][0]["labelSelector"],
                json!({"matchLabels":{"other":"application"}})
            );
            let env = pod["spec"]["containers"][1]["env"].as_array().unwrap();
            assert!(env
                .iter()
                .any(|e| e["name"] == "SOZU_GW_GATEWAY_UID" && e["value"] == instance.gateway_uid));
            assert!(
                !env.iter().any(|e| e["name"] == "SOZU_GW_PROVISION_TEMPLATE"
                    || e["name"] == "SOZU_GW_INGRESS_ONLY")
            );
            let service = &state.objects
                [&format!("/api/v1/namespaces/sozu-system/services/{}", instance.name)];
            assert_eq!(
                service["spec"]["selector"],
                deployment["spec"]["selector"]["matchLabels"]
            );
        }
    }
    let mutations = state.lock().unwrap().mutations().len();
    let third = reconcile(&provisioner, &[a, b]).await;
    assert!(third.failures.is_empty());
    assert_eq!(
        state.lock().unwrap().mutations().len(),
        mutations,
        "a periodic resync must issue no writes"
    );
}

#[tokio::test]
async fn stale_empty_cache_cannot_delete_a_live_gateway() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    reconcile(&provisioner, &[a]).await;
    let mutations = state.lock().unwrap().mutations().len();
    assert!(reconcile(&provisioner, &[]).await.failures.is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), mutations);
}

#[tokio::test]
async fn deletion_and_same_name_recreation_never_reuse_the_old_identity() {
    let old = gateway(GATEWAY_A, "same");
    let new = gateway(GATEWAY_B, "same");
    let (client, state) = mock_client(std::slice::from_ref(&old));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    let old_name = reconcile(&provisioner, std::slice::from_ref(&old))
        .await
        .instances[GATEWAY_A]
        .name
        .clone();
    state.lock().unwrap().insert_gateway(&new);
    let stale = reconcile(&provisioner, &[old]).await;
    assert!(stale.instances.is_empty());
    assert!(stale.failures.is_empty(), "{:?}", stale.failures);
    assert!(!state
        .lock()
        .unwrap()
        .objects
        .keys()
        .any(|path| path.contains(&old_name)));
    let replacement = reconcile(&provisioner, &[new]).await;
    assert!(replacement.failures.is_empty());
    assert_ne!(replacement.instances[GATEWAY_B].name, old_name);
    let state = state.lock().unwrap();
    let deletes: Vec<_> = state
        .requests
        .iter()
        .filter(|(method, _, _)| method == "DELETE")
        .collect();
    assert_eq!(deletes.len(), 3);
    assert!(deletes
        .iter()
        .all(|(_, _, body)| body["preconditions"]["uid"].is_string()
            && body["preconditions"]["resourceVersion"].is_string()));
}

#[tokio::test]
async fn lost_class_ownership_is_checked_live_before_cleanup() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    reconcile(&provisioner, std::slice::from_ref(&a)).await;
    state
        .lock()
        .unwrap()
        .objects
        .get_mut("/apis/gateway.networking.k8s.io/v1/gatewayclasses/sozu")
        .unwrap()["spec"]["controllerName"] = json!("another.io/controller");
    let result = reconcile(&provisioner, &[a]).await;
    assert!(result.instances.is_empty());
    assert!(result.failures.is_empty(), "{:?}", result.failures);
    assert_eq!(
        state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(method, _, _)| method == "DELETE")
            .count(),
        3
    );
}

/// A memoised *negative* ownership answer would carry one transient absence
/// into every later deletion of the same pass, taking down resources that had
/// become valid again by the time they were examined.
#[tokio::test]
async fn a_class_that_reappears_mid_cleanup_keeps_its_remaining_resources() {
    let a = gateway(GATEWAY_A, "a");
    let b = gateway(GATEWAY_B, "b");
    let (client, state) = mock_client(&[a.clone(), b.clone()]);
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    reconcile(&provisioner, &[a, b]).await;
    state
        .lock()
        .unwrap()
        .vanish_once
        .insert("/apis/gateway.networking.k8s.io/v1/gatewayclasses/sozu".into());
    // Both Gateways still exist live; only the cache no longer lists them, so
    // every generated resource reaches the cleanup phase.
    let result = reconcile(&provisioner, &[]).await;
    assert!(result.failures.is_empty(), "{:?}", result.failures);
    assert_eq!(
        state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(method, _, _)| method == "DELETE")
            .count(),
        1,
        "only the resource examined while the class was absent may be deleted"
    );
}

#[tokio::test]
async fn forbidden_live_gateway_lookup_preserves_its_resources() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    reconcile(&provisioner, &[a]).await;
    state.lock().unwrap().forbidden.insert(gateway_path("a"));
    let result = reconcile(&provisioner, &[]).await;
    assert_eq!(result.failures.len(), 3);
    assert!(!state
        .lock()
        .unwrap()
        .requests
        .iter()
        .any(|(method, _, _)| method == "DELETE"));
}

#[tokio::test]
async fn foreign_name_collision_is_neither_adopted_nor_pruned() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    let name = provisioner.instance(&a).unwrap().name;
    state.lock().unwrap().objects.insert(format!("/api/v1/namespaces/sozu-system/configmaps/{name}-sozu"),json!({"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":format!("{name}-sozu"),"namespace":"sozu-system","uid":"foreign","resourceVersion":"1"},"data":{"keep":"me"}}));
    let result = reconcile(&provisioner, &[a]).await;
    assert!(result.failures[GATEWAY_A].contains("refusing to adopt"));
    assert!(state.lock().unwrap().mutations().is_empty());
}

#[tokio::test]
async fn updates_preserve_allocations_remove_old_template_keys_and_converge() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let mut original = config();
    original
        .config_map
        .data
        .as_mut()
        .unwrap()
        .insert("old".into(), "remove".into());
    anchor_config(&state, &original);
    let provisioner = Provisioner::new(client.clone(), original).await.unwrap();
    let name = reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .instances[GATEWAY_A]
        .name
        .clone();
    let service_path = format!("/api/v1/namespaces/sozu-system/services/{name}");
    let ip = state.lock().unwrap().objects[&service_path]["spec"]["clusterIP"].clone();
    let node_port =
        state.lock().unwrap().objects[&service_path]["spec"]["ports"][0]["nodePort"].clone();
    let mut update = config();
    update
        .service
        .spec
        .as_mut()
        .unwrap()
        .ports
        .as_mut()
        .unwrap()[0]
        .target_port = Some(k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::Int(8181));
    anchor_config(&state, &update);
    let provisioner = Provisioner::new(client, update).await.unwrap();
    let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(result.failures.is_empty(), "{:?}", result.failures);
    {
        let state = state.lock().unwrap();
        assert_eq!(state.objects[&service_path]["spec"]["clusterIP"], ip);
        assert_eq!(
            state.objects[&service_path]["spec"]["ports"][0]["nodePort"],
            node_port
        );
        assert_eq!(
            state.objects[&service_path]["spec"]["ports"][0]["targetPort"],
            8181
        );
        assert!(
            state.objects[&format!("/api/v1/namespaces/sozu-system/configmaps/{name}-sozu")]
                ["data"]
                .get("old")
                .is_none()
        );
    }
    let count = state.lock().unwrap().mutations().len();
    assert!(reconcile(&provisioner, &[a]).await.failures.is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), count);
}

#[tokio::test]
async fn replaced_object_during_patch_is_not_adopted_on_conflict_retry() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client.clone(), config()).await.unwrap();
    let name = reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .instances[GATEWAY_A]
        .name
        .clone();
    let path = format!("/api/v1/namespaces/sozu-system/configmaps/{name}-sozu");
    let replacement = json!({"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":format!("{name}-sozu"),"namespace":"sozu-system","uid":"replacement","resourceVersion":"2"},"data":{"keep":"replacement"}});
    state.lock().unwrap().replace_on_patch = Some((path.clone(), replacement.clone()));
    let mut changed = config();
    changed
        .config_map
        .data
        .as_mut()
        .unwrap()
        .insert("new".into(), "value".into());
    anchor_config(&state, &changed);
    let provisioner = Provisioner::new(client, changed).await.unwrap();
    assert!(reconcile(&provisioner, &[a]).await.failures[GATEWAY_A].contains("refusing to adopt"));
    assert_eq!(state.lock().unwrap().objects[&path], replacement);
}

#[tokio::test]
async fn retries_are_bounded_and_other_gateways_can_still_converge() {
    let a = gateway(GATEWAY_A, "a");
    let b = gateway(GATEWAY_B, "b");
    let (client, state) = mock_client(&[a.clone(), b.clone()]);
    let provisioner = Provisioner::new(client.clone(), config()).await.unwrap();
    reconcile(&provisioner, std::slice::from_ref(&a)).await;
    state.lock().unwrap().conflict_all_patches = true;
    let mut changed = config();
    changed
        .config_map
        .data
        .as_mut()
        .unwrap()
        .insert("new".into(), "value".into());
    anchor_config(&state, &changed);
    let provisioner = Provisioner::new(client, changed).await.unwrap();
    let result = reconcile(&provisioner, &[a, b]).await;
    assert!(result.failures.contains_key(GATEWAY_A));
    assert!(result.instances.contains_key(GATEWAY_B));
    assert_eq!(
        state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .count(),
        RETRIES
    );
}

#[tokio::test]
async fn replacing_installation_anchor_stops_old_provisioner() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    state
        .lock()
        .unwrap()
        .objects
        .get_mut("/api/v1/namespaces/sozu-system/configmaps/release-gateway-template")
        .unwrap()["metadata"]["uid"] = json!("new-installation");
    assert!(provisioner
        .reconcile(&[a], &[class()], "sozu.io/gateway-controller")
        .await
        .is_err());
    assert!(state.lock().unwrap().mutations().is_empty());
}

#[tokio::test]
async fn old_process_cannot_overwrite_new_installation_template() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    reconcile(&provisioner, std::slice::from_ref(&a)).await;
    let before = state.lock().unwrap().mutations().len();
    let mut current = config();
    current.deployment.spec.as_mut().unwrap().replicas = Some(3);
    anchor_config(&state, &current);
    let error = provisioner
        .reconcile(&[a], &[class()], "sozu.io/gateway-controller")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("template changed"));
    assert_eq!(state.lock().unwrap().mutations().len(), before);
}

#[test]
fn live_objects_and_allocated_service_fields_are_rejected_as_templates() {
    let mut template = config();
    template.deployment.metadata.uid = Some("live-uid".into());
    assert!(template
        .validate()
        .unwrap_err()
        .to_string()
        .contains("metadata uid"));
    let mut template = config();
    template.service.spec.as_mut().unwrap().cluster_ip = Some("10.0.0.1".into());
    assert!(template
        .validate()
        .unwrap_err()
        .to_string()
        .contains("server-allocated"));
}

/// The template with every optional resource on: metrics Service, disruption
/// budget and ServiceMonitor.
fn config_with_optional_resources() -> ProvisionConfig {
    let mut enabled = config();
    let mut metrics = enabled.service.clone();
    metrics.spec.as_mut().unwrap().type_ = Some("ClusterIP".into());
    enabled.metrics_service = Some(metrics);
    enabled.pod_disruption_budget = Some(
        serde_json::from_value(json!({
            "apiVersion":"policy/v1", "kind":"PodDisruptionBudget", "metadata":{"name":"template"},
            "spec":{"minAvailable":1,"selector":{"matchLabels":{"app":"sozu"}}}
        }))
        .unwrap(),
    );
    enabled.service_monitor = Some(json!({
        "apiVersion":"monitoring.coreos.com/v1", "kind":"ServiceMonitor", "metadata":{"name":"template","labels":{"monitoring":"enabled"}},
        "spec":{"selector":{"matchLabels":{"app":"sozu"}},"endpoints":[{"port":"metrics"}]}
    }));
    enabled
}

#[tokio::test]
async fn optional_metrics_and_disruption_resources_follow_only_their_instance() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let enabled = config_with_optional_resources();
    anchor_config(&state, &enabled);
    let provisioner = Provisioner::new(client.clone(), enabled).await.unwrap();
    let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(result.failures.is_empty(), "{:?}", result.failures);
    let name = result.instances[GATEWAY_A].name.clone();
    {
        let state = state.lock().unwrap();
        assert_eq!(state.mutations().len(), 6);
        let monitor = &state.objects[&format!(
            "/apis/monitoring.coreos.com/v1/namespaces/sozu-system/servicemonitors/{name}"
        )];
        let metrics =
            &state.objects[&format!("/api/v1/namespaces/sozu-system/services/{name}-metrics")];
        assert_eq!(
            monitor["spec"]["selector"]["matchLabels"][GATEWAY_UID],
            GATEWAY_A
        );
        assert_eq!(
            monitor["spec"]["selector"]["matchLabels"]["sozu.io/metrics-service"],
            "true"
        );
        assert_eq!(
            metrics["metadata"]["labels"]["sozu.io/metrics-service"],
            "true"
        );
        assert_eq!(monitor["metadata"]["labels"]["monitoring"], "enabled");
    }
    assert!(reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .failures
        .is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), 6);
    let disabled = config();
    anchor_config(&state, &disabled);
    let provisioner = Provisioner::new(client, disabled).await.unwrap();
    assert!(reconcile(&provisioner, &[a]).await.failures.is_empty());
    let state = state.lock().unwrap();
    assert_eq!(
        state
            .requests
            .iter()
            .filter(|(method, _, _)| method == "DELETE")
            .count(),
        3
    );
    assert!(state.objects.contains_key(&format!(
        "/apis/apps/v1/namespaces/sozu-system/deployments/{name}"
    )));
    assert!(state
        .objects
        .contains_key(&format!("/api/v1/namespaces/sozu-system/services/{name}")));
}

/// Every label map in a generated object: `metadata.labels`, a Pod template's,
/// a selector's `matchLabels`, and a Service's bare `selector`. A `labels` or
/// `matchLabels` map is taken whatever its values, so one that is not all
/// strings fails the caller's check; only `selector` also names an object that
/// holds label maps (a `LabelSelector`) and is searched when it is not one.
fn label_maps<'a>(value: &'a Value, found: &mut Vec<&'a serde_json::Map<String, Value>>) {
    match value {
        Value::Object(fields) => {
            for (key, field) in fields {
                match (key.as_str(), field) {
                    ("labels" | "matchLabels", Value::Object(map)) => found.push(map),
                    ("selector", Value::Object(map)) if map.values().all(Value::is_string) => {
                        found.push(map)
                    }
                    _ => label_maps(field, found),
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| label_maps(item, found)),
        _ => {}
    }
}

/// The apiserver admits a Gateway name of 253 characters in a single label
/// (`IsDNS1123Subdomain` bounds no label to 63), and the conformance suite's
/// `GatewayNameMaximumLength` creates one. Nothing generated may carry that
/// name where Kubernetes bounds a value to 63 characters, the worker must
/// accept the scope it is handed (a refused `SOZU_GW_GATEWAY_SCOPE` exits it
/// on its own arguments, so the Gateway never gets a status), and cleanup must
/// still find the Gateway from the name it recorded.
#[tokio::test]
async fn a_gateway_named_at_the_apiserver_maximum_gets_a_worker_that_accepts_it() {
    use clap::Parser;

    let prefix = "gateway-name-maximum-length-";
    let name = format!("{prefix}{}", "a".repeat(253 - prefix.len()));
    let long = gateway(GATEWAY_A, &name);
    let (client, state) = mock_client(std::slice::from_ref(&long));
    let enabled = config_with_optional_resources();
    anchor_config(&state, &enabled);
    let provisioner = Provisioner::new(client, enabled).await.unwrap();
    let outcome = reconcile(&provisioner, std::slice::from_ref(&long)).await;
    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    let instance = outcome.instances[GATEWAY_A].clone();
    assert_eq!(instance.gateway_name, name);
    {
        let state = state.lock().unwrap();
        let generated: Vec<_> = state
            .objects
            .iter()
            .filter(|(path, _)| path.contains(&instance.name))
            .collect();
        assert_eq!(generated.len(), 6);
        for (path, object) in generated {
            assert!(object["metadata"]["name"].as_str().unwrap().len() <= 63);
            assert_eq!(object["metadata"]["annotations"][GATEWAY_NAME], *name);
            let mut maps = Vec::new();
            label_maps(object, &mut maps);
            assert!(!maps.is_empty(), "{path}: no label map found");
            for (key, value) in maps.into_iter().flatten() {
                let value = value
                    .as_str()
                    .unwrap_or_else(|| panic!("{path}: label {key} is not a string: {value}"));
                assert!(
                    validate_label(value, key).is_ok(),
                    "{path}: label {key}={value}"
                );
            }
        }
        let deployment = &state.objects[&format!(
            "/apis/apps/v1/namespaces/sozu-system/deployments/{}",
            instance.name
        )];
        let env_vars = deployment["spec"]["template"]["spec"]["containers"][1]["env"]
            .as_array()
            .unwrap();
        let env = |key: &str| {
            env_vars.iter().find(|e| e["name"] == key).unwrap()["value"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let worker = crate::Args::try_parse_from([
            "controller".into(),
            "--gateway-scope".into(),
            env("SOZU_GW_GATEWAY_SCOPE"),
            "--gateway-uid".into(),
            env("SOZU_GW_GATEWAY_UID"),
        ])
        .unwrap_or_else(|e| panic!("the worker refuses its own scope: {e}"));
        assert!(worker.gateway_scope.owns_gateway("tenant", &name));
        assert!(!worker.gateway_scope.owns_gateway("tenant", &name[..252]));
    }
    state.lock().unwrap().objects.remove(&gateway_path(&name));
    let gone = reconcile(&provisioner, &[]).await;
    assert!(gone.failures.is_empty(), "{:?}", gone.failures);
    assert!(!state
        .lock()
        .unwrap()
        .objects
        .keys()
        .any(|path| path.contains(&instance.name)));
}

#[tokio::test(start_paused = true)]
async fn blackholed_api_request_has_a_finite_deadline() {
    let started = tokio::time::Instant::now();
    let error = request::<()>(std::future::pending()).await.unwrap_err();
    assert!(error.to_string().contains("timed out"));
    assert_eq!(started.elapsed(), REQUEST_TIMEOUT);
}

#[tokio::test]
async fn absent_scheduling_fields_remain_absent_and_do_not_trigger_rollouts() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let mut template = config();
    let pod = template
        .deployment
        .spec
        .as_mut()
        .unwrap()
        .template
        .spec
        .as_mut()
        .unwrap();
    pod.affinity = None;
    pod.topology_spread_constraints = None;
    anchor_config(&state, &template);
    let provisioner = Provisioner::new(client, template).await.unwrap();
    let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(result.failures.is_empty(), "{:?}", result.failures);
    let name = &result.instances[GATEWAY_A].name;
    {
        let state = state.lock().unwrap();
        let spec = &state.objects
            [&format!("/apis/apps/v1/namespaces/sozu-system/deployments/{name}")]["spec"]
            ["template"]["spec"];
        assert!(spec.get("affinity").is_none());
        assert!(spec.get("topologySpreadConstraints").is_none());
    }
    assert!(reconcile(&provisioner, &[a]).await.failures.is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), 3);
}

fn quantity_config() -> ProvisionConfig {
    let mut template = serde_json::to_value(config()).unwrap();
    template["deployment"]["spec"]["template"]["spec"]["containers"][0]["resources"] = json!({
        "requests":{"cpu":"0.5","memory":"1024Mi"}, "limits":{"cpu":"1000m"}
    });
    serde_json::from_value(template).unwrap()
}

fn deployment_path(instance: &Instance) -> String {
    format!(
        "/apis/apps/v1/namespaces/sozu-system/deployments/{}",
        instance.name
    )
}

#[tokio::test]
async fn server_quantity_normalization_converges_after_create_and_after_process_restart() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let template = quantity_config();
    anchor_config(&state, &template);
    state.lock().unwrap().normalize_quantities = true;
    let provisioner = Provisioner::new(client.clone(), template.clone())
        .await
        .unwrap();
    let first = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(first.failures.is_empty(), "{:?}", first.failures);
    let path = deployment_path(&first.instances[GATEWAY_A]);
    {
        let state = state.lock().unwrap();
        let resources =
            &state.objects[&path]["spec"]["template"]["spec"]["containers"][0]["resources"];
        assert_eq!(resources["requests"]["cpu"], "500m");
        assert_eq!(resources["requests"]["memory"], "1Gi");
        assert_eq!(resources["limits"]["cpu"], "1");
        assert_eq!(state.mutations().len(), 3);
    }
    for _ in 0..3 {
        assert!(reconcile(&provisioner, std::slice::from_ref(&a))
            .await
            .failures
            .is_empty());
    }
    assert_eq!(state.lock().unwrap().mutations().len(), 3);

    // The cache is deliberately ephemeral. A new process may make one no-op
    // write to establish an API-confirmed version; that version may stay equal.
    let version = state.lock().unwrap().objects[&path]["metadata"]["resourceVersion"].clone();
    let restarted = Provisioner::new(client, template).await.unwrap();
    assert!(reconcile(&restarted, std::slice::from_ref(&a))
        .await
        .failures
        .is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), 4);
    assert_eq!(
        state.lock().unwrap().objects[&path]["metadata"]["resourceVersion"],
        version
    );
    for _ in 0..3 {
        assert!(reconcile(&restarted, std::slice::from_ref(&a))
            .await
            .failures
            .is_empty());
    }
    assert_eq!(state.lock().unwrap().mutations().len(), 4);
}

#[tokio::test]
async fn a_new_resource_version_still_repairs_drift_and_failed_writes_are_not_confirmed() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let template = quantity_config();
    anchor_config(&state, &template);
    state.lock().unwrap().normalize_quantities = true;
    let provisioner = Provisioner::new(client, template).await.unwrap();
    let first = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(first.failures.is_empty());
    let path = deployment_path(&first.instances[GATEWAY_A]);
    {
        let mut state = state.lock().unwrap();
        let live = state.objects.get_mut(&path).unwrap();
        live["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["cpu"] =
            json!("900m");
        live["metadata"]["resourceVersion"] = json!("2");
        state.conflict_all_patches = true;
    }
    assert!(reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .failures
        .contains_key(GATEWAY_A));
    {
        let mut state = state.lock().unwrap();
        assert_eq!(
            state.objects[&path]["spec"]["template"]["spec"]["containers"][0]["resources"]
                ["requests"]["cpu"],
            "900m"
        );
        assert_eq!(state.mutations().len(), 3 + RETRIES);
        state.conflict_all_patches = false;
    }
    assert!(reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .failures
        .is_empty());
    {
        let state = state.lock().unwrap();
        assert_eq!(
            state.objects[&path]["spec"]["template"]["spec"]["containers"][0]["resources"]
                ["requests"]["cpu"],
            "500m"
        );
        assert_eq!(state.objects[&path]["metadata"]["resourceVersion"], "3");
        assert_eq!(state.mutations().len(), 4 + RETRIES);
    }
    assert!(reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .failures
        .is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), 4 + RETRIES);

    // Even a status-only update invalidates the old confirmation. The following
    // no-op write confirms the new RV once, rather than repeating on every tick.
    {
        let mut state = state.lock().unwrap();
        let live = state.objects.get_mut(&path).unwrap();
        live["status"] = json!({"availableReplicas":2});
        live["metadata"]["resourceVersion"] = json!("4");
    }
    assert!(reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .failures
        .is_empty());
    assert_eq!(
        state.lock().unwrap().objects[&path]["metadata"]["resourceVersion"],
        "4"
    );
    assert!(reconcile(&provisioner, &[a]).await.failures.is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), 5 + RETRIES);
}

#[tokio::test]
async fn recreated_owned_resource_with_the_same_version_is_not_mistaken_for_cached_object() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let template = quantity_config();
    anchor_config(&state, &template);
    state.lock().unwrap().normalize_quantities = true;
    let provisioner = Provisioner::new(client, template).await.unwrap();
    let first = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(first.failures.is_empty());
    let path = deployment_path(&first.instances[GATEWAY_A]);
    {
        let mut state = state.lock().unwrap();
        let live = state.objects.get_mut(&path).unwrap();
        live["metadata"]["uid"] = json!("recreated-resource");
        assert_eq!(live["metadata"]["resourceVersion"], "1");
        live["spec"]["template"]["spec"]["containers"][0]["image"] = json!("wrong:image");
    }
    assert!(reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .failures
        .is_empty());
    {
        let state = state.lock().unwrap();
        assert_eq!(
            state.objects[&path]["spec"]["template"]["spec"]["containers"][0]["image"],
            "clevercloud/sozu:2.3.7"
        );
        let (_, _, patch) = state
            .requests
            .iter()
            .find(|(method, path_, _)| method == "PATCH" && *path_ == path)
            .unwrap();
        assert_eq!(patch["metadata"]["uid"], "recreated-resource");
        assert_eq!(state.mutations().len(), 4);
    }
    assert!(reconcile(&provisioner, &[a]).await.failures.is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), 4);
}

#[tokio::test]
async fn changed_template_invalidates_confirmation_even_when_uid_and_version_are_unchanged() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let template = quantity_config();
    anchor_config(&state, &template);
    state.lock().unwrap().normalize_quantities = true;
    let mut provisioner = Provisioner::new(client, template).await.unwrap();
    let first = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(first.failures.is_empty());
    let path = deployment_path(&first.instances[GATEWAY_A]);
    provisioner
        .config
        .deployment
        .spec
        .as_mut()
        .unwrap()
        .template
        .spec
        .as_mut()
        .unwrap()
        .containers[0]
        .image = Some("sozu:updated".into());
    anchor_config(&state, &provisioner.config);
    assert!(reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .failures
        .is_empty());
    assert_eq!(
        state.lock().unwrap().objects[&path]["spec"]["template"]["spec"]["containers"][0]["image"],
        "sozu:updated"
    );
    assert_eq!(state.lock().unwrap().mutations().len(), 4);
    assert!(reconcile(&provisioner, &[a]).await.failures.is_empty());
    assert_eq!(state.lock().unwrap().mutations().len(), 4);
}

/// A Gateway as the CRD defaults it, beside a condition of another controller.
fn waiting_gateway() -> Arc<Gateway> {
    let mut a = serde_json::to_value(gateway(GATEWAY_A, "a").as_ref()).unwrap();
    a["status"] = json!({"conditions":[
        {"type":"Accepted","status":"Unknown","reason":"Pending","message":"Waiting for controller","lastTransitionTime":"1970-01-01T00:00:00Z"},
        {"type":"example.net/Audited","status":"True","reason":"Audited","message":"","lastTransitionTime":"2026-01-01T00:00:00Z"},
        {"type":"Programmed","status":"Unknown","reason":"Pending","message":"Waiting for controller","lastTransitionTime":"1970-01-01T00:00:00Z"}
    ]});
    Arc::new(serde_json::from_value(a).unwrap())
}

const QUOTA: &str = "services is forbidden: exceeded quota: load-balancers, \
    requested: services.loadbalancers=1, used: 2, limited: 2";

/// The instance of a Gateway whose Service is refused never exists, so nothing
/// else can tell its owner why the Gateway is not served.
#[tokio::test]
async fn a_refused_service_is_told_on_the_gateway_until_it_is_provisioned() {
    let a = waiting_gateway();
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client.clone(), config()).await.unwrap();
    {
        let mut state = state.lock().unwrap();
        state.forbidden.insert(SERVICES.into());
        state.refusal = Some(QUOTA.into());
    }
    for _ in 0..3 {
        let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
        assert!(result.failures.contains_key(GATEWAY_A));
    }
    {
        let state = state.lock().unwrap();
        let events = state.events();
        assert_eq!(events.len(), 1, "an unchanged failure is told once");
        assert_eq!(events[0]["type"], "Warning");
        assert_eq!(events[0]["reason"], "ProvisioningFailed");
        assert_eq!(events[0]["regarding"]["kind"], "Gateway");
        assert_eq!(events[0]["regarding"]["uid"], GATEWAY_A);
        let note = events[0]["note"].as_str().unwrap();
        assert!(note.contains("provision Service for Gateway tenant/a"));
        assert!(note.ends_with(QUOTA), "{note}");

        assert_eq!(state.status_writes(), 1, "the write must not repeat itself");
        let programmed = state.programmed("a");
        assert_eq!(programmed["status"], "False");
        assert_eq!(programmed["reason"], "NoResources");
        assert_eq!(programmed["message"], note);
        assert_eq!(programmed["observedGeneration"], 1);
        // Nothing else of the status is the provisioner's.
        let before = serde_json::to_value(&a.status).unwrap();
        let after = &state.objects[&gateway_path("a")]["status"]["conditions"];
        assert_eq!(after[0], before["conditions"][0]);
        assert_eq!(after[1], before["conditions"][1]);
        assert_eq!(after.as_array().unwrap().len(), 3);
    }

    // Provisioned by a process that never saw the failure: what the Gateway
    // reads decides, not what this process remembers.
    state.lock().unwrap().forbidden.clear();
    let restarted = Provisioner::new(client, config()).await.unwrap();
    for _ in 0..2 {
        let result = reconcile(&restarted, std::slice::from_ref(&a)).await;
        assert!(result.failures.is_empty(), "{:?}", result.failures);
    }
    let state = state.lock().unwrap();
    assert_eq!(
        state.objects[&gateway_path("a")]["status"]["conditions"],
        serde_json::to_value(&a.status).unwrap()["conditions"],
        "back to what the CRD defaults, for the instance to answer"
    );
    assert_eq!(state.status_writes(), 2);
    assert_eq!(state.events().len(), 1);
}

/// From the moment its Deployment exists, the instance writes the status: a
/// resource refused then is told by the Event alone.
#[tokio::test]
async fn a_failure_beside_a_running_instance_leaves_its_status_alone() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    let name = reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .instances[GATEWAY_A]
        .name
        .clone();
    {
        let mut state = state.lock().unwrap();
        state.instance_reports("a", "True", "Programmed");
        state.objects.remove(&format!("{SERVICES}/{name}"));
        state.forbidden.insert(SERVICES.into());
    }
    for _ in 0..2 {
        let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
        assert!(result.failures.contains_key(GATEWAY_A));
    }
    let state = state.lock().unwrap();
    assert_eq!(state.events().len(), 1);
    assert_eq!(state.status_writes(), 0);
    assert_eq!(state.programmed("a")["message"], "from the instance");
}

/// Only the provisioner's own condition is cleared: an instance's `False` is
/// news of the Gateway, not of its provisioning.
#[tokio::test]
async fn success_never_clears_a_condition_the_instance_wrote() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    state
        .lock()
        .unwrap()
        .instance_reports("a", "False", "AddressNotAssigned");
    assert!(reconcile(&provisioner, &[a]).await.failures.is_empty());
    let state = state.lock().unwrap();
    assert_eq!(state.status_writes(), 0);
    assert_eq!(state.programmed("a")["reason"], "AddressNotAssigned");
}

/// A refusal whose text differs on every attempt must not turn the retries
/// into a stream of writes, each waking the next pass; what it says now still
/// gets told, and a spec change at once.
#[tokio::test(start_paused = true)]
async fn a_failure_that_changes_its_words_is_told_at_a_bounded_rate() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    state.lock().unwrap().forbidden.insert(SERVICES.into());
    let pass = |attempt: usize| {
        state.lock().unwrap().refusal = Some(format!("denied, request {attempt}"));
        reconcile(&provisioner, std::slice::from_ref(&a))
    };
    for attempt in 0..10 {
        pass(attempt).await;
    }
    {
        let state = state.lock().unwrap();
        assert_eq!((state.events().len(), state.status_writes()), (1, 1));
    }
    tokio::time::advance(report::REPORT_INTERVAL).await;
    pass(10).await;
    {
        let state = state.lock().unwrap();
        let events = state.events();
        assert_eq!((events.len(), state.status_writes()), (2, 2));
        assert!(events[1]["note"].as_str().unwrap().ends_with("request 10"));
        let message = &state.programmed("a")["message"];
        assert!(message.as_str().unwrap().ends_with("request 10"));
    }
    state
        .lock()
        .unwrap()
        .objects
        .get_mut(&gateway_path("a"))
        .unwrap()["metadata"]["generation"] = json!(2);
    pass(11).await;
    let state = state.lock().unwrap();
    assert_eq!(state.programmed("a")["observedGeneration"], 2);
}

/// An admission webhook sets the length of its refusal; the apiserver refuses
/// an Event note over 1 KiB and a condition message over 32 KiB.
#[tokio::test]
async fn an_oversized_refusal_is_clipped_to_what_the_apiserver_takes() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    {
        let mut state = state.lock().unwrap();
        state.forbidden.insert(SERVICES.into());
        state.refusal = Some("é".repeat(50_000));
    }
    for _ in 0..2 {
        reconcile(&provisioner, std::slice::from_ref(&a)).await;
    }
    let state = state.lock().unwrap();
    assert!(state.events()[0]["note"].as_str().unwrap().len() <= 1024);
    let programmed = state.programmed("a");
    let message = programmed["message"].as_str().unwrap();
    assert!(message.len() <= 8 * 1024 && message.ends_with('…'));
    assert_eq!(state.status_writes(), 1);
}

/// Telling is best-effort: without the grants (an older chart's role), or with
/// status writes off, provisioning goes on as before.
#[tokio::test]
async fn reporting_never_gets_in_the_way_of_provisioning() {
    let a = gateway(GATEWAY_A, "a");
    let b = gateway(GATEWAY_B, "b");
    let (client, state) = mock_client(&[a.clone(), b.clone()]);
    let provisioner = Provisioner::new(client.clone(), config()).await.unwrap();
    let name = provisioner.instance(&a).unwrap().name;
    {
        let mut state = state.lock().unwrap();
        state.objects.insert(format!("{SERVICES}/{name}"), json!({"apiVersion":"v1","kind":"Service","metadata":{"name":name,"namespace":"sozu-system","uid":"foreign","resourceVersion":"1"}}));
        state.forbidden.insert(EVENTS.into());
    }
    let quiet = provisioner.with_status_writes(false);
    let result = reconcile(&quiet, &[a, b]).await;
    assert!(result.failures[GATEWAY_A].contains("refusing to adopt"));
    assert!(result.instances.contains_key(GATEWAY_B));
    let state = state.lock().unwrap();
    assert_eq!(state.events().len(), 1, "tried, and refused");
    assert_eq!(state.status_writes(), 0);
}

/// A process whose template was replaced mid-pass fails every Gateway for a
/// reason of its own, which its successor does not share.
#[tokio::test]
async fn an_outdated_process_tells_the_gateways_nothing() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    let mut current = config();
    current.deployment.spec.as_mut().unwrap().replicas = Some(3);
    anchor_config(&state, &current);
    let error = provisioner
        .ensure_gateway(&a, "sozu.io/gateway-controller")
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("template changed"));
    let state = state.lock().unwrap();
    assert_eq!((state.events().len(), state.status_writes()), (0, 0));
}

/// Beside a running instance the Event is all the owner is told, so one the
/// apiserver refused is tried again, at the reporting rate.
#[tokio::test(start_paused = true)]
async fn an_undelivered_event_is_tried_again_at_a_bounded_rate() {
    let a = gateway(GATEWAY_A, "a");
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    let name = reconcile(&provisioner, std::slice::from_ref(&a))
        .await
        .instances[GATEWAY_A]
        .name
        .clone();
    {
        let mut state = state.lock().unwrap();
        state.objects.remove(&format!("{SERVICES}/{name}"));
        state.forbidden.insert(SERVICES.into());
        state.forbidden.insert(EVENTS.into());
    }
    for _ in 0..3 {
        reconcile(&provisioner, std::slice::from_ref(&a)).await;
    }
    {
        let mut state = state.lock().unwrap();
        assert_eq!(state.events().len(), 1);
        state.forbidden.remove(EVENTS);
    }
    for _ in 0..3 {
        tokio::time::advance(report::REPORT_INTERVAL).await;
        reconcile(&provisioner, std::slice::from_ref(&a)).await;
    }
    assert_eq!(
        state.lock().unwrap().events().len(),
        2,
        "tried again until delivered, then no more"
    );
}

/// `NoResources` stops being true when the Deployment is created, even if a
/// resource after it is refused in the same pass.
#[tokio::test(start_paused = true)]
async fn the_condition_is_handed_back_at_once_when_a_later_resource_fails() {
    let a = waiting_gateway();
    let monitored = config_with_optional_resources();
    let (client, state) = mock_client(std::slice::from_ref(&a));
    anchor_config(&state, &monitored);
    let provisioner = Provisioner::new(client, monitored).await.unwrap();
    {
        let mut state = state.lock().unwrap();
        state.forbidden.insert(SERVICES.into());
        state
            .forbidden
            .insert("/apis/monitoring.coreos.com/v1/namespaces/sozu-system/servicemonitors".into());
    }
    reconcile(&provisioner, std::slice::from_ref(&a)).await;
    {
        let mut state = state.lock().unwrap();
        assert_eq!(state.programmed("a")["reason"], "NoResources");
        state.forbidden.remove(SERVICES);
    }
    for _ in 0..2 {
        tokio::time::advance(Duration::from_secs(5)).await;
        let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
        assert!(result.failures[GATEWAY_A].contains("provision ServiceMonitor"));
        let state = state.lock().unwrap();
        assert_eq!(state.programmed("a")["reason"], "Pending");
        assert_eq!(state.status_writes(), 2);
    }
}

/// An instance that cannot be scheduled never overwrites the condition, and
/// without the periodic resync only a failed pass brings another one.
#[tokio::test]
async fn a_condition_that_could_not_be_cleared_asks_for_a_retry() {
    let a = waiting_gateway();
    let (client, state) = mock_client(std::slice::from_ref(&a));
    let provisioner = Provisioner::new(client, config()).await.unwrap();
    state.lock().unwrap().forbidden.insert(SERVICES.into());
    reconcile(&provisioner, std::slice::from_ref(&a)).await;
    let refused = format!("{}/status", gateway_path("a"));
    {
        let mut state = state.lock().unwrap();
        state.forbidden.remove(SERVICES);
        state.forbidden.insert(refused.clone());
    }
    let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(result.failures[GATEWAY_A].contains("clear the provisioning failure"));
    {
        let mut state = state.lock().unwrap();
        assert_eq!(state.mutations().len(), 4, "every resource was provisioned");
        assert_eq!(state.programmed("a")["reason"], "NoResources");
        state.forbidden.remove(&refused);
    }
    let result = reconcile(&provisioner, std::slice::from_ref(&a)).await;
    assert!(result.failures.is_empty(), "{:?}", result.failures);
    assert_eq!(state.lock().unwrap().programmed("a")["reason"], "Pending");
}
