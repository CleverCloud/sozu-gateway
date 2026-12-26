//! Keep a GatewayClass in use from being deleted under its Gateways.
//!
//! The Gateway API asks for the finalizer below on a class while a Gateway
//! uses it. Without it a deleted class is gone at once, and every Gateway
//! naming it stops being ours: its routes leave the data plane, and the
//! provisioner deletes its Deployment and its Service, whose load-balancer
//! address is released. Recreating the class brings none of that back.
//!
//! Written by the instance that writes GatewayClass status, and as those
//! writes are: best-effort (a failure is logged and retried by a later pass),
//! conditional on the version read, and loop-safe, since a class the cache
//! already shows as wanted costs no request.

use std::collections::BTreeSet;

use kube::api::{ListParams, Patch, PatchParams};
use kube::runtime::reflector::Store;
use kube::{Api, Client, ResourceExt};
use serde_json::json;
use tracing::{info, warn};

use sozu_gw_gateway_api::{Gateway, GatewayClass};

use crate::scope::GatewayScope;

/// The name the Gateway API reserves for this
/// (`GatewayClassFinalizerGatewaysExist`), shared by every implementation.
const FINALIZER: &str = "gateway-exists-finalizer.gateway.networking.k8s.io";

/// As the GatewayClass status writer: every replica of the default instance
/// writes the same thing, so a conflict usually ends at the next read.
const ATTEMPTS: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Add,
    Remove,
}

/// Add the finalizer to each class of ours a Gateway names, and remove it from
/// one no Gateway names any more or that stopped naming our controller.
///
/// Takes the reflector caches, which hold every Gateway of the cluster, and not
/// the build's inputs, narrowed to those `scope` serves: a class is in use
/// whichever instance programs its Gateways, and the Ingress-only default of
/// automatic provisioning programs none.
pub async fn settle(
    client: &Client,
    controller_name: &str,
    scope: &GatewayScope,
    classes: &Store<GatewayClass>,
    gateways: &Store<Gateway>,
) {
    if !scope.is_default() {
        return;
    }
    let gateways = gateways.state();
    let used: BTreeSet<&str> = gateways
        .iter()
        .map(|gateway| gateway.spec.gateway_class_name.as_str())
        .collect();
    for class in classes.state() {
        let name = class.name_any();
        let in_use = used.contains(name.as_str());
        if change(&class, controller_name, in_use).is_none() {
            continue;
        }
        if let Err(error) = write(client, controller_name, &name, in_use).await {
            warn!(%name, %error, "failed to update the GatewayClass finalizer");
        }
    }
}

/// What `class` lacks, if anything.
fn change(class: &GatewayClass, controller_name: &str, in_use: bool) -> Option<Change> {
    let held = class.finalizers().iter().any(|f| f == FINALIZER);
    if class.spec.controller_name != controller_name {
        // Another implementation's class may hold the same finalizer for its
        // own Gateways: only the one we put there is ours to take away.
        return (held && added_by(class, controller_name)).then_some(Change::Remove);
    }
    match (held, in_use) {
        // The apiserver refuses a new finalizer on an object being deleted.
        (false, true) if class.metadata.deletion_timestamp.is_none() => Some(Change::Add),
        (true, false) => Some(Change::Remove),
        _ => None,
    }
}

/// The name our finalizer writes are recorded under in `managedFields`: the
/// `controllerName`, so that two deployments with different ones never take
/// each other's finalizer away. `None` past the apiserver's limit on it.
fn field_manager(controller_name: &str) -> Option<String> {
    (controller_name.len() <= 128).then(|| controller_name.to_string())
}

/// Did a controller of this name put the finalizer on `class`?
fn added_by(class: &GatewayClass, controller_name: &str) -> bool {
    let manager = field_manager(controller_name);
    let key = format!("v:\"{FINALIZER}\"");
    manager.is_some()
        && class.managed_fields().iter().any(|entry| {
            entry.manager == manager
                && entry.fields_v1.as_ref().is_some_and(|fields| {
                    fields.0["f:metadata"]["f:finalizers"].get(&key).is_some()
                })
        })
}

/// Decide again on the live class and write the outcome. The cache only says
/// that a write may be due.
async fn write(
    client: &Client,
    controller_name: &str,
    name: &str,
    mut in_use: bool,
) -> Result<(), kube::Error> {
    let api = Api::<GatewayClass>::all(client.clone());
    let mut attempt = 1;
    loop {
        let Some(class) = api.get_opt(name).await? else {
            return Ok(());
        };
        if class.spec.controller_name == controller_name && !in_use {
            // Removing the finalizer may let a pending deletion through at
            // once, and a watch gone silent keeps an old picture: never
            // conclude from the cache alone that no Gateway is left.
            in_use = Api::<Gateway>::all(client.clone())
                .list(&ListParams::default())
                .await?
                .iter()
                .any(|gateway| gateway.spec.gateway_class_name == name);
        }
        let Some(change) = change(&class, controller_name, in_use) else {
            return Ok(());
        };
        let mut finalizers = class.finalizers().to_vec();
        match change {
            Change::Add => finalizers.push(FINALIZER.to_string()),
            Change::Remove => finalizers.retain(|f| f != FINALIZER),
        }
        // A merge patch replaces the whole list, so it must not land on a
        // version, or an object, whose list is not the one read above.
        let patch = json!({ "metadata": {
            "uid": class.metadata.uid,
            "resourceVersion": class.metadata.resource_version,
            "finalizers": finalizers,
        }});
        let params = PatchParams {
            field_manager: field_manager(controller_name),
            ..PatchParams::default()
        };
        match api.patch(name, &params, &Patch::Merge(&patch)).await {
            Ok(_) => {
                info!(%name, ?change, "GatewayClass finalizer updated");
                return Ok(());
            }
            Err(kube::Error::Api(error)) if error.code == 409 && attempt < ATTEMPTS => {
                attempt += 1;
            }
            // Deleted since the read: nothing left to write.
            Err(kube::Error::Api(error)) if error.code == 404 => return Ok(()),
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use http_body_util::BodyExt;
    use kube::client::Body;
    use kube::runtime::{reflector, watcher};
    use kube::Resource;
    use serde_json::Value;

    const OURS: &str = "sozu.io/gateway-controller";
    const CLASS_PATH: &str = "/apis/gateway.networking.k8s.io/v1/gatewayclasses/sozu";
    const GATEWAYS_PATH: &str = "/apis/gateway.networking.k8s.io/v1/gateways";

    fn class(finalizers: &[&str]) -> Value {
        json!({
            "apiVersion":"gateway.networking.k8s.io/v1", "kind":"GatewayClass",
            "metadata":{"name":"sozu","uid":"class-uid","resourceVersion":"1","finalizers":finalizers},
            "spec":{"controllerName":OURS}
        })
    }

    fn gateway(class: &str) -> Value {
        json!({
            "apiVersion":"gateway.networking.k8s.io/v1", "kind":"Gateway",
            "metadata":{"namespace":"tenant","name":format!("{class}-gw"),"uid":"gateway-uid","resourceVersion":"1"},
            "spec":{"gatewayClassName":class,"listeners":[]}
        })
    }

    /// The live objects, and what was asked of them.
    struct Mock {
        class: Option<Value>,
        gateways: Vec<Value>,
        requests: Vec<String>,
        /// Swapped in just before the next PATCH is judged.
        replace_before_patch: Option<Value>,
        conflict_always: bool,
    }

    impl Mock {
        fn finalizers(&self) -> &Value {
            &self.class.as_ref().unwrap()["metadata"]["finalizers"]
        }

        fn patches(&self) -> usize {
            self.requests
                .iter()
                .filter(|r| r.starts_with("PATCH"))
                .count()
        }
    }

    fn mock(class: Option<Value>, gateways: Vec<Value>) -> (Client, Arc<Mutex<Mock>>) {
        let state = Arc::new(Mutex::new(Mock {
            class,
            gateways,
            requests: Vec::new(),
            replace_before_patch: None,
            conflict_always: false,
        }));
        let shared = state.clone();
        let service = tower::service_fn(move |request: http::Request<Body>| {
            let shared = shared.clone();
            async move {
                let method = request.method().to_string();
                let uri = request.uri().to_string();
                let bytes = request.into_body().collect().await.unwrap().to_bytes();
                let mut state = shared.lock().unwrap();
                state.requests.push(format!("{method} {uri}"));
                let failure = |code: u16, reason: &str| {
                    let status = json!({"apiVersion":"v1","kind":"Status","status":"Failure",
                        "reason":reason,"message":"mock API failure","code":code});
                    (code, status)
                };
                let path = uri.split('?').next().unwrap();
                let (code, body) = match (method.as_str(), path) {
                    ("GET", GATEWAYS_PATH) => (
                        200,
                        json!({"apiVersion":"gateway.networking.k8s.io/v1","kind":"GatewayList",
                            "metadata":{"resourceVersion":"1"},"items":state.gateways}),
                    ),
                    ("GET", CLASS_PATH) => match &state.class {
                        Some(class) => (200, class.clone()),
                        None => failure(404, "NotFound"),
                    },
                    ("PATCH", CLASS_PATH) => {
                        if let Some(newer) = state.replace_before_patch.take() {
                            state.class = Some(newer);
                        }
                        let conflict = state.conflict_always;
                        let patch: Value = serde_json::from_slice(&bytes).unwrap();
                        let metadata = &patch["metadata"];
                        assert_eq!(patch.as_object().unwrap().len(), 1, "metadata alone");
                        match state.class.as_mut() {
                            None => failure(404, "NotFound"),
                            Some(live)
                                if conflict
                                    || metadata["uid"] != live["metadata"]["uid"]
                                    || metadata["resourceVersion"]
                                        != live["metadata"]["resourceVersion"] =>
                            {
                                failure(409, "Conflict")
                            }
                            Some(live) => {
                                live["metadata"]["finalizers"] = metadata["finalizers"].clone();
                                live["metadata"]["resourceVersion"] = json!("next");
                                (200, live.clone())
                            }
                        }
                    }
                    other => panic!("unexpected request {other:?}"),
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(code)
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
            }
        });
        (Client::new(service, "sozu-system"), state)
    }

    fn cached<K>(objects: &[Value]) -> Store<K>
    where
        K: Resource<DynamicType = ()> + serde::de::DeserializeOwned + Clone + 'static,
    {
        let (store, mut writer) = reflector::store();
        for object in objects {
            let object = serde_json::from_value(object.clone()).unwrap();
            writer.apply_watcher_event(&watcher::Event::Apply(object));
        }
        store
    }

    /// One pass of the default instance whose cache holds these objects.
    async fn pass(client: &Client, class: &Value, gateways: &[Value]) {
        let classes = cached(std::slice::from_ref(class));
        let scope = GatewayScope::default();
        settle(client, OURS, &scope, &classes, &cached(gateways)).await;
    }

    #[tokio::test]
    async fn a_class_holds_the_finalizer_exactly_while_a_gateway_names_it() {
        let unused = class(&["example.net/other"]);
        let other = gateway("another-class");
        let (client, state) = mock(Some(unused.clone()), vec![other.clone()]);
        pass(&client, &unused, std::slice::from_ref(&other)).await;
        assert!(state.lock().unwrap().requests.is_empty(), "nothing to do");

        let gateways = [other.clone(), gateway("sozu")];
        state.lock().unwrap().gateways = gateways.to_vec();
        pass(&client, &unused, &gateways).await;
        let held = state.lock().unwrap().class.clone().unwrap();
        assert_eq!(
            held["metadata"]["finalizers"],
            json!(["example.net/other", FINALIZER])
        );

        // Neither the watch event of our own write nor a cache that has not
        // seen it yet leads to another write.
        let requests = state.lock().unwrap().requests.len();
        pass(&client, &held, &gateways).await;
        assert_eq!(state.lock().unwrap().requests.len(), requests);
        pass(&client, &unused, &gateways).await;
        assert_eq!(state.lock().unwrap().patches(), 1);

        state.lock().unwrap().gateways = vec![other.clone()];
        pass(&client, &held, &[other]).await;
        let state = state.lock().unwrap();
        assert_eq!(state.finalizers(), &json!(["example.net/other"]));
        assert_eq!(state.patches(), 2);
    }

    /// A deleted class waits for its last Gateway, and the apiserver would
    /// refuse the finalizer on one whose deletion began without it.
    #[tokio::test]
    async fn a_class_being_deleted_is_released_with_its_last_gateway_only() {
        let mut deleting = class(&[FINALIZER]);
        deleting["metadata"]["deletionTimestamp"] = json!("2026-12-26T00:00:00Z");
        let (client, state) = mock(Some(deleting.clone()), vec![gateway("sozu")]);
        pass(&client, &deleting, &[gateway("sozu")]).await;
        assert!(state.lock().unwrap().requests.is_empty());

        state.lock().unwrap().gateways.clear();
        pass(&client, &deleting, &[]).await;
        assert_eq!(state.lock().unwrap().finalizers(), &json!([]));

        let mut unprotected = deleting;
        unprotected["metadata"]["finalizers"] = json!(["example.net/other"]);
        let (client, state) = mock(Some(unprotected.clone()), vec![gateway("sozu")]);
        pass(&client, &unprotected, &[gateway("sozu")]).await;
        assert!(state.lock().unwrap().requests.is_empty());
    }

    #[tokio::test]
    async fn a_gateway_the_cache_misses_keeps_its_class_held() {
        let held = class(&[FINALIZER]);
        let (client, state) = mock(Some(held.clone()), vec![gateway("sozu")]);
        pass(&client, &held, &[]).await;
        let state = state.lock().unwrap();
        assert_eq!(state.finalizers(), &json!([FINALIZER]));
        assert_eq!(state.patches(), 0);
    }

    /// Another implementation uses the same finalizer on its own classes.
    #[tokio::test]
    async fn on_a_class_of_another_controller_only_our_own_finalizer_is_removed() {
        let held_by = |manager: &str| {
            let mut class = class(&[FINALIZER]);
            class["spec"]["controllerName"] = json!("example.net/controller");
            class["metadata"]["managedFields"] = json!([{
                "manager": manager, "operation": "Update", "fieldsType": "FieldsV1",
                "apiVersion": "gateway.networking.k8s.io/v1",
                "fieldsV1": {"f:metadata": {"f:finalizers": {
                    ".": {}, "v:\"gateway-exists-finalizer.gateway.networking.k8s.io\"": {}
                }}}
            }]);
            class
        };
        let gateways = [gateway("sozu")];
        let theirs = held_by("example.net/controller");
        let (client, state) = mock(Some(theirs.clone()), gateways.to_vec());
        pass(&client, &theirs, &gateways).await;
        assert!(state.lock().unwrap().requests.is_empty());

        let ours = held_by(OURS);
        let (client, state) = mock(Some(ours.clone()), gateways.to_vec());
        pass(&client, &ours, &gateways).await;
        assert_eq!(state.lock().unwrap().finalizers(), &json!([]));

        let mut unmarked = theirs;
        unmarked["metadata"]["finalizers"] = json!([]);
        let (client, state) = mock(Some(unmarked.clone()), gateways.to_vec());
        pass(&client, &unmarked, &gateways).await;
        assert!(state.lock().unwrap().requests.is_empty());
    }

    /// `added_by` recognises our writes only if they are sent under that name.
    #[tokio::test]
    async fn the_finalizer_is_written_under_the_controller_name() {
        let unheld = class(&[]);
        let (client, state) = mock(Some(unheld.clone()), vec![gateway("sozu")]);
        pass(&client, &unheld, &[gateway("sozu")]).await;
        let state = state.lock().unwrap();
        let patch = state.requests.last().unwrap();
        assert!(
            patch.contains("fieldManager=sozu.io%2Fgateway-controller"),
            "{patch}"
        );
    }

    #[tokio::test]
    async fn a_conflict_is_decided_again_on_the_newer_version() {
        // Another writer adds its finalizer in between: both are kept.
        let unheld = class(&[]);
        let (client, state) = mock(Some(unheld.clone()), vec![gateway("sozu")]);
        let mut newer = class(&["example.net/other"]);
        newer["metadata"]["resourceVersion"] = json!("2");
        state.lock().unwrap().replace_before_patch = Some(newer);
        pass(&client, &unheld, &[gateway("sozu")]).await;
        {
            let state = state.lock().unwrap();
            assert_eq!(state.finalizers(), &json!(["example.net/other", FINALIZER]));
            assert_eq!(state.patches(), 2);
        }

        // Another replica wrote the same thing: nothing is left to write.
        let (client, state) = mock(Some(unheld.clone()), vec![gateway("sozu")]);
        let mut newer = class(&[FINALIZER]);
        newer["metadata"]["resourceVersion"] = json!("2");
        state.lock().unwrap().replace_before_patch = Some(newer);
        pass(&client, &unheld, &[gateway("sozu")]).await;
        assert_eq!(state.lock().unwrap().patches(), 1);

        // Given up on after a few attempts; a later pass tries again.
        let (client, state) = mock(Some(unheld.clone()), vec![gateway("sozu")]);
        state.lock().unwrap().conflict_always = true;
        pass(&client, &unheld, &[gateway("sozu")]).await;
        assert_eq!(state.lock().unwrap().patches(), ATTEMPTS);

        // Gone meanwhile: nothing left to protect.
        let (client, state) = mock(None, vec![gateway("sozu")]);
        pass(&client, &unheld, &[gateway("sozu")]).await;
        assert_eq!(state.lock().unwrap().patches(), 0);
    }

    /// One writer, as for GatewayClass status, and it counts the Gateways it
    /// leaves to other instances.
    #[tokio::test]
    async fn only_the_default_instance_writes_and_for_every_gateway() {
        let unheld = class(&[]);
        let gateways = [gateway("sozu")];
        for (scope, patches) in [
            (
                GatewayScope {
                    gateway_scope: Some("tenant/sozu-gw".parse().unwrap()),
                    ..Default::default()
                },
                0,
            ),
            (
                GatewayScope {
                    ingress_only: true,
                    ..Default::default()
                },
                1,
            ),
            (
                GatewayScope {
                    exclude_gateway: vec!["tenant/sozu-gw".parse().unwrap()],
                    ..Default::default()
                },
                1,
            ),
        ] {
            let (client, state) = mock(Some(unheld.clone()), gateways.to_vec());
            let classes = cached(std::slice::from_ref(&unheld));
            settle(&client, OURS, &scope, &classes, &cached(&gateways)).await;
            assert_eq!(state.lock().unwrap().patches(), patches, "{scope:?}");
        }
    }
}
