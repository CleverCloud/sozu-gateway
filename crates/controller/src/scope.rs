//! Ownership of an explicitly provisioned Gateway data plane.
use std::{collections::BTreeSet, fmt, str::FromStr};

use sozu_gw_builder::Inputs;

const GW_GROUP: &str = "gateway.networking.k8s.io";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct GatewayId {
    pub namespace: String,
    pub name: String,
}

/// One label of RFC 1123's grammar, `[a-z0-9]([-a-z0-9]*[a-z0-9])?`, whatever
/// its length: the bound depends on what the label names.
fn rfc1123_label(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
}

/// A namespace name as the apiserver admits it (`IsDNS1123Label`).
fn namespace_name(s: &str) -> bool {
    s.len() <= 63 && rfc1123_label(s)
}

/// A Gateway name as the apiserver admits a custom resource's name
/// (`IsDNS1123Subdomain`): at most 253 characters of dot-separated labels,
/// none of them bounded to 63. A provisioned worker reads its scope at
/// startup, so a check stricter than the apiserver's makes the worker of a
/// Gateway that exists exit before it can give that Gateway any status.
fn gateway_name(s: &str) -> bool {
    s.len() <= 253 && s.split('.').all(rfc1123_label)
}

impl FromStr for GatewayId {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (namespace, name) = value
            .split_once('/')
            .ok_or_else(|| format!("Gateway scope {value:?} must be namespace/name"))?;
        if !namespace_name(namespace) || !gateway_name(name) {
            return Err(format!(
                "Gateway scope {value:?} needs a DNS-1123 label namespace and a DNS-1123 \
                 subdomain Gateway name"
            ));
        }
        Ok(Self {
            namespace: namespace.into(),
            name: name.into(),
        })
    }
}

impl fmt::Display for GatewayId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.name)
    }
}

#[derive(Debug, Clone, Default, clap::Args)]
pub struct GatewayScope {
    /// Serve Ingress only; Gateway instances are provisioned independently.
    #[arg(long, env = "SOZU_GW_INGRESS_ONLY", conflicts_with_all = ["gateway_scope", "exclude_gateway"])]
    pub ingress_only: bool,
    /// Own only this Gateway (namespace/name), excluding Ingress and GatewayClass status.
    #[arg(
        long,
        env = "SOZU_GW_GATEWAY_SCOPE",
        conflicts_with = "exclude_gateway"
    )]
    pub gateway_scope: Option<GatewayId>,
    /// Gateways owned by separate instances (repeatable, or comma-separated).
    #[arg(long, env = "SOZU_GW_EXCLUDE_GATEWAY", value_delimiter = ',')]
    pub exclude_gateway: Vec<GatewayId>,
}

/// The Gateway (namespace, name) a route's `parentRef` or a policy's
/// `ancestorRef` names once the API's defaults fill what it leaves out: the
/// Gateway group and kind, and the namespace of the object holding it. `None`
/// for a reference to anything else.
pub fn named_gateway<'a>(
    own_namespace: &'a str,
    group: Option<&str>,
    kind: Option<&str>,
    namespace: Option<&'a str>,
    name: &'a str,
) -> Option<(&'a str, &'a str)> {
    (group.unwrap_or(GW_GROUP) == GW_GROUP && kind.unwrap_or("Gateway") == "Gateway")
        .then(|| (namespace.unwrap_or(own_namespace), name))
}

impl GatewayScope {
    pub fn validate(&self) -> Result<(), String> {
        let mut seen = BTreeSet::new();
        for gateway in &self.exclude_gateway {
            if !seen.insert(gateway) {
                return Err(format!("Gateway {gateway} is excluded more than once"));
            }
        }
        Ok(())
    }

    pub fn is_default(&self) -> bool {
        self.gateway_scope.is_none()
    }

    /// Does this instance answer ListenerSets? The default one does, for every
    /// Gateway of our class, whatever it excludes and Ingress-only included
    /// (`status::answer_listener_sets_then_scope`). A scoped instance would
    /// leave its refusals behind: it owns no name a `parentRef` moves to, and
    /// a provisioned one stops reconciling with its Gateway.
    pub fn answers_listener_sets(&self) -> bool {
        self.is_default()
    }

    pub fn owns_gateway(&self, namespace: &str, name: &str) -> bool {
        if self.ingress_only {
            return false;
        }
        let matches = |gateway: &GatewayId| gateway.namespace == namespace && gateway.name == name;
        match &self.gateway_scope {
            Some(gateway) => matches(gateway),
            None => !self.exclude_gateway.iter().any(matches),
        }
    }

    pub fn owns_parent(
        &self,
        route_namespace: &str,
        group: Option<&str>,
        kind: Option<&str>,
        namespace: Option<&str>,
        name: &str,
    ) -> bool {
        named_gateway(route_namespace, group, kind, namespace, name)
            .is_some_and(|(namespace, name)| self.owns_gateway(namespace, name))
    }

    pub fn filter_inputs(&self, inputs: &mut Inputs) {
        if !self.is_default() {
            inputs.ingresses.clear();
        }
        inputs.gateways.retain(|gateway| {
            self.owns_gateway(
                gateway.metadata.namespace.as_deref().unwrap_or("default"),
                gateway.metadata.name.as_deref().unwrap_or_default(),
            )
        });
        // Keep route objects and reference caches intact. The builder attaches
        // only to Gateways present above; the status writer still needs routes
        // that lost their last owned parent to remove its stale status entry.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sozu_gw_builder::{build, BuildConfig};
    use std::sync::Arc;

    #[test]
    fn ingress_only_never_claims_gateway_parents() {
        let scope = GatewayScope {
            ingress_only: true,
            ..Default::default()
        };
        assert!(
            scope.is_default(),
            "the default instance still writes GatewayClass status"
        );
        assert!(!scope.owns_gateway("demo", "gw"));
        assert!(!scope.owns_parent("demo", None, None, None, "gw"));
        let mut inputs = Inputs::default();
        inputs.ingresses.push(Arc::new(Default::default()));
        inputs.gateways.push(Arc::new(
            serde_json::from_value(json!({
                "metadata": {"namespace": "demo", "name": "gw"},
                "spec": {"gatewayClassName": "sozu", "listeners": []}
            }))
            .unwrap(),
        ));
        scope.filter_inputs(&mut inputs);
        assert_eq!(inputs.ingresses.len(), 1);
        assert!(inputs.gateways.is_empty());
    }

    #[test]
    fn gateway_ids_reject_ambiguous_or_invalid_names() {
        for name in ["namespace/name", "demo/my.gateway", "ns0/1"] {
            assert!(name.parse::<GatewayId>().is_ok());
        }
        for name in [
            "name", "a/b/c", "/name", "ns/", "Name/gw", "ns/gw_1", "-ns/gw", "ns/a..b",
        ] {
            assert!(name.parse::<GatewayId>().is_err(), "{name}");
        }
        assert!(format!("{}/gw", "a".repeat(64))
            .parse::<GatewayId>()
            .is_err());
        let scope = GatewayScope {
            gateway_scope: None,
            exclude_gateway: vec!["ns/gw".parse().unwrap(); 2],
            ..Default::default()
        };
        assert!(scope.validate().is_err());
    }

    /// Exactly what the apiserver admits: a namespace is a DNS-1123 label (63),
    /// a Gateway name a DNS-1123 subdomain (253), whose labels have no bound of
    /// their own. The conformance suite's `GatewayNameMaximumLength` names its
    /// Gateway with a single 253-character label.
    #[test]
    fn gateway_ids_admit_every_name_the_apiserver_admits() {
        let prefix = "gateway-name-maximum-length-";
        let longest = format!("{prefix}{}", "a".repeat(253 - prefix.len()));
        assert_eq!(longest.len(), 253);
        for (namespace, name) in [
            ("ns".to_owned(), longest.clone()),
            ("n".repeat(63), longest.clone()),
            (
                "ns".into(),
                format!("{}.{}", "a".repeat(64), "b".repeat(188)),
            ),
            ("ns".into(), format!("{}.b", "a".repeat(200))),
            ("ns".into(), "0-a.1".into()),
        ] {
            let id: GatewayId = format!("{namespace}/{name}")
                .parse()
                .unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(
                id,
                GatewayId {
                    namespace: namespace.clone(),
                    name: name.clone()
                }
            );
            let scope = GatewayScope {
                gateway_scope: Some(id),
                ..Default::default()
            };
            assert!(scope.owns_gateway(&namespace, &name));
            assert!(scope.owns_parent("other", None, None, Some(&namespace), &name));
        }
        for value in [
            format!("ns/{longest}a"),
            format!("{}/gw", "n".repeat(64)),
            format!("ns/{}-", "a".repeat(100)),
            format!("ns/-{}", "a".repeat(100)),
            format!("ns/{}.", "a".repeat(100)),
            format!("ns/.{}", "a".repeat(100)),
            format!("ns/{}A", "a".repeat(100)),
            "a.b/gw".into(),
        ] {
            assert!(value.parse::<GatewayId>().is_err(), "{value}");
        }
    }

    #[test]
    fn separate_instances_build_disjoint_routes_and_ignore_ingress() {
        let mut inputs = Inputs::default();
        inputs.gateway_classes.push(Arc::new(
            serde_json::from_value(json!({
                "metadata": {"name":"sozu"}, "spec":{"controllerName":"sozu.io/gateway-controller"}
            }))
            .unwrap(),
        ));
        for name in ["one", "two"] {
            inputs.gateways.push(Arc::new(serde_json::from_value(json!({
                "metadata":{"namespace":"demo","name":name},
                "spec":{"gatewayClassName":"sozu","listeners":[{"name":"http","protocol":"HTTP","port":80}]}
            })).unwrap()));
            inputs.http_routes.push(Arc::new(serde_json::from_value(json!({
                "metadata":{"namespace":"demo","name":name},
                "spec":{"parentRefs":[{"name":name}],"rules":[{"backendRefs":[{"name":name,"port":80}]}]}
            })).unwrap()));
            inputs.services.push(Arc::new(
                serde_json::from_value(json!({
                    "metadata":{"namespace":"demo","name":name},"spec":{"ports":[{"port":80}]}
                }))
                .unwrap(),
            ));
        }
        inputs.ingresses.push(Arc::new(serde_json::from_value(json!({
            "metadata":{"namespace":"demo","name":"ingress"},
            "spec":{"ingressClassName":"sozu","rules":[{"host":"ingress.example.com","http":{"paths":[{
                "path":"/","pathType":"Prefix","backend":{"service":{"name":"one","port":{"number":80}}}
            }]}}]}
        })).unwrap()));
        let child = GatewayScope {
            gateway_scope: Some("demo/two".parse().unwrap()),
            ..Default::default()
        };
        let default = GatewayScope {
            exclude_gateway: vec!["demo/two".parse().unwrap()],
            ..Default::default()
        };
        let mut child_inputs = Inputs {
            ingresses: inputs.ingresses.clone(),
            gateway_classes: inputs.gateway_classes.clone(),
            gateways: inputs.gateways.clone(),
            http_routes: inputs.http_routes.clone(),
            services: inputs.services.clone(),
            ..Default::default()
        };
        child.filter_inputs(&mut child_inputs);
        default.filter_inputs(&mut inputs);
        let child_ir = build(&BuildConfig::default(), &child_inputs).ir;
        let default_ir = build(&BuildConfig::default(), &inputs).ir;
        assert_eq!(child_ir.frontends.len(), 1);
        assert_eq!(default_ir.frontends.len(), 2);
        assert_eq!(
            child_ir.frontends[0].cluster_id.as_deref(),
            Some("demo.two.80")
        );
        assert!(default_ir
            .frontends
            .iter()
            .all(|f| f.cluster_id.as_deref() == Some("demo.one.80")));
        assert!(child_inputs.ingresses.is_empty());
        child_inputs.http_routes.clear();
        let empty = build(&BuildConfig::default(), &child_inputs).ir;
        assert!(empty.frontends.is_empty());
        assert!(!sozu_gw_translator::reconcile(&child_ir, &empty)
            .unwrap()
            .is_empty());
    }

    /// A ListenerSet is answered by the default instance alone, whatever it
    /// excludes and Ingress-only included: the one instance that survives
    /// every Gateway. Scoped instances never answer one, so two instances
    /// never write the same ListenerSet's status.
    #[test]
    fn only_the_default_instance_answers_listener_sets() {
        for (scope, answers) in [
            (GatewayScope::default(), true),
            (
                GatewayScope {
                    exclude_gateway: vec!["infra/gw".parse().unwrap()],
                    ..Default::default()
                },
                true,
            ),
            (
                GatewayScope {
                    ingress_only: true,
                    ..Default::default()
                },
                true,
            ),
            (
                GatewayScope {
                    gateway_scope: Some("infra/gw".parse().unwrap()),
                    ..Default::default()
                },
                false,
            ),
        ] {
            assert_eq!(scope.answers_listener_sets(), answers, "{scope:?}");
        }
    }
}
