//! Tell a Gateway's owner that its instance could not be provisioned.
//!
//! The failure otherwise reaches only this process's log, which the owner of
//! the Gateway usually cannot read: a Warning Event says it on the Gateway
//! whatever failed, and `Programmed: False` / `NoResources` only while no
//! instance exists.
//!
//! **One writer at a time.** The Gateway's status belongs to its instance,
//! which writes every condition from the moment it runs. An instance runs as
//! soon as its Deployment exists, and only this process creates it, so a
//! condition is written here only after a live read found no Deployment, and
//! is handed back to `Pending` once there is one.
//!
//! **Paced.** A status write is itself a Gateway change that wakes the
//! provisioner, and the text of a refusal may differ on every attempt (a
//! webhook quoting a request id). A Gateway already told is therefore told
//! again at most once per [`REPORT_INTERVAL`], unless its spec changed; an
//! Event the apiserver did not take is tried again at that rate.
//!
//! **Best-effort**, like every status write and Event: a failure here is
//! logged and holds back no resource. Only a condition that could not be
//! cleared counts as a failure of the pass, for its short retry: nothing else
//! would bring another one with the periodic resync off.

use tokio::time::Instant;
use tracing::warn;

use super::*;
use crate::{events, status};

pub(super) const REPORT_INTERVAL: Duration = Duration::from_secs(60);

/// What the owner of a failing Gateway was last told, and when.
#[derive(Clone, Default)]
pub(super) struct Reported {
    /// The last Event tried, and its message if the apiserver took it.
    event: Option<(Option<String>, Instant)>,
    /// The Gateway generation the condition was last settled for.
    condition: Option<(Option<i64>, Instant)>,
}

impl Provisioner {
    /// `gateway` is the live object `instance` was derived from.
    pub(super) async fn report_failure(
        &self,
        gateway: &Gateway,
        instance: &Instance,
        error: &anyhow::Error,
    ) {
        let message = failure_message(error);
        let generation = gateway.metadata.generation;
        let mut told = self
            .reported()
            .get(&instance.gateway_uid)
            .cloned()
            .unwrap_or_default();
        let event_due = told.event.as_ref().is_none_or(|(delivered, at)| {
            delivered.as_ref() != Some(&message) && at.elapsed() >= REPORT_INTERVAL
        });
        let mut condition_due = self.status_writes
            && told.condition.is_none_or(|(at_generation, at)| {
                at_generation != generation || at.elapsed() >= REPORT_INTERVAL
            });
        // Handing the condition back is not paced: it may be the resources
        // after the Deployment that fail now, and `NoResources` is then no
        // longer true. It happens once, since only a paced write brings the
        // condition back.
        if condition_due || (self.status_writes && status::reads_provisioning_failure(gateway)) {
            match self.instance_exists(instance).await {
                Ok(true) => {
                    condition_due = false;
                    if let Err(error) = self.release_condition(gateway).await {
                        warn!(gateway = %instance.gateway_name, namespace = %instance.gateway_namespace, %error, "failed to clear the provisioning failure from the Gateway status; will retry");
                    }
                }
                Ok(false) => {}
                Err(error) => {
                    condition_due = false;
                    warn!(gateway = %instance.gateway_name, namespace = %instance.gateway_namespace, error = %format!("{error:#}"), "cannot tell whether the Gateway's instance exists; its status is left alone");
                }
            }
        }
        if !event_due && !condition_due {
            return;
        }
        // A process whose installation was replaced or removed under it fails
        // every Gateway for that reason alone, which is no news of theirs.
        if self.check_installation().await.is_err() {
            return;
        }
        if event_due {
            let delivered =
                events::publish_provisioning_failure(&self.client, gateway, &message).await;
            told.event = Some((delivered.then(|| message.clone()), Instant::now()));
        }
        if condition_due {
            match status::write_provisioning_failure(&self.client, gateway, &message).await {
                // The Gateway changed under the write, and that change brings
                // the next pass: nothing was told yet.
                Err(kube::Error::Api(error)) if error.code == 409 => {}
                result => {
                    told.condition = Some((generation, Instant::now()));
                    if let Err(error) = result {
                        warn!(gateway = %instance.gateway_name, namespace = %instance.gateway_namespace, %error, "failed to write the provisioning failure into the Gateway status");
                    }
                }
            }
        }
        self.reported().insert(instance.gateway_uid.clone(), told);
    }

    /// The instance is provisioned: a failure that comes back is news again.
    /// An error is a condition left on the Gateway, which perhaps nothing else
    /// would overwrite: an instance that cannot be scheduled writes no status.
    pub(super) async fn report_success(
        &self,
        gateway: &Gateway,
        instance: &Instance,
    ) -> Result<(), kube::Error> {
        self.reported().remove(&instance.gateway_uid);
        if self.status_writes {
            self.release_condition(gateway).await?;
        }
        Ok(())
    }

    /// Hand `Programmed` back to the instance. Read from the object already in
    /// hand, not from what this process remembers, so that a failure told
    /// before a restart is cleared too, and a Gateway that reads none costs no
    /// request.
    async fn release_condition(&self, gateway: &Gateway) -> Result<(), kube::Error> {
        if !status::reads_provisioning_failure(gateway) {
            return Ok(());
        }
        status::clear_provisioning_failure(&self.client, gateway).await
    }

    /// A Deployment under the instance's name that is not this Gateway's runs
    /// nothing for it.
    async fn instance_exists(&self, instance: &Instance) -> Result<bool> {
        match request(self.api(Kind::Deployment).get(&instance.name)).await {
            Ok(live) => Ok(self.owned(&live, &instance.gateway_uid)),
            Err(error) if api_code(&error) == Some(404) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) fn reported(&self) -> MutexGuard<'_, BTreeMap<String, Reported>> {
        self.reported.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The failure in the words its owner needs: what could not be provisioned,
/// then the apiserver's own message, without the debug rendering of the reply
/// `kube::Error` appends. Bounded where it is written, by the Event note's and
/// the condition message's own limits.
fn failure_message(error: &anyhow::Error) -> String {
    let mut message = String::from("This Gateway's instance could not be provisioned (retried)");
    for cause in error.chain() {
        message.push_str(": ");
        match cause.downcast_ref::<kube::Error>() {
            // Its source is the same reply again.
            Some(kube::Error::Api(reply)) if !reply.message.is_empty() => {
                message.push_str(&reply.message);
                break;
            }
            _ => message.push_str(&cause.to_string()),
        }
    }
    message
}
