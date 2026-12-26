//! Shadow persistence — survive a controller-only restart without losing the
//! ability to prune orphaned Sōzu state.
//!
//! The shadow (last-applied IR) lives in memory and normally resets to empty
//! when the controller process restarts. Both containers share an `emptyDir`, so
//! if *only* the controller restarts, Sōzu keeps its live state but the
//! controller would re-add everything from an empty baseline and never compute
//! the removes for objects deleted meanwhile.
//!
//! So we persist the shadow to that shared volume, **together with the restart
//! generation of the Sōzu that holds it** (its command-socket identity and live
//! worker PIDs), and reload it on startup only when the Sōzu we find answers
//! with the same socket identity. A Sōzu that restarted while the controller
//! was down recreated its socket, so its generation differs and the persisted
//! shadow is ignored: we start empty and re-apply everything. Any read or parse
//! error falls back to empty too, because re-applying is always correct.
//!
//! The file also says when a batch is on its way: the IR it leads to is written
//! as [`Shadow::pending`] before the first request is sent. A controller that
//! dies in the middle leaves Sōzu somewhere between the two IRs, and only the
//! file can tell the next one, which finishes that batch before anything else
//! (see [`resume`]).
//!
//! An emptiness probe (`save_state` and "is the dump empty?") cannot do this
//! job: with the static HTTP/HTTPS listeners of this deployment a fresh Sōzu
//! already dumps four listener records, so such a probe never reads "empty".

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use sozu_gw_agent::{ApplyError, Request, SozuAgentHandle, SozuError, SozuGeneration};
use sozu_gw_ir::{Certificate, Ir};
use tracing::{debug, info, warn};

/// The last-applied state, paired with the generation of the Sōzu it was
/// applied to. This is also the on-disk format (see [`persist`]).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Shadow {
    /// The generation of the Sōzu that holds `ir`; `None` until a probe has
    /// succeeded, in which case the shadow is not yet proven and a
    /// non-empty `ir` is reset on the first successful probe.
    #[serde(default)]
    pub generation: Option<SozuGeneration>,
    /// The last successfully applied IR (private keys redacted on disk). While
    /// `pending` is set, a certificate without names is one Sōzu may or may
    /// not hold (see [`certificates_in_doubt`]).
    #[serde(default)]
    pub ir: Ir,
    /// The IR a batch was being applied towards, while its outcome is not
    /// known: Sōzu then holds `ir` with some head of that batch on top. Left
    /// out of the file otherwise; a build that predates it ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<Ir>,
    /// How many times Sōzu has refused to finish `pending` (see [`resume`]).
    #[serde(skip)]
    refused_resumes: u32,
}

impl Shadow {
    pub fn empty(generation: Option<SozuGeneration>) -> Self {
        Self {
            generation,
            ..Self::default()
        }
    }

    /// An IR that is empty only when Sōzu holds nothing of ours: a batch in
    /// doubt may have landed on an empty `ir`.
    fn claimed(&self) -> &Ir {
        self.pending
            .as_ref()
            .filter(|pending| **pending != Ir::default())
            .unwrap_or(&self.ir)
    }

    /// Sōzu holds `ir`, and no batch is in doubt.
    fn settle(&mut self, ir: Ir) {
        self.ir = ir;
        self.pending = None;
        self.refused_resumes = 0;
    }
}

/// Load the initial shadow. Returns the persisted last-applied IR only when it
/// is safe to trust: the file is present and readable, and the Sōzu that
/// answered `current` has the same command socket as the one the file was
/// written against. Worker PIDs may differ — a worker that bounced while the
/// controller was down was re-fed the main process's state, so the shadow
/// still describes what Sōzu serves. `current` being `None` means no proof at
/// all, so nothing is resumed.
pub fn load_initial(shadow_file: &str, current: Option<&SozuGeneration>) -> Shadow {
    let empty = Shadow::empty(current.cloned());
    if shadow_file.is_empty() {
        return empty;
    }
    let raw = match std::fs::read_to_string(shadow_file) {
        Ok(s) => s,
        Err(e) => {
            debug!(error = %e, file = %shadow_file, "no persisted shadow; starting empty");
            return empty;
        }
    };
    let persisted = match serde_json::from_str::<Shadow>(&raw) {
        Ok(persisted) => persisted,
        Err(e) => {
            // Also the downgrade path: the IR is a versioned-by-nothing serde
            // enum soup, so a shadow written by a newer controller can carry a
            // variant this one has no name for. Falling back to empty is safe
            // for traffic (everything is re-applied) but loses the baseline, so
            // orphans from before the downgrade are not pruned until an object
            // changes. Widening an IR enum is therefore a compatibility event,
            // not a refactor.
            warn!(error = %e, "persisted shadow is unreadable; will re-apply");
            return empty;
        }
    };
    match (persisted.generation.as_ref(), current) {
        (Some(written_against), Some(current)) if written_against.socket == current.socket => {
            info!(
                file = %shadow_file,
                interrupted_apply = persisted.pending.is_some(),
                "resumed shadow from persisted state (same Sōzu socket)"
            );
            Shadow {
                generation: Some(current.clone()),
                ..persisted
            }
        }
        (Some(written_against), Some(current)) => {
            info!(
                persisted = ?written_against.socket,
                current = ?current.socket,
                "Sōzu's command socket changed since the shadow was written (restarted while the controller was down?); ignoring persisted shadow, will re-apply"
            );
            empty
        }
        (None, _) => {
            info!("persisted shadow carries no Sōzu generation; ignoring it, will re-apply");
            empty
        }
        (_, None) => {
            warn!("could not read Sōzu's generation; ignoring persisted shadow, will re-apply");
            empty
        }
    }
}

/// Outcome of a restart-generation check, for the caller's control flow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationCheck {
    /// The probe succeeded and the generation matches the baseline (or there
    /// was nothing applied to lose); the shadow stands.
    Unchanged,
    /// The probe succeeded, the socket changed under a non-empty shadow,
    /// and the shadow was reset — a full re-apply is due.
    Reset,
    /// The probe failed; nothing was decided. The caller must retry: never
    /// reset (a blind full re-apply) and never conclude "no restart" from an
    /// error.
    ProbeFailed,
}

/// Mid-life counterpart of [`load_initial`]: check Sōzu's *restart generation*
/// against the one the shadow was applied to, and reset the shadow to empty
/// when its command socket changed.
///
/// If the Sōzu container restarts under a live controller (main-process crash;
/// `worker_automatic_restart` only covers workers), it comes back empty while
/// the in-memory shadow still claims everything is applied — the diff stays
/// empty and every request 404s indefinitely. An emptiness probe cannot detect
/// this reliably: any successful add-bearing apply that lands on the restarted
/// Sōzu first (e.g. the tail of the very batch whose reconnect signalled the
/// restart) makes it non-empty again, masking the restart forever. The socket
/// identity is immune to that race: a container restart recreates the command
/// socket even when its new PID namespace reuses the same worker PIDs.
///
/// A changed worker set *alone* does not reset. The main process re-feeds its
/// state to a respawned worker, so the shadow still describes what Sōzu
/// serves; resetting would diff `empty → desired`, which emits only adds — so
/// an object that left the desired state in the meantime would never be
/// removed, and every frontend would be re-added and "repaired" (remove +
/// re-add) for nothing.
///
/// On success the baseline advances to the observed generation. A missing
/// baseline (the startup capture failed) resets too when the shadow is
/// non-empty: with no established generation there is no proof Sōzu still
/// holds what the shadow claims, and one extra full re-apply is the safe way
/// out.
pub async fn check_restart_generation(
    agent: &SozuAgentHandle,
    shadow: &mut Shadow,
) -> GenerationCheck {
    let probe = agent.generation().await;
    if let Err(e) = &probe {
        warn!(error = %e, "could not query Sōzu's generation; keeping the shadow and retrying");
        return GenerationCheck::ProbeFailed;
    }
    let outcome = if should_reset(&probe, shadow.generation.as_ref(), shadow.claimed()) {
        warn!(
            baseline = ?shadow.generation,
            current = ?probe.as_ref().ok(),
            "Sōzu's command socket changed (restarted?); resetting the shadow to re-apply the full state"
        );
        shadow.settle(Ir::default());
        GenerationCheck::Reset
    } else {
        GenerationCheck::Unchanged
    };
    if let Ok(generation) = probe {
        if let Some(known) = &shadow.generation {
            if outcome == GenerationCheck::Unchanged && known.worker_pids != generation.worker_pids
            {
                info!(
                    previous = ?known.worker_pids,
                    current = ?generation.worker_pids,
                    "Sōzu's worker set changed on the same socket (worker restart); keeping the shadow"
                );
            }
        }
        shadow.generation = Some(generation);
    }
    outcome
}

/// Pure reset decision, keyed on (probe result, socket change, shadow
/// emptiness). A probe *error* never resets (a transient failure must not
/// trigger a full blind re-apply — the caller retries), and an empty shadow
/// never resets (nothing applied, nothing to lose). On a successful probe the
/// shadow is reset when the command socket differs from the baseline's — a
/// worker bounce on the same socket does not count — or when no baseline was
/// ever established (an unproven generation under a claimed-applied shadow is
/// not trustworthy).
fn should_reset(
    probe: &Result<SozuGeneration, SozuError>,
    baseline: Option<&SozuGeneration>,
    shadow: &Ir,
) -> bool {
    let Ok(generation) = probe else {
        return false;
    };
    if *shadow == Ir::default() {
        return false;
    }
    match baseline {
        Some(known) => known.socket != generation.socket,
        None => true,
    }
}

/// How long one batch may take (see [`push`]).
#[derive(Debug, Clone, Copy)]
pub struct ApplyBounds {
    /// No request is sent past this, so a slow Sōzu surfaces as a retryable
    /// error instead of stalling the reconcile loop indefinitely.
    pub limit: Duration,
    /// How long the request in flight at the limit may still take to be
    /// answered, so that what the batch landed is known exactly.
    pub grace: Duration,
}

/// The grace covers the 10 s Sōzu's main process gives a silent worker before
/// it answers for it (`worker_timeout`, which the chart leaves at its default).
pub const APPLY_BOUNDS: ApplyBounds = ApplyBounds {
    limit: Duration::from_secs(60),
    grace: Duration::from_secs(15),
};

/// How many times Sōzu may refuse to finish an interrupted batch before the
/// controller goes on without it (see [`resume`]).
const MAX_REFUSED_RESUMES: u32 = 3;

/// Bring Sōzu from the shadow to `desired`: finish the batch an interruption
/// left in doubt, if any (see [`resume`]), then diff, apply, record.
///
/// `desired` is persisted as [`Shadow::pending`] before the first request, so
/// that a controller killed during the apply leaves a trace of it. The shadow
/// advances to `desired`, and is persisted, the moment the socket apply
/// succeeds. On a failure, the deadline included, it becomes the previous
/// applied IR with the requests Sōzu acknowledged replayed onto it, when that
/// describes what Sōzu holds, and stays put otherwise (see
/// [`replay_acknowledged`]). A batch too long for one deadline therefore goes
/// on from where it stopped instead of starting over. `pending` is cleared
/// either way, unless the agent could not tell how far the batch got.
///
/// The emitted requests are not all idempotent, so a retry of the same desired
/// state converges from either baseline thanks to Sōzu's upsert semantics for
/// clusters/backends plus the agent's handling of the rest: already-gone
/// teardowns are tolerated, duplicate frontend adds repaired (remove + re-add
/// on the same route key).
pub async fn push(
    agent: &SozuAgentHandle,
    shadow_file: &str,
    shadow: &mut Shadow,
    desired: &Ir,
    bounds: ApplyBounds,
) -> anyhow::Result<()> {
    if let Some(pending) = shadow.pending.clone() {
        resume(agent, shadow_file, shadow, pending, desired, bounds)
            .await
            .context("finish the batch an interruption left in doubt")?;
    }
    let requests =
        sozu_gw_translator::reconcile(&shadow.ir, desired).context("translate IR to commands")?;
    if requests.is_empty() {
        debug!("reconcile: no socket changes");
        return Ok(());
    }
    shadow.pending = Some(desired.clone());
    persist(shadow_file, shadow);
    let applied = apply(agent, shadow_file, shadow, desired, &requests, bounds).await;
    match &applied {
        Ok(()) => shadow.settle(desired.clone()),
        Err(failure) if outcome_unknown(&failure.cause) => {}
        Err(_) => shadow.pending = None,
    }
    persist(shadow_file, shadow);
    applied.map_err(explained)
}

/// Finish the batch that was on its way from `shadow.ir` to `pending` when
/// the controller stopped, or lost track of it, and record the result.
///
/// Diffing `shadow.ir` against today's desired state instead would say nothing
/// of what that batch had landed and nobody wants any more, which Sōzu would
/// serve until it restarts, nor of what it had removed and is wanted again.
/// Sending the same batch once more does converge, wherever it stopped (see
/// [`push`]), and leaves a known state to diff from.
///
/// Certificates go straight to `desired`'s: the file holds no private key to
/// send `pending`'s with (see [`certificates_in_doubt`]). That makes this
/// another batch than the one on record, so it is recorded in its turn before
/// its first request: cut short as well, its successor must find in doubt the
/// certificates of both.
///
/// A failure keeps `pending`, to be finished on the next pass, since what the
/// first attempt landed is still in doubt. But a batch Sōzu keeps refusing must
/// not hold back every later change, the one that fixes it included: after
/// [`MAX_REFUSED_RESUMES`] refusals the controller goes on from what is
/// recorded, as it does after any other refused batch.
async fn resume(
    agent: &SozuAgentHandle,
    shadow_file: &str,
    shadow: &mut Shadow,
    pending: Ir,
    desired: &Ir,
    bounds: ApplyBounds,
) -> anyhow::Result<()> {
    warn!(
        "the last batch was interrupted before its outcome was recorded; applying it again first"
    );
    let held = Ir {
        certificates: certificates_in_doubt(&shadow.ir.certificates, &pending.certificates),
        ..shadow.ir.clone()
    };
    let target = Ir {
        certificates: desired.certificates.clone(),
        ..pending
    };
    let requests =
        sozu_gw_translator::reconcile(&held, &target).context("translate IR to commands")?;
    shadow.ir = held;
    shadow.pending = Some(target.clone());
    persist(shadow_file, shadow);
    if let Err(failure) = apply(agent, shadow_file, shadow, &target, &requests, bounds).await {
        if matches!(failure.cause, SozuError::Failure(_)) {
            shadow.refused_resumes += 1;
            if shadow.refused_resumes >= MAX_REFUSED_RESUMES {
                warn!(
                    refusals = shadow.refused_resumes,
                    "sozu keeps refusing the interrupted batch; going on without it: what it \
                     landed before the interruption and is no longer wanted may stay until sozu \
                     restarts"
                );
                shadow.settle(shadow.ir.clone());
                persist(shadow_file, shadow);
            }
        }
        return Err(explained(failure));
    }
    shadow.settle(target);
    persist(shadow_file, shadow);
    Ok(())
}

/// The certificates to diff from when a batch from `applied` to `pending`
/// stopped somewhere: those the batch did not touch, as they are, and those it
/// did, without any name. The diff then removes the latter when no longer
/// wanted, which Sōzu accepts for a certificate it does not hold, and otherwise
/// replaces each with itself, which installs it with the wanted names and
/// chain whether Sōzu holds it or not. An add would not do: Sōzu ignores one
/// for a certificate it holds, whatever the names. One already without a name
/// in `applied` stays so until a batch that settles it lands; each is listed
/// once, however many times the batch is resumed.
fn certificates_in_doubt(applied: &[Certificate], pending: &[Certificate]) -> Vec<Certificate> {
    // Everything but the key, which the file never holds.
    fn identity(c: &Certificate) -> (SocketAddr, &str, &[String], &[String]) {
        (c.listener, &c.certificate, &c.chain, &c.names)
    }
    let before: BTreeSet<_> = applied.iter().map(identity).collect();
    let after: BTreeSet<_> = pending.iter().map(identity).collect();
    let mut listed = BTreeSet::new();
    applied
        .iter()
        .chain(pending)
        .filter_map(|c| {
            let untouched = before.contains(&identity(c)) && after.contains(&identity(c));
            let names: &[String] = if untouched { &c.names } else { &[] };
            listed
                .insert((c.listener, &c.certificate, &c.chain, names))
                .then(|| Certificate {
                    names: names.to_vec(),
                    ..c.clone()
                })
        })
        .collect()
}

/// Whether nothing says how far the batch got: its last request may still land.
fn outcome_unknown(cause: &SozuError) -> bool {
    matches!(cause, SozuError::Unsettled(_) | SozuError::WorkerGone)
}

fn explained(failure: ApplyError) -> anyhow::Error {
    let context = match failure.cause {
        SozuError::Abandoned { .. } | SozuError::Unsettled(_) => {
            "timed out applying requests to sozu"
        }
        _ => "apply requests to sozu",
    };
    anyhow::Error::new(failure).context(context)
}

/// Send `requests`, the diff from the shadow to `target`. On a failure, replay
/// what Sōzu acknowledged onto the shadow.
async fn apply(
    agent: &SozuAgentHandle,
    shadow_file: &str,
    shadow: &mut Shadow,
    target: &Ir,
    requests: &[Request],
    bounds: ApplyBounds,
) -> Result<(), ApplyError> {
    info!(
        clusters = target.clusters.len(),
        backends = target.backends.len(),
        frontends = target.frontends.len(),
        certificates = target.certificates.len(),
        requests = requests.len(),
        "applying changes to sozu"
    );
    let applied = agent
        .apply_within(requests.to_vec(), bounds.limit, bounds.grace)
        .await;
    if let Err(failure) = &applied {
        // Sōzu holds what it acknowledged before the batch stopped: the
        // shadow must record it, removals and adds alike, or a desired
        // state that wants a removed object again, or drops an added one,
        // diffs to nothing for it. It does when the IR can describe the
        // result; otherwise it stays put.
        if replay_acknowledged(shadow_file, shadow, target, requests, failure.replayable) {
            warn!(
                acknowledged = failure.applied,
                recorded = failure.replayable,
                requests = requests.len(),
                "sozu applied part of the batch; the shadow now records what it acknowledged"
            );
        }
    }
    applied
}

/// After a batch failed part-way, replay onto the shadow the first
/// `acknowledged` requests of `batch`, the head whose effect on Sōzu's main
/// process the agent established (`sozu_gw_agent::ApplyError::replayable`),
/// with [`sozu_gw_translator::replay_if_exact`] and `desired`, the IR the
/// batch was diffed towards, and persist it when that changed anything.
/// Returns whether it did. The generation is left alone: this is the same
/// Sōzu, and a restart is the generation check's to find.
///
/// The unchanged shadow would treat what Sōzu acknowledged as never sent. A
/// removal it still lists makes an object the desired state wants again
/// diff to nothing and stay missing; on Sōzu 2.3, a backend added to a
/// cluster the batch removed goes out without its `AddCluster` and is
/// refused `ClusterNotFound` on every reconcile. An add it misses makes an
/// object the desired state drops again diff to nothing, and Sōzu keeps it.
/// The count only covers requests Sōzu acknowledged, and stops before a
/// teardown settled as already gone without proof that the main process
/// dropped the object (see `sozu_gw_agent::ApplyError`), so the replay
/// records nothing the main process may not have done.
///
/// The replay is adopted only when the IR it gives describes exactly the
/// routing state those requests left. Some states have no IR spelling (a
/// layer-4 listener held without its frontend, a cluster upserted without
/// the UDP affinity its remaining UDP frontend implies), and a baseline that
/// misdescribes Sōzu diffs some desired state to nothing where it must not.
/// The shadow then stays as it was, the baseline the controller diffed from
/// before it replayed anything.
///
/// A count past the end of the batch cannot come from the agent; it is read
/// as nothing acknowledged rather than trusted.
pub fn replay_acknowledged(
    shadow_file: &str,
    shadow: &mut Shadow,
    desired: &Ir,
    batch: &[Request],
    acknowledged: usize,
) -> bool {
    let Some(applied) = batch.get(..acknowledged) else {
        warn!(
            acknowledged,
            requests = batch.len(),
            "sozu acknowledged more requests than the batch held; keeping the shadow"
        );
        return false;
    };
    let Some(replayed) = sozu_gw_translator::replay_if_exact(&shadow.ir, desired, applied) else {
        warn!(
            acknowledged,
            requests = batch.len(),
            "the requests sozu acknowledged leave a state the IR cannot describe; keeping the \
             shadow as it was before the batch"
        );
        return false;
    };
    if replayed == shadow.ir {
        return false;
    }
    shadow.ir = replayed;
    persist(shadow_file, shadow);
    true
}

/// Persist the shadow. Best-effort: a write failure must never fail a reconcile.
///
/// Written atomically — temp file in the same directory, `sync_all`, then
/// `rename` over the target — so a crash mid-write can never leave a truncated
/// JSON behind. A torn shadow would parse-fail on restart and fall back to a
/// full re-apply against a Sōzu that still holds state, which is exactly the
/// divergence this file exists to avoid.
///
/// TLS private keys are stripped before writing: the previous side of a diff
/// only ever needs a certificate's public identity (PEM → fingerprint, SNI
/// names, listener) — Add/Replace requests are always built from the freshly
/// built *desired* IR, whose keys come straight from the Secrets. Persisting
/// keys would put every tenant's private key at rest on the shared volume for
/// zero functional benefit.
pub fn persist(shadow_file: &str, shadow: &Shadow) {
    if shadow_file.is_empty() {
        return;
    }
    let redacted = Shadow {
        generation: shadow.generation.clone(),
        ir: redact_private_keys(&shadow.ir),
        pending: shadow.pending.as_ref().map(redact_private_keys),
        refused_resumes: 0,
    };
    let bytes = match serde_json::to_vec(&redacted) {
        Ok(bytes) => bytes,
        Err(e) => {
            warn!(error = %e, "failed to serialize shadow");
            return;
        }
    };
    // A predictable sibling name is fine: the directory is a private shared
    // volume and only one controller writes there.
    let tmp_file = format!("{shadow_file}.tmp");
    if let Err(e) = write_atomically(shadow_file, &tmp_file, &bytes) {
        warn!(error = %e, file = %shadow_file, "failed to persist shadow");
        // Best-effort cleanup so a failed attempt leaves no stale temp behind.
        let _ = std::fs::remove_file(&tmp_file);
    }
}

/// The IR with every certificate's private key blanked — what [`persist`]
/// actually writes. A reloaded key-less shadow still identifies its
/// certificates (the diff works on fingerprints computed from the public PEM),
/// so it diffs cleanly against a freshly built desired IR.
fn redact_private_keys(shadow: &Ir) -> Ir {
    let mut redacted = shadow.clone();
    for cert in &mut redacted.certificates {
        cert.key = String::new();
    }
    redacted
}

/// Write `bytes` to `tmp_file`, fsync it, then rename it over `target` (an
/// atomic replace on the same filesystem — the volume the temp name shares).
fn write_atomically(target: &str, tmp_file: &str, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut file = std::fs::File::create(tmp_file)?;
    file.write_all(bytes)?;
    // Flush to disk before the rename, so the rename can never publish a file
    // whose content is still only in the page cache.
    file.sync_all()?;
    drop(file);
    std::fs::rename(tmp_file, target)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_only_on_a_successful_probe_showing_a_new_generation() {
        let generation = |pids| SozuGeneration {
            socket: sozu_gw_agent::SocketIdentity {
                device: 1,
                inode: 10,
                changed_secs: 1,
                changed_nanos: 0,
            },
            worker_pids: std::collections::BTreeSet::from(pids),
        };
        let applied = Ir {
            clusters: vec![sozu_gw_ir::Cluster {
                id: "demo.web.80".into(),
                load_balancing: sozu_gw_ir::LbAlgorithm::default(),
                sticky_session: false,
                https_redirect: false,
                max_connections_per_ip: None,
                retry_after: None,
                http2: false,
                health_check: None,
            }],
            ..Default::default()
        };
        let empty = Ir::default();
        let baseline = generation([101, 102]);

        // Sōzu's main process restarted: it recreated its command socket.
        let mut restarted = generation([201, 202]);
        restarted.socket.inode += 7;
        restarted.socket.changed_secs += 1;
        assert!(should_reset(&Ok(restarted), Some(&baseline), &applied));
        // The same PID set can never mask that: only the socket is compared.
        let mut same_pids_new_socket = baseline.clone();
        same_pids_new_socket.socket.changed_secs += 1;
        assert!(should_reset(
            &Ok(same_pids_new_socket),
            Some(&baseline),
            &applied
        ));
        // A worker bounce on the same socket (`worker_automatic_restart`) does
        // NOT reset: the main process re-feeds its state to the new worker, so
        // the shadow still describes what Sōzu serves — and a reset would diff
        // `empty → desired`, never removing what left the desired state since.
        assert!(!should_reset(
            &Ok(generation([101, 103])),
            Some(&baseline),
            &applied
        ));
        // Container restarts can reuse every PID; a new socket still resets.
        let mut replaced_socket = baseline.clone();
        replaced_socket.socket.inode += 1;
        assert!(should_reset(
            &Ok(replaced_socket),
            Some(&baseline),
            &applied
        ));
        // Even if the filesystem reuses the inode, a later ctime distinguishes it.
        let mut reused_inode = baseline.clone();
        reused_inode.socket.changed_nanos += 1;
        assert!(should_reset(&Ok(reused_inode), Some(&baseline), &applied));
        // Same socket and worker set: a transient reconnect preserves the shadow.
        assert!(!should_reset(
            &Ok(baseline.clone()),
            Some(&baseline),
            &applied
        ));
        // Nothing was ever applied: nothing a restarted Sōzu could have lost.
        let mut restarted_again = generation([201, 202]);
        restarted_again.socket.inode += 1;
        assert!(!should_reset(&Ok(restarted_again), Some(&baseline), &empty));
        // A probe error must never trigger a full blind re-apply — the caller
        // keeps the reconnect pending and retries.
        assert!(!should_reset(
            &Err(sozu_gw_agent::SozuError::WorkerGone),
            Some(&baseline),
            &applied
        ));
        // No baseline was ever captured while the shadow claims applied state:
        // the generation is unproven, so reset (one extra full re-apply).
        assert!(should_reset(&Ok(baseline.clone()), None, &applied));
        // ... but an empty shadow with no baseline is just a fresh start.
        assert!(!should_reset(&Ok(baseline), None, &empty));
    }

    /// A Sōzu that restarts under a batch in doubt lost what that batch
    /// landed, whichever of the two IRs is the empty one.
    #[test]
    fn a_pending_batch_is_something_a_restarted_sozu_lost() {
        let of = |ir: Ir, pending: Option<Ir>| Shadow {
            ir,
            pending,
            ..Default::default()
        };
        let empty = Ir::default;
        for (shadow, holds) in [
            (of(empty(), None), false),
            (of(empty(), Some(applied_ir())), true),
            (of(applied_ir(), Some(empty())), true),
            (of(applied_ir(), None), true),
        ] {
            assert_eq!(*shadow.claimed() != empty(), holds, "{shadow:?}");
        }
    }

    #[tokio::test]
    async fn failed_generation_probe_keeps_the_baseline_and_shadow() {
        let agent =
            SozuAgentHandle::spawn("/nonexistent/sozu-generation.sock").expect("spawn agent");
        let mut baseline = Some(SozuGeneration {
            socket: sozu_gw_agent::SocketIdentity {
                device: 1,
                inode: 10,
                changed_secs: 1,
                changed_nanos: 0,
            },
            worker_pids: std::collections::BTreeSet::from([7, 8]),
        });
        let mut shadow = Ir {
            clusters: vec![sozu_gw_ir::Cluster {
                id: "demo.web.80".into(),
                load_balancing: sozu_gw_ir::LbAlgorithm::default(),
                sticky_session: false,
                https_redirect: false,
                max_connections_per_ip: None,
                retry_after: None,
                http2: false,
                health_check: None,
            }],
            ..Default::default()
        };
        let mut state = Shadow {
            generation: baseline.take(),
            ir: shadow.clone(),
            ..Default::default()
        };
        let before = state.clone();
        assert_eq!(
            check_restart_generation(&agent, &mut state).await,
            GenerationCheck::ProbeFailed
        );
        assert_eq!(state, before);
        shadow = state.ir;
        let _ = shadow;
    }

    #[test]
    fn persist_replaces_an_existing_file_and_leaves_no_temp_behind() {
        let file = std::env::temp_dir().join(format!(
            "sozu-gw-shadow-persist-{}.json",
            std::process::id()
        ));
        let path = file.to_str().expect("utf-8 temp path");
        let tmp = format!("{path}.tmp");

        // An existing baseline from a previous apply, plus a stale temp file
        // from a hypothetical earlier crash: persist must replace the former
        // and consume the latter.
        std::fs::write(&file, b"{not even json").expect("seed old shadow");
        std::fs::write(&tmp, b"stale").expect("seed stale temp");

        let ir = Ir {
            clusters: vec![sozu_gw_ir::Cluster {
                id: "demo.web.80".into(),
                load_balancing: sozu_gw_ir::LbAlgorithm::default(),
                sticky_session: false,
                https_redirect: true,
                max_connections_per_ip: None,
                retry_after: None,
                http2: false,
                health_check: None,
            }],
            ..Default::default()
        };
        let shadow = Shadow {
            generation: Some(generation_fixture([7, 8])),
            ir,
            ..Default::default()
        };
        persist(path, &shadow);

        let raw = std::fs::read_to_string(&file).expect("shadow file present");
        let back: Shadow = serde_json::from_str(&raw).expect("persisted shadow parses");
        assert_eq!(back, shadow, "the target must hold exactly the new shadow");
        assert!(
            !std::path::Path::new(&tmp).exists(),
            "the temp file must be renamed away, never left behind"
        );

        let _ = std::fs::remove_file(&file);
    }

    /// A real (test-fixture) certificate, so the translator can fingerprint it.
    const CERT_A: &str = include_str!("../../translator/tests/fixtures/cert_a.pem");
    const KEY_A: &str = include_str!("../../translator/tests/fixtures/key_a.pem");

    fn ir_with_certificate() -> Ir {
        Ir {
            certificates: vec![sozu_gw_ir::Certificate {
                listener: "0.0.0.0:8443".parse().expect("addr"),
                certificate: CERT_A.to_string(),
                chain: vec![],
                key: KEY_A.to_string(),
                names: vec!["app.example.com".to_string()],
            }],
            ..Default::default()
        }
    }

    #[test]
    fn persisted_shadow_contains_no_private_key_material() {
        let file =
            std::env::temp_dir().join(format!("sozu-gw-shadow-redact-{}.json", std::process::id()));
        let path = file.to_str().expect("utf-8 temp path");

        persist(
            path,
            &Shadow {
                generation: Some(generation_fixture([7, 8])),
                ir: ir_with_certificate(),
                pending: Some(ir_with_certificate()),
                ..Default::default()
            },
        );

        let raw = std::fs::read_to_string(&file).expect("shadow file present");
        assert!(
            !raw.contains("PRIVATE KEY"),
            "no private-key material may reach the persisted shadow"
        );
        let back: Shadow = serde_json::from_str(&raw).expect("persisted shadow parses");
        assert!(back.ir.certificates[0].key.is_empty());
        assert!(back.pending.unwrap().certificates[0].key.is_empty());
        assert_eq!(
            back.ir.certificates[0].certificate, CERT_A,
            "the public identity must survive redaction"
        );

        let _ = std::fs::remove_file(&file);
    }

    #[test]
    fn a_reloaded_keyless_shadow_diffs_cleanly_against_the_desired_ir() {
        // Simulate a controller restart: the persisted (key-less) shadow is
        // reloaded and diffed against a freshly built IR that carries the key.
        // Nothing changed, so the diff must be empty — proving the previous
        // side never needs the private key.
        let desired = ir_with_certificate();
        let reloaded: Ir =
            serde_json::from_str(&serde_json::to_string(&redact_private_keys(&desired)).unwrap())
                .expect("redacted shadow parses");

        let requests = sozu_gw_translator::reconcile(&reloaded, &desired)
            .expect("a key-less previous side must not fail the diff");
        // `Debug`, deliberately, and not JSON like the translator's golden tests:
        // since sozu-command-lib 2.2.1 it prints the certificate as lengths and
        // counts, which names the request without putting the fixture's private
        // key in the failure output — in the one test whose whole subject is
        // that key material does not escape.
        assert!(
            requests.is_empty(),
            "an unchanged cert must yield no requests: {requests:?}"
        );
    }

    /// An IR written by an older controller must still parse.
    ///
    /// The `ir` half of the shadow file is a bare `Ir` with no version field, so every field added
    /// since has to carry `#[serde(default)]`. That is a convention, and a
    /// convention is not a guarantee: this fixture is the guarantee. It is
    /// **frozen** — never regenerate it to make the test pass, because the
    /// whole point is that it predates the fields under test.
    ///
    /// Failing it means an upgrade silently discards the persisted baseline
    /// (`load_initial` falls back to an empty `Ir`) and re-applies everything
    /// without pruning, leaving orphaned state in Sōzu.
    #[test]
    fn a_shadow_from_an_older_controller_still_parses() {
        let raw = include_str!("../tests/fixtures/shadow-v0.2.json");
        let ir: Ir = serde_json::from_str(raw)
            .expect("an older shadow must stay readable; a new Ir field needs #[serde(default)]");
        assert_eq!(ir.clusters.len(), 1);
        assert_eq!(ir.frontends.len(), 1);
        assert_eq!(ir.backends.len(), 1);
        // Fields that did not exist when the fixture was written default
        // cleanly rather than failing the parse.
        assert!(ir.l4_frontends.is_empty());
        assert!(ir.clusters[0].max_connections_per_ip.is_none());
        assert!(!ir.clusters[0].http2);
        assert!(ir.clusters[0].health_check.is_none());
        assert!(ir.frontends[0].filters.redirect.is_none());
        assert!(!ir.frontends[0].path_only);

        // The envelope around it, from before `pending`: no batch in doubt.
        let generation = serde_json::to_string(&generation_fixture([7, 8])).unwrap();
        let envelope = format!(r#"{{"generation":{generation},"ir":{raw}}}"#);
        let shadow: Shadow = serde_json::from_str(&envelope).expect("an older envelope parses");
        assert_eq!(shadow.ir, ir);
        assert_eq!(shadow.pending, None);
    }

    /// A build from before `pending` reads the file as it always did: the
    /// field is absent once a batch has settled, and ignored whole when it is
    /// there, values that build has no name for included.
    #[test]
    fn an_older_controller_ignores_the_pending_ir() {
        /// The envelope as that build declares it.
        #[derive(Deserialize)]
        struct Older {
            #[serde(default)]
            generation: Option<SozuGeneration>,
            #[serde(default)]
            ir: Ir,
        }
        let mut shadow = Shadow {
            generation: Some(generation_fixture([7, 8])),
            ir: applied_ir(),
            ..Default::default()
        };
        let mut json = serde_json::to_value(&shadow).unwrap();
        let mut keys: Vec<_> = json.as_object().unwrap().keys().collect();
        keys.sort();
        assert_eq!(keys, ["generation", "ir"]);

        shadow.pending = Some(applied_ir());
        json = serde_json::to_value(&shadow).unwrap();
        json["pending"]["clusters"][0]["load_balancing"] = "FromTheFuture".into();
        let older: Older = serde_json::from_value(json).expect("still readable");
        assert_eq!(older.generation, shadow.generation);
        assert_eq!(older.ir, shadow.ir);
    }

    /// A cluster without a health check is written exactly as before the
    /// field existed, so turning the feature on is the only thing that
    /// changes a persisted shadow; one with a check survives the round trip,
    /// probe port or not.
    #[test]
    fn a_health_check_is_persisted_only_when_there_is_one() {
        let json = serde_json::to_string(&applied_ir()).unwrap();
        assert!(!json.contains("health_check"), "{json}");

        let mut ir = applied_ir();
        let check = sozu_gw_ir::HealthCheck {
            interval_secs: 3,
            timeout_secs: 2,
            healthy_threshold: 2,
            unhealthy_threshold: 2,
            port: None,
        };
        ir.clusters[0].health_check = Some(check.clone());
        let json = serde_json::to_string(&ir).unwrap();
        assert!(
            !json.contains("\"port\""),
            "an unset probe port is skipped: {json}"
        );
        assert_eq!(serde_json::from_str::<Ir>(&json).unwrap(), ir);
        ir.clusters[0].health_check = Some(sozu_gw_ir::HealthCheck {
            port: Some(9187),
            ..check
        });
        let json = serde_json::to_string(&ir).unwrap();
        assert_eq!(serde_json::from_str::<Ir>(&json).unwrap(), ir);
    }

    #[test]
    fn shadow_round_trips_through_json() {
        // A representative IR must survive serialize -> deserialize unchanged, so
        // a resumed shadow diffs cleanly against a freshly-built desired IR.
        let ir = Ir {
            clusters: vec![sozu_gw_ir::Cluster {
                id: "demo.web.80".into(),
                load_balancing: sozu_gw_ir::LbAlgorithm::LeastLoaded,
                sticky_session: true,
                https_redirect: false,
                max_connections_per_ip: Some(100),
                retry_after: Some(5),
                http2: true,
                health_check: None,
            }],
            ..Default::default()
        };
        let json = serde_json::to_string(&ir).unwrap();
        let back: Ir = serde_json::from_str(&json).unwrap();
        assert_eq!(ir, back);
    }

    /// `http2` is written only for a cluster that sets it, so a gateway with
    /// no `kubernetes.io/h2c` backend persists exactly the file the previous
    /// controller wrote, and a downgrade reads it unchanged.
    #[test]
    fn http2_is_persisted_only_when_set() {
        let mut ir = applied_ir();
        let plain = serde_json::to_value(&ir).unwrap();
        assert!(plain["clusters"][0].get("http2").is_none(), "{plain}");
        ir.clusters[0].http2 = true;
        let h2c = serde_json::to_value(&ir).unwrap();
        assert_eq!(h2c["clusters"][0]["http2"], true);
    }

    fn generation_fixture(pids: [i32; 2]) -> SozuGeneration {
        SozuGeneration {
            socket: sozu_gw_agent::SocketIdentity {
                device: 1,
                inode: 10,
                changed_secs: 1,
                changed_nanos: 0,
            },
            worker_pids: std::collections::BTreeSet::from(pids),
        }
    }

    fn applied_ir() -> Ir {
        Ir {
            clusters: vec![sozu_gw_ir::Cluster {
                id: "demo.web.80".into(),
                load_balancing: sozu_gw_ir::LbAlgorithm::default(),
                sticky_session: false,
                https_redirect: false,
                max_connections_per_ip: None,
                retry_after: None,
                http2: false,
                health_check: None,
            }],
            ..Default::default()
        }
    }

    fn temp_shadow_path(name: &str) -> String {
        std::env::temp_dir()
            .join(format!("sozu-gw-shadow-{name}-{}.json", std::process::id()))
            .to_str()
            .expect("utf-8 temp path")
            .to_string()
    }

    /// The whole point of persisting the generation: a Sōzu that restarted
    /// while the controller was down has a new command socket, and the file
    /// written against the old one must not be trusted.
    #[test]
    fn load_initial_ignores_a_shadow_written_against_another_socket() {
        let path = temp_shadow_path("other-socket");
        let written = generation_fixture([7, 8]);
        persist(
            &path,
            &Shadow {
                generation: Some(written.clone()),
                ir: applied_ir(),
                ..Default::default()
            },
        );
        let mut restarted = written.clone();
        restarted.socket.changed_secs += 1; // same PIDs, new socket
        let loaded = load_initial(&path, Some(&restarted));
        assert_eq!(loaded.ir, Ir::default(), "a restarted Sōzu holds nothing");
        assert_eq!(loaded.generation, Some(restarted));
        let _ = std::fs::remove_file(&path);
    }

    /// A worker that bounced while the controller was down was re-fed the
    /// main process's state: same socket, other PIDs, shadow still valid.
    #[test]
    fn load_initial_resumes_on_the_same_socket_even_with_new_worker_pids() {
        let path = temp_shadow_path("same-socket");
        persist(
            &path,
            &Shadow {
                generation: Some(generation_fixture([7, 8])),
                ir: applied_ir(),
                ..Default::default()
            },
        );
        let current = generation_fixture([9, 10]);
        let loaded = load_initial(&path, Some(&current));
        assert_eq!(loaded.ir, applied_ir());
        assert_eq!(
            loaded.generation,
            Some(current),
            "the resumed shadow adopts the generation that was actually observed"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn load_initial_without_a_generation_proof_starts_empty() {
        let path = temp_shadow_path("no-proof");
        persist(
            &path,
            &Shadow {
                generation: Some(generation_fixture([7, 8])),
                ir: applied_ir(),
                ..Default::default()
            },
        );
        let loaded = load_initial(&path, None);
        assert_eq!(loaded, Shadow::empty(None));
        let _ = std::fs::remove_file(&path);
    }

    /// A file from before the envelope (a bare `Ir`, or an envelope without a
    /// generation) carries no proof and is ignored.
    #[test]
    fn load_initial_ignores_a_shadow_without_a_generation() {
        let path = temp_shadow_path("bare-ir");
        std::fs::write(&path, serde_json::to_vec(&applied_ir()).unwrap()).unwrap();
        let current = generation_fixture([7, 8]);
        let loaded = load_initial(&path, Some(&current));
        assert_eq!(loaded.ir, Ir::default());
        let _ = std::fs::remove_file(&path);
    }

    /// After a failed batch the shadow becomes the previous one with the
    /// requests Sōzu acknowledged replayed onto it, adds included, keeps its
    /// generation, and is persisted only when that changed it, so a
    /// controller restart resumes from the same baseline.
    #[test]
    fn a_failed_batch_replays_what_sozu_acknowledged_onto_the_shadow() {
        let path = temp_shadow_path("partial-apply");
        let _ = std::fs::remove_file(&path);
        let backend = |n: u8| sozu_gw_ir::Backend {
            cluster_id: "demo.web.80".into(),
            backend_id: format!("demo.web.80-{n}"),
            address: std::net::SocketAddr::from(([10, 0, 0, n], 80)),
            weight: None,
            sticky_id: None,
        };
        let mut applied = applied_ir();
        applied.backends.push(backend(1));
        let mut desired = applied_ir();
        desired.backends.push(backend(2));
        // The new backend goes in, then the old one out.
        let batch = sozu_gw_translator::reconcile(&applied, &desired).expect("translate");
        assert_eq!(batch.len(), 2);
        let generation = Some(generation_fixture([7, 8]));
        let fresh = || Shadow {
            generation: generation.clone(),
            ir: applied.clone(),
            ..Default::default()
        };

        let mut shadow = fresh();
        assert!(!replay_acknowledged(
            &path,
            &mut shadow,
            &desired,
            &batch,
            0
        ));
        assert!(
            !replay_acknowledged(&path, &mut shadow, &desired, &batch, batch.len() + 1),
            "a count past the batch is not trusted"
        );
        assert_eq!(shadow, fresh());
        assert!(
            !std::path::Path::new(&path).exists(),
            "an unchanged shadow is not rewritten"
        );

        assert!(replay_acknowledged(&path, &mut shadow, &desired, &batch, 1));
        let mut both = applied.clone();
        both.backends.push(backend(2));
        assert_eq!(shadow.ir, both, "the new backend's add was acknowledged");
        assert_eq!(shadow.generation, generation);
        let raw = std::fs::read_to_string(&path).expect("shadow file present");
        let persisted: Shadow = serde_json::from_str(&raw).expect("persisted shadow parses");
        assert_eq!(persisted, shadow);

        let mut shadow = fresh();
        assert!(replay_acknowledged(&path, &mut shadow, &desired, &batch, 2));
        assert_eq!(shadow.ir, desired);
        let _ = std::fs::remove_file(&path);
    }

    /// A path-only route is persisted with its flag and reloaded as it was,
    /// so a restarted controller diffs from the rule kind Sōzu holds; one
    /// that is not is written without it, as a shadow from before the flag
    /// was, and reads back as the `REGEX` Sōzu held then. A controller
    /// restarted alone onto this build moves such a route from its `R` key
    /// to its `Q` key in one batch; a failure between the two persists the
    /// state Sōzu was left in, the route under neither key.
    #[test]
    fn a_path_only_route_is_persisted_with_its_kind_and_a_legacy_one_reads_as_regex() {
        let path = temp_shadow_path("path-only");
        let _ = std::fs::remove_file(&path);
        let route = |path_only| sozu_gw_ir::Frontend {
            hostname: "app.example.com".into(),
            path: sozu_gw_ir::PathMatch::Exact("/v1".into()),
            method: None,
            cluster_id: Some("demo.web.80".into()),
            tls: false,
            listener: "0.0.0.0:8080".parse().expect("listener"),
            filters: Default::default(),
            header_matches: vec![],
            path_only,
        };
        let mut legacy = applied_ir();
        legacy.frontends.push(route(false));
        let mut desired = applied_ir();
        desired.frontends.push(route(true));
        let json = serde_json::to_string(&legacy).unwrap();
        assert!(!json.contains("path_only"), "{json}");
        assert_eq!(serde_json::from_str::<Ir>(&json).unwrap(), legacy);

        let batch = sozu_gw_translator::reconcile(&legacy, &desired).expect("translate");
        assert_eq!(batch.len(), 2, "the R key out, then the Q key in");
        let generation = Some(generation_fixture([7, 8]));
        let fresh = || Shadow {
            generation: generation.clone(),
            ir: legacy.clone(),
            ..Default::default()
        };
        let reload = || -> Shadow {
            let raw = std::fs::read_to_string(&path).expect("shadow file present");
            serde_json::from_str(&raw).expect("persisted shadow parses")
        };

        let mut shadow = fresh();
        assert!(replay_acknowledged(&path, &mut shadow, &desired, &batch, 1));
        assert_eq!(shadow.ir, applied_ir(), "under neither key");
        assert_eq!(reload(), shadow);

        let mut shadow = fresh();
        assert!(replay_acknowledged(&path, &mut shadow, &desired, &batch, 2));
        assert_eq!(shadow.ir, desired);
        let raw = std::fs::read_to_string(&path).expect("shadow file present");
        assert!(raw.contains("\"path_only\":true"), "{raw}");
        let reloaded = reload();
        assert_eq!(reloaded, shadow);
        assert!(sozu_gw_translator::reconcile(&reloaded.ir, &desired)
            .expect("translate")
            .is_empty());
        let _ = std::fs::remove_file(&path);
    }

    /// A replay that would misdescribe Sōzu is not adopted: the cluster's
    /// upsert dropped the UDP affinity its route implies, and the route's
    /// removal never landed. The shadow stays as it was and is not
    /// rewritten, so a desired state that wants the route back re-sends the
    /// cluster with affinity.
    #[test]
    fn a_replay_the_ir_cannot_spell_keeps_the_shadow() {
        let path = temp_shadow_path("partial-apply-inexact");
        let _ = std::fs::remove_file(&path);
        let mut applied = applied_ir();
        applied.backends.push(sozu_gw_ir::Backend {
            cluster_id: "demo.web.80".into(),
            backend_id: "demo.web.80-1".into(),
            address: std::net::SocketAddr::from(([10, 0, 0, 1], 53)),
            weight: None,
            sticky_id: None,
        });
        applied.l4_frontends.push(sozu_gw_ir::L4Frontend {
            protocol: sozu_gw_ir::L4Protocol::Udp,
            listener: std::net::SocketAddr::from(([0, 0, 0, 0], 5353)),
            cluster_id: "demo.web.80".into(),
        });
        let mut desired = applied.clone();
        desired.clusters[0].load_balancing = sozu_gw_ir::LbAlgorithm::Random;
        desired.l4_frontends.clear();
        let batch = sozu_gw_translator::reconcile(&applied, &desired).expect("translate");
        let fresh = Shadow {
            generation: Some(generation_fixture([7, 8])),
            ir: applied.clone(),
            ..Default::default()
        };

        let mut shadow = fresh.clone();
        assert!(!replay_acknowledged(
            &path,
            &mut shadow,
            &desired,
            &batch,
            1
        ));
        assert_eq!(shadow, fresh);
        assert!(!std::path::Path::new(&path).exists());

        let mut route_back = desired.clone();
        route_back.l4_frontends = applied.l4_frontends.clone();
        let retry = sozu_gw_translator::reconcile(&shadow.ir, &route_back).expect("translate");
        assert!(
            retry.iter().any(|r| matches!(
                &r.request_type,
                Some(sozu_command_lib::proto::command::request::RequestType::AddCluster(c))
                    if c.udp.is_some()
            )),
            "{retry:?}"
        );

        assert!(replay_acknowledged(
            &path,
            &mut shadow,
            &desired,
            &batch,
            batch.len()
        ));
        assert_eq!(shadow.ir, desired);
        let _ = std::fs::remove_file(&path);
    }

    use sozu_command_lib::proto::command::{
        request::RequestType, response_content::ContentType, Response, ResponseContent,
        ResponseStatus,
    };
    use sozu_command_lib::state::ConfigState;
    use std::sync::{Arc, Mutex};

    /// What a [`FakeSozu`] holds and does.
    #[derive(Default)]
    struct FakeState {
        config: ConfigState,
        /// Every request that is not a `ListFrontends`.
        received: Vec<Request>,
        /// How long each answer takes.
        delay: Duration,
        /// The cluster whose `AddCluster` is refused.
        refused_cluster: Option<String>,
        /// A shadow file, and what it held as each request came in.
        shadow_file: Option<String>,
        seen: Vec<Shadow>,
    }

    /// A Sōzu main process on a unix socket: it dispatches each request onto
    /// the `ConfigState` Sōzu itself keeps, and answers as Sōzu would.
    struct FakeSozu {
        state: Arc<Mutex<FakeState>>,
        socket: std::path::PathBuf,
    }

    impl FakeSozu {
        fn spawn(name: &str) -> Self {
            use sozu_command_lib::channel::Channel;
            let socket =
                std::env::temp_dir().join(format!("sozu-gw-{name}-{}.sock", std::process::id()));
            let _ = std::fs::remove_file(&socket);
            let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind fake sozu");
            let state = Arc::new(Mutex::new(FakeState::default()));
            let served = state.clone();
            // One client at a time: a restarted controller connects once the
            // previous one has hung up.
            std::thread::spawn(move || {
                while let Ok((stream, _)) = listener.accept() {
                    stream.set_nonblocking(true).expect("set nonblocking");
                    let mut channel: Channel<Response, Request> =
                        Channel::new(mio::net::UnixStream::from_std(stream), 16_384, 1_048_576);
                    channel.blocking().expect("set blocking");
                    while let Ok(request) =
                        channel.read_message_blocking_timeout(Some(Duration::from_secs(30)))
                    {
                        let (response, delay) = {
                            let mut state = served.lock().unwrap();
                            (state.answer(request), state.delay)
                        };
                        std::thread::sleep(delay);
                        let _ = channel.write_message(&response);
                    }
                }
            });
            Self { state, socket }
        }

        fn agent(&self) -> SozuAgentHandle {
            SozuAgentHandle::spawn(self.socket.to_str().expect("utf-8 path")).expect("spawn agent")
        }

        fn received(&self) -> usize {
            self.state.lock().unwrap().received.len()
        }

        /// Fails unless this Sōzu holds exactly what a fresh one would after
        /// `desired` was applied to it.
        fn assert_holds(&self, desired: &Ir, context: &str) {
            let mut fresh = ConfigState::default();
            for request in sozu_gw_translator::ir_to_requests(desired) {
                fresh.dispatch(&request).expect("a fresh apply");
            }
            let held = &self.state.lock().unwrap().config;
            let certificates = |state: &ConfigState| {
                let mut all: Vec<_> = state
                    .certificates
                    .iter()
                    .flat_map(|(address, held)| {
                        held.iter()
                            .map(move |(fp, c)| (*address, fp.to_string(), c.names.clone()))
                    })
                    .collect();
                all.sort();
                all
            };
            assert_eq!(certificates(held), certificates(&fresh), "{context}");
            // Certificates apart: the diff would also compare their order.
            let routes = |state: &ConfigState| {
                let mut state = state.clone();
                state.certificates.clear();
                state.certificate_metadata.clear();
                state
            };
            let left = routes(held).diff(&routes(&fresh));
            assert!(left.is_empty(), "{context}: {left:?}");
        }
    }

    impl Drop for FakeSozu {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.socket);
        }
    }

    impl FakeState {
        fn answer(&mut self, request: Request) -> Response {
            if let Some(RequestType::ListFrontends(filters)) = request.request_type {
                return Response {
                    status: ResponseStatus::Ok as i32,
                    message: String::new(),
                    content: Some(ResponseContent {
                        content_type: Some(ContentType::FrontendList(
                            self.config.list_frontends(filters),
                        )),
                    }),
                };
            }
            if let Some(file) = &self.shadow_file {
                self.seen.push(read_shadow(file));
            }
            let key = match &request.request_type {
                Some(RequestType::AddCertificate(add)) => Some(&add.certificate.key),
                Some(RequestType::ReplaceCertificate(replace)) => {
                    Some(&replace.new_certificate.key)
                }
                _ => None,
            };
            let outcome = match &request.request_type {
                Some(RequestType::AddCluster(c))
                    if Some(&c.cluster_id) == self.refused_cluster.as_ref() =>
                {
                    Err("refused for the test".to_string())
                }
                _ if key.is_some_and(String::is_empty) => {
                    Err("a certificate without its key".to_string())
                }
                _ => self
                    .config
                    .dispatch(&request)
                    .map_err(|e| format!("could not apply request on the main process state: {e}")),
            };
            self.received.push(request);
            Response {
                status: match outcome {
                    Ok(()) => ResponseStatus::Ok,
                    Err(_) => ResponseStatus::Failure,
                } as i32,
                message: outcome.err().unwrap_or_default(),
                content: None,
            }
        }
    }

    fn read_shadow(path: &str) -> Shadow {
        let raw = std::fs::read_to_string(path).expect("shadow file present");
        serde_json::from_str(&raw).expect("persisted shadow parses")
    }

    /// `hosts`, each routed to a cluster of its own with one backend.
    fn routes_ir(hosts: &[&str]) -> Ir {
        let mut ir = Ir::default();
        for (n, host) in hosts.iter().enumerate() {
            let id = format!("demo.{host}.80");
            ir.clusters.push(sozu_gw_ir::Cluster {
                id: id.clone(),
                ..applied_ir().clusters[0].clone()
            });
            ir.backends.push(sozu_gw_ir::Backend {
                cluster_id: id.clone(),
                backend_id: format!("{id}-{n}"),
                address: std::net::SocketAddr::from(([10, 0, 0, n as u8 + 1], 80)),
                weight: None,
                sticky_id: None,
            });
            ir.frontends.push(sozu_gw_ir::Frontend {
                hostname: format!("{host}.example.com"),
                path: sozu_gw_ir::PathMatch::Prefix("/".into()),
                method: None,
                cluster_id: Some(id),
                tls: false,
                listener: "0.0.0.0:8080".parse().expect("listener"),
                filters: Default::default(),
                header_matches: vec![],
                path_only: false,
            });
        }
        ir
    }

    const UNHURRIED: ApplyBounds = ApplyBounds {
        limit: Duration::from_secs(30),
        grace: Duration::from_secs(30),
    };

    /// A batch that needs several deadlines gets further on each pass: what
    /// landed before a deadline is recorded, in memory and on disk, and never
    /// sent again.
    #[tokio::test]
    async fn a_batch_longer_than_the_deadline_converges_without_resending() {
        let path = temp_shadow_path("deadline");
        let _ = std::fs::remove_file(&path);
        let sozu = FakeSozu::spawn("deadline");
        sozu.state.lock().unwrap().delay = Duration::from_millis(300);
        let agent = sozu.agent();
        let desired = routes_ir(&["a", "b", "c", "d", "e"]);
        let batch = sozu_gw_translator::reconcile(&Ir::default(), &desired).expect("translate");
        let bounds = ApplyBounds {
            limit: Duration::from_secs(2),
            grace: Duration::from_secs(30),
        };
        let mut shadow = Shadow::empty(Some(generation_fixture([7, 8])));

        let error = push(&agent, &path, &mut shadow, &desired, bounds)
            .await
            .expect_err("the batch outlasts the deadline");
        assert!(
            error.to_string().contains("timed out"),
            "the deadline is named: {error:?}"
        );
        let landed = sozu.received();
        assert!(landed > 0 && landed < batch.len(), "{landed}");
        assert_eq!(
            Some(&shadow.ir),
            sozu_gw_translator::replay_if_exact(&Ir::default(), &desired, &batch[..landed])
                .as_ref(),
            "the shadow records exactly what landed"
        );
        let raw = std::fs::read_to_string(&path).expect("shadow file present");
        assert_eq!(serde_json::from_str::<Shadow>(&raw).unwrap(), shadow);

        let mut passes = 1;
        while push(&agent, &path, &mut shadow, &desired, bounds)
            .await
            .is_err()
        {
            passes += 1;
            assert!(passes < 50, "no convergence");
        }
        assert_eq!(shadow.ir, desired);
        assert_eq!(sozu.received(), batch.len(), "nothing was sent twice");
        sozu.assert_holds(&desired, "after the last pass");
        let _ = std::fs::remove_file(&path);
    }

    /// A route that landed before the deadline and is dropped before the
    /// retry is removed.
    #[tokio::test]
    async fn what_landed_before_the_deadline_is_removed_when_no_longer_wanted() {
        let sozu = FakeSozu::spawn("deadline-dropped");
        sozu.state.lock().unwrap().delay = Duration::from_millis(300);
        let agent = sozu.agent();
        let mut shadow = Shadow::empty(None);
        let bounds = ApplyBounds {
            limit: Duration::from_secs(2),
            grace: Duration::from_secs(30),
        };
        push(
            &agent,
            "",
            &mut shadow,
            &routes_ir(&["a", "b", "c", "d", "e"]),
            bounds,
        )
        .await
        .expect_err("the batch outlasts the deadline");
        sozu.state.lock().unwrap().delay = Duration::ZERO;
        let desired = routes_ir(&["a"]);
        push(&agent, "", &mut shadow, &desired, UNHURRIED)
            .await
            .expect("apply");
        sozu.assert_holds(&desired, "after the retry");
    }

    const CERT_B: &str = include_str!("../../translator/tests/fixtures/cert_b.pem");
    const KEY_B: &str = include_str!("../../translator/tests/fixtures/key_b.pem");

    fn with_certificate(mut ir: Ir, pem: &str, key: &str, names: &[&str]) -> Ir {
        ir.certificates.push(Certificate {
            listener: "0.0.0.0:8443".parse().expect("addr"),
            certificate: pem.to_string(),
            chain: vec![],
            key: key.to_string(),
            names: names.iter().map(|n| n.to_string()).collect(),
        });
        ir
    }

    /// The file tells of a batch before Sōzu sees its first request, and no
    /// longer once it has landed.
    #[tokio::test]
    async fn a_batch_is_recorded_as_pending_before_it_is_sent() {
        let path = temp_shadow_path("pending");
        let _ = std::fs::remove_file(&path);
        let sozu = FakeSozu::spawn("pending");
        sozu.state.lock().unwrap().shadow_file = Some(path.clone());
        let desired = routes_ir(&["a"]);
        let mut shadow = Shadow {
            generation: Some(generation_fixture([7, 8])),
            ..Default::default()
        };
        let before = shadow.clone();
        push(&sozu.agent(), &path, &mut shadow, &desired, UNHURRIED)
            .await
            .expect("apply");
        let seen = sozu.state.lock().unwrap().seen.first().cloned();
        assert_eq!(
            seen,
            Some(Shadow {
                pending: Some(desired.clone()),
                ..before
            })
        );
        assert_eq!(shadow.ir, desired);
        assert_eq!(shadow.pending, None);
        assert_eq!(read_shadow(&path), shadow);
        let _ = std::fs::remove_file(&path);
    }

    /// A controller killed anywhere in a batch, whose successor finds another
    /// desired state: Sōzu ends up with exactly that state. Nothing the batch
    /// landed outlives it, nothing it removed stays missing.
    #[tokio::test]
    async fn a_restart_in_the_middle_of_a_batch_converges_to_a_new_desired_state() {
        let base = || routes_ir(&["a", "b"]);
        let empty = Ir::default;
        let mut moved = base();
        moved.backends[1].address = std::net::SocketAddr::from(([10, 0, 9, 9], 80));
        moved.backends[1].backend_id = "demo.b.80-new".into();
        let mut repointed = base();
        repointed.frontends[1].cluster_id = Some("demo.a.80".into());
        let name = "app.example.com";
        let (a, b) = ((CERT_A, KEY_A), (CERT_B, KEY_B));
        let tls =
            |(pem, key): (&str, &str), names: &[&str]| with_certificate(base(), pem, key, names);
        // What Sōzu held, the batch cut short, what is wanted after it.
        let cases = [
            ("added then dropped", empty(), base(), routes_ir(&["a"])),
            ("unchanged", empty(), base(), base()),
            (
                "removed then back with a new pod",
                base(),
                routes_ir(&["a"]),
                moved,
            ),
            (
                "re-pointed then dropped",
                base(),
                repointed,
                routes_ir(&["a"]),
            ),
            (
                "certificate added then dropped",
                base(),
                tls(a, &[name]),
                base(),
            ),
            (
                "certificate removed then back",
                tls(a, &[name]),
                base(),
                tls(a, &[name]),
            ),
            (
                "certificate added then renamed",
                base(),
                tls(a, &[name]),
                tls(a, &["other.example.com"]),
            ),
            (
                "certificate renamed and back",
                tls(a, &[name]),
                tls(a, &["other.example.com"]),
                tls(a, &[name]),
            ),
            (
                "certificate rotated and back",
                tls(a, &[name]),
                tls(b, &[name]),
                tls(a, &[name]),
            ),
            (
                "certificate rotated then kept",
                tls(a, &[name]),
                tls(b, &[name]),
                tls(b, &[name]),
            ),
        ];
        let path = temp_shadow_path("restart");
        for (case, applied, interrupted, desired) in cases {
            let batch = sozu_gw_translator::reconcile(&applied, &interrupted).expect("translate");
            for landed in 0..=batch.len() {
                let context = format!("{case}, killed after {landed} of {}", batch.len());
                let sozu = FakeSozu::spawn("restart");
                {
                    let mut state = sozu.state.lock().unwrap();
                    let held = sozu_gw_translator::ir_to_requests(&applied);
                    for request in held.iter().chain(&batch[..landed]) {
                        state.config.dispatch(request).expect("what Sōzu took");
                    }
                }
                let generation = generation_fixture([7, 8]);
                persist(
                    &path,
                    &Shadow {
                        generation: Some(generation.clone()),
                        ir: applied.clone(),
                        pending: Some(interrupted.clone()),
                        ..Default::default()
                    },
                );

                let mut shadow = load_initial(&path, Some(&generation));
                push(&sozu.agent(), &path, &mut shadow, &desired, UNHURRIED)
                    .await
                    .unwrap_or_else(|e| panic!("{context}: {e:?}"));
                sozu.assert_holds(&desired, &context);
                assert_eq!(shadow.ir, desired, "{context}");
                assert_eq!(read_shadow(&path).pending, None, "{context}");
            }
        }
        let _ = std::fs::remove_file(&path);
    }

    /// A controller killed again while it finishes an interrupted batch, or in
    /// the batch after that: the certificates it was sending are those of a
    /// desired state its own successor may no longer find.
    #[tokio::test]
    async fn a_second_restart_while_finishing_a_batch_converges_too() {
        let name = "app.example.com";
        let (a, b) = ((CERT_A, KEY_A), (CERT_B, KEY_B));
        let plain = || routes_ir(&["a"]);
        let tls =
            |(pem, key): (&str, &str), names: &[&str]| with_certificate(plain(), pem, key, names);
        // What Sōzu held, what the first controller found, then the second,
        // then the third. The first batch always adds a route beside.
        let cases = [
            ("added then dropped", plain(), plain(), tls(a, &[name])),
            (
                "removed then back",
                tls(a, &[name]),
                tls(a, &[name]),
                plain(),
            ),
            (
                "renamed and back",
                tls(a, &[name]),
                tls(a, &[name]),
                tls(a, &["other.example.com"]),
            ),
            (
                "rotated and back",
                tls(a, &[name]),
                tls(a, &[name]),
                tls(b, &[name]),
            ),
            (
                "added by the first, then rotated, then dropped",
                plain(),
                tls(a, &[name]),
                tls(b, &[name]),
            ),
        ];
        let path = temp_shadow_path("restart-twice");
        let generation = generation_fixture([7, 8]);
        for (case, applied, first, second) in cases {
            let third = applied.clone();
            let mut interrupted = routes_ir(&["a", "b"]);
            interrupted.certificates = first.certificates;
            let batch = sozu_gw_translator::reconcile(&applied, &interrupted).expect("translate");
            for landed in 0..=batch.len() {
                let mut held = sozu_gw_translator::ir_to_requests(&applied);
                held.extend_from_slice(&batch[..landed]);
                let holding = |requests: &[Request]| {
                    let sozu = FakeSozu::spawn("restart-twice");
                    for request in requests {
                        // Sōzu refuses some of a resumed batch's.
                        let _ = sozu.state.lock().unwrap().config.dispatch(request);
                    }
                    sozu
                };
                persist(
                    &path,
                    &Shadow {
                        generation: Some(generation.clone()),
                        ir: applied.clone(),
                        pending: Some(interrupted.clone()),
                        ..Default::default()
                    },
                );
                let sozu = holding(&held);
                sozu.state.lock().unwrap().shadow_file = Some(path.clone());
                let mut shadow = load_initial(&path, Some(&generation));
                push(&sozu.agent(), &path, &mut shadow, &second, UNHURRIED)
                    .await
                    .unwrap_or_else(|e| panic!("{case}: {e:?}"));
                let (received, seen) = {
                    let state = sozu.state.lock().unwrap();
                    (state.received.clone(), state.seen.clone())
                };
                drop(sozu);
                // Killed with its request `n` still to land, or just landed.
                for (n, on_disk) in seen.iter().enumerate() {
                    for sent in [n, n + 1] {
                        let context = format!(
                            "{case}, killed after {landed} of {} then {sent} of {}",
                            batch.len(),
                            received.len()
                        );
                        let sozu = holding(&[&held, &received[..sent]].concat());
                        persist(&path, on_disk);
                        let mut shadow = load_initial(&path, Some(&generation));
                        push(&sozu.agent(), &path, &mut shadow, &third, UNHURRIED)
                            .await
                            .unwrap_or_else(|e| panic!("{context}: {e:?}"));
                        sozu.assert_holds(&third, &context);
                        assert_eq!(shadow.ir, third, "{context}");
                    }
                }
            }
        }
        let _ = std::fs::remove_file(&path);
    }

    /// A batch resumed again and again leaves the same certificates in doubt.
    #[test]
    fn certificates_in_doubt_do_not_pile_up() {
        let name = "app.example.com";
        let applied = with_certificate(Ir::default(), CERT_A, KEY_A, &[name]).certificates;
        let pending = with_certificate(Ir::default(), CERT_B, KEY_B, &[name]).certificates;
        let once = certificates_in_doubt(&applied, &pending);
        assert_eq!(once.len(), 2);
        assert!(once.iter().all(|c| c.names.is_empty()));
        assert_eq!(certificates_in_doubt(&once, &pending), once);
        assert_eq!(certificates_in_doubt(&applied, &applied), applied);
    }

    /// Finishing the interrupted batch can itself be cut short: the marker
    /// stays, what landed is recorded, and the next passes go on from there.
    #[tokio::test]
    async fn an_interrupted_batch_stays_pending_until_it_is_finished() {
        let path = temp_shadow_path("resume-cut");
        let sozu = FakeSozu::spawn("resume-cut");
        sozu.state.lock().unwrap().delay = Duration::from_millis(300);
        let agent = sozu.agent();
        let interrupted = routes_ir(&["a", "b", "c", "d", "e"]);
        let desired = routes_ir(&["a"]);
        let mut shadow = Shadow {
            generation: Some(generation_fixture([7, 8])),
            pending: Some(interrupted.clone()),
            ..Default::default()
        };
        let bounds = ApplyBounds {
            limit: Duration::from_secs(2),
            grace: Duration::from_secs(30),
        };
        push(&agent, &path, &mut shadow, &desired, bounds)
            .await
            .expect_err("the batch outlasts the deadline");
        assert_eq!(shadow.pending, Some(interrupted));
        assert!(!shadow.ir.clusters.is_empty(), "what landed is recorded");
        assert_eq!(read_shadow(&path), shadow);

        push(&agent, &path, &mut shadow, &desired, UNHURRIED)
            .await
            .expect("apply");
        sozu.assert_holds(&desired, "after the second pass");
        assert_eq!(read_shadow(&path), shadow);
        assert_eq!(shadow.pending, None);
        let _ = std::fs::remove_file(&path);
    }

    /// An interrupted batch Sōzu refuses to finish does not hold back the
    /// state that no longer asks for what it refuses.
    #[tokio::test]
    async fn an_interrupted_batch_sozu_keeps_refusing_is_given_up() {
        let sozu = FakeSozu::spawn("resume-refused");
        sozu.state.lock().unwrap().refused_cluster = Some("demo.bad.80".into());
        let agent = sozu.agent();
        let mut shadow = Shadow {
            pending: Some(routes_ir(&["a", "bad"])),
            ..Default::default()
        };
        let desired = routes_ir(&["a"]);
        for refusal in 1..=MAX_REFUSED_RESUMES {
            push(&agent, "", &mut shadow, &desired, UNHURRIED)
                .await
                .expect_err("refused");
            assert_eq!(shadow.pending.is_some(), refusal < MAX_REFUSED_RESUMES);
        }
        push(&agent, "", &mut shadow, &desired, UNHURRIED)
            .await
            .expect("the desired state holds nothing Sōzu refuses");
        sozu.assert_holds(&desired, "after giving up");
    }

    /// A refused batch settles: it is not in doubt, and not sent again once
    /// the desired state has moved on. One whose outcome never came back is.
    #[tokio::test]
    async fn only_a_batch_of_unknown_outcome_stays_pending_after_a_failure() {
        let path = temp_shadow_path("settled-failure");
        let sozu = FakeSozu::spawn("settled-failure");
        sozu.state.lock().unwrap().refused_cluster = Some("demo.bad.80".into());
        let agent = sozu.agent();
        let mut shadow = Shadow::empty(Some(generation_fixture([7, 8])));
        push(&agent, &path, &mut shadow, &routes_ir(&["bad"]), UNHURRIED)
            .await
            .expect_err("refused");
        assert_eq!(shadow.pending, None);
        assert_eq!(read_shadow(&path).pending, None);

        sozu.state.lock().unwrap().delay = Duration::from_secs(4);
        let desired = routes_ir(&["a"]);
        let bounds = ApplyBounds {
            limit: Duration::from_secs(2),
            grace: Duration::from_millis(100),
        };
        let error = push(&agent, &path, &mut shadow, &desired, bounds)
            .await
            .expect_err("no answer in time");
        assert!(error.to_string().contains("timed out"), "{error:?}");
        assert_eq!(shadow.pending, Some(desired.clone()));
        assert_eq!(read_shadow(&path).pending, Some(desired.clone()));

        sozu.state.lock().unwrap().delay = Duration::ZERO;
        let next = routes_ir(&["b"]);
        push(&agent, &path, &mut shadow, &next, UNHURRIED)
            .await
            .expect("apply");
        sozu.assert_holds(&next, "the late request did not outlive the batch");
        let _ = std::fs::remove_file(&path);
    }
}
