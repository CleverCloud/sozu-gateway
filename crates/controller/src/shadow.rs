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
//! A file that a failed write left behind would parse and match, though, while
//! listing objects removed since, so that write takes the file away with it
//! (see [`ShadowFile::persist`]).
//!
//! An emptiness probe (`save_state` and "is the dump empty?") cannot do this
//! job: with the static HTTP/HTTPS listeners of this deployment a fresh Sōzu
//! already dumps four listener records, so such a probe never reads "empty".

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sozu_gw_agent::{Request, SozuAgentHandle, SozuError, SozuGeneration};
use sozu_gw_ir::Ir;
use tracing::{debug, info, warn};

use crate::metrics::SelfMetrics;

/// The last-applied state, paired with the generation of the Sōzu it was
/// applied to. This is also the on-disk format (see
/// [`ShadowFile::persist`]).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Shadow {
    /// The generation of the Sōzu that holds `ir`; `None` until a probe has
    /// succeeded, in which case the shadow is not yet proven and a
    /// non-empty `ir` is reset on the first successful probe.
    #[serde(default)]
    pub generation: Option<SozuGeneration>,
    /// The last successfully applied IR (private keys redacted on disk).
    #[serde(default)]
    pub ir: Ir,
}

impl Shadow {
    pub fn empty(generation: Option<SozuGeneration>) -> Self {
        Self {
            generation,
            ir: Ir::default(),
        }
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
            info!(file = %shadow_file, "resumed shadow from persisted state (same Sōzu socket)");
            Shadow {
                generation: Some(current.clone()),
                ir: persisted.ir,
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
    let outcome = if should_reset(&probe, shadow.generation.as_ref(), &shadow.ir) {
        warn!(
            baseline = ?shadow.generation,
            current = ?probe.as_ref().ok(),
            "Sōzu's command socket changed (restarted?); resetting the shadow to re-apply the full state"
        );
        shadow.ir = Ir::default();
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
    shadow_file: &mut ShadowFile,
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
    shadow_file.persist(shadow);
    true
}

/// The file the shadow is persisted to, and whether it is behind the shadow
/// because its last write failed.
pub struct ShadowFile {
    /// Empty disables persistence.
    path: String,
    metrics: Arc<SelfMetrics>,
    /// The last write failed: [`ShadowFile::retry`] owes another one.
    unsaved: bool,
}

impl ShadowFile {
    pub fn new(path: &str, metrics: Arc<SelfMetrics>) -> Self {
        Self {
            path: path.to_string(),
            metrics,
            unsaved: false,
        }
    }

    /// Persist the shadow. Best-effort: a write failure must never fail a
    /// reconcile.
    ///
    /// Written atomically — temp file in the same directory, `sync_all`, then
    /// `rename` over the target — so a crash mid-write can never leave a
    /// truncated JSON behind. A torn shadow would parse-fail on restart and
    /// fall back to a full re-apply against a Sōzu that still holds state,
    /// which is exactly the divergence this file exists to avoid.
    ///
    /// When the write fails, the older file is discarded: its generation still
    /// matches the running Sōzu, so a restarted controller would resume it,
    /// and an object removed since it was written then wanted again would diff
    /// to nothing and stay missing. Without a file the restart re-applies
    /// everything, which only costs the pruning of what left the desired state
    /// while no controller ran — hence [`ShadowFile::retry`].
    ///
    /// TLS private keys are stripped before writing: the previous side of a
    /// diff only ever needs a certificate's public identity (PEM →
    /// fingerprint, SNI names, listener) — Add/Replace requests are always
    /// built from the freshly built *desired* IR, whose keys come straight
    /// from the Secrets. Persisting keys would put every tenant's private key
    /// at rest on the shared volume for zero functional benefit.
    pub fn persist(&mut self, shadow: &Shadow) {
        if self.path.is_empty() {
            return;
        }
        let Err(e) = write_shadow(&self.path, shadow) else {
            if std::mem::take(&mut self.unsaved) {
                info!(file = %self.path, "the shadow is persisted again");
            }
            return;
        };
        self.metrics.record_shadow_write_failure();
        let discarded = discard(&self.path);
        // Retries come as often as the liveness tick: one warning per streak.
        if std::mem::replace(&mut self.unsaved, true) {
            debug!(error = %e, ?discarded, file = %self.path, "still failing to persist the shadow");
            return;
        }
        match discarded {
            Ok(()) => warn!(
                error = %e,
                file = %self.path,
                "failed to persist the shadow; discarded the older file, so a controller restart \
                 re-applies the full state; will retry"
            ),
            Err(discard_error) => warn!(
                error = %e,
                %discard_error,
                file = %self.path,
                "failed to persist the shadow and to discard the older file: a controller restart \
                 would resume it, and leave out objects removed since then and created again; \
                 will retry"
            ),
        }
    }

    /// Write the shadow again if its last write failed, whether or not there
    /// is anything to apply: on a quiet cluster no apply would come to do it.
    pub fn retry(&mut self, shadow: &Shadow) {
        if self.unsaved {
            self.persist(shadow);
        }
    }
}

/// Serialize the shadow, private keys blanked, and replace the file at `path`.
fn write_shadow(path: &str, shadow: &Shadow) -> std::io::Result<()> {
    let redacted = Shadow {
        generation: shadow.generation.clone(),
        ir: redact_private_keys(&shadow.ir),
    };
    let bytes = serde_json::to_vec(&redacted)?;
    // A predictable sibling name is fine: the directory is a private shared
    // volume and only one controller writes there.
    let tmp_file = format!("{path}.tmp");
    write_atomically(path, &tmp_file, &bytes).inspect_err(|_| {
        // Best-effort cleanup so a failed attempt leaves no stale temp behind.
        let _ = std::fs::remove_file(&tmp_file);
    })
}

/// Make sure [`load_initial`] cannot resume the file at `path`: remove it, or
/// empty it where the directory entry cannot go (a file mounted on its own),
/// since an empty file does not parse.
fn discard(path: &str) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(path)
            .map(drop),
        _ => Ok(()),
    }
}

/// The IR with every certificate's private key blanked — what
/// [`ShadowFile::persist`] actually writes. A reloaded key-less shadow still
/// identifies its certificates (the diff works on fingerprints computed from
/// the public PEM), so it diffs cleanly against a freshly built desired IR.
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

    fn shadow_file(path: &str) -> ShadowFile {
        ShadowFile::new(path, Arc::default())
    }

    fn persist(path: &str, shadow: &Shadow) {
        shadow_file(path).persist(shadow);
    }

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
            },
        );

        let raw = std::fs::read_to_string(&file).expect("shadow file present");
        assert!(
            !raw.contains("PRIVATE KEY"),
            "no private-key material may reach the persisted shadow"
        );
        let back: Shadow = serde_json::from_str(&raw).expect("persisted shadow parses");
        assert!(back.ir.certificates[0].key.is_empty());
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

    /// Makes every write of the shadow at `path` fail, as a full volume does,
    /// until the returned directory is removed: it holds the temp file's name.
    fn block_writes(path: &str) -> String {
        let blocker = format!("{path}.tmp");
        std::fs::create_dir(&blocker).expect("block the temp file");
        blocker
    }

    /// The object is applied and persisted, then removed while the volume
    /// refuses writes, and created again while the controller is down. The
    /// restarted controller must send it: resuming the file from before the
    /// removal would diff it to nothing and leave it missing in Sōzu.
    #[test]
    fn a_restart_after_a_failed_write_sends_an_object_created_again() {
        let path = temp_shadow_path("failed-write");
        let metrics = Arc::new(SelfMetrics::default());
        let mut file = ShadowFile::new(&path, metrics.clone());
        let generation = generation_fixture([7, 8]);
        let mut shadow = Shadow {
            generation: Some(generation.clone()),
            ir: applied_ir(),
        };
        file.persist(&shadow);
        assert_eq!(load_initial(&path, Some(&generation)), shadow);

        let blocker = block_writes(&path);
        shadow.ir = Ir::default();
        file.persist(&shadow);
        std::fs::remove_dir(&blocker).expect("unblock");

        let resumed = load_initial(&path, Some(&generation));
        assert_eq!(resumed, Shadow::empty(Some(generation)));
        assert!(
            !sozu_gw_translator::reconcile(&resumed.ir, &applied_ir())
                .expect("translate")
                .is_empty(),
            "the object created again must be sent"
        );
        assert!(metrics
            .render()
            .contains("sozu_gw_controller_shadow_write_failures_total 1\n"));
    }

    /// A failed write is retried with nothing new to apply, each attempt is
    /// counted, and once one succeeds the shadow is resumable and no longer
    /// rewritten.
    #[test]
    fn a_failed_write_is_retried_until_it_succeeds_and_only_then_stops() {
        let path = temp_shadow_path("retried-write");
        let metrics = Arc::new(SelfMetrics::default());
        let mut file = ShadowFile::new(&path, metrics.clone());
        let generation = generation_fixture([7, 8]);
        let shadow = Shadow {
            generation: Some(generation.clone()),
            ir: applied_ir(),
        };
        file.retry(&shadow);
        assert!(
            !std::path::Path::new(&path).exists(),
            "nothing failed, so nothing is owed"
        );

        let blocker = block_writes(&path);
        file.persist(&shadow);
        file.retry(&shadow);
        assert!(!std::path::Path::new(&path).exists());
        std::fs::remove_dir(&blocker).expect("unblock");

        file.retry(&shadow);
        assert_eq!(load_initial(&path, Some(&generation)), shadow);
        assert!(metrics
            .render()
            .contains("sozu_gw_controller_shadow_write_failures_total 2\n"));

        std::fs::remove_file(&path).expect("remove the shadow");
        file.retry(&shadow);
        assert!(
            !std::path::Path::new(&path).exists(),
            "a write that succeeded is not repeated"
        );
    }

    /// Where the file can be neither replaced nor removed but still written
    /// to, as when it is mounted on its own, it is emptied, which a restart
    /// ignores. A `/proc/self/fd` link stands in for the mount: procfs refuses
    /// both, and opening it reaches the file.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_older_file_that_cannot_be_removed_is_emptied() {
        use std::os::fd::AsRawFd;

        let path = temp_shadow_path("unremovable");
        let generation = generation_fixture([7, 8]);
        let shadow = Shadow {
            generation: Some(generation.clone()),
            ir: applied_ir(),
        };
        persist(&path, &shadow);
        let held = std::fs::File::open(&path).expect("open the shadow");
        let link = format!("/proc/self/fd/{}", held.as_raw_fd());
        assert_eq!(load_initial(&link, Some(&generation)), shadow);

        persist(&link, &shadow);
        assert_eq!(
            load_initial(&link, Some(&generation)),
            Shadow::empty(Some(generation))
        );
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
        };

        let mut shadow = fresh();
        assert!(!replay_acknowledged(
            &mut shadow_file(&path),
            &mut shadow,
            &desired,
            &batch,
            0
        ));
        assert!(
            !replay_acknowledged(
                &mut shadow_file(&path),
                &mut shadow,
                &desired,
                &batch,
                batch.len() + 1
            ),
            "a count past the batch is not trusted"
        );
        assert_eq!(shadow, fresh());
        assert!(
            !std::path::Path::new(&path).exists(),
            "an unchanged shadow is not rewritten"
        );

        assert!(replay_acknowledged(
            &mut shadow_file(&path),
            &mut shadow,
            &desired,
            &batch,
            1
        ));
        let mut both = applied.clone();
        both.backends.push(backend(2));
        assert_eq!(shadow.ir, both, "the new backend's add was acknowledged");
        assert_eq!(shadow.generation, generation);
        let raw = std::fs::read_to_string(&path).expect("shadow file present");
        let persisted: Shadow = serde_json::from_str(&raw).expect("persisted shadow parses");
        assert_eq!(persisted, shadow);

        let mut shadow = fresh();
        assert!(replay_acknowledged(
            &mut shadow_file(&path),
            &mut shadow,
            &desired,
            &batch,
            2
        ));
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
        };
        let reload = || -> Shadow {
            let raw = std::fs::read_to_string(&path).expect("shadow file present");
            serde_json::from_str(&raw).expect("persisted shadow parses")
        };

        let mut shadow = fresh();
        assert!(replay_acknowledged(
            &mut shadow_file(&path),
            &mut shadow,
            &desired,
            &batch,
            1
        ));
        assert_eq!(shadow.ir, applied_ir(), "under neither key");
        assert_eq!(reload(), shadow);

        let mut shadow = fresh();
        assert!(replay_acknowledged(
            &mut shadow_file(&path),
            &mut shadow,
            &desired,
            &batch,
            2
        ));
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
        };

        let mut shadow = fresh.clone();
        assert!(!replay_acknowledged(
            &mut shadow_file(&path),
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
            &mut shadow_file(&path),
            &mut shadow,
            &desired,
            &batch,
            batch.len()
        ));
        assert_eq!(shadow.ir, desired);
        let _ = std::fs::remove_file(&path);
    }
}
