//! Which certificates Sōzu's command channel can carry.
//!
//! Sōzu takes a request as one frame, on a channel that carries none larger
//! than its `max_command_buffer_size`: the main process closes the connection
//! that declares one, and cannot queue on a worker a request it accepted but
//! that its own wrapping takes past the bound. Either way no batch holding it
//! ever applies, and every other object's changes wait behind it. A tenant
//! sets the size of a certificate's request (its chain, the text of its key,
//! its SNI names), so a certificate whose request would not fit is refused
//! here, on the object asking for it.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use prost::Message;
use sozu_command_lib::channel::delimiter_size;
use sozu_command_lib::proto::command::request::RequestType;
use sozu_command_lib::proto::command::{CertificateAndKey, ReplaceCertificate, WorkerRequest};
use sozu_gw_ir as ir;

use crate::{
    claim_for, served_first, BuildConfig, CertificateSource, ClaimedCert, OwnerClaim, OwnerIdent,
    Problem,
};

/// `max_command_buffer_size` as the chart renders it into Sōzu's config
/// (`sozu-gateway.maxCommandBufferSize`), and what the controller assumes
/// unless told otherwise.
pub const DEFAULT_MAX_COMMAND_BUFFER_SIZE: usize = 1_638_400;

/// Room left under `max_command_buffer_size`, on top of the exact cost of the
/// two hops ([`command_envelope`]): a request at the very bound gains nothing,
/// and a field a later Sōzu adds to its own wrapping must not take one past it.
const HEADROOM: usize = 4096;

/// The longest id the main process gives the request it forwards to a worker:
/// `<worker>-<task>-<request>` (Sōzu 2.3.7, `scatter_on_matching` in
/// `bin/src/command/server.rs`), a `u32` and two 64-bit integers.
const WORKER_REQUEST_ID_MAX: usize = 10 + 1 + 20 + 1 + 20;

/// A leaf's SHA-256 in hex, as a `ReplaceCertificate` names the certificate it
/// replaces.
const FINGERPRINT_HEX: usize = 64;

/// What the length prefixes around a certificate can grow by once it is not
/// empty: three nested messages, each prefix one byte when measured on an
/// empty certificate and at most five.
const LENGTH_PREFIX_GROWTH: usize = 3 * 4;

/// One certificate an object asked for: who asked, the Secret it named, and
/// the leaf.
pub(crate) type CertificateKey = (CertificateSource, String, Vec<u8>);

/// The certificates not to load, with the report each asking object gets.
pub(crate) type RefusedCertificates = BTreeMap<CertificateKey, Problem>;

/// The largest frame a certificate's request may take.
fn command_limit(cfg: &BuildConfig) -> usize {
    cfg.max_command_buffer_size.saturating_sub(HEADROOM)
}

/// What the largest frame carrying a certificate at `listener` adds to the
/// certificate itself: a `ReplaceCertificate` (an `AddCertificate` is the same
/// without the fingerprint) as the main process forwards it to a worker, which
/// is the client's own frame with an id around it.
fn command_envelope(listener: SocketAddr) -> usize {
    let empty = CertificateAndKey::default();
    let certificate = empty.encoded_len();
    let forwarded = WorkerRequest {
        id: "0".repeat(WORKER_REQUEST_ID_MAX),
        content: RequestType::ReplaceCertificate(ReplaceCertificate {
            address: listener.into(),
            new_certificate: empty,
            old_fingerprint: "0".repeat(FINGERPRINT_HEX),
            new_expired_at: None,
        })
        .into(),
    };
    delimiter_size() + forwarded.encoded_len() - certificate + LENGTH_PREFIX_GROWTH
}

/// The encoded size of `cert` as the translator sends it, without its names.
fn material_len(cert: &ir::Certificate) -> usize {
    CertificateAndKey {
        certificate: cert.certificate.clone(),
        certificate_chain: cert.chain.clone(),
        key: cert.key.clone(),
        versions: vec![],
        names: vec![],
    }
    .encoded_len()
}

/// What one SNI name adds to the encoded certificate. A message is the
/// concatenation of its fields, so names add up.
fn name_len(name: &str) -> usize {
    let named = CertificateAndKey {
        names: vec![name.to_string()],
        ..Default::default()
    };
    named.encoded_len() - CertificateAndKey::default().encoded_len()
}

/// The certificates of `certs` whose request would not fit Sōzu's command
/// channel, each with the report for its object. Empty when all of them fit.
///
/// Sōzu holds one certificate per listener and leaf, so what must fit is what
/// [`crate::merge_certificates`] makes of every entry sharing a leaf: the
/// material it serves and the union of their names. The entries are taken
/// oldest object first (the [`OwnerClaim`] that settles names and route keys)
/// and one that would take the certificate past the limit is left out, so a
/// newer object can never cost an older one its certificate, and input order
/// never decides. It is left out before names are arbitrated: a certificate
/// that is not loaded claims no name, and arbitration only takes names away
/// from the ones that are.
///
/// Every name is measured once, whatever the number of entries: a tenant sets
/// both.
pub(crate) fn oversized_certificates(
    cfg: &BuildConfig,
    certs: &[ClaimedCert],
    claims: &BTreeMap<OwnerIdent, OwnerClaim>,
) -> RefusedCertificates {
    type Leaf<'a> = (SocketAddr, &'a [u8]);
    let limit = command_limit(cfg);
    let mut leaves: BTreeMap<Leaf, Vec<&ClaimedCert>> = BTreeMap::new();
    for c in certs {
        leaves
            .entry((c.cert.cert.listener, c.cert.fingerprint.as_slice()))
            .or_default()
            .push(c);
    }

    let mut refused = RefusedCertificates::new();
    for ((listener, _), entries) in leaves {
        let envelope = command_envelope(listener);
        let mut requests: BTreeMap<(OwnerClaim, CertificateKey), Vec<&ir::Certificate>> =
            BTreeMap::new();
        for c in entries {
            requests
                .entry((claim_for(&c.source.owner_ident(), claims), c.key()))
                .or_default()
                .push(&c.cert.cert);
        }

        // The certificate as loaded for the requests admitted so far: the
        // entry whose material is served, and every name.
        let mut served: Option<(&ir::Certificate, usize)> = None;
        let mut names: BTreeSet<&str> = BTreeSet::new();
        let mut names_len = 0;
        for ((_, key), asked) in requests {
            let mut candidate = served;
            let mut added: BTreeSet<&str> = BTreeSet::new();
            let mut added_len = 0;
            for cert in asked {
                if candidate.is_none_or(|(current, _)| served_first(cert, current)) {
                    candidate = Some((cert, material_len(cert)));
                }
                for name in &cert.names {
                    if !names.contains(name.as_str()) && added.insert(name) {
                        added_len += name_len(name);
                    }
                }
            }
            let material = candidate.map_or(0, |(_, len)| len);
            let size = envelope + material + names_len + added_len;
            if size > limit {
                let problem = Problem::CertificateTooLarge {
                    secret: key.1.clone(),
                    listener: key.0.listener(),
                    size,
                    limit,
                };
                refused.insert(key, problem);
                continue;
            }
            served = candidate;
            // One insertion per new name; `append` would walk the whole set.
            names.extend(added);
            names_len += added_len;
        }
    }
    refused
}
