//! Minimal HTTP health endpoints for Kubernetes probes.
//!
//! `/healthz` (liveness) returns `200` as soon as the process serves. `/readyz`
//! (readiness) returns `200` only after a successful reconcile — so the Pod
//! joins the Service (and receives traffic) only once Sōzu is programmed,
//! never during the cold-start "program gap". Readiness latches on: once set, a
//! later reconcile failure does not pull a live Pod out of rotation. The one
//! thing that unsets it is a detected Sōzu restart (`main::unmark_ready`): the
//! data plane is then known to hold nothing, and stays out of rotation until
//! the full re-apply lands.
//!
//! Served by the `http_server` module, as the metrics endpoint is.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::net::TcpListener;
use tracing::{debug, error};

use crate::http_server::{self, Response};

/// Spawn the health server as a background task. On a bind failure it logs and
/// gives up (health is an operability aid, never a reason to kill routing).
pub fn spawn(addr: SocketAddr, ready: Arc<AtomicBool>) {
    tokio::spawn(async move {
        let listener = match TcpListener::bind(addr).await {
            Ok(l) => l,
            Err(e) => {
                error!(error = %e, %addr, "failed to bind health endpoint");
                return;
            }
        };
        debug!(%addr, "health endpoints listening (/healthz, /readyz)");
        let handler = move |path: String| {
            let response = respond(&path, &ready);
            async move { response }
        };
        http_server::serve(listener, "health", handler).await;
    });
}

fn respond(path: &str, ready: &AtomicBool) -> Response {
    match path {
        "/readyz" => {
            if ready.load(Ordering::Relaxed) {
                Response::text("200 OK", "ready")
            } else {
                Response::text("503 Service Unavailable", "not ready")
            }
        }
        "/healthz" => Response::text("200 OK", "ok"),
        _ => Response::text("404 Not Found", "not found"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_follows_the_latch_and_liveness_does_not() {
        let ready = AtomicBool::new(false);
        assert_eq!(respond("/readyz", &ready).status, "503 Service Unavailable");
        assert_eq!(respond("/healthz", &ready).status, "200 OK");
        ready.store(true, Ordering::Relaxed);
        assert_eq!(respond("/readyz", &ready).status, "200 OK");
        assert_eq!(respond("/", &ready).status, "404 Not Found");
    }
}
