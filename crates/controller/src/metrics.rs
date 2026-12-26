//! Minimal HTTP `/metrics` endpoint: controller self-metrics + Sōzu's
//! data-plane metrics.
//!
//! Sōzu has no native Prometheus endpoint; on each scrape this handler pulls its
//! aggregated metrics over the command socket (a `QueryMetrics` request) and
//! renders them with the pure `sozu-gw-prometheus` crate, prefixed by the
//! controller's own [`SelfMetrics`]. Best-effort: when Sōzu cannot be queried
//! its part is left out and `sozu_gw_controller_sozu_metrics_up` says so, never
//! a panic, and a bind failure simply disables the endpoint — routing is never
//! affected.
//!
//! The query asks for process-level metrics only unless per-cluster series
//! were opted into (see [`query_options`]): a per-cluster query can wedge the
//! data plane, which no monitoring aid is worth.
//!
//! Served by the `http_server` module, as the health endpoints are.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sozu_gw_agent::{QueryMetricsOptions, SozuAgentHandle};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tracing::{debug, error, warn};

use crate::http_server::{self, Response};

/// Prometheus text exposition content type (legacy `0.0.4`).
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Controller self-metrics: the signals that make the loop's own failure
/// modes *visible*. The recoverable outages (a wedged apply, a Sōzu restart,
/// reconcile churn) are silent from the data plane's point of view — the pod
/// stays Ready and `/metrics` keeps serving Sōzu's numbers — so operators
/// need the controller to report on itself: when it last applied
/// successfully, how often it fails, and how often it had to reset the
/// shadow. Updated from the reconcile loop with relaxed atomics (monitoring
/// must never contend with routing).
#[derive(Default)]
pub struct SelfMetrics {
    reconciles_total: AtomicU64,
    reconcile_failures_total: AtomicU64,
    shadow_resets_total: AtomicU64,
    last_success_unix_seconds: AtomicI64,
    last_reconcile_duration_ms: AtomicU64,
}

impl SelfMetrics {
    /// Record one reconcile pass (duration + outcome). A successful pass also
    /// advances the last-success timestamp — the single most useful signal:
    /// "how stale is the programmed state allowed to be" is an alert rule away.
    pub fn record_reconcile(&self, duration: Duration, success: bool) {
        self.reconciles_total.fetch_add(1, Ordering::Relaxed);
        self.last_reconcile_duration_ms
            .store(duration.as_millis() as u64, Ordering::Relaxed);
        if success {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            self.last_success_unix_seconds.store(now, Ordering::Relaxed);
        } else {
            self.reconcile_failures_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record a shadow reset (a detected Sōzu restart → full re-apply due).
    pub fn record_shadow_reset(&self) {
        self.shadow_resets_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Text exposition of the self-metrics, prepended to the data-plane
    /// exposition on each scrape.
    pub fn render(&self) -> String {
        let duration_seconds =
            self.last_reconcile_duration_ms.load(Ordering::Relaxed) as f64 / 1000.0;
        format!(
            "# HELP sozu_gw_controller_reconciles_total Reconcile passes attempted.\n\
             # TYPE sozu_gw_controller_reconciles_total counter\n\
             sozu_gw_controller_reconciles_total {}\n\
             # HELP sozu_gw_controller_reconcile_failures_total Reconcile passes that failed (build, translate or apply).\n\
             # TYPE sozu_gw_controller_reconcile_failures_total counter\n\
             sozu_gw_controller_reconcile_failures_total {}\n\
             # HELP sozu_gw_controller_shadow_resets_total Shadow resets after a detected Sōzu restart (each one triggers a full re-apply).\n\
             # TYPE sozu_gw_controller_shadow_resets_total counter\n\
             sozu_gw_controller_shadow_resets_total {}\n\
             # HELP sozu_gw_controller_last_successful_reconcile_timestamp_seconds Unix time of the last fully successful reconcile (0 until the first one).\n\
             # TYPE sozu_gw_controller_last_successful_reconcile_timestamp_seconds gauge\n\
             sozu_gw_controller_last_successful_reconcile_timestamp_seconds {}\n\
             # HELP sozu_gw_controller_last_reconcile_duration_seconds Duration of the most recent reconcile pass.\n\
             # TYPE sozu_gw_controller_last_reconcile_duration_seconds gauge\n\
             sozu_gw_controller_last_reconcile_duration_seconds {}\n",
            self.reconciles_total.load(Ordering::Relaxed),
            self.reconcile_failures_total.load(Ordering::Relaxed),
            self.shadow_resets_total.load(Ordering::Relaxed),
            self.last_success_unix_seconds.load(Ordering::Relaxed),
            duration_seconds,
        )
    }
}

/// Bound on one scrape's `QueryMetrics` round-trip. The query shares the single
/// FIFO socket-worker with routing applies, so an unbounded await under a hung
/// socket would park one tokio task per scrape forever. Note the bound is on
/// *our* wait: a timed-out job still completes on the worker thread eventually.
/// It stays under Prometheus's default scrape timeout, 10 s: past that the
/// scraper is gone, and the controller's own series would be lost with it.
const QUERY_TIMEOUT: Duration = Duration::from_secs(8);

/// The `QueryMetrics` options one scrape sends.
///
/// By default `no_clusters`: each worker answers with its proxy-level metrics
/// only. A per-cluster query makes every worker put *all* of its cluster and
/// backend metrics in a single response, and Sōzu's worker requeues a
/// response larger than `max_command_buffer_size` forever instead of dropping
/// it — that worker then stops serving traffic and commands, spinning a core,
/// while every probe stays green. Measured on 2.2.1 and again on 2.3.2 and
/// 2.3.6, where the message is about 12% larger (`backend_header_time`; see
/// `docs/probes/metrics-no-clusters_sozu-2.3.6_2026-11-23.txt`). The size
/// grows with the number of clusters
/// that have seen traffic, so on a large enough cluster a routine scrape takes
/// the gateway down. Filtering by `cluster_ids` does not bound it either: at
/// backend detail (which `sozu top` switches on at runtime) one cluster grows
/// with its backends. Hence opt-in only.
pub fn query_options(per_cluster: bool) -> QueryMetricsOptions {
    QueryMetricsOptions {
        no_clusters: !per_cluster,
        ..QueryMetricsOptions::default()
    }
}

/// Where the `/metrics` endpoint listens and what each scrape asks Sōzu for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Endpoint {
    pub addr: SocketAddr,
    /// Ask the workers for per-cluster metrics too (see [`query_options`]).
    pub per_cluster: bool,
}

/// Spawn the metrics server as a background task. On a bind failure it logs and
/// gives up (metrics are an operability aid, never a reason to kill routing).
pub fn spawn(endpoint: Endpoint, agent: SozuAgentHandle, self_metrics: Arc<SelfMetrics>) {
    tokio::spawn(async move {
        let addr = endpoint.addr;
        let listener = match TcpListener::bind(addr).await {
            Ok(l) => l,
            Err(e) => {
                error!(error = %e, %addr, "failed to bind metrics endpoint");
                return;
            }
        };
        debug!(%addr, "metrics endpoint listening (/metrics)");
        serve(listener, agent, self_metrics, endpoint.per_cluster).await;
    });
}

/// The accept loop behind [`spawn`], on an already-bound listener.
async fn serve(
    listener: TcpListener,
    agent: SozuAgentHandle,
    self_metrics: Arc<SelfMetrics>,
    per_cluster: bool,
) {
    // At most one query in flight: concurrent scrapers would stack
    // `QueryMetrics` jobs in the socket-worker queue ahead of routing
    // applies. A scrape that finds one running answers at once without
    // Sōzu's metrics (the next cycle tries again) instead of queueing.
    let query_permit = Arc::new(Semaphore::new(1));
    let handler = move |path: String| {
        let agent = agent.clone();
        let query_permit = query_permit.clone();
        let self_metrics = self_metrics.clone();
        async move {
            match path.as_str() {
                "/metrics" => {
                    metrics_response(&agent, &query_permit, &self_metrics, per_cluster).await
                }
                _ => Response::text("404 Not Found", "not found\n"),
            }
        }
    };
    http_server::serve(listener, "metrics", handler).await;
}

/// Build the `/metrics` response: the controller's own series, whatever state
/// Sōzu is in, then Sōzu's when they could be had. A Sōzu that is stuck or gone
/// is when the controller's signals matter most, and they need no socket.
async fn metrics_response(
    agent: &SozuAgentHandle,
    query_permit: &Semaphore,
    self_metrics: &SelfMetrics,
    per_cluster: bool,
) -> Response {
    let sozu = sozu_metrics(agent, query_permit, per_cluster).await;
    let body = format!(
        "{}\
         # HELP sozu_gw_controller_sozu_metrics_up Whether Sōzu answered this scrape's metrics query (1) or its metrics are left out (0).\n\
         # TYPE sozu_gw_controller_sozu_metrics_up gauge\n\
         sozu_gw_controller_sozu_metrics_up {}\n\
         {}",
        self_metrics.render(),
        u8::from(sozu.is_some()),
        sozu.unwrap_or_default(),
    );
    Response {
        status: "200 OK",
        content_type: CONTENT_TYPE,
        body,
    }
}

/// Sōzu's part of the exposition: one permit-gated, time-bounded `QueryMetrics`
/// round-trip. `None` on every failure mode (busy, socket error, timeout).
async fn sozu_metrics(
    agent: &SozuAgentHandle,
    query_permit: &Semaphore,
    per_cluster: bool,
) -> Option<String> {
    // `try_acquire`, not `acquire`: a second scraper must fail fast, not park
    // behind the first one (that queue growth is exactly the failure mode).
    let Ok(_permit) = query_permit.try_acquire() else {
        debug!("sozu metrics left out: another scrape is querying them");
        return None;
    };
    let query = agent.query_metrics(query_options(per_cluster));
    match tokio::time::timeout(QUERY_TIMEOUT, query).await {
        Ok(Ok(metrics)) => Some(sozu_gw_prometheus::render(&metrics)),
        Ok(Err(e)) => {
            warn!(error = %e, "failed to query sozu metrics");
            None
        }
        Err(_elapsed) => {
            warn!("sozu metrics query timed out");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sozu_command_lib::proto::command::{filtered_metrics, AggregatedMetrics, FilteredMetrics};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// The answer when Sōzu's metrics cannot be had: the controller's series,
    /// and the gauge that says the others are missing.
    fn assert_controller_series_only(response: &Response) {
        let body = &response.body;
        assert_eq!(response.status, "200 OK");
        assert_eq!(response.content_type, CONTENT_TYPE);
        assert!(body.contains("sozu_gw_controller_reconciles_total "));
        assert!(body.contains("sozu_gw_controller_sozu_metrics_up 0\n"));
        assert!(body
            .lines()
            .all(|l| l.starts_with('#') || l.starts_with("sozu_gw_controller_")));
    }

    /// With the single permit held, a scrape must answer immediately without
    /// ever reaching the socket worker, which here would never reply.
    #[tokio::test(start_paused = true)]
    async fn busy_scrape_answers_immediately_without_queueing() {
        let path =
            std::env::temp_dir().join(format!("sozu-gw-metrics-busy-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let sozu = std::os::unix::net::UnixListener::bind(&path).expect("bind fake sozu");
        sozu.set_nonblocking(true).expect("set nonblocking");
        let agent = SozuAgentHandle::spawn(path.to_string_lossy()).expect("spawn agent");
        let query_permit = Semaphore::new(1);

        let _held = query_permit.try_acquire().expect("hold the only permit");
        let started = tokio::time::Instant::now();
        let response =
            metrics_response(&agent, &query_permit, &SelfMetrics::default(), false).await;
        let _ = std::fs::remove_file(&path);
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_controller_series_only(&response);
        assert!(sozu.accept().is_err(), "no query may be sent");
    }

    /// A Sōzu that is gone: no socket to connect to.
    #[tokio::test]
    async fn a_missing_sozu_still_yields_the_controller_series() {
        let agent = SozuAgentHandle::spawn("/nonexistent/sozu.sock").expect("spawn agent");
        let response =
            metrics_response(&agent, &Semaphore::new(1), &SelfMetrics::default(), false).await;
        assert_controller_series_only(&response);
    }

    /// The default scrape must never ask workers for per-cluster metrics: that
    /// response is what grows past `max_command_buffer_size` and wedges them.
    #[test]
    fn default_scrape_queries_process_level_metrics_only() {
        assert_eq!(
            query_options(false),
            QueryMetricsOptions {
                no_clusters: true,
                ..QueryMetricsOptions::default()
            }
        );
    }

    /// The opt-in restores the full, unfiltered query the endpoint used to send.
    #[test]
    fn per_cluster_opt_in_restores_the_full_query() {
        assert_eq!(query_options(true), QueryMetricsOptions::default());
        assert!(!query_options(true).no_clusters);
    }

    /// A fake Sōzu on `path`: accepts one connection, answers every request
    /// with `metrics` and returns the `QueryMetrics` options it
    /// received once the client hangs up. Framed by the crate's own `Channel`,
    /// so what it records is what the real socket would carry.
    fn spawn_recording_fake_sozu(
        path: &std::path::Path,
        metrics: AggregatedMetrics,
    ) -> std::thread::JoinHandle<Vec<QueryMetricsOptions>> {
        use sozu_command_lib::channel::Channel;
        use sozu_command_lib::proto::command::{
            request::RequestType, response_content::ContentType, Request, Response,
            ResponseContent, ResponseStatus,
        };

        let listener = std::os::unix::net::UnixListener::bind(path).expect("bind fake sozu");
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            stream.set_nonblocking(true).expect("set nonblocking");
            let mut channel: Channel<Response, Request> =
                Channel::new(mio::net::UnixStream::from_std(stream), 16_384, 1_048_576);
            channel.blocking().expect("set blocking");
            let mut queries = Vec::new();
            while let Ok(request) =
                channel.read_message_blocking_timeout(Some(Duration::from_secs(5)))
            {
                if let Some(RequestType::QueryMetrics(options)) = request.request_type {
                    queries.push(options);
                }
                let metrics = ContentType::Metrics(metrics.clone());
                channel
                    .write_message(&Response {
                        status: ResponseStatus::Ok as i32,
                        message: String::new(),
                        content: Some(ResponseContent {
                            content_type: Some(metrics),
                        }),
                    })
                    .expect("write response");
            }
            queries
        })
    }

    /// From the switch the server is started with to the query on the socket,
    /// through the accept loop and the per-connection handler: a value dropped
    /// or hard-coded anywhere in that path fails here. How the parsed flag
    /// becomes that switch is pinned in `main`, by
    /// `metrics_endpoint_carries_the_parsed_switch`; only the bind in [`spawn`]
    /// is left out, since it would need a fixed port.
    #[tokio::test]
    async fn scrape_sends_the_query_the_switch_selects() {
        for per_cluster in [false, true] {
            let path = std::env::temp_dir().join(format!(
                "sozu-gw-metrics-{per_cluster}-{}.sock",
                std::process::id()
            ));
            let _ = std::fs::remove_file(&path);
            let fake = spawn_recording_fake_sozu(&path, AggregatedMetrics::default());
            let agent = SozuAgentHandle::spawn(path.to_string_lossy()).expect("spawn agent");

            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("local addr");
            let server = tokio::spawn(serve(
                listener,
                agent,
                Arc::new(SelfMetrics::default()),
                per_cluster,
            ));
            let mut client = TcpStream::connect(addr).await.expect("connect");
            client
                .write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .expect("send request");
            let mut response = String::new();
            client
                .read_to_string(&mut response)
                .await
                .expect("read response");
            assert!(
                response.starts_with("HTTP/1.1 200"),
                "per_cluster={per_cluster}: {response}"
            );

            // Stopping the server drops the last agent handle; hanging up ends
            // the fake's read loop, which hands back its record.
            server.abort();
            let _ = server.await;
            let queries = fake.join().expect("fake sozu");
            let _ = std::fs::remove_file(&path);
            assert_eq!(
                queries,
                vec![query_options(per_cluster)],
                "per_cluster={per_cluster}"
            );
            assert_eq!(queries[0].no_clusters, !per_cluster);
        }
    }

    /// What a Prometheus server sends: its `Accept` header alone takes the
    /// request head past 256 bytes.
    const PROMETHEUS_REQUEST: &str = "GET /metrics HTTP/1.1\r\n\
        Host: sozu-gateway-metrics.sozu-system.svc:9100\r\n\
        User-Agent: Prometheus/3.5.0\r\n\
        Accept: application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.6,\
        application/openmetrics-text;version=0.0.1;q=0.5,\
        text/plain;version=1.0.0;escaping=allow-utf-8;q=0.4,\
        text/plain;version=0.0.4;q=0.3,*/*;q=0.2\r\n\
        Accept-Encoding: gzip\r\n\
        X-Prometheus-Scrape-Timeout-Seconds: 10\r\n\r\n";

    /// A whole scrape, from a request head as long as Prometheus's to the last
    /// byte of an exposition of several hundred kilobytes, ending in a clean
    /// close: request bytes left unread would turn the close into a reset,
    /// which discards the tail of the response still on its way.
    #[tokio::test]
    async fn a_long_scrape_is_served_to_its_last_byte() {
        let path =
            std::env::temp_dir().join(format!("sozu-gw-metrics-long-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let metrics = AggregatedMetrics {
            proxying: (0..5_000)
                .map(|n| {
                    (
                        format!("client.connect.per_source.bucket_{n:04}"),
                        FilteredMetrics {
                            inner: Some(filtered_metrics::Inner::Count(n)),
                        },
                    )
                })
                .collect(),
            ..AggregatedMetrics::default()
        };
        let _fake = spawn_recording_fake_sozu(&path, metrics.clone());
        let agent = SozuAgentHandle::spawn(path.to_string_lossy()).expect("spawn agent");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let self_metrics = Arc::new(SelfMetrics::default());
        tokio::spawn(serve(listener, agent, self_metrics, false));

        assert!(PROMETHEUS_REQUEST.len() > 256);
        let mut client = TcpStream::connect(addr).await.expect("connect");
        client
            .write_all(PROMETHEUS_REQUEST.as_bytes())
            .await
            .expect("send request");
        let mut response = String::new();
        client
            .read_to_string(&mut response)
            .await
            .expect("the connection must end cleanly, not in a reset");
        let _ = std::fs::remove_file(&path);

        let (head, body) = response.split_once("\r\n\r\n").expect("a response head");
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(head.contains(&format!("content-length: {}\r\n", body.len())));
        assert!(body.len() > 64 * 1024, "{} bytes", body.len());
        assert!(body.contains("sozu_gw_controller_sozu_metrics_up 1\n"));
        assert!(body.ends_with(&sozu_gw_prometheus::render(&metrics)));
    }

    /// A Sōzu that takes the query and never answers, as when a worker hangs or
    /// a long apply holds the socket: the controller's own series must still be
    /// served, before a Prometheus server on its default timeout gives up.
    #[tokio::test(start_paused = true)]
    async fn a_stuck_sozu_query_still_yields_the_controller_series() {
        let path =
            std::env::temp_dir().join(format!("sozu-gw-metrics-stuck-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let _never_accepts = std::os::unix::net::UnixListener::bind(&path).expect("bind fake sozu");
        let agent = SozuAgentHandle::spawn(path.to_string_lossy()).expect("spawn agent");
        let self_metrics = SelfMetrics::default();
        self_metrics.record_reconcile(Duration::from_millis(1), false);

        let started = tokio::time::Instant::now();
        let response = metrics_response(&agent, &Semaphore::new(1), &self_metrics, false).await;
        let _ = std::fs::remove_file(&path);
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{:?} is past Prometheus's default scrape timeout",
            started.elapsed()
        );
        assert_controller_series_only(&response);
        assert!(response
            .body
            .contains("sozu_gw_controller_reconcile_failures_total 1\n"));
    }

    #[test]
    fn self_metrics_render_tracks_outcomes() {
        let m = SelfMetrics::default();
        let r = m.render();
        assert!(r.contains("sozu_gw_controller_reconciles_total 0\n"));
        assert!(r.contains("sozu_gw_controller_last_successful_reconcile_timestamp_seconds 0\n"));

        m.record_reconcile(Duration::from_millis(250), false);
        m.record_reconcile(Duration::from_millis(500), true);
        m.record_shadow_reset();
        let r = m.render();
        assert!(r.contains("sozu_gw_controller_reconciles_total 2\n"));
        assert!(r.contains("sozu_gw_controller_reconcile_failures_total 1\n"));
        assert!(r.contains("sozu_gw_controller_shadow_resets_total 1\n"));
        assert!(r.contains("sozu_gw_controller_last_reconcile_duration_seconds 0.5\n"));
        // The last-success timestamp moved off zero on the successful pass.
        assert!(!r.contains("last_successful_reconcile_timestamp_seconds 0\n"));
    }
}
