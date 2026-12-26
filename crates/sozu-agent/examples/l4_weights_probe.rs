//! Does a weighted TCPRoute or UDPRoute split its traffic the way its weights
//! say, once the builder has compiled it into a cluster of the route's own?
//!
//! The probe stages one Gateway with a TCP and a UDP listener, a TCPRoute and
//! a UDPRoute naming the Services `v1`, `v2` and `v3` — the shape of the Gateway
//! API v1.7.0 conformance tests TCPRouteWeightedRouting and
//! UDPRouteWeightedRouting — and runs them through the real pipeline: builder →
//! IR → translator `reconcile` → agent. It runs the Services' pods itself: a
//! TCP server and a UDP server per pod, each answering its Service's name. It
//! then opens `PROBE_SAMPLES` fresh TCP connections and as many fresh UDP
//! flows, each from a source port no earlier flow used (Sōzu keeps a UDP flow,
//! and its backend, until it idles out), and tallies which Service answered.
//! The route's cluster draws its backends at random by weight, so the tallies
//! are a sample of the declared split, not the split itself.
//!
//! Phases, each a diff from the previous one:
//!  1. `split`: weights 70/30/0, one pod each;
//!  2. `moved`: weights 30/70/0 — the translator must emit backend upserts only;
//!  3. `scaled`: 70/30/0 with a second `v1` pod — the share is the Service's,
//!     not each pod's;
//!  4. `unready`: 70/30/0 with no `v1` pod ready — its share is not handed to
//!     `v2`: the rule keeps its port with no backend, TCP connections are
//!     closed and UDP datagrams dropped (`WeightedRuleNotServed`);
//!  5. `invalid`: 70/30/0 with the Service `v1` deleted — the rule is not
//!     programmed at all, its listeners removed (`WeightedRuleNotServed`);
//!  6. `back`: 70/30/0, one pod each again; a UDP socket kept across this
//!     phase and the next (source port `PROBE_UDP_SOURCE - 1`) sends one
//!     datagram right after the phase is applied, opening a flow;
//!  7. `drained`: 0/0/0 — nothing to forward: TCP connections are closed and
//!     fresh UDP flows dropped, while the kept socket's flow, which Sōzu
//!     tracks until it idles out, is asked again right after the apply.
//!
//! Env: SOZU_SOCK (command socket, default `./sozu.sock`); PROBE_PODS (four
//! IPs the pods bind, two for `v1`, then `v2` and `v3`; default
//! `127.0.0.1,127.0.0.4,127.0.0.2,127.0.0.3`; Sōzu must reach them);
//! PROBE_TCP (Sōzu's TCP listener port, default 9300) and PROBE_UDP (its UDP
//! one, default 5300), which Sōzu binds on 0.0.0.0; PROBE_DIAL (the IP the
//! probe reaches Sōzu on, default 127.0.0.1); PROBE_SAMPLES (default 500);
//! PROBE_UDP_SOURCE (first UDP source port, default 20000: phase `k` uses
//! `PROBE_SAMPLES` ports from `PROBE_UDP_SOURCE + k * PROBE_SAMPLES`; keep
//! them out of the ephemeral range, where Sōzu binds a socket per flow).
//!
//! Example/probe code: `expect`/`anyhow` are fine here, this is not a
//! production path.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{json, Value};
use sozu_gw_agent::SozuAgent;
use sozu_gw_builder::{build, BuildConfig, ExposedPort, ExposedProtocol, Inputs};
use sozu_gw_ir as ir;
use sozu_gw_translator as tr;

/// The Service port of every pod: TCP, then UDP.
const TCP_PORT: u16 = 3000;
const UDP_PORT: u16 = 8080;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).expect("valid object json")
}

/// The pods, by Service, and the listener ports.
struct World {
    pods: Vec<(&'static str, IpAddr)>,
    tcp: u16,
    udp: u16,
}

impl World {
    fn config(&self) -> BuildConfig {
        let mut cfg = BuildConfig::default();
        for (name, port, protocol, transport) in [
            ("tcp", self.tcp, ExposedProtocol::Tcp, "TCP"),
            ("udp", self.udp, ExposedProtocol::Udp, "UDP"),
        ] {
            cfg.exposure.push(ExposedPort {
                name: name.to_string(),
                port,
                bind: port,
                protocol,
                transport: Some(transport.to_string()),
                owner: None,
                proxy_protocol: false,
            });
        }
        cfg
    }

    /// The Kubernetes objects: `weights` for `v1`, `v2`, `v3`, the Services
    /// in `services`, and the pods at the positions `ready`, ready.
    fn inputs(&self, weights: [i32; 3], services: &[&str], ready: &[usize]) -> Inputs {
        let class = from_json(json!({
            "metadata": { "name": "sozu" },
            "spec": { "controllerName": "sozu.io/gateway-controller" }
        }));
        let gateway = from_json(json!({
            "metadata": { "name": "gw", "namespace": "demo" },
            "spec": { "gatewayClassName": "sozu", "listeners": [
                { "name": "tcp", "protocol": "TCP", "port": self.tcp },
                { "name": "udp", "protocol": "UDP", "port": self.udp }
            ]}
        }));
        let route = |port: u16| {
            let refs: Vec<Value> = ["v1", "v2", "v3"]
                .iter()
                .zip(weights)
                .map(|(name, weight)| json!({ "name": name, "port": port, "weight": weight }))
                .collect();
            json!({
                "metadata": { "name": "split", "namespace": "demo",
                    "creationTimestamp": "2026-12-03T00:00:00Z" },
                "spec": { "parentRefs": [{ "name": "gw" }], "rules": [{ "backendRefs": refs }] }
            })
        };
        let mut svcs = Vec::new();
        let mut slices = Vec::new();
        for name in services {
            let ips: Vec<String> = ready
                .iter()
                .map(|i| self.pods[*i])
                .filter(|(service, _)| service == name)
                .map(|(_, ip)| ip.to_string())
                .collect();
            svcs.push(Arc::new(from_json(json!({
                "metadata": { "name": name, "namespace": "demo" },
                "spec": { "ports": [
                    { "name": "tcp", "port": TCP_PORT, "protocol": "TCP" },
                    { "name": "udp", "port": UDP_PORT, "protocol": "UDP" }
                ] }
            }))));
            slices.push(Arc::new(from_json(json!({
                "metadata": { "name": format!("{name}-1"), "namespace": "demo",
                    "labels": { "kubernetes.io/service-name": name } },
                "addressType": "IPv4",
                "ports": [
                    { "name": "tcp", "port": TCP_PORT, "protocol": "TCP" },
                    { "name": "udp", "port": UDP_PORT, "protocol": "UDP" }
                ],
                "endpoints": ips.iter()
                    .map(|ip| json!({ "addresses": [ip], "conditions": { "ready": true } }))
                    .collect::<Vec<_>>()
            }))));
        }
        Inputs {
            gateway_classes: vec![Arc::new(class)],
            gateways: vec![Arc::new(gateway)],
            tcp_routes: vec![Arc::new(from_json(route(TCP_PORT)))],
            udp_routes: vec![Arc::new(from_json(route(UDP_PORT)))],
            services: svcs,
            endpointslices: slices,
            ..Default::default()
        }
    }
}

/// A TCP and a UDP server on `ip`, answering `name`.
fn serve(name: &'static str, ip: IpAddr) -> Result<()> {
    let tcp = TcpListener::bind((ip, TCP_PORT)).with_context(|| format!("bind {ip}:{TCP_PORT}"))?;
    std::thread::spawn(move || {
        for stream in tcp.incoming().flatten() {
            std::thread::spawn(move || {
                let mut stream = stream;
                let mut line = String::new();
                let _ = BufReader::new(&stream).read_line(&mut line);
                let _ = stream.write_all(format!("{name}\n").as_bytes());
            });
        }
    });
    let udp = UdpSocket::bind((ip, UDP_PORT)).with_context(|| format!("bind {ip}:{UDP_PORT}"))?;
    std::thread::spawn(move || {
        let mut buf = [0u8; 64];
        while let Ok((_, from)) = udp.recv_from(&mut buf) {
            let _ = udp.send_to(name.as_bytes(), from);
        }
    });
    Ok(())
}

/// Who answered `samples` fresh TCP connections and `samples` fresh UDP
/// flows, the latter from source ports `source..source + samples`.
fn sample(
    dial: IpAddr,
    world: &World,
    samples: u16,
    source: u16,
) -> (BTreeMap<String, usize>, BTreeMap<String, usize>) {
    let mut tcp = BTreeMap::new();
    for _ in 0..samples {
        let answer = (|| -> std::io::Result<String> {
            let target = SocketAddr::new(dial, world.tcp);
            let mut stream = TcpStream::connect_timeout(&target, Duration::from_secs(2))?;
            stream.set_read_timeout(Some(Duration::from_secs(3)))?;
            stream.write_all(b"hello\n")?;
            let mut out = String::new();
            stream.read_to_string(&mut out)?;
            Ok(match out.trim() {
                "" => "closed, no answer".to_string(),
                name => name.to_string(),
            })
        })()
        .unwrap_or_else(|e| format!("error: {:?}", e.kind()));
        *tcp.entry(answer).or_insert(0) += 1;
    }
    let mut udp = BTreeMap::new();
    for i in 0..samples {
        let answer = (|| -> std::io::Result<String> {
            let socket = UdpSocket::bind((IpAddr::from([0, 0, 0, 0]), source + i))?;
            socket.set_read_timeout(Some(Duration::from_millis(500)))?;
            socket.send_to(b"hello", (dial, world.udp))?;
            let mut buf = [0u8; 64];
            let (len, _) = socket.recv_from(&mut buf)?;
            Ok(String::from_utf8_lossy(&buf[..len]).to_string())
        })()
        .unwrap_or_else(|e| format!("no answer ({:?})", e.kind()));
        *udp.entry(answer).or_insert(0) += 1;
    }
    (tcp, udp)
}

/// One phase: its label, the weights of `v1`, `v2`, `v3`, the Services that
/// exist, the ready pods (positions in `World::pods`), and whether the kept
/// UDP socket speaks right after the phase is applied.
type Phase = (
    &'static str,
    [i32; 3],
    &'static [&'static str],
    &'static [usize],
    bool,
);

/// Who answers one datagram sent from `socket`.
fn ask(socket: &UdpSocket, dial: IpAddr, port: u16) -> String {
    let answer = (|| -> std::io::Result<String> {
        socket.send_to(b"hello", (dial, port))?;
        let mut buf = [0u8; 64];
        let (len, _) = socket.recv_from(&mut buf)?;
        Ok(String::from_utf8_lossy(&buf[..len]).to_string())
    })();
    answer.unwrap_or_else(|e| format!("no answer ({:?})", e.kind()))
}

/// A request's verb, as its JSON spells it.
fn verb(request: &sozu_command_lib::proto::command::Request) -> String {
    serde_json::to_value(request)
        .ok()
        .and_then(|v| v["request_type"].as_object()?.keys().next().cloned())
        .unwrap_or_default()
}

fn main() -> Result<()> {
    let pods: Vec<IpAddr> = env_or("PROBE_PODS", "127.0.0.1,127.0.0.4,127.0.0.2,127.0.0.3")
        .split(',')
        .map(|ip| ip.trim().parse().context("PROBE_PODS"))
        .collect::<Result<_>>()?;
    anyhow::ensure!(pods.len() == 4, "PROBE_PODS takes four IPs");
    let world = World {
        pods: vec![
            ("v1", pods[0]),
            ("v2", pods[2]),
            ("v3", pods[3]),
            ("v1", pods[1]),
        ],
        tcp: env_or("PROBE_TCP", "9300").parse()?,
        udp: env_or("PROBE_UDP", "5300").parse()?,
    };
    let dial: IpAddr = env_or("PROBE_DIAL", "127.0.0.1").parse()?;
    let samples: u16 = env_or("PROBE_SAMPLES", "500").parse()?;
    let source: u16 = env_or("PROBE_UDP_SOURCE", "20000").parse()?;
    for (name, ip) in &world.pods {
        serve(name, *ip)?;
    }

    let kept_port = source
        .checked_sub(1)
        .context("PROBE_UDP_SOURCE must be above 0")?;
    let kept = UdpSocket::bind((IpAddr::from([0, 0, 0, 0]), kept_port))?;
    kept.set_read_timeout(Some(Duration::from_millis(500)))?;

    let mut agent = SozuAgent::new(env_or("SOZU_SOCK", "./sozu.sock"));
    let mut shadow = ir::Ir::default();
    const ALL: &[&str] = &["v1", "v2", "v3"];
    let phases: [Phase; 7] = [
        ("split", [70, 30, 0], ALL, &[0, 1, 2], false),
        ("moved", [30, 70, 0], ALL, &[0, 1, 2], false),
        ("scaled", [70, 30, 0], ALL, &[0, 1, 2, 3], false),
        ("unready", [70, 30, 0], ALL, &[1, 2], false),
        ("invalid", [70, 30, 0], &["v2", "v3"], &[1, 2], false),
        ("back", [70, 30, 0], ALL, &[0, 1, 2], true),
        ("drained", [0, 0, 0], ALL, &[0, 1, 2], true),
    ];
    println!(
        "== l4 weights probe: {samples} fresh TCP connections and {samples} fresh UDP flows per phase =="
    );
    for (k, (label, weights, services, ready, speaks)) in phases.into_iter().enumerate() {
        let out = build(&world.config(), &world.inputs(weights, services, ready));
        let pods: Vec<String> = ready
            .iter()
            .map(|i| format!("{} {}", world.pods[*i].0, world.pods[*i].1))
            .collect();
        println!(
            "[{label}] weights v1/v2/v3 {weights:?}, Services {services:?}, ready pods {pods:?}"
        );
        for route in &out.routes {
            let parent = &route.parents[0];
            println!(
                "[{label}]   {}: Accepted={} ResolvedRefs={} problems={:?}",
                route.kind.as_str(),
                parent.accepted,
                parent.resolved_refs,
                parent
                    .problems
                    .iter()
                    .map(|p| p.to_string())
                    .collect::<Vec<_>>()
            );
        }
        for backend in &out.ir.backends {
            println!(
                "[{label}]   backend {} {} weight {:?}",
                backend.cluster_id, backend.address, backend.weight
            );
        }
        let requests = tr::reconcile(&shadow, &out.ir)?;
        println!(
            "[{label}]   translator emitted {:?}",
            requests.iter().map(verb).collect::<Vec<_>>()
        );
        agent
            .apply(&requests)
            .map_err(|e| anyhow::anyhow!("apply: {e}"))?;
        shadow = out.ir;
        std::thread::sleep(Duration::from_millis(300));
        if speaks {
            println!(
                "[{label}]   kept UDP socket (source port {kept_port}) answered by {:?}",
                ask(&kept, dial, world.udp)
            );
        }
        let (tcp, udp) = sample(dial, &world, samples, source + k as u16 * samples);
        println!("[{label}]   TCP answered by {tcp:?}");
        println!("[{label}]   UDP answered by {udp:?}");
    }
    Ok(())
}
