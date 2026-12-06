//! `ops <nodes|leases|streams|links|events|traces> [--json]`: inspects a running cluster from an observer member.
//!
//! Discovery: set `AXON_SEEDS` (comma-separated `host:port` or `id@host:port`) for seed discovery, or
//! `AXON_CONSUL` (with `AXON_SERVICE`, default `axon-playground`) for Consul discovery.
//!
//! Transport security: set `AXON_TLS_CERT`, `AXON_TLS_KEY`, and `AXON_TLS_CA` (PEM file paths) to connect over
//! mutual TLS with verified workload certificates (`WorkloadCertIdentity`). Otherwise connects with `AXON_SECRET`
//! (default `playground-secret-0123`) in plaintext mode.
//!
//! Binds on `AXON_BIND` (`127.0.0.1:0`) under `<host>-<pid>.<AXON_PRINCIPAL>` (`ops`). Asks up to 16 peers at once
//! within the cluster's `request_timeout` and shuts down cleanly on exit or SIGINT.
//!
//! ```text
//! AXON_CONSUL=http://127.0.0.1:8500 cargo run -p axon-obs --example ops -- nodes --json
//! AXON_SEEDS=127.0.0.1:7100,127.0.0.1:7101 cargo run -p axon-obs --example ops -- nodes --json
//! ```

use std::sync::Arc;

use axon::ActorSystem;
use axon_cluster::{
    Cluster, ClusterConfig, ConsulConfig, ConsulDiscovery, Discovery, Member, SeedConfig, SeedDiscovery, Tls, View,
};
use axon_net::rustls::pki_types::pem::PemObject;
use axon_net::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use axon_net::rustls::server::WebPkiClientVerifier;
use axon_net::rustls::{ClientConfig, RootCertStore, ServerConfig};
use axon_net::{SharedSecret, WorkloadCertIdentity, WorkloadServerVerifier};
use axon_obs::{Request, fetch};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};

/// Members asked at once.
const AT_ONCE: usize = 16;
/// Streams listed per node, as the console lists them.
const STREAMS: usize = 1000;
/// Events or traces fetched per node.
const RECENT: usize = 100;

#[derive(Clone, Copy, PartialEq)]
enum Command {
    Nodes,
    Leases,
    Streams,
    Links,
    Events,
    Traces,
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let json = args.iter().any(|a| a == "--json");
    let command = match args.iter().find(|a| !a.starts_with("--")).map(String::as_str) {
        Some("nodes") => Command::Nodes,
        Some("leases") => Command::Leases,
        Some("streams") => Command::Streams,
        Some("links") => Command::Links,
        Some("events") => Command::Events,
        Some("traces") => Command::Traces,
        _ => {
            eprintln!("usage: ops <nodes|leases|streams|links|events|traces> [--json]");
            std::process::exit(2);
        }
    };
    let system = ActorSystem::builder().build().expect("an actor system");
    let rows = tokio::select! {
        rows = run(&system, command) => rows,
        Ok(()) = tokio::signal::ctrl_c() => Err("interrupted".into()),
    };
    // Before it exits, so the members see a leave now. The handler above keeps SIGINT from ending the process, so a
    // second one ends the wait.
    tokio::select! {
        _ = system.shutdown() => {}
        Ok(()) = tokio::signal::ctrl_c() => {}
    }
    match rows {
        Ok(rows) if json => println!("{}", serde_json::to_string_pretty(&rows).expect("JSON")),
        Ok(rows) => rows.iter().for_each(|row| println!("{}", line(row))),
        Err(e) => {
            eprintln!("ops: {e}");
            std::process::exit(1);
        }
    }
}

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// `<host>-<pid>.<principal>`, the host cut to what a DNS label takes.
fn node_id() -> String {
    let host = std::env::var("HOSTNAME").ok().or_else(|| std::fs::read_to_string("/etc/hostname").ok());
    let host = host.unwrap_or_else(|| "host".into());
    let label: String = host.trim().split('.').next().unwrap_or_default().chars().take(40).collect();
    let label = label.to_ascii_lowercase().replace(|c: char| !c.is_ascii_alphanumeric() && c != '-', "-");
    format!("{label}-{}.{}", std::process::id(), env("AXON_PRINCIPAL", "ops"))
}

fn load_tls() -> Result<Option<Tls>, String> {
    let cert_path = std::env::var("AXON_TLS_CERT").ok();
    let key_path = std::env::var("AXON_TLS_KEY").ok();
    let ca_path = std::env::var("AXON_TLS_CA").ok();
    match (cert_path, key_path, ca_path) {
        (None, None, None) => Ok(None),
        (Some(cert_path), Some(key_path), Some(ca_path)) => {
            let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cert_path)
                .map_err(|e| format!("read AXON_TLS_CERT {cert_path}: {e}"))?
                .collect::<Result<_, _>>()
                .map_err(|e| format!("parse AXON_TLS_CERT {cert_path}: {e}"))?;
            let key =
                PrivateKeyDer::from_pem_file(&key_path).map_err(|e| format!("read AXON_TLS_KEY {key_path}: {e}"))?;
            let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&ca_path)
                .map_err(|e| format!("read AXON_TLS_CA {ca_path}: {e}"))?
                .collect::<Result<_, _>>()
                .map_err(|e| format!("parse AXON_TLS_CA {ca_path}: {e}"))?;
            let mut roots = RootCertStore::empty();
            for ca in ca_certs {
                roots.add(ca).map_err(|e| format!("add CA cert: {e}"))?;
            }
            let roots = Arc::new(roots);
            let provider = Arc::new(axon_net::rustls::crypto::ring::default_provider());
            let client_verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
                .build()
                .map_err(|e| format!("client verifier: {e}"))?;
            let server = ServerConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .map_err(|e| e.to_string())?
                .with_client_cert_verifier(client_verifier)
                .with_single_cert(certs.clone(), key.clone_key())
                .map_err(|e| format!("server TLS config: {e}"))?;
            let server_verifier = WorkloadServerVerifier::new(roots).map_err(|e| format!("server verifier: {e}"))?;
            let client = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| e.to_string())?
                .dangerous()
                .with_custom_certificate_verifier(server_verifier)
                .with_client_auth_cert(certs, key)
                .map_err(|e| format!("client TLS config: {e}"))?;
            Ok(Some(Tls { server: Arc::new(server), client: Arc::new(client) }))
        }
        _ => Err("set all of AXON_TLS_CERT, AXON_TLS_KEY, and AXON_TLS_CA for mTLS".into()),
    }
}

async fn run(system: &ActorSystem, command: Command) -> Result<Vec<Value>, String> {
    let tls = load_tls()?;
    let mut transport = if tls.is_some() {
        axon_net::Config::new(node_id(), WorkloadCertIdentity::new())
    } else {
        let secret = env("AXON_SECRET", "playground-secret-0123");
        let secret = SharedSecret::new(secret).map_err(|e| e.to_string())?;
        let mut cfg = axon_net::Config::new(node_id(), secret);
        cfg.allow_plaintext = true;
        cfg
    };
    if tls.is_none() {
        transport.allow_plaintext = true;
    }
    let discovery: Arc<dyn Discovery> = if let Ok(seeds) = std::env::var("AXON_SEEDS") {
        let list: Vec<String> = seeds.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned).collect();
        if list.is_empty() {
            return Err("AXON_SEEDS is empty".into());
        }
        let mut seed_cfg = SeedConfig::new(list, &transport);
        seed_cfg.tls = tls.clone();
        Arc::new(SeedDiscovery::start(seed_cfg).await.map_err(|e| e.to_string())?)
    } else {
        let url = std::env::var("AXON_CONSUL").map_err(|_| "set AXON_SEEDS or AXON_CONSUL")?;
        Arc::new(
            ConsulDiscovery::new(ConsulConfig::new(url, env("AXON_SERVICE", "axon-playground")))
                .map_err(|e| e.to_string())?,
        )
    };
    // An address the members can dial back: `Cluster::start` refuses a wildcard without `advertise`.
    let bind = env("AXON_BIND", "127.0.0.1:0");
    let bind: std::net::SocketAddr = bind.parse().map_err(|e| format!("AXON_BIND {bind}: {e}"))?;
    let mut cfg = ClusterConfig::new(bind, transport, SharedDiscovery(discovery));
    cfg.tls = tls;
    let cluster = Cluster::start(system, cfg).await.map_err(|e| e.to_string())?;
    let members = members(&cluster).await?;
    let request = match command {
        Command::Streams => Request::Streams { limit: STREAMS },
        Command::Events => Request::Events { incarnation: String::new(), after: 0, limit: RECENT },
        Command::Traces => Request::Traces { limit: RECENT },
        Command::Nodes | Command::Leases | Command::Links => Request::Snapshot,
    };
    let answers: Vec<Result<Value, String>> = stream::iter(&members)
        .map(|member| fetch::<Value>(&cluster, &member.record.id, &request))
        .buffered(AT_ONCE)
        .collect()
        .await;
    let peers = cluster.stats().engine.peers;
    Ok(answers
        .into_iter()
        .zip(&members)
        .map(|(answer, member)| {
            let id = &member.record.id;
            let answer = match answer {
                Ok(answer) => answer,
                Err(e) => return json!({"id": id, "error": e}),
            };
            match command {
                Command::Nodes => {
                    let labels: serde_json::Map<String, Value> = (member.record.metadata.iter())
                        .filter(|(k, _)| !k.starts_with("axon."))
                        .map(|(k, v)| (k.clone(), v.clone().into()))
                        .collect();
                    let version = peers.iter().find(|p| p.node == *id).map(|p| p.version);
                    json!({
                        "id": id,
                        "incarnation": format!("{:032x}", member.record.incarnation),
                        "labels": labels,
                        "reachable": member.reachable,
                        "draining": member.record.draining(),
                        "isolated": answer.pointer("/cluster/isolated"),
                        "version": version,
                    })
                }
                Command::Leases => json!({
                    "id": id,
                    "ownership": answer.pointer("/cluster/ownership"),
                    "kinds": answer.pointer("/hosted/kinds"),
                    "keys": answer.pointer("/hosted/keys"),
                    "total": answer.pointer("/hosted/total"),
                }),
                Command::Streams => {
                    let streams: Vec<Value> = (answer["streams"].as_array().into_iter().flatten())
                        .map(|s| {
                            json!({
                                "key": format!("{}/{}", str(&s["namespace"]), str(&s["name"])),
                                "origin": s["origin"],
                                "parent": s["parent"],
                                "generation": s["generation"],
                                "sequence": s["sequence"],
                            })
                        })
                        .collect();
                    json!({"id": id, "streams": streams, "total": answer["total"]})
                }
                Command::Links => {
                    let peers = (answer.pointer("/cluster/engine/peers").and_then(Value::as_array).into_iter())
                        .flatten()
                        .map(|p| {
                            json!({
                                "peer": p["node"],
                                "lane": p["lane"],
                                "outgoing": p["outgoing"],
                                "up": p["down_ms"].is_null(),
                                "rtt_us": p.pointer("/session/rtt_ns").and_then(Value::as_u64).map(|ns| ns / 1000),
                                "version": p["version"],
                            })
                        })
                        .collect::<Vec<_>>();
                    json!({"id": id, "links": peers})
                }
                Command::Events => json!({
                    "id": id,
                    "events": answer["events"],
                    "missed": answer["missed"],
                }),
                Command::Traces => json!({
                    "id": id,
                    "traces": answer,
                }),
            }
        })
        .collect())
}

struct SharedDiscovery(Arc<dyn Discovery>);

impl Discovery for SharedDiscovery {
    fn snapshot(&self) -> axon_cluster::BoxFuture<'_, Result<axon_cluster::Snapshot, axon_cluster::DiscoveryError>> {
        self.0.snapshot()
    }

    fn register(
        &self,
        record: &axon_cluster::NodeRecord,
    ) -> axon_cluster::BoxFuture<'_, Result<(), axon_cluster::DiscoveryError>> {
        self.0.register(record)
    }

    fn unregister(
        &self,
        id: &str,
        incarnation: u128,
    ) -> axon_cluster::BoxFuture<'_, Result<(), axon_cluster::DiscoveryError>> {
        self.0.unregister(id, incarnation)
    }

    fn heartbeat(
        &self,
        id: &str,
        incarnation: u128,
    ) -> axon_cluster::BoxFuture<'_, Result<(), axon_cluster::DiscoveryError>> {
        self.0.heartbeat(id, incarnation)
    }

    fn watch(
        &self,
        after: u64,
    ) -> Option<axon_cluster::BoxFuture<'_, Result<axon_cluster::Snapshot, axon_cluster::DiscoveryError>>> {
        self.0.watch(after)
    }

    fn status(&self) -> axon_cluster::DiscoveryStatus {
        self.0.status()
    }

    fn drops_after(&self) -> Option<std::time::Duration> {
        self.0.drops_after()
    }

    fn attach(&self, events: &Arc<axon::EventLog>) {
        self.0.attach(events);
    }

    fn describe(&self) -> axon_cluster::ProviderInfo {
        self.0.describe()
    }
}

/// The members other than this one, once the view lists any, within `request_timeout`.
async fn members(cluster: &Cluster) -> Result<Vec<Member>, String> {
    let me = cluster.identity().node_id.clone();
    let others = |view: &View| view.members.iter().any(|m| m.record.id != me);
    let view = tokio::time::timeout(cluster.request_timeout(), cluster.wait_view(others)).await;
    let view = view.map_err(|_| "no other member in view")?.map_err(|e| e.to_string())?;
    Ok(view.members.iter().filter(|m| m.record.id != me).cloned().collect())
}

fn str(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

/// A row as one line: its id, then each field as `name=value`.
fn line(row: &Value) -> String {
    let fields = row.as_object().into_iter().flatten().filter(|(k, _)| *k != "id");
    let fields: Vec<String> = fields.map(|(k, v)| format!("{k}={v}")).collect();
    format!("{}\t{}", str(&row["id"]), fields.join("\t"))
}
