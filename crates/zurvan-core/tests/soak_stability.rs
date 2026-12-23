use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use zurvan_common::{
    Address, ConnectionTracker, Network, RootCancellation, SessionMeta, TrackerConfig,
};
use zurvan_config::{ConfigFormat, load_from_str};
use zurvan_core::{AntiDosConfig, AntiDosGuard, ZurvanEngine};

#[tokio::test]
async fn soak_10k_sessions_with_25_live_reloads_leaks_zero_state() {
    let base = r#"
[[inbounds]]
tag = "mixed-in"
type = "mixed"
listen = "127.0.0.1"
listen_port = 19090

[[outbounds]]
tag = "direct"
type = "direct"

[route]
final = "direct"
"#;
    let cfg = load_from_str(base, Some(ConfigFormat::Toml)).unwrap();
    let tracker = ConnectionTracker::new(TrackerConfig::default());
    let engine = ZurvanEngine::start(cfg.clone(), Arc::clone(&tracker), false)
        .await
        .unwrap();
    let anti_dos = AntiDosGuard::new(AntiDosConfig {
        max_conns_per_ip: 1024,
        max_handshakes_per_window: 10_000,
        rate_window: Duration::from_secs(1),
    });

    let root = RootCancellation::new();
    let svc = root.child_service("mixed-in");
    let t0 = Instant::now();

    for round in 0..25 {
        for i in 0..400_u32 {
            let ip = IpAddr::V4(Ipv4Addr::new(10, 0, (round % 250) as u8, (i % 250) as u8));
            let _permit = anti_dos.try_accept(ip, t0);
            let meta = SessionMeta::new(
                Network::Tcp,
                std::net::SocketAddr::new(ip, 40_000 + (i as u16 % 10_000)),
                Address::from_domain("soak.example.com", 443),
                "mixed-in",
            );
            let cancel = svc.child_connection(meta.id);
            let guard = tracker.try_register(meta, cancel).unwrap();
            guard.counters().record_up(512);
            guard.counters().record_down(1024);
            drop(guard);
        }
        engine.reload(cfg.clone()).await.unwrap();
    }

    let snap = tracker.snapshot();
    assert_eq!(snap.active_connections, 0);
    assert_eq!(snap.tracked_entries, 0);
    assert_eq!(snap.active_tasks, 0);
    assert_eq!(snap.total_connections, 10_000);
    assert_eq!(snap.total_bytes_up, 10_000 * 512);
    assert_eq!(snap.total_bytes_down, 10_000 * 1024);

    let _ = anti_dos.reap_idle(t0 + Duration::from_secs(2));
    assert_eq!(anti_dos.tracked_ips(), 0);
    assert_eq!(engine.shutdown(Duration::from_millis(100)).await, 0);
}

#[tokio::test]
async fn vless_bind_failure_rejects_the_whole_revision_and_allows_retry()
-> Result<(), Box<dyn std::error::Error>> {
    let base = r#"
[[outbounds]]
tag = "direct"
type = "direct"
[route]
final = "direct"
"#;
    let tracker = ConnectionTracker::new(TrackerConfig::default());
    let initial = load_from_str(base, Some(ConfigFormat::Toml))?;
    let engine = ZurvanEngine::start(initial, tracker, true).await?;
    let previous = engine.snapshot().generation;
    let first = std::net::TcpListener::bind("127.0.0.1:0")?;
    let busy = std::net::TcpListener::bind("127.0.0.1:0")?;
    let a = first.local_addr()?;
    let b = busy.local_addr()?;
    let mut revision = base.to_owned();
    for (tag, addr) in [("a", a), ("b", b)] {
        revision.push_str(&format!(
            r#"
[[inbounds]]
tag = "{tag}"
type = "vless"
listen = "127.0.0.1"
listen_port = {}
users = [{{ name = "test", uuid = "ca827b7a-8858-405e-b7f5-bef7558d72c1" }}]
"#,
            addr.port()
        ));
    }
    drop(first);
    let next = load_from_str(&revision, Some(ConfigFormat::Toml))?;
    assert!(engine.reload_config(next.clone(), true).await.is_err());
    assert_eq!(engine.snapshot().generation, previous);
    assert!(engine.snapshot().listeners.is_empty());
    tokio::task::yield_now().await;
    drop(std::net::TcpListener::bind(a)?);
    drop(busy);
    engine.reload_config(next, true).await?;
    assert!(engine.listeners_ready());
    for addr in [a, b] {
        tokio::net::TcpStream::connect(addr).await?;
    }
    engine.shutdown(Duration::from_secs(1)).await;
    Ok(())
}
