pub mod balancer;
pub mod lifecycle;
pub mod meter;
pub mod observatory;
pub mod outbound;
pub mod ping;
pub mod security;
pub mod subscription;
pub mod sysproxy;
pub mod tproxy_inbound;
pub mod tun_inbound;

pub use balancer::{BalancerGroup, BalancerStrategy, LeastLoadConfig, NodeHealth};
pub use lifecycle::{
    CoreSnapshot, ListenerDiff, ListenerSpec, SignalEvent, ZurvanEngine,
    build_outbounds_from_config, build_outbounds_with_observatory, diff_listeners,
    init_console_utf8, wait_for_signal,
};
pub use observatory::{Observatory, ObservatoryGroupSpec, ObservatoryNodeStatus};
pub use outbound::{
    CircuitBreaker, CircuitBreakerConfig, CircuitState, DetourDialer, FallbackOutbound,
    FinalmaskOutbound, GenerationCounter, LoadBalanceOutbound, LoadBalanceStrategy, MuxOutbound,
    NoResponseFallbackOutbound, OutboundManager, SelectorOutbound, UrlTestOutbound,
};
pub use ping::{
    DEFAULT_PING_URL, ParsedPingUrl, RealDelayResult, TcpPingResult, extract_outbound_endpoint,
    ping_outbounds_real_delay, ping_outbounds_tcp, real_delay_ping, tcp_ping,
};
pub use security::{
    AntiDosConfig, AntiDosGuard, IpConnPermit, SandboxConfig, generate_systemd_unit,
};
pub use subscription::{
    build_subscription_config, fetch_and_compile_geodata, fetch_subscription_outbounds,
    fetch_url_bytes,
};
pub use sysproxy::{
    MacOsProxyEndpoint, MacOsProxySnapshot, SysProxyCommand, SysProxyExecutor, SystemProxyBackend,
    SystemProxyConfig, SystemProxyGuard, WindowsProxySnapshot, build_macos_enable_commands,
    build_macos_restore_commands, build_system_proxy_plan, detect_macos_active_service,
    format_macos_bypass_domains, format_windows_proxy_override, format_windows_proxy_server,
    parse_macos_hardware_ports, parse_macos_network_services, parse_macos_proxy_query,
    read_macos_system_proxy, read_windows_system_proxy,
};
pub use tproxy_inbound::{TproxyInbound, TransparentMode};
pub use tun_inbound::{TunInbound, run_tun_device_loop};

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use zurvan_common::{
        Address, ConnectionTracker, Network, Outbound, PacketConn, ProxyStream, Result,
        RootCancellation, SessionMeta, TrackerConfig, ZurvanError,
    };
    use zurvan_config::{ConfigFormat, load_from_str};

    use super::*;

    struct MockOutbound {
        tag: String,
        healthy: AtomicBool,
    }

    impl MockOutbound {
        fn new(tag: &str, healthy: bool) -> Arc<Self> {
            Arc::new(Self {
                tag: tag.to_owned(),
                healthy: AtomicBool::new(healthy),
            })
        }
    }

    impl Outbound for MockOutbound {
        fn tag(&self) -> &str {
            &self.tag
        }

        fn dial_tcp<'a>(
            &'a self,
            _meta: &'a SessionMeta,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<Box<dyn ProxyStream>>> + Send + 'a>>
        {
            Box::pin(async move {
                if !self.healthy.load(Ordering::Acquire) {
                    return Err(ZurvanError::Other(format!(
                        "outbound '{}': simulated blackhole",
                        self.tag
                    )));
                }
                let (a, _b) = tokio::io::duplex(1024);
                Ok(Box::new(DuplexProxyStream(a)) as Box<dyn ProxyStream>)
            })
        }

        fn dial_udp<'a>(
            &'a self,
            _meta: &'a SessionMeta,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<Box<dyn PacketConn>>> + Send + 'a>>
        {
            Box::pin(async move {
                Err(ZurvanError::Other(format!(
                    "outbound '{}': udp unused in mock",
                    self.tag
                )))
            })
        }
    }

    struct DuplexProxyStream(tokio::io::DuplexStream);

    impl tokio::io::AsyncRead for DuplexProxyStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for DuplexProxyStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    impl ProxyStream for DuplexProxyStream {}

    #[tokio::test]
    async fn one_probe_counts_once_and_recovery_requires_confirmation() -> Result<()> {
        let mut manager = OutboundManager::new(CircuitBreakerConfig::default());
        manager.register(MockOutbound::new("first", false), None);
        manager.register(MockOutbound::new("second", true), None);
        let mgr = Arc::new(manager);
        let group = Arc::new(UrlTestOutbound::new("auto", vec!["first".into(),"second".into()], Duration::from_millis(20),mgr.clone())?);
        let obs = Observatory::new(mgr.clone(),vec![ObservatoryGroupSpec {
            tag: "auto".into(), members:vec!["first".into()], url:"http://127.0.0.1:1".into(),
            interval: Duration::from_secs(1), timeout:Duration::from_secs(1),group:group.clone()
        }]);
        let breaker=mgr.breaker("first").ok_or_else(|| ZurvanError::Other("no breaker".into()))?;
        for expected in [CircuitState::Closed,CircuitState::Closed,CircuitState::Open] {
            obs.probe_once().await;
            assert_eq!(breaker.state(),expected);
        }
        let meta = SessionMeta::new(
            Network::Tcp, std::net::SocketAddr::from(([127,0,0,1],10000)),
            Address::from_domain("example.invalid",443), "test",
        );
        let _stream = group.dial_tcp(&meta).await?;
        assert_eq!(group.active(),"second");
        for _ in 0..4 {
            assert!(group.dial_udp(&meta).await.is_err());
        }
        assert!(mgr.breaker("second").is_some_and(|b| b.state() == CircuitState::Closed));
        group.record_probe("second",Some(Duration::from_millis(90)));
        group.record_probe("first",Some(Duration::from_millis(10)));
        assert_eq!(group.active(),"second");
        group.record_probe("first",Some(Duration::from_millis(10)));
        assert_eq!(group.active(),"first");
        Ok(())
    }

    #[tokio::test]
    async fn outbound_groups_circuit_breakers_and_detour_chaining() {
        let mut mgr = OutboundManager::new(CircuitBreakerConfig {
            failure_threshold: 2,
            cooldown: Duration::from_millis(20),
        });
        let primary = MockOutbound::new("primary", false);
        let backup = MockOutbound::new("backup", true);
        mgr.register(primary, Some("backup".to_owned()));
        mgr.register(backup, None);

        assert_eq!(
            mgr.resolve_detour_chain("primary").unwrap(),
            vec!["primary".to_owned(), "backup".to_owned()]
        );

        let mgr = Arc::new(mgr);
        let meta = SessionMeta::new(
            Network::Tcp,
            "127.0.0.1:10000".parse().unwrap(),
            Address::from_domain("example.com", 443),
            "mixed-in",
        );

        let fallback = FallbackOutbound::new(
            "auto-failover",
            vec!["primary".into(), "backup".into()],
            Arc::clone(&mgr),
        );
        let _stream = fallback.dial_tcp(&meta).await.unwrap();

        let _stream2 = fallback.dial_tcp(&meta).await.unwrap();
        assert_eq!(mgr.breaker("primary").unwrap().state(), CircuitState::Open);
        assert_eq!(fallback.pick_member(Instant::now()), Some("backup"));

        let selector = SelectorOutbound::new(
            "manual",
            vec!["primary".into(), "backup".into()],
            "primary",
            Arc::clone(&mgr),
        )
        .unwrap();
        assert_eq!(selector.current(), "primary");
        selector.select("backup").unwrap();
        assert_eq!(selector.current(), "backup");

        let urltest = UrlTestOutbound::new(
            "fastest",
            vec!["primary".into(), "backup".into()],
            Duration::from_millis(30),
            Arc::clone(&mgr),
        )
        .unwrap();
        urltest.record_probe("primary", Some(Duration::from_millis(100)));
        urltest.record_probe("backup", Some(Duration::from_millis(80)));

        assert_eq!(urltest.active(), "primary");

        urltest.record_probe("backup", Some(Duration::from_millis(50)));
        assert_eq!(urltest.active(), "backup");

        let lb = LoadBalanceOutbound::new(
            "lb",
            vec!["primary".into(), "backup".into()],
            LoadBalanceStrategy::ConsistentHash,
            Arc::clone(&mgr),
        );
        let p1 = lb.pick_member(&meta.destination, Instant::now());
        let p2 = lb.pick_member(&meta.destination, Instant::now());
        assert_eq!(p1, p2);
    }

    #[tokio::test]
    async fn zero_downtime_hot_reload_100_times_preserves_active_sessions() {
        let base_cfg = r#"
[[inbounds]]
tag = "in-keep"
type = "mixed"
listen = "127.0.0.1"
listen_port = 18080

[[outbounds]]
tag = "direct"
type = "direct"

[route]
final = "direct"
"#;
        let cfg = load_from_str(base_cfg, Some(ConfigFormat::Toml)).unwrap();
        let tracker = ConnectionTracker::new(TrackerConfig::default());
        let engine = ZurvanEngine::start(cfg.clone(), Arc::clone(&tracker), false)
            .await
            .unwrap();

        let root_cancel = RootCancellation::new();
        let svc_cancel = root_cancel.child_service("in-keep");
        let meta = SessionMeta::new(
            Network::Tcp,
            "127.0.0.1:40000".parse().unwrap(),
            Address::from_domain("download.example", 443),
            "in-keep",
        );
        let conn_cancel = svc_cancel.child_connection(meta.id);
        let active_guard = tracker.try_register(meta, conn_cancel).unwrap();

        for i in 0..100 {
            let next_cfg_str = format!(
                r#"
[[inbounds]]
tag = "in-keep"
type = "mixed"
listen = "127.0.0.1"
listen_port = 18080

[[outbounds]]
tag = "direct"
type = "direct"

[route]
final = "direct"

[[route.rules]]
domain_suffix = [".gen{i}.example"]
outbound = "direct"
"#
            );
            let next_cfg = load_from_str(&next_cfg_str, Some(ConfigFormat::Toml)).unwrap();
            let diff = engine.reload(next_cfg).await.unwrap();
            assert_eq!(diff.unchanged.len(), 1);
            assert_eq!(diff.added.len(), 0);
            assert_eq!(diff.removed.len(), 0);
        }

        assert_eq!(engine.snapshot().generation, 101);
        assert_eq!(tracker.snapshot().active_connections, 1);

        drop(active_guard);
        let remaining = engine.shutdown(Duration::from_millis(100)).await;
        assert_eq!(remaining, 0);
    }

    #[test]
    fn anti_dos_enforces_ip_cap_rate_limit_and_generates_hardened_systemd_unit() {
        let guard = AntiDosGuard::new(AntiDosConfig {
            max_conns_per_ip: 2,
            max_handshakes_per_window: 3,
            rate_window: Duration::from_secs(10),
        });
        let ip: std::net::IpAddr = "203.0.113.10".parse().unwrap();
        let t0 = Instant::now();

        let p1 = guard.try_accept(ip, t0).unwrap();
        let p2 = guard.try_accept(ip, t0).unwrap();

        assert!(guard.try_accept(ip, t0).is_none());
        drop(p1);
        let p3 = guard.try_accept(ip, t0).unwrap();
        drop(p2);
        drop(p3);

        assert!(guard.try_accept(ip, t0).is_none());

        assert_eq!(guard.reap_idle(t0 + Duration::from_secs(11)), 1);
        assert_eq!(guard.tracked_ips(), 0);

        let unit = generate_systemd_unit(&SandboxConfig::default());
        assert!(unit.contains("NoNewPrivileges=yes"));
        assert!(unit.contains("SystemCallFilter=@system-service"));
        assert!(unit.contains("CAP_NET_BIND_SERVICE"));
    }
}
