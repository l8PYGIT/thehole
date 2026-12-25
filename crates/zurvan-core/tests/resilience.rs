use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use zurvan_common::{ConnectionTracker, TrackerConfig};
use zurvan_config::{ConfigFormat, load_from_str};
use zurvan_core::{ZurvanEngine, build_outbounds_from_config, real_delay_ping};
use zurvan_route::{RuleSetCompiler, compile_to_zrs_file};

const BASE: &str = r#"
[[inbounds]]
tag = "in"
type = "mixed"
listen = "127.0.0.1"
listen_port = 18991
[[outbounds]]
tag = "egress"
type = "direct"
[[outbounds]]
tag = "deny"
type = "block"
[route]
final = "egress"
"#;

#[tokio::test]
async fn rejected_rule_update_preserves_previous_generation()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let first = dir.path().join("first.zrs");
    let other = dir.path().join("second.zrs");
    let mut compiler = RuleSetCompiler::new();
    compiler.add_exact_domain("test.invalid");
    compile_to_zrs_file(&compiler.finish(), &first)?;
    let cfg = load_from_str(BASE, Some(ConfigFormat::Toml))?;
    let engine =
        ZurvanEngine::start(cfg, ConnectionTracker::new(TrackerConfig::default()), false).await?;
    let snapshot = engine.snapshot();
    for group in ["rules", "sub_rules.group"] {
        let doc = format!(
            r#"{BASE}
[[route.rule_sets]]
tag="first"
path="{}"
[[route.rule_sets]]
tag="second"
path="{}"
[[route.{group}]]
rule_set=["first","second"]
outbound="deny"
"#,
            first.display(),
            other.display()
        );
        let next = load_from_str(&doc, Some(ConfigFormat::Toml))?;
        assert!(engine.reload(next.clone()).await.is_err());
        std::fs::write(&other, b"broken")?;
        assert!(engine.reload(next).await.is_err());
        std::fs::remove_file(&other)?;
        assert_eq!(snapshot.generation, engine.snapshot().generation);
        assert!(std::sync::Arc::ptr_eq(
            &snapshot.router,
            &engine.snapshot().router
        ));
    }
    engine.shutdown(Duration::from_secs(1)).await;
    Ok(())
}

#[tokio::test]
async fn direct_alias_and_error_status() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = load_from_str(BASE, Some(ConfigFormat::Toml))?;
    let mgr = build_outbounds_from_config(&cfg)?;
    assert!(mgr.breaker("egress").is_none());
    assert!(mgr.breaker("deny").is_none());
    let ob = mgr.get("egress").ok_or("missing egress")?;
    for status in [500, 302, 200, 204] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/generate_204", listener.local_addr()?);
        let task = tokio::spawn(async move {
            let (mut client, _) = listener.accept().await?;
            assert!(client.read(&mut [0; 512]).await? > 0);
            client
                .write_all(
                    format!("HTTP/1.1 {status} Test\r\nConnection: close\r\n\r\n").as_bytes(),
                )
                .await
        });
        let result = real_delay_ping(ob.as_ref(), &url, Duration::from_secs(2)).await;
        task.await??;
        assert_eq!(result.status_code, Some(status));
        assert_eq!(result.rtt_ms.is_some(), status == 204);
    }
    Ok(())
}
