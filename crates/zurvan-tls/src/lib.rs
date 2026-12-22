#![forbid(unsafe_code)]

pub mod core;
pub mod fingerprint;
pub mod reality;
pub mod utls;

pub use core::{
    SniCertResolver, TlsClient, TlsClientOptions, TlsClientStream, TlsServer, TlsServerOptions,
    TlsServerStream, compact_crypto_provider, extract_ech_config_from_svcb_params,
    generate_self_signed_pem, load_certified_key_from_files, load_certified_key_from_pem,
    pq_crypto_provider,
};
pub use fingerprint::{
    BrowserProfile, Http2Fingerprint, TlsFingerprintSpec, build_fingerprinted_client_hello,
    compute_ja3, compute_ja4, is_grease,
};
pub use reality::{
    REALITY_PROTO_VERSION, RealityAcceptOutcome, RealityAuthPayload, RealityCheckReport,
    RealityClient, RealityClientConfig, RealityServer, RealityServerConfig, check_reality_target,
    derive_reality_auth_key, open_session_id, parse_short_id_hex, seal_session_id,
};
pub use utls::{TlsDirectBypass, UtlsClient, UtlsClientOptions, UtlsClientStream};

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_util::sync::CancellationToken;
    use zurvan_crypto::X25519Keypair;

    use super::*;

    #[test]
    fn short_ids_are_ascii_hex_and_errors_redact_input() {
        for invalid in ["", "  ", "abc", "aé1", "f01122334455667788", "zz11"] {
            let result = parse_short_id_hex(invalid);
            assert!(result.is_err_and(|e| invalid.trim().is_empty() || !e.to_string().contains(invalid)));
        }
        assert_eq!(parse_short_id_hex("abCD").ok(), Some([0xab, 0xcd, 0, 0, 0, 0, 0, 0]));
    }

    #[tokio::test]
    async fn tls13_negotiates_x25519mlkem768_and_supports_sni_hot_reload() {
        let (cert_a, key_a) =
            generate_self_signed_pem(vec!["alpha.zurvan.test".to_owned()]).unwrap();
        let (cert_b, key_b) =
            generate_self_signed_pem(vec!["beta.zurvan.test".to_owned()]).unwrap();

        let ck_a = load_certified_key_from_pem(&cert_a, &key_a).unwrap();
        let ck_b = load_certified_key_from_pem(&cert_b, &key_b).unwrap();

        let mut sni_map = HashMap::new();
        sni_map.insert("alpha.zurvan.test".to_owned(), Arc::clone(&ck_a));
        let resolver = SniCertResolver::new(Some(Arc::clone(&ck_a)), sni_map);
        let server =
            Arc::new(TlsServer::new(Arc::clone(&resolver), TlsServerOptions::default()).unwrap());

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let client = TlsClient::new(TlsClientOptions {
            custom_ca_pem: Some(cert_a),
            alpn: vec![b"h2".to_vec()],
            ..TlsClientOptions::default()
        })
        .unwrap();

        let srv = Arc::clone(&server);
        let srv_task = tokio::spawn(async move {
            let mut s = srv.accept(server_io).await.unwrap();
            assert_eq!(s.server_name(), Some("alpha.zurvan.test"));
            let mut buf = [0_u8; 5];
            s.read_exact(&mut buf).await.unwrap();
            s.write_all(&buf).await.unwrap();
            s.negotiated_kx_group()
        });

        let mut c = client
            .connect(client_io, "alpha.zurvan.test")
            .await
            .unwrap();
        assert_eq!(
            c.negotiated_kx_group(),
            Some(rustls::NamedGroup::X25519MLKEM768)
        );
        assert_eq!(c.alpn_protocol(), Some(b"h2".as_slice()));
        c.write_all(b"pq-ok").await.unwrap();
        let mut resp = [0_u8; 5];
        c.read_exact(&mut resp).await.unwrap();
        assert_eq!(&resp, b"pq-ok");

        let srv_kx = srv_task.await.unwrap();
        assert_eq!(srv_kx, Some(rustls::NamedGroup::X25519MLKEM768));

        let mut new_map = HashMap::new();
        new_map.insert("beta.zurvan.test".to_owned(), ck_b);
        server.cert_resolver().hot_reload(None, new_map);

        let (c2_io, s2_io) = tokio::io::duplex(64 * 1024);
        let client_b = TlsClient::new(TlsClientOptions {
            custom_ca_pem: Some(cert_b),
            ..TlsClientOptions::default()
        })
        .unwrap();
        let srv2 = Arc::clone(&server);
        let reloaded_task = tokio::spawn(async move { srv2.accept(s2_io).await.unwrap() });
        let _c2 = client_b.connect(c2_io, "beta.zurvan.test").await.unwrap();
        let s2 = reloaded_task.await.unwrap();
        assert_eq!(s2.server_name(), Some("beta.zurvan.test"));
    }

    #[test]
    fn browser_profiles_produce_distinct_ja3_ja4_and_akamai_h2_fingerprints() {
        let random = [0x11_u8; 32];
        let sid = [0x22_u8; 32];
        let xpub = [0x33_u8; 32];

        let chrome = BrowserProfile::ChromeLatest.spec();
        let firefox = BrowserProfile::FirefoxLatest.spec();
        let safari = BrowserProfile::SafariMacOs.spec();

        let ch_chrome =
            build_fingerprinted_client_hello(&chrome, "example.com", &random, &sid, &xpub);
        let ch_firefox =
            build_fingerprinted_client_hello(&firefox, "example.com", &random, &sid, &xpub);
        let ch_safari =
            build_fingerprinted_client_hello(&safari, "example.com", &random, &sid, &xpub);

        let (_, ja3_chrome) = compute_ja3(&ch_chrome).unwrap();
        let (_, ja3_firefox) = compute_ja3(&ch_firefox).unwrap();
        let (_, ja3_safari) = compute_ja3(&ch_safari).unwrap();
        assert_ne!(ja3_chrome, ja3_firefox);
        assert_ne!(ja3_firefox, ja3_safari);

        let ja4_chrome = compute_ja4(&ch_chrome).unwrap();
        let ja4_firefox = compute_ja4(&ch_firefox).unwrap();
        assert!(ja4_chrome.starts_with("t13d1515h2_"), "{ja4_chrome}");
        assert!(ja4_firefox.starts_with("t13d1312h2_"), "{ja4_firefox}");
        assert_ne!(ja4_chrome, ja4_firefox);

        assert!(chrome.h2.akamai_fingerprint().ends_with("|m,a,s,p"));
        assert!(firefox.h2.akamai_fingerprint().ends_with("|m,p,a,s"));
        assert!(safari.h2.akamai_fingerprint().ends_with("|m,s,p,a"));
    }

    #[tokio::test]
    async fn reality_authenticates_authorized_client_and_falls_back_probes_transparently() {
        let dest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dest_addr = dest_listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = dest_listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0_u8; 1024];
                    let _ = s.read(&mut buf).await;
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nServer: RealOrigin\r\n\r\n")
                        .await;
                    let _ = s.shutdown().await;
                });
            }
        });

        let server_kp = X25519Keypair::generate();
        let short_id = parse_short_id_hex("0123456789abcdef").unwrap();

        let reality_server = Arc::new(RealityServer::new(RealityServerConfig {
            dest: dest_addr,
            server_names: vec!["www.cloudflare.com".to_owned()],
            private_key: server_kp.secret_key(),
            short_ids: vec![short_id],
            max_time_diff_secs: 60,
            handshake_timeout: Duration::from_secs(5),
        }));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen_addr = listener.local_addr().unwrap();

        let srv_auth = Arc::clone(&reality_server);
        let accept_auth = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let outcome = srv_auth
                .handle_connection(Box::new(sock), CancellationToken::new())
                .await
                .unwrap();
            match outcome {
                RealityAcceptOutcome::Authorized(mut stream) => {
                    let mut buf = [0_u8; 14];
                    stream.read_exact(&mut buf).await.unwrap();
                    stream.write_all(&buf).await.unwrap();
                }
                RealityAcceptOutcome::FallbackCompleted { .. } => {
                    panic!("authorized client fell back!");
                }
            }
            listener
        });

        let reality_client = RealityClient::new(RealityClientConfig {
            server_name: "www.cloudflare.com".to_owned(),
            public_key: *server_kp.public_bytes(),
            short_id,
            fingerprint: BrowserProfile::ChromeLatest,
            handshake_timeout: Duration::from_secs(5),
        });
        let raw_cli = TcpStream::connect(listen_addr).await.unwrap();
        let mut tun = reality_client.connect(raw_cli).await.unwrap();
        tun.write_all(b"reality-secret").await.unwrap();
        let mut got = [0_u8; 14];
        tun.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"reality-secret");

        let listener = accept_auth.await.unwrap();

        let srv_probe = Arc::clone(&reality_server);
        let accept_probe = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            srv_probe
                .handle_connection(Box::new(sock), CancellationToken::new())
                .await
                .unwrap()
        });

        let mut prober = TcpStream::connect(listen_addr).await.unwrap();
        prober
            .write_all(b"GET / HTTP/1.1\r\nHost: www.cloudflare.com\r\n\r\n")
            .await
            .unwrap();
        let mut probe_resp = String::new();
        prober.read_to_string(&mut probe_resp).await.unwrap();
        assert!(probe_resp.contains("Server: RealOrigin"), "{probe_resp}");
        drop(prober);

        let probe_outcome = accept_probe.await.unwrap();
        assert!(matches!(
            probe_outcome,
            RealityAcceptOutcome::FallbackCompleted { .. }
        ));
    }
}

#[cfg(target_os = "linux")]
mod worker;
