use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use futures_util::{Sink, Stream};
use http::Request;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    Request as WsServerRequest, Response as WsServerResponse,
};
use zurvan_common::{ProxyStream, Result, ZurvanError};
use zurvan_crypto::SecretKey;

fn worker_authorized(req: &WsServerRequest, path: &str, key: &SecretKey<64>) -> bool {
    if req.uri().path() != path
        || req.uri().query().is_some()
        || req.headers().contains_key("sec-websocket-protocol")
    {
        return false;
    }
    let mut tokens = req.headers().get_all("x-gozar-worker").iter();
    let Some(token) = tokens.next() else {
        return false;
    };
    let Ok(bytes) = token.as_bytes().try_into() else {
        return false;
    };
    tokens.next().is_none() && key.ct_eq(&SecretKey::new(bytes))
}

#[derive(Debug, Clone)]
pub struct WsConfig {
    pub path: String,
    pub host: String,
    pub early_data_header: String,
    pub max_early_data: usize,
    pub extra_headers: Vec<(String, String)>,
    pub use_tls: bool,
}

impl Default for WsConfig {
    fn default() -> Self {
        Self {
            path: "/".to_owned(),
            host: "localhost".to_owned(),
            early_data_header: "Sec-WebSocket-Protocol".to_owned(),
            max_early_data: 2048,
            extra_headers: Vec::new(),
            use_tls: false,
        }
    }
}

#[derive(Debug)]
pub struct WsStream<S> {
    inner: WebSocketStream<S>,
    early_data: Bytes,
    read_buf: Bytes,
}

impl<S: ProxyStream> WsStream<S> {
    pub async fn connect(stream: S, config: &WsConfig, early_data: &[u8]) -> Result<Self> {
        let scheme = if config.use_tls { "wss" } else { "ws" };
        Self::connect_with_scheme(stream, config, early_data, scheme).await
    }

    pub async fn connect_wss(stream: S, config: &WsConfig, early_data: &[u8]) -> Result<Self> {
        Self::connect_with_scheme(stream, config, early_data, "wss").await
    }

    pub async fn connect_with_scheme(
        stream: S,
        config: &WsConfig,
        early_data: &[u8],
        scheme: &str,
    ) -> Result<Self> {
        if scheme != "ws" && scheme != "wss" {
            return Err(ZurvanError::Protocol(format!(
                "invalid WebSocket scheme '{scheme}'"
            )));
        }
        let uri = format!("{scheme}://{}{}", config.host, config.path);
        let mut builder = Request::builder()
            .method("GET")
            .uri(&uri)
            .header("Host", &config.host)
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                tokio_tungstenite::tungstenite::handshake::client::generate_key(),
            );

        if !early_data.is_empty() && config.max_early_data > 0 {
            let take = early_data.len().min(config.max_early_data);
            let encoded = URL_SAFE_NO_PAD.encode(&early_data[..take]);
            builder = builder.header(&config.early_data_header, encoded);
        }
        for (k, v) in &config.extra_headers {
            builder = builder.header(k.as_str(), v.as_str());
        }

        let req = builder
            .body(())
            .map_err(|err| ZurvanError::Protocol(format!("WS request build failed: {err}")))?;

        let (ws, _resp) = tokio_tungstenite::client_async(req, stream)
            .await
            .map_err(|err| ZurvanError::Protocol(format!("WS client handshake failed: {err}")))?;

        Ok(Self {
            inner: ws,
            early_data: Bytes::new(),
            read_buf: Bytes::new(),
        })
    }

    pub async fn accept(stream: S, config: &WsConfig) -> Result<Self> {
        Self::accept_inner(stream, config, None).await
    }

    pub async fn accept_worker(stream: S, path: &str, key: &SecretKey<64>) -> Result<Self> {
        let config = WsConfig {
            path: path.to_owned(),
            max_early_data: 0,
            ..WsConfig::default()
        };
        Self::accept_inner(stream, &config, Some(key)).await
    }

    async fn accept_inner(
        stream: S,
        config: &WsConfig,
        key: Option<&SecretKey<64>>,
    ) -> Result<Self> {
        let mut extracted_early = Bytes::new();
        let header_name = config.early_data_header.clone();
        let max_ed = config.max_early_data;

        let ws = tokio_tungstenite::accept_hdr_async(
            stream,
            |req: &WsServerRequest, mut resp: WsServerResponse| {
                if let Some(key) = key
                    && !worker_authorized(req, &config.path, key)
                {
                    let mut denied = http::Response::new(None);
                    *denied.status_mut() = http::StatusCode::FORBIDDEN;
                    return Err(denied);
                }
                if max_ed > 0
                    && let Some(val) = req.headers().get(&header_name)
                    && let Ok(s) = val.to_str()
                    && let Ok(decoded) = URL_SAFE_NO_PAD.decode(s.trim())
                    && decoded.len() <= max_ed
                {
                    extracted_early = Bytes::from(decoded);
                    if header_name.eq_ignore_ascii_case("sec-websocket-protocol") {
                        resp.headers_mut()
                            .insert("sec-websocket-protocol", val.clone());
                    }
                }
                Ok(resp)
            },
        )
        .await
        .map_err(|err| ZurvanError::Protocol(format!("WS server handshake failed: {err}")))?;

        Ok(Self {
            inner: ws,
            early_data: extracted_early,
            read_buf: Bytes::new(),
        })
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for WsStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.early_data.is_empty() {
            let n = this.early_data.len().min(buf.remaining());
            buf.put_slice(&this.early_data.split_to(n));
            return Poll::Ready(Ok(()));
        }

        loop {
            if !this.read_buf.is_empty() {
                let n = this.read_buf.len().min(buf.remaining());
                buf.put_slice(&this.read_buf.split_to(n));
                return Poll::Ready(Ok(()));
            }

            match Pin::new(&mut this.inner).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Ready(Some(Err(err))) => {
                    return Poll::Ready(Err(io::Error::other(err.to_string())));
                }
                Poll::Ready(Some(Ok(msg))) => match msg {
                    Message::Binary(data) => this.read_buf = data,
                    Message::Text(text) => this.read_buf = Bytes::from(text.as_bytes().to_vec()),
                    Message::Close(_) => return Poll::Ready(Ok(())),
                    Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                },
            }
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for WsStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(io::Error::other(err.to_string()))),
            Poll::Ready(Ok(())) => {}
        }
        let msg = Message::Binary(Bytes::copy_from_slice(buf));
        Pin::new(&mut this.inner)
            .start_send(msg)
            .map_err(|err| io::Error::other(err.to_string()))?;
        if let Poll::Ready(Err(err)) = Pin::new(&mut this.inner).poll_flush(cx) {
            return Poll::Ready(Err(io::Error::other(err.to_string())));
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner)
            .poll_flush(cx)
            .map_err(|err| io::Error::other(err.to_string()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner)
            .poll_close(cx)
            .map_err(|err| io::Error::other(err.to_string()))
    }
}

impl<S: ProxyStream> ProxyStream for WsStream<S> {}

#[cfg(test)]
mod worker_tests {
    use super::*;

    #[tokio::test]
    async fn wss_relay_drains_small_and_backpressured_writes()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_util::sync::CancellationToken;
        use zurvan_common::{RelayConfig, TrafficCounters, copy_bidirectional_pooled};
        use zurvan_tls::{
            SniCertResolver, TlsClient, TlsClientOptions, TlsServer, TlsServerOptions,
            generate_self_signed_pem, load_certified_key_from_pem,
        };

        let (cert, key) = generate_self_signed_pem(vec!["localhost".to_owned()])?;
        let resolver = SniCertResolver::new(
            Some(load_certified_key_from_pem(&cert, &key)?),
            std::collections::HashMap::new(),
        );
        let client = TlsClient::new(TlsClientOptions {
            custom_ca_pem: Some(cert),
            alpn: vec![b"http/1.1".to_vec()],
            ..TlsClientOptions::default()
        })?;
        let server = TlsServer::new(resolver, TlsServerOptions::default())?;
        let (a, b) = tokio::io::duplex(4096);
        let (mut user, mut inbound) = tokio::io::duplex(1024);
        let config = WsConfig::default();
        let stats = TrafficCounters::new();
        let token = CancellationToken::new();
        let relay = async {
            let tls = client.connect(a, "localhost").await?;
            let mut outbound = WsStream::connect_wss(tls, &config, &[]).await?;
            copy_bidirectional_pooled(
                &mut inbound,
                &mut outbound,
                &stats,
                &token,
                RelayConfig::default(),
            )
            .await
        };
        let peer = async {
            let mut ws = WsStream::accept(server.accept(b).await?, &config).await?;
            assert_eq!(ws.read_u8().await?, 42);
            ws.write_u8(9).await?;
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            let mut body = vec![0; 131_072];
            ws.read_exact(&mut body).await?;
            assert!(body.iter().all(|b| *b == 47));
            ws.write_u8(10).await?;
            assert_eq!(ws.read(&mut [0]).await?, 0);
            ws.flush().await?;
            Ok::<_, ZurvanError>(())
        };
        let caller = async {
            user.write_u8(42).await?;
            assert_eq!(user.read_u8().await?, 9);
            user.write_all(&vec![47; 131_072]).await?;
            assert_eq!(user.read_u8().await?, 10);
            user.shutdown().await?;
            assert_eq!(user.read(&mut [0]).await?, 0);
            Ok::<_, ZurvanError>(())
        };
        let exchange = Box::pin(async { tokio::try_join!(relay, peer, caller) });
        let (report, (), ()) =
            tokio::time::timeout(std::time::Duration::from_secs(5), exchange).await??;
        assert_eq!((report.a_to_b, report.b_to_a), (131_073, 2));
        let snapshot = stats.snapshot();
        assert_eq!((snapshot.bytes_up, snapshot.bytes_down), (131_073, 2));
        Ok(())
    }

    #[test]
    fn require_one_correct_credential() -> Result<()> {
        let key = SecretKey::new([b'a'; 64]);
        let mut req = Request::builder()
            .uri("/service")
            .body(())
            .map_err(|error| ZurvanError::Protocol(error.to_string()))?;
        assert!(!worker_authorized(&req, "/service", &key));
        let header = http::HeaderValue::from_bytes(key.as_bytes())
            .map_err(|error| ZurvanError::Protocol(error.to_string()))?;
        req.headers_mut().insert("x-gozar-worker", header.clone());
        assert!(worker_authorized(&req, "/service", &key));
        assert!(!worker_authorized(&req, "/second", &key));
        req.headers_mut().append("x-gozar-worker", header);
        assert!(!worker_authorized(&req, "/service", &key));
        Ok(())
    }
}
