use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use rand::Rng as _;
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::{CancellationToken, PollSender};
use zurvan_common::{Result, ZurvanError};

const MAX_XHTTP_POST_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum XhttpMode {
    StreamOne,

    StreamUp,

    PacketUp,

    #[default]
    Auto,
}

impl XhttpMode {
    pub fn parse(mode: Option<&str>) -> Self {
        match mode.map(str::trim) {
            Some(m) if m.eq_ignore_ascii_case("stream-one") => Self::StreamOne,
            Some(m) if m.eq_ignore_ascii_case("stream-up") => Self::StreamUp,
            Some(m) if m.eq_ignore_ascii_case("packet-up") => Self::PacketUp,
            _ => Self::Auto,
        }
    }

    #[must_use]
    pub const fn resolve_h2(self, has_download_settings: bool) -> Self {
        match self {
            Self::Auto => {
                if has_download_settings {
                    Self::StreamUp
                } else {
                    Self::StreamOne
                }
            }
            other => other,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmuxConfig {
    pub max_concurrency: usize,
    pub max_connections: usize,
    pub c_max_reuse_times: usize,
    pub h_max_request_times: usize,
    pub h_max_reusable_secs: u64,
}

impl Default for XmuxConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 16,
            max_connections: 4,
            c_max_reuse_times: 0,
            h_max_request_times: 0,
            h_max_reusable_secs: 0,
        }
    }
}

#[derive(Debug)]
struct XmuxEntry {
    sender: h2::client::SendRequest<Bytes>,
    created: Instant,
    requests: usize,
    active: Arc<AtomicUsize>,
}

#[derive(Debug)]
pub struct XmuxLease {
    sender: h2::client::SendRequest<Bytes>,
    active: Arc<AtomicUsize>,
}

impl Deref for XmuxLease {
    type Target = h2::client::SendRequest<Bytes>;

    fn deref(&self) -> &Self::Target {
        &self.sender
    }
}

impl Drop for XmuxLease {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug)]
pub struct XmuxPool {
    config: XmuxConfig,
    entries: Mutex<Vec<XmuxEntry>>,
}

impl XmuxPool {
    pub fn new(config: XmuxConfig) -> Self {
        Self {
            config,
            entries: Mutex::new(Vec::new()),
        }
    }

    pub const fn config(&self) -> &XmuxConfig {
        &self.config
    }

    pub async fn acquire_lease<F, Fut>(&self, dial: F) -> Result<XmuxLease>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<h2::client::SendRequest<Bytes>>>,
    {
        let mut guard = self.entries.lock().await;
        let max_age = self.config.h_max_reusable_secs;
        let max_req = self.config.h_max_request_times;
        let max_reuse = self.config.c_max_reuse_times;
        guard.retain(|e| {
            let age_ok = max_age == 0 || e.created.elapsed().as_secs() < max_age;
            let req_ok = max_req == 0 || e.requests < max_req;
            let reuse_ok = max_reuse == 0 || e.requests < max_reuse;
            let in_use = e.active.load(Ordering::Acquire) > 0;
            in_use || (age_ok && req_ok && reuse_ok)
        });

        let max_conc = self.config.max_concurrency.max(1);
        if let Some(entry) = guard
            .iter_mut()
            .find(|e| e.active.load(Ordering::Acquire) < max_conc)
        {
            let age_ok = max_age == 0 || entry.created.elapsed().as_secs() < max_age;
            let req_ok = max_req == 0 || entry.requests < max_req;
            let reuse_ok = max_reuse == 0 || entry.requests < max_reuse;
            if age_ok && req_ok && reuse_ok {
                entry.requests += 1;
                entry.active.fetch_add(1, Ordering::AcqRel);
                return Ok(XmuxLease {
                    sender: entry.sender.clone(),
                    active: Arc::clone(&entry.active),
                });
            }
        }

        let max_conns = self.config.max_connections.max(1);
        drop(guard);
        let sender = dial().await?;
        let active = Arc::new(AtomicUsize::new(1));
        let mut guard = self.entries.lock().await;
        if guard.len() >= max_conns
            && let Some(evict_idx) = guard
                .iter()
                .position(|e| e.active.load(Ordering::Acquire) == 0)
        {
            guard.remove(evict_idx);
        }
        guard.push(XmuxEntry {
            sender: sender.clone(),
            created: Instant::now(),
            requests: 1,
            active: Arc::clone(&active),
        });
        Ok(XmuxLease { sender, active })
    }

    pub async fn acquire_or_insert<F, Fut>(&self, dial: F) -> Result<h2::client::SendRequest<Bytes>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<h2::client::SendRequest<Bytes>>>,
    {
        let mut guard = self.entries.lock().await;
        let max_age = self.config.h_max_reusable_secs;
        let max_req = self.config.h_max_request_times;
        let max_reuse = self.config.c_max_reuse_times;
        guard.retain(|e| {
            let age_ok = max_age == 0 || e.created.elapsed().as_secs() < max_age;
            let req_ok = max_req == 0 || e.requests < max_req;
            let reuse_ok = max_reuse == 0 || e.requests < max_reuse;
            let in_use = e.active.load(Ordering::Acquire) > 0;
            in_use || (age_ok && req_ok && reuse_ok)
        });

        let max_conc = self.config.max_concurrency.max(1);
        if let Some(entry) = guard
            .iter_mut()
            .find(|e| e.active.load(Ordering::Acquire) < max_conc)
        {
            let age_ok = max_age == 0 || entry.created.elapsed().as_secs() < max_age;
            let req_ok = max_req == 0 || entry.requests < max_req;
            let reuse_ok = max_reuse == 0 || entry.requests < max_reuse;
            if age_ok && req_ok && reuse_ok {
                entry.requests += 1;
                return Ok(entry.sender.clone());
            }
        }

        let max_conns = self.config.max_connections.max(1);
        drop(guard);
        let sender = dial().await?;
        let mut guard = self.entries.lock().await;
        if guard.len() >= max_conns
            && let Some(evict_idx) = guard
                .iter()
                .position(|e| e.active.load(Ordering::Acquire) == 0)
        {
            guard.remove(evict_idx);
        }
        guard.push(XmuxEntry {
            sender: sender.clone(),
            created: Instant::now(),
            requests: 1,
            active: Arc::new(AtomicUsize::new(0)),
        });
        Ok(sender)
    }

    pub async fn active_connections(&self) -> usize {
        self.entries.lock().await.len()
    }
}

#[derive(Debug, Clone)]
pub struct DownloadSettings {
    pub server: Option<String>,
    pub port: Option<u16>,
    pub host: String,
    pub path: String,
    pub mode: XhttpMode,
    pub sni: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct AdaptivePaddingProfile {
    pub small_weight: u8,

    pub medium_weight: u8,

    pub max_bytes: usize,
}

impl Default for AdaptivePaddingProfile {
    fn default() -> Self {
        Self {
            small_weight: 55,
            medium_weight: 35,
            max_bytes: 2048,
        }
    }
}

impl AdaptivePaddingProfile {
    pub fn sample_len(&self) -> usize {
        let mut rng = rand::thread_rng();
        let roll: u8 = rng.gen_range(0..100);
        let raw = if roll < self.small_weight {
            rng.gen_range(32..=256)
        } else if roll < self.small_weight.saturating_add(self.medium_weight) {
            rng.gen_range(257..=1200)
        } else {
            rng.gen_range(1201..=self.max_bytes.max(1201))
        };
        raw.min(self.max_bytes)
    }

    pub fn generate_header_value(&self) -> String {
        const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let len = self.sample_len();
        let mut rng = rand::thread_rng();
        let mut out = String::with_capacity(len);
        for _ in 0..len {
            let idx = rng.gen_range(0..ALPHABET.len());
            out.push(ALPHABET[idx] as char);
        }
        out
    }
}

#[derive(Debug, Clone)]
pub struct XhttpConfig {
    pub path: String,
    pub host: String,
    pub mode: XhttpMode,

    pub max_buffered_packets: usize,

    pub max_buffered_bytes: usize,

    pub idle_timeout: Duration,

    pub download_settings: Option<DownloadSettings>,

    pub padding: AdaptivePaddingProfile,
}

impl Default for XhttpConfig {
    fn default() -> Self {
        Self {
            path: "/".to_owned(),
            host: "localhost".to_owned(),
            mode: XhttpMode::Auto,
            max_buffered_packets: 64,
            max_buffered_bytes: 1024 * 1024,
            idle_timeout: Duration::from_secs(30),
            download_settings: None,
            padding: AdaptivePaddingProfile::default(),
        }
    }
}

#[derive(Debug)]
pub struct XhttpReorderBuffer {
    next_seq: u64,
    max_packets: usize,
    max_bytes: usize,
    buffered_bytes: usize,
    pending: BTreeMap<u64, Bytes>,
}

impl XhttpReorderBuffer {
    pub const fn new(max_packets: usize, max_bytes: usize) -> Self {
        Self {
            next_seq: 0,
            max_packets,
            max_bytes,
            buffered_bytes: 0,
            pending: BTreeMap::new(),
        }
    }

    pub fn push(&mut self, seq: u64, payload: Bytes) -> Result<Vec<Bytes>> {
        if seq < self.next_seq {
            return Ok(Vec::new());
        }
        if seq == self.next_seq {
            let mut ready = vec![payload];
            self.next_seq += 1;
            while let Some(next_chunk) = self.pending.remove(&self.next_seq) {
                self.buffered_bytes = self.buffered_bytes.saturating_sub(next_chunk.len());
                ready.push(next_chunk);
                self.next_seq += 1;
            }
            return Ok(ready);
        }

        if self.pending.contains_key(&seq) {
            return Ok(Vec::new());
        }
        if self.pending.len() >= self.max_packets
            || self.buffered_bytes.saturating_add(payload.len()) > self.max_bytes
        {
            return Err(ZurvanError::LimitExceeded(
                "XHTTP reorder buffer window exceeded (anti-leak guard)".to_owned(),
            ));
        }

        self.buffered_bytes += payload.len();
        self.pending.insert(seq, payload);
        Ok(Vec::new())
    }

    pub const fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    pub fn buffered_packets(&self) -> usize {
        self.pending.len()
    }
}

#[derive(Debug)]
pub struct XhttpSession {
    pub id: String,
    cancel: CancellationToken,
    mode: AtomicUsize,
    reorder: Mutex<XhttpReorderBuffer>,
    uplink_tx: mpsc::Sender<Bytes>,
    downlink_tx: mpsc::Sender<Bytes>,
    last_activity_ms: AtomicU64,
    epoch: Instant,
}

impl XhttpSession {
    pub fn cancellation(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub async fn push_sequenced(&self, seq: u64, data: Bytes) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(ZurvanError::Cancelled);
        }
        self.touch();
        let mut guard = self.reorder.lock().await;
        let ready = guard.push(seq, data)?;
        for chunk in ready {
            self.uplink_tx
                .send(chunk)
                .await
                .map_err(|_| ZurvanError::Closed("XHTTP uplink closed"))?;
        }
        Ok(())
    }

    pub async fn send_downlink(&self, data: Bytes) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(ZurvanError::Cancelled);
        }
        self.touch();
        self.downlink_tx
            .send(data)
            .await
            .map_err(|_| ZurvanError::Closed("XHTTP downlink closed"))
    }

    pub fn close(&self) {
        self.cancel.cancel();
    }

    fn touch(&self) {
        let now_ms = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last_activity_ms.store(now_ms, Ordering::Relaxed);
    }

    fn is_idle_past(&self, timeout: Duration) -> bool {
        let now_ms = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        let limit_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        now_ms.saturating_sub(last) >= limit_ms
    }
}

#[derive(Debug)]
pub struct XhttpSessionRegistry {
    config: XhttpConfig,
    sessions: DashMap<String, Arc<XhttpSession>>,
    arrivals: tokio::sync::Notify,
    waiting: tokio::sync::Semaphore,
    epoch: Instant,
}

impl XhttpSessionRegistry {
    pub fn new(config: XhttpConfig) -> Arc<Self> {
        Arc::new(Self {
            config,
            sessions: DashMap::new(),
            arrivals: tokio::sync::Notify::new(),
            waiting: tokio::sync::Semaphore::new(256),
            epoch: Instant::now(),
        })
    }

    pub fn create_session(
        &self,
        session_id: impl Into<String>,
        parent_cancel: &CancellationToken,
    ) -> Result<(
        Arc<XhttpSession>,
        mpsc::Receiver<Bytes>,
        mpsc::Receiver<Bytes>,
    )> {
        let id = session_id.into();

        let (uplink_tx, uplink_rx) = mpsc::channel(self.config.max_buffered_packets.max(8));
        let (downlink_tx, downlink_rx) = mpsc::channel(self.config.max_buffered_packets.max(8));
        let now_ms = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);

        let session = Arc::new(XhttpSession {
            id: id.clone(),
            cancel: parent_cancel.child_token(),
            mode: AtomicUsize::new(0),
            reorder: Mutex::new(XhttpReorderBuffer::new(
                self.config.max_buffered_packets,
                self.config.max_buffered_bytes,
            )),
            uplink_tx,
            downlink_tx,
            last_activity_ms: AtomicU64::new(now_ms),
            epoch: self.epoch,
        });

        match self.sessions.entry(id) {
            dashmap::mapref::entry::Entry::Occupied(_) => {
                return Err(ZurvanError::Protocol("duplicate XHTTP session".into()));
            }
            dashmap::mapref::entry::Entry::Vacant(slot) => {
                slot.insert(session.clone());
            }
        }
        self.arrivals.notify_waiters();
        Ok((session, uplink_rx, downlink_rx))
    }

    pub fn get(&self, id: &str) -> Option<Arc<XhttpSession>> {
        self.sessions.get(id).map(|e| Arc::clone(e.value()))
    }

    pub fn remove(&self, id: &str) -> bool {
        if let Some((_, sess)) = self.sessions.remove(id) {
            sess.close();
            true
        } else {
            false
        }
    }

    pub fn reap_idle(&self) -> usize {
        let timeout = self.config.idle_timeout;
        let mut reaped = 0_usize;
        self.sessions.retain(|_, sess| {
            let dead = sess.cancel.is_cancelled() || sess.is_idle_past(timeout);
            if dead {
                sess.close();
                reaped += 1;
            }
            !dead
        });
        reaped
    }

    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }
}

#[derive(Debug)]
pub struct XhttpH2Stream {
    send: h2::SendStream<Bytes>,
    recv: h2::RecvStream,
    buffered_in: Bytes,
}

impl XhttpH2Stream {
    pub async fn connect<S: zurvan_common::ProxyStream>(
        io: S,
        host: &str,
        path: &str,
        padding: &AdaptivePaddingProfile,
    ) -> Result<Self> {
        let (mut client, conn) = h2::client::handshake(io)
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp h2 handshake: {err}")))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let host = xhttp_authority(host);
        let norm_path = if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("/{path}")
        };
        let x_pad = padding.generate_header_value();
        let req = http::Request::builder()
            .method("POST")
            .uri(format!("https://{host}{norm_path}"))
            .header("x-padding", x_pad)
            .header("content-type", "application/octet-stream")
            .header(
                "user-agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36",
            )
            .body(())
            .map_err(|err| ZurvanError::Protocol(format!("xhttp request build: {err}")))?;

        let (resp_fut, send) = client
            .send_request(req, false)
            .map_err(|err| ZurvanError::Protocol(format!("xhttp send_request: {err}")))?;
        let resp = resp_fut
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp response: {err}")))?;
        if !resp.status().is_success() {
            return Err(ZurvanError::Protocol(format!(
                "xhttp server returned HTTP {}",
                resp.status()
            )));
        }

        Ok(Self {
            send,
            recv: resp.into_body(),
            buffered_in: Bytes::new(),
        })
    }

    pub async fn accept_one<S: zurvan_common::ProxyStream>(io: S) -> Result<(String, Self)> {
        let mut server = h2::server::handshake(io)
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp h2 server handshake: {err}")))?;
        let Some(next) = server.accept().await else {
            return Err(ZurvanError::Closed(
                "xhttp h2 connection closed before request",
            ));
        };
        let (req, mut respond) =
            next.map_err(|err| ZurvanError::Protocol(format!("xhttp h2 accept: {err}")))?;
        let path = req.uri().path().to_owned();
        let recv = req.into_body();

        let resp = http::Response::builder()
            .status(http::StatusCode::OK)
            .header("content-type", "application/octet-stream")
            .header("cache-control", "no-store")
            .body(())
            .map_err(|err| ZurvanError::Protocol(format!("xhttp response build: {err}")))?;
        let send = respond
            .send_response(resp, false)
            .map_err(|err| ZurvanError::Protocol(format!("xhttp send_response: {err}")))?;

        tokio::spawn(async move {
            while let Some(Ok((_extra_req, mut extra_respond))) = server.accept().await {
                extra_respond.send_reset(h2::Reason::REFUSED_STREAM);
            }
        });

        Ok((
            path,
            Self {
                send,
                recv,
                buffered_in: Bytes::new(),
            },
        ))
    }
}

impl tokio::io::AsyncRead for XhttpH2Stream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if !self.buffered_in.is_empty() {
            let take = self.buffered_in.len().min(buf.remaining());
            let chunk = self.buffered_in.split_to(take);
            buf.put_slice(&chunk);
            return std::task::Poll::Ready(Ok(()));
        }

        loop {
            match self.recv.poll_data(cx) {
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    let _ = self.recv.flow_control().release_capacity(chunk.len());
                    if chunk.is_empty() {
                        continue;
                    }
                    let take = chunk.len().min(buf.remaining());
                    buf.put_slice(&chunk[..take]);
                    if take < chunk.len() {
                        self.buffered_in = chunk.slice(take..);
                    }
                    return std::task::Poll::Ready(Ok(()));
                }
                std::task::Poll::Ready(Some(Err(err))) => {
                    return std::task::Poll::Ready(Err(std::io::Error::other(err.to_string())));
                }
                std::task::Poll::Ready(None) => return std::task::Poll::Ready(Ok(())),
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

impl tokio::io::AsyncWrite for XhttpH2Stream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if buf.is_empty() {
            return std::task::Poll::Ready(Ok(0));
        }
        let max_chunk = buf.len().min(16 * 1024);
        self.send.reserve_capacity(max_chunk);
        match self.send.poll_capacity(cx) {
            std::task::Poll::Ready(Some(Ok(cap))) => {
                let send_len = cap.min(max_chunk);
                self.send
                    .send_data(Bytes::copy_from_slice(&buf[..send_len]), false)
                    .map_err(|err| std::io::Error::other(err.to_string()))?;
                std::task::Poll::Ready(Ok(send_len))
            }
            std::task::Poll::Ready(Some(Err(err))) => {
                std::task::Poll::Ready(Err(std::io::Error::other(err.to_string())))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "xhttp h2 send stream closed",
            ))),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let _ = self.send.send_data(Bytes::new(), true);
        std::task::Poll::Ready(Ok(()))
    }
}

impl zurvan_common::ProxyStream for XhttpH2Stream {}

const XHTTP_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36";

fn xhttp_authority(host: &str) -> std::borrow::Cow<'_, str> {
    if host.parse::<std::net::Ipv6Addr>().is_ok() {
        std::borrow::Cow::Owned(format!("[{host}]"))
    } else {
        std::borrow::Cow::Borrowed(host)
    }
}

fn normalize_xhttp_path(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else if trimmed.starts_with('/') {
        trimmed.to_owned()
    } else {
        format!("/{trimmed}")
    }
}

fn generate_session_uuid() -> String {
    let mut bytes = [0_u8; 16];
    rand::thread_rng().fill(&mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

pub async fn h2_client_handshake<S: zurvan_common::ProxyStream>(
    io: S,
) -> Result<h2::client::SendRequest<Bytes>> {
    let (client, conn) = h2::client::handshake(io)
        .await
        .map_err(|err| ZurvanError::Protocol(format!("xhttp h2 handshake: {err}")))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

#[derive(Debug)]
pub struct XhttpPacketUpStream {
    recv: h2::RecvStream,
    buffered_in: Bytes,
    upload_tx: Option<PollSender<Bytes>>,
    max_chunk: usize,
    cancel: CancellationToken,
}

impl Drop for XhttpPacketUpStream {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn send_h2_data_with_flow_control(
    send: &mut h2::SendStream<Bytes>,
    data: Bytes,
    end_stream: bool,
) -> std::result::Result<(), h2::Error> {
    if data.is_empty() {
        return send.send_data(Bytes::new(), end_stream);
    }
    let mut remaining = data;
    while !remaining.is_empty() {
        let want = remaining.len().min(16 * 1024);
        send.reserve_capacity(want);
        let cap = std::future::poll_fn(|cx| send.poll_capacity(cx)).await;
        let Some(cap_res) = cap else {
            return Err(h2::Reason::CANCEL.into());
        };
        let avail = cap_res?;
        let take = avail.min(want);
        let chunk = remaining.split_to(take);
        let is_last = end_stream && remaining.is_empty();
        send.send_data(chunk, is_last)?;
    }
    Ok(())
}

impl XhttpPacketUpStream {
    #[allow(clippy::too_many_arguments)]
    pub async fn connect_h2(
        upload_client: h2::client::SendRequest<Bytes>,
        download_client: h2::client::SendRequest<Bytes>,
        upload_host: &str,
        upload_path: &str,
        download_host: &str,
        download_path: &str,
        padding: AdaptivePaddingProfile,
        max_each_post_bytes: usize,
    ) -> Result<Self> {
        let session_id = generate_session_uuid();
        let download_host = xhttp_authority(download_host);
        let dl_base = normalize_xhttp_path(download_path);
        let up_base = normalize_xhttp_path(upload_path);
        let dl_uri = format!("https://{download_host}{dl_base}/{session_id}");
        let dl_req = http::Request::builder()
            .method("GET")
            .uri(dl_uri)
            .header("x-padding", padding.generate_header_value())
            .header("user-agent", XHTTP_UA)
            .body(())
            .map_err(|err| ZurvanError::Protocol(format!("xhttp get request build: {err}")))?;

        let mut ready_dl = download_client
            .ready()
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp dl ready: {err}")))?;
        let (dl_resp_fut, _) = ready_dl
            .send_request(dl_req, true)
            .map_err(|err| ZurvanError::Protocol(format!("xhttp dl send_request: {err}")))?;
        let dl_resp = dl_resp_fut
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp dl response: {err}")))?;
        if !dl_resp.status().is_success() {
            return Err(ZurvanError::Protocol(format!(
                "xhttp download returned HTTP {}",
                dl_resp.status()
            )));
        }

        let (upload_tx, mut upload_rx) = mpsc::channel::<Bytes>(64);
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let up_host = xhttp_authority(upload_host).into_owned();
        tokio::spawn(async move {
            let mut seq: u64 = 0;
            loop {
                let chunk = tokio::select! {
                    biased;
                    () = task_cancel.cancelled() => break,
                    maybe = upload_rx.recv() => {
                        let Some(c) = maybe else { break; };
                        c
                    }
                };
                let Ok(mut ready_up) = upload_client.clone().ready().await else {
                    break;
                };
                let uri = format!("https://{up_host}{up_base}/{session_id}/{seq}");
                let Ok(req) = http::Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("x-padding", padding.generate_header_value())
                    .header("content-type", "application/octet-stream")
                    .header("user-agent", XHTTP_UA)
                    .body(())
                else {
                    break;
                };
                let Ok((resp_fut, mut send)) = ready_up.send_request(req, false) else {
                    break;
                };
                if send_h2_data_with_flow_control(&mut send, chunk, true)
                    .await
                    .is_err()
                {
                    return;
                }
                tokio::spawn(async move {
                    let _ = resp_fut.await;
                });
                seq += 1;
            }
        });

        Ok(Self {
            recv: dl_resp.into_body(),
            buffered_in: Bytes::new(),
            upload_tx: Some(PollSender::new(upload_tx)),
            max_chunk: max_each_post_bytes.clamp(1024, 1024 * 1024),
            cancel,
        })
    }
}

impl tokio::io::AsyncRead for XhttpPacketUpStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if !self.buffered_in.is_empty() {
            let take = self.buffered_in.len().min(buf.remaining());
            let chunk = self.buffered_in.split_to(take);
            buf.put_slice(&chunk);
            return std::task::Poll::Ready(Ok(()));
        }
        loop {
            match self.recv.poll_data(cx) {
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    let _ = self.recv.flow_control().release_capacity(chunk.len());
                    if chunk.is_empty() {
                        continue;
                    }
                    let take = chunk.len().min(buf.remaining());
                    buf.put_slice(&chunk[..take]);
                    if take < chunk.len() {
                        self.buffered_in = chunk.slice(take..);
                    }
                    return std::task::Poll::Ready(Ok(()));
                }
                std::task::Poll::Ready(Some(Err(err))) => {
                    return std::task::Poll::Ready(Err(std::io::Error::other(err.to_string())));
                }
                std::task::Poll::Ready(None) => return std::task::Poll::Ready(Ok(())),
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

impl tokio::io::AsyncWrite for XhttpPacketUpStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if buf.is_empty() {
            return std::task::Poll::Ready(Ok(0));
        }
        let max_chunk = self.max_chunk;
        let Some(tx) = &mut self.upload_tx else {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "xhttp packet-up closed",
            )));
        };
        match tx.poll_reserve(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Err(_)) => std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "xhttp packet-up closed",
            ))),
            std::task::Poll::Ready(Ok(())) => {
                let n = buf.len().min(max_chunk);
                match tx.send_item(Bytes::copy_from_slice(&buf[..n])) {
                    Ok(()) => std::task::Poll::Ready(Ok(n)),
                    Err(_) => std::task::Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "xhttp packet-up closed",
                    ))),
                }
            }
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.upload_tx = None;
        self.cancel.cancel();
        std::task::Poll::Ready(Ok(()))
    }
}

impl zurvan_common::ProxyStream for XhttpPacketUpStream {}

impl XhttpH2Stream {
    pub async fn connect_stream_up_h2(
        upload_client: h2::client::SendRequest<Bytes>,
        download_client: h2::client::SendRequest<Bytes>,
        upload_host: &str,
        upload_path: &str,
        download_host: &str,
        download_path: &str,
        padding: &AdaptivePaddingProfile,
    ) -> Result<Self> {
        let session_id = generate_session_uuid();
        let download_host = xhttp_authority(download_host);
        let dl_base = normalize_xhttp_path(download_path);
        let up_base = normalize_xhttp_path(upload_path);

        let dl_req = http::Request::builder()
            .method("GET")
            .uri(format!("https://{download_host}{dl_base}/{session_id}"))
            .header("x-padding", padding.generate_header_value())
            .header("user-agent", XHTTP_UA)
            .body(())
            .map_err(|err| ZurvanError::Protocol(format!("xhttp stream-up get build: {err}")))?;
        let mut ready_dl = download_client
            .ready()
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp stream-up dl ready: {err}")))?;
        let (dl_resp_fut, _) = ready_dl
            .send_request(dl_req, true)
            .map_err(|err| ZurvanError::Protocol(format!("xhttp stream-up dl send: {err}")))?;

        let upload_host = xhttp_authority(upload_host);
        let up_req = http::Request::builder()
            .method("POST")
            .uri(format!("https://{upload_host}{up_base}/{session_id}"))
            .header("x-padding", padding.generate_header_value())
            .header("content-type", "application/octet-stream")
            .header("user-agent", XHTTP_UA)
            .body(())
            .map_err(|err| ZurvanError::Protocol(format!("xhttp stream-up post build: {err}")))?;
        let mut ready_up = upload_client
            .ready()
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp stream-up up ready: {err}")))?;
        let (up_resp_fut, send) = ready_up
            .send_request(up_req, false)
            .map_err(|err| ZurvanError::Protocol(format!("xhttp stream-up up send: {err}")))?;
        tokio::spawn(async move {
            if let Ok(resp) = up_resp_fut.await {
                let mut body = resp.into_body();
                while let Some(Ok(chunk)) = body.data().await {
                    if body.flow_control().release_capacity(chunk.len()).is_err() {
                        break;
                    }
                }
            }
        });

        let dl_resp = dl_resp_fut
            .await
            .map_err(|err| ZurvanError::Protocol(format!("xhttp stream-up dl resp: {err}")))?;
        if !dl_resp.status().is_success() {
            return Err(ZurvanError::Protocol(format!(
                "xhttp stream-up download returned HTTP {}",
                dl_resp.status()
            )));
        }

        Ok(Self {
            send,
            recv: dl_resp.into_body(),
            buffered_in: Bytes::new(),
        })
    }

    pub async fn connect_mode<S: zurvan_common::ProxyStream>(
        io: S,
        host: &str,
        path: &str,
        mode: XhttpMode,
        padding: &AdaptivePaddingProfile,
        max_each_post_bytes: Option<usize>,
    ) -> Result<zurvan_common::BoxedStream> {
        match mode.resolve_h2(false) {
            XhttpMode::StreamOne | XhttpMode::Auto => {
                Ok(Box::new(Self::connect(io, host, path, padding).await?))
            }
            XhttpMode::StreamUp => {
                let client = h2_client_handshake(io).await?;
                Ok(Box::new(
                    Self::connect_stream_up_h2(
                        client.clone(),
                        client,
                        host,
                        path,
                        host,
                        path,
                        padding,
                    )
                    .await?,
                ))
            }
            XhttpMode::PacketUp => {
                let client = h2_client_handshake(io).await?;
                Ok(Box::new(
                    XhttpPacketUpStream::connect_h2(
                        client.clone(),
                        client,
                        host,
                        path,
                        host,
                        path,
                        *padding,
                        max_each_post_bytes.unwrap_or(1024 * 1024),
                    )
                    .await?,
                ))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn connect_split_io<U, D>(
        upload_io: U,
        download_io: D,
        upload_host: &str,
        upload_path: &str,
        download_host: &str,
        download_path: &str,
        mode: XhttpMode,
        padding: &AdaptivePaddingProfile,
        max_each_post_bytes: Option<usize>,
    ) -> Result<zurvan_common::BoxedStream>
    where
        U: zurvan_common::ProxyStream,
        D: zurvan_common::ProxyStream,
    {
        let up_client = h2_client_handshake(upload_io).await?;
        let dl_client = h2_client_handshake(download_io).await?;
        match mode.resolve_h2(true) {
            XhttpMode::PacketUp => Ok(Box::new(
                XhttpPacketUpStream::connect_h2(
                    up_client,
                    dl_client,
                    upload_host,
                    upload_path,
                    download_host,
                    download_path,
                    *padding,
                    max_each_post_bytes.unwrap_or(1024 * 1024),
                )
                .await?,
            )),
            _ => Ok(Box::new(
                Self::connect_stream_up_h2(
                    up_client,
                    dl_client,
                    upload_host,
                    upload_path,
                    download_host,
                    download_path,
                    padding,
                )
                .await?,
            )),
        }
    }
}

#[derive(Debug)]
pub struct XhttpServerSessionStream {
    uplink_rx: mpsc::Receiver<Bytes>,
    buffered_in: Bytes,
    send: h2::SendStream<Bytes>,
    cancel: CancellationToken,
    registry: Option<(Arc<XhttpSessionRegistry>, String)>,
}

impl Drop for XhttpServerSessionStream {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some((reg, id)) = self.registry.take() {
            reg.remove(&id);
        }
    }
}

impl tokio::io::AsyncRead for XhttpServerSessionStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if !self.buffered_in.is_empty() {
            let take = self.buffered_in.len().min(buf.remaining());
            let chunk = self.buffered_in.split_to(take);
            buf.put_slice(&chunk);
            return std::task::Poll::Ready(Ok(()));
        }
        if self.send.poll_reset(cx).is_ready() {
            return std::task::Poll::Ready(Ok(()));
        }
        match self.uplink_rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(chunk)) => {
                let take = chunk.len().min(buf.remaining());
                buf.put_slice(&chunk[..take]);
                if take < chunk.len() {
                    self.buffered_in = chunk.slice(take..);
                }
                std::task::Poll::Ready(Ok(()))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(Ok(())),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl tokio::io::AsyncWrite for XhttpServerSessionStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if buf.is_empty() {
            return std::task::Poll::Ready(Ok(0));
        }
        let max_chunk = buf.len().min(16 * 1024);
        self.send.reserve_capacity(max_chunk);
        match self.send.poll_capacity(cx) {
            std::task::Poll::Ready(Some(Ok(cap))) => {
                let send_len = cap.min(max_chunk);
                self.send
                    .send_data(Bytes::copy_from_slice(&buf[..send_len]), false)
                    .map_err(|err| std::io::Error::other(err.to_string()))?;
                std::task::Poll::Ready(Ok(send_len))
            }
            std::task::Poll::Ready(Some(Err(err))) => {
                std::task::Poll::Ready(Err(std::io::Error::other(err.to_string())))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "xhttp server send stream closed",
            ))),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let _ = self.send.send_data(Bytes::new(), true);
        std::task::Poll::Ready(Ok(()))
    }
}

impl zurvan_common::ProxyStream for XhttpServerSessionStream {}

pub async fn accept_xhttp_h2<S: zurvan_common::ProxyStream>(
    io: S,
    expected_path: &str,
) -> Result<zurvan_common::BoxedStream> {
    accept_xhttp_h2_with_registry(
        io,
        expected_path,
        XhttpSessionRegistry::new(XhttpConfig::default()),
    )
    .await
}

pub async fn accept_xhttp_h2_with_registry<S: zurvan_common::ProxyStream>(
    io: S,
    expected_path: &str,
    registry: Arc<XhttpSessionRegistry>,
) -> Result<zurvan_common::BoxedStream> {
    let path = expected_path.to_owned();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut sender = Some(tx);
    tokio::spawn(async move {
        let _ = serve_h2(io, &path, registry, move |stream| {
            if let Some(tx) = sender.take() {
                let _ = tx.send(stream);
            }
        })
        .await;
    });
    rx.await
        .map_err(|_| ZurvanError::Closed("XHTTP connection ended"))
}

fn reject(mut response: h2::server::SendResponse<Bytes>, status: u16) {
    if let Ok(headers) = http::Response::builder().status(status).body(()) {
        let _ = response.send_response(headers, true);
    }
}

type PeerDial = Arc<
    dyn Fn() -> zurvan_common::BoxFuture<'static, Result<zurvan_common::BoxedStream>> + Send + Sync,
>;

#[derive(Clone)]
pub enum XhttpPair {
    Upload(http::HeaderValue),
    Download {
        credential: http::HeaderValue,
        host: String,
        dial: PeerDial,
    },
}

impl std::fmt::Debug for XhttpPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Upload(_) => "Upload",
            Self::Download { .. } => "Download",
        })
    }
}

const PEER_HEADER: &str = "x-thehole-pair";

struct DownloadLink {
    client: tokio::sync::OnceCell<h2::client::SendRequest<Bytes>>,
    disconnected: CancellationToken,
}

impl DownloadLink {
    async fn get(
        &self,
        dial: PeerDial,
        request: http::Request<()>,
    ) -> Result<http::Response<h2::RecvStream>> {
        let client = self
            .client
            .get_or_try_init(|| async {
                let io = dial().await?;
                let (sender, connection) = h2::client::handshake(io)
                    .await
                    .map_err(|e| ZurvanError::Protocol(e.to_string()))?;
                let disconnected = self.disconnected.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        ()=disconnected.cancelled()=>{},
                        _=connection=>disconnected.cancel()
                    }
                });
                Ok::<_, ZurvanError>(sender)
            })
            .await?;
        let failed = |_: h2::Error| ZurvanError::Closed("XHTTP peer unavailable");
        let mut sender = client.clone().ready().await.map_err(failed)?;
        let (response, _) = sender.send_request(request, true).map_err(failed)?;
        response.await.map_err(failed)
    }
}

async fn forward_download(
    link: Arc<DownloadLink>,
    dial: PeerDial,
    request: http::Request<()>,
    mut respond: h2::server::SendResponse<Bytes>,
) {
    let result = tokio::select! {
        _=std::future::poll_fn(|cx|respond.poll_reset(cx))=>return,
        res=tokio::time::timeout(Duration::from_secs(7),link.get(dial,request))=>res
    };
    let Ok(Ok(response)) = result else {
        reject(respond, 502);
        return;
    };
    if response.status() != http::StatusCode::OK {
        reject(respond, response.status().as_u16());
        return;
    }
    let (headers, mut body) = response.into_parts();
    let Ok(mut send) = respond.send_response(http::Response::from_parts(headers, ()), false) else {
        return;
    };
    loop {
        let data = tokio::select! {
            _=std::future::poll_fn(|cx|send.poll_reset(cx))=>return,
            data=body.data()=>data
        };
        match data {
            None => {
                let _ = send.send_data(Bytes::new(), true);
                return;
            }
            Some(Err(_)) => {
                send.send_reset(h2::Reason::CANCEL);
                return;
            }
            Some(Ok(chunk)) => {
                let len = chunk.len();
                if send_h2_data_with_flow_control(&mut send, chunk, false)
                    .await
                    .is_err()
                    || body.flow_control().release_capacity(len).is_err()
                {
                    return;
                }
            }
        }
    }
}

pub async fn serve_h2<S: zurvan_common::ProxyStream>(
    io: S,
    path: &str,
    registry: Arc<XhttpSessionRegistry>,
    dispatch: impl FnMut(zurvan_common::BoxedStream) + Send,
) -> Result<()> {
    serve_paired_h2(io, path, registry, None, dispatch).await
}

pub async fn serve_paired_h2<S: zurvan_common::ProxyStream>(
    io: S,
    path: &str,
    registry: Arc<XhttpSessionRegistry>,
    pair: Option<XhttpPair>,
    mut dispatch: impl FnMut(zurvan_common::BoxedStream) + Send,
) -> Result<()> {
    let mut server = h2::server::Builder::new()
        .max_concurrent_streams(128)
        .handshake(io)
        .await
        .map_err(|err| ZurvanError::Protocol(format!("xhttp handshake: {err}")))?;
    let base = normalize_xhttp_path(path);
    let disconnected = CancellationToken::new();
    let _guard = disconnected.clone().drop_guard();
    let link = Arc::new(DownloadLink {
        client: tokio::sync::OnceCell::new(),
        disconnected: disconnected.clone(),
    });
    let mut relays = tokio::task::JoinSet::new();
    loop {
        let next = tokio::select! {
            ()=disconnected.cancelled()=>break,
            Some(_)=relays.join_next(),if !relays.is_empty()=>continue,
            next=server.accept()=>match next {Some(next)=>next,None=>break},
        };
        let (req, mut respond) =
            next.map_err(|err| ZurvanError::Protocol(format!("xhttp accept: {err}")))?;
        let Some(rest) = req
            .uri()
            .path()
            .strip_prefix(&base)
            .filter(|r| r.is_empty() || r.starts_with('/'))
        else {
            reject(respond, 404);
            continue;
        };
        let suffix = rest.trim_matches('/');
        let ok = || {
            http::Response::builder()
                .status(200)
                .header("content-type", "application/octet-stream")
                .header("cache-control", "no-store")
                .body(())
                .map_err(|e| ZurvanError::Protocol(e.to_string()))
        };
        if pair.is_some() && suffix.is_empty() {
            reject(respond, 405);
            continue;
        }
        if suffix.is_empty() && req.method() == http::Method::POST {
            if let Ok(send) = respond.send_response(ok()?, false) {
                dispatch(Box::new(XhttpH2Stream {
                    send,
                    recv: req.into_body(),
                    buffered_in: Bytes::new(),
                }));
            }
            continue;
        }
        let (id, seq) = match suffix.split_once('/') {
            Some((id, n)) => match n.parse::<u64>() {
                Ok(n) if n < u64::MAX => (id, Some(n)),
                _ => {
                    reject(respond, 400);
                    continue;
                }
            },
            None => (suffix, None),
        };
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        {
            reject(respond, 400);
            continue;
        }
        let id = id.to_owned();
        if let Some(XhttpPair::Download {
            credential,
            host,
            dial,
        }) = &pair
        {
            if req.method() != http::Method::GET
                || seq.is_some()
                || req.headers().contains_key(PEER_HEADER)
            {
                reject(respond, 405);
                continue;
            }
            let Ok(forward) = http::Request::builder()
                .method("GET")
                .uri(format!("https://{host}{base}/{id}"))
                .header(PEER_HEADER, credential.clone())
                .body(())
            else {
                reject(respond, 400);
                continue;
            };
            relays.spawn(forward_download(
                link.clone(),
                dial.clone(),
                forward,
                respond,
            ));
            continue;
        }
        if let Some(XhttpPair::Upload(expected)) = &pair {
            use subtle::ConstantTimeEq;
            let supplied = req.headers().get(PEER_HEADER);
            if (req.method() == http::Method::GET
                && !supplied.is_some_and(|v| bool::from(v.as_bytes().ct_eq(expected.as_bytes()))))
                || (req.method() != http::Method::GET && supplied.is_some())
            {
                reject(respond, 403);
                continue;
            }
        }
        if req.method() == http::Method::GET && seq.is_none() {
            let cancel = CancellationToken::new();
            let Ok((session, uplink_rx, _)) = registry.create_session(id.clone(), &cancel) else {
                reject(respond, 409);
                continue;
            };
            let Ok(send) = respond.send_response(ok()?, false) else {
                registry.remove(&id);
                continue;
            };
            dispatch(Box::new(XhttpServerSessionStream {
                uplink_rx,
                buffered_in: Bytes::new(),
                send,
                cancel: session.cancellation(),
                registry: Some((registry.clone(), id)),
            }));
        } else if req.method() == http::Method::POST {
            let reg = registry.clone();
            tokio::spawn(async move {
                let target = async {
                    if let Some(s) = reg.get(&id) {
                        return Some(s);
                    }
                    let _permit = reg.waiting.try_acquire().ok()?;
                    loop {
                        let arrived = reg.arrivals.notified();
                        if let Some(s) = reg.get(&id) {
                            return Some(s);
                        }
                        arrived.await;
                    }
                };
                if let Ok(Some(session)) =
                    tokio::time::timeout(Duration::from_secs(8), target).await
                {
                    handle_post(req, respond, session, seq);
                } else {
                    reject(respond, 404);
                }
            });
        } else {
            reject(respond, 405);
        }
    }
    Ok(())
}

fn handle_post(
    up_req: http::Request<h2::RecvStream>,
    mut up_respond: h2::server::SendResponse<Bytes>,
    target_sess: Arc<XhttpSession>,
    seq_opt: Option<u64>,
) {
    const PACKETS: usize = 1;
    const STREAM: usize = 2;
    let mode = if seq_opt.is_some() { PACKETS } else { STREAM };
    let old = target_sess
        .mode
        .compare_exchange(0, mode, Ordering::AcqRel, Ordering::Acquire);
    if old.is_err() && !(mode == PACKETS && old == Err(PACKETS)) {
        reject(up_respond, 409);
        return;
    }
    let mut body = up_req.into_body();
    if let Some(seq) = seq_opt {
        tokio::spawn(async move {
            let mut assembled = Vec::new();
            let mut too_large = false;
            loop {
                let chunk_res = tokio::select! {
                    ()=target_sess.cancel.cancelled()=>return,
                    next=body.data()=>match next{Some(c)=>c,None=>break},
                };
                let Ok(chunk) = chunk_res else {
                    if let Ok(r) = http::Response::builder()
                        .status(http::StatusCode::BAD_REQUEST)
                        .body(())
                    {
                        let _ = up_respond.send_response(r, true);
                    }
                    return;
                };
                let _ = body.flow_control().release_capacity(chunk.len());
                if assembled.len().saturating_add(chunk.len()) > MAX_XHTTP_POST_BYTES {
                    too_large = true;
                    break;
                }
                assembled.extend_from_slice(&chunk);
            }
            if too_large {
                if let Ok(r) = http::Response::builder()
                    .status(http::StatusCode::PAYLOAD_TOO_LARGE)
                    .body(())
                {
                    let _ = up_respond.send_response(r, true);
                }
                return;
            }
            if assembled.is_empty() {
                reject(up_respond, 400);
                return;
            }
            let status = if target_sess
                .push_sequenced(seq, Bytes::from(assembled))
                .await
                .is_ok()
            {
                http::StatusCode::OK
            } else {
                http::StatusCode::GONE
            };
            if let Ok(r) = http::Response::builder().status(status).body(()) {
                let _ = up_respond.send_response(r, true);
            }
        });
    } else {
        let Ok(headers) = http::Response::builder().status(http::StatusCode::OK).body(()) else {
            return;
        };
        let Ok(mut response) = up_respond.send_response(headers, false) else {
            return;
        };
        tokio::spawn(async move {
            loop {
                let chunk = tokio::select! {
                    ()=target_sess.cancel.cancelled()=>return,
                    next=body.data()=>next,
                };
                let Some(Ok(chunk)) = chunk else {
                    break;
                };
                let len = chunk.len();
                if len == 0 {
                    continue;
                }
                if target_sess.uplink_tx.send(chunk).await.is_err()
                    || body.flow_control().release_capacity(len).is_err()
                {
                    return;
                }
                target_sess.touch();
            }
            let _ = target_sess.uplink_tx.send(Bytes::new()).await;
            let _ = response.send_data(Bytes::new(), true);
        });
    }
}

#[cfg(test)]
mod pair_tests {
    use super::*;

    #[tokio::test]
    async fn pair_denies_wrong_peer_duplicate_download_and_wrong_leg() {
        let reg = XhttpSessionRegistry::new(XhttpConfig::default());
        let (client, server) = tokio::io::duplex(8192);
        let (tx, mut rx) = mpsc::channel(1);
        let credential = http::HeaderValue::from_static("test-pair");
        let upload = Some(XhttpPair::Upload(credential.clone()));
        let owner = tokio::spawn(serve_paired_h2(
            server,
            "/pair",
            reg.clone(),
            upload,
            move |io| {
                tx.try_send(io).unwrap();
            },
        ));
        let client = h2_client_handshake(client).await.unwrap();
        let request = |method: &'static str, path: &'static str, key: Option<http::HeaderValue>| {
            let client = client.clone();
            async move {
                let mut builder = http::Request::builder()
                    .method(method)
                    .uri(format!("https://owner{path}"));
                if let Some(key) = key {
                    builder = builder.header(PEER_HEADER, key);
                }
                let (response, _) = client
                    .ready()
                    .await
                    .unwrap()
                    .send_request(builder.body(()).unwrap(), true)
                    .unwrap();
                response.await.unwrap()
            }
        };
        assert_eq!(request("GET", "/pair/s", None).await.status(), 403);
        assert_eq!(
            request(
                "GET",
                "/pair/s",
                Some(http::HeaderValue::from_static("bad-token"))
            )
            .await
            .status(),
            403
        );
        assert_eq!(request("POST", "/pair", None).await.status(), 405);
        assert_eq!(
            request("POST", "/pair/s", Some(credential.clone()))
                .await
                .status(),
            403
        );
        assert!(reg.is_empty());
        let valid = request("GET", "/pair/s", Some(credential.clone())).await;
        assert_eq!(valid.status(), 200);
        let stream = rx.recv().await.unwrap();
        assert_eq!(
            request("GET", "/pair/s", Some(credential)).await.status(),
            409
        );
        drop(stream);
        assert!(reg.is_empty());
        owner.abort();
    }
}
