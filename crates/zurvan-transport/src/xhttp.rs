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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct XmuxConfig<N = usize, S = u64> {
    pub max_concurrency: N,
    pub max_connections: N,
    pub c_max_reuse_times: N,
    pub h_max_request_times: N,
    pub h_max_reusable_secs: S,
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

pub type XmuxRanges = XmuxConfig<(u32, u32), (u32, u32)>;

fn sample((min, max): (u32, u32)) -> u32 {
    rand::thread_rng().gen_range(min..=max.max(min))
}

#[derive(Debug)]
struct XmuxEntry {
    sender: h2::client::SendRequest<Bytes>,
    created: Instant,
    max_age: u64,
    max_reuse: usize,
    uses: AtomicUsize,
    requests_left: AtomicUsize,
    active: AtomicUsize,
}

impl XmuxEntry {
    fn available(&self) -> bool {
        use futures_util::FutureExt as _;

        (self.max_age == 0 || self.created.elapsed().as_secs() < self.max_age)
            && self.requests_left.load(Ordering::Acquire) > 0
            && !matches!(self.sender.clone().ready().now_or_never(), Some(Err(_)))
    }

    fn reserve_request(&self) -> bool {
        if !self.available() {
            return false;
        }
        let mut left = self.requests_left.load(Ordering::Acquire);
        while left > 0 {
            match self.requests_left.compare_exchange_weak(
                left,
                left - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(n) => left = n,
            }
        }
        false
    }
}

#[derive(Debug)]
pub struct XmuxLease {
    entry: Arc<XmuxEntry>,
    released: Arc<tokio::sync::Notify>,
}

impl Deref for XmuxLease {
    type Target = h2::client::SendRequest<Bytes>;

    fn deref(&self) -> &Self::Target {
        &self.entry.sender
    }
}

impl Drop for XmuxLease {
    fn drop(&mut self) {
        self.entry.active.fetch_sub(1, Ordering::AcqRel);
        self.released.notify_one();
    }
}

#[derive(Debug)]
pub struct XmuxPool {
    config: XmuxConfig,
    ranges: Option<XmuxRanges>,
    entries: Mutex<Vec<Arc<XmuxEntry>>>,
    released: Arc<tokio::sync::Notify>,
}

impl XmuxPool {
    pub fn new(config: XmuxConfig) -> Self {
        Self {
            config,
            ranges: None,
            entries: Mutex::new(Vec::new()),
            released: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub fn from_ranges(ranges: XmuxRanges) -> Self {
        let mut pool = Self::new(XmuxConfig {
            max_connections: sample(ranges.max_connections) as usize,
            max_concurrency: sample(ranges.max_concurrency) as usize,
            c_max_reuse_times: 0,
            h_max_request_times: 0,
            h_max_reusable_secs: 0,
        });
        pool.ranges = Some(ranges);
        pool
    }

    pub const fn config(&self) -> &XmuxConfig {
        &self.config
    }

    fn lease(&self, entry: &Arc<XmuxEntry>) -> XmuxLease {
        entry.uses.fetch_add(1, Ordering::Relaxed);
        entry.active.fetch_add(1, Ordering::AcqRel);
        XmuxLease {
            entry: entry.clone(),
            released: self.released.clone(),
        }
    }

    pub async fn acquire_lease<F, Fut>(&self, dial: F) -> Result<XmuxLease>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<h2::client::SendRequest<Bytes>>>,
    {
        let pool_size = self.config.max_connections;
        let stream_limit = self.config.max_concurrency;
        loop {
            let notified = self.released.notified();
            let mut entries = self.entries.lock().await;
            entries.retain(|e| {
                (e.max_reuse == 0 || e.uses.load(Ordering::Relaxed) < e.max_reuse) && e.available()
            });
            if (stream_limit > 0 || entries.len() >= pool_size)
                && let Some(entry) = entries
                    .iter()
                    .filter(|e| {
                        stream_limit == 0 || e.active.load(Ordering::Acquire) < stream_limit
                    })
                    .min_by_key(|e| e.active.load(Ordering::Acquire))
            {
                if entry.reserve_request() {
                    return Ok(self.lease(entry));
                }
                continue;
            }
            if pool_size > 0 && entries.len() >= pool_size {
                drop(entries);
                notified.await;
                continue;
            }

            let sender = dial().await?;
            let (max_reuse, max_req, max_age) = self.ranges.map_or(
                (
                    self.config.c_max_reuse_times,
                    self.config.h_max_request_times,
                    self.config.h_max_reusable_secs,
                ),
                |r| {
                    (
                        sample(r.c_max_reuse_times) as usize,
                        sample(r.h_max_request_times) as usize,
                        u64::from(sample(r.h_max_reusable_secs)),
                    )
                },
            );
            let entry = Arc::new(XmuxEntry {
                sender,
                created: Instant::now(),
                max_age,
                max_reuse,
                uses: AtomicUsize::new(0),
                requests_left: AtomicUsize::new(if max_req == 0 {
                    usize::MAX
                } else {
                    max_req - 1
                }),
                active: AtomicUsize::new(0),
            });
            entries.push(entry.clone());
            return Ok(self.lease(&entry));
        }
    }

    pub async fn acquire_or_insert<F, Fut>(&self, dial: F) -> Result<h2::client::SendRequest<Bytes>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<h2::client::SendRequest<Bytes>>>,
    {
        Ok(self.acquire_lease(dial).await?.entry.sender.clone())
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
    pub range: Option<(u32, u32)>,
    pub small_weight: u8,

    pub medium_weight: u8,

    pub max_bytes: usize,
}

impl Default for AdaptivePaddingProfile {
    fn default() -> Self {
        Self {
            range: None,
            small_weight: 55,
            medium_weight: 35,
            max_bytes: 2048,
        }
    }
}

impl AdaptivePaddingProfile {
    pub fn sample_len(&self) -> usize {
        if let Some(range) = self.range {
            return (sample(range) as usize).clamp(1, 4096);
        }
        let mut rng = rand::thread_rng();
        let roll: u8 = rng.gen_range(0..100);
        let raw = if roll < self.small_weight {
            rng.gen_range(32..=256)
        } else if roll < self.small_weight.saturating_add(self.medium_weight) {
            rng.gen_range(257..=1200)
        } else {
            rng.gen_range(1201..=self.max_bytes.max(1201))
        };
        raw.clamp(100, 1000).min(self.max_bytes)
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

#[derive(Debug, Default, Clone)]
pub struct XhttpOptions {
    pub padding: AdaptivePaddingProfile,
    pub pool: Option<Arc<XmuxPool>>,
}

#[derive(Clone)]
pub struct XhttpLeg {
    base: String,
    padding: AdaptivePaddingProfile,
    sender: h2::client::SendRequest<Bytes>,
    lease: Option<Arc<XmuxLease>>,
    refresh: Option<(Arc<XmuxPool>, PeerDial)>,
    used: bool,
}

impl std::fmt::Debug for XhttpLeg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XhttpLeg")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl XhttpLeg {
    fn direct(
        sender: h2::client::SendRequest<Bytes>,
        host: &str,
        path: &str,
        padding: AdaptivePaddingProfile,
    ) -> Self {
        Self {
            base: format!(
                "https://{}{}",
                xhttp_authority(host),
                normalize_xhttp_path(path)
            ),
            padding,
            sender,
            lease: None,
            refresh: None,
            used: false,
        }
    }

    pub async fn dial(
        host: &str,
        path: &str,
        options: &XhttpOptions,
        dial: PeerDial,
    ) -> Result<Self> {
        let Some(pool) = &options.pool else {
            return Ok(Self::direct(
                h2_client_handshake(dial().await?).await?,
                host,
                path,
                options.padding,
            ));
        };
        let lease = pool
            .acquire_lease(|| async { h2_client_handshake(dial().await?).await })
            .await?;
        let mut leg = Self::direct(lease.entry.sender.clone(), host, path, options.padding);
        leg.lease = Some(Arc::new(lease));
        leg.refresh = Some((pool.clone(), dial));
        Ok(leg)
    }

    async fn request(
        &mut self,
        method: http::Method,
        suffix: &str,
    ) -> Result<(h2::client::ResponseFuture, h2::SendStream<Bytes>)> {
        if self.used
            && let Some((pool, dial)) = &self.refresh
            && !self
                .lease
                .as_ref()
                .is_some_and(|l| l.entry.reserve_request())
        {
            self.lease = None;
            let lease = pool
                .acquire_lease(|| async { h2_client_handshake(dial().await?).await })
                .await?;
            self.sender = lease.entry.sender.clone();
            self.lease = Some(Arc::new(lease));
        }
        self.used = true;
        let download = method == http::Method::GET;
        let mut builder = http::Request::builder()
            .method(method)
            .uri(format!("{}{suffix}", self.base))
            .header(
                "referer",
                format!(
                    "{}/?x_padding={}",
                    self.base,
                    "X".repeat(self.padding.sample_len())
                ),
            )
            .header("user-agent", XHTTP_UA);
        if !download {
            builder = builder.header("content-type", "application/octet-stream");
        }
        let request = builder
            .body(())
            .map_err(|e| ZurvanError::Protocol(format!("xhttp request: {e}")))?;
        self.sender
            .clone()
            .ready()
            .await
            .and_then(|mut ready| ready.send_request(request, download))
            .map_err(|e| ZurvanError::Protocol(format!("xhttp send: {e}")))
    }

    pub async fn connect(
        mut self,
        download: Option<Self>,
        mode: XhttpMode,
        max_post: Option<usize>,
    ) -> Result<zurvan_common::BoxedStream> {
        let mode = mode.resolve_h2(download.is_some());
        if mode == XhttpMode::StreamOne {
            return Ok(Box::new(XhttpH2Stream::stream_one(self).await?));
        }
        let download = download.unwrap_or_else(|| {
            let leg = self.clone();
            self.used = true;
            leg
        });
        if mode == XhttpMode::PacketUp {
            Ok(Box::new(
                XhttpPacketUpStream::packet_up(self, download, max_post.unwrap_or(1024 * 1024))
                    .await?,
            ))
        } else {
            Ok(Box::new(XhttpH2Stream::stream_up(self, download).await?))
        }
    }
}

async fn response_body(response: h2::client::ResponseFuture) -> Result<h2::RecvStream> {
    let response = response
        .await
        .map_err(|e| ZurvanError::Protocol(format!("xhttp response: {e}")))?;
    if !response.status().is_success() {
        return Err(ZurvanError::Protocol(format!(
            "xhttp server returned HTTP {}",
            response.status()
        )));
    }
    Ok(response.into_body())
}

#[derive(Debug)]
pub struct XhttpH2Stream {
    _leases: [Option<Arc<XmuxLease>>; 2],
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
        Self::stream_one(XhttpLeg::direct(
            h2_client_handshake(io).await?,
            host,
            path,
            *padding,
        ))
        .await
    }

    async fn stream_one(mut leg: XhttpLeg) -> Result<Self> {
        let (response, send) = leg.request(http::Method::POST, "").await?;
        Ok(Self {
            send,
            recv: response_body(response).await?,
            buffered_in: Bytes::new(),
            _leases: [leg.lease, None],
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
                _leases: [None, None],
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
    _download_lease: Option<Arc<XmuxLease>>,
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
        Self::packet_up(
            XhttpLeg::direct(upload_client, upload_host, upload_path, padding),
            XhttpLeg::direct(download_client, download_host, download_path, padding),
            max_each_post_bytes,
        )
        .await
    }

    async fn packet_up(
        mut upload: XhttpLeg,
        mut download: XhttpLeg,
        max_each_post_bytes: usize,
    ) -> Result<Self> {
        let session_id = generate_session_uuid();
        let (down, _) = download
            .request(http::Method::GET, &format!("/{session_id}"))
            .await?;
        let recv = response_body(down).await?;
        let (upload_tx, mut upload_rx) = mpsc::channel::<Bytes>(64);
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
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
                let suffix = format!("/{session_id}/{seq}");
                let Ok((resp_fut, mut send)) = (tokio::select! {
                    () = task_cancel.cancelled() => return,
                    res = upload.request(http::Method::POST, &suffix) => res,
                }) else {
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
            recv,
            _download_lease: download.lease,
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
        Self::stream_up(
            XhttpLeg::direct(upload_client, upload_host, upload_path, *padding),
            XhttpLeg::direct(download_client, download_host, download_path, *padding),
        )
        .await
    }

    async fn stream_up(mut upload: XhttpLeg, mut download: XhttpLeg) -> Result<Self> {
        let suffix = format!("/{}", generate_session_uuid());
        let (down, _) = download.request(http::Method::GET, &suffix).await?;
        let (up, send) = upload.request(http::Method::POST, &suffix).await?;
        tokio::spawn(async move {
            if let Ok(mut body) = response_body(up).await {
                while let Some(Ok(chunk)) = body.data().await {
                    if body.flow_control().release_capacity(chunk.len()).is_err() {
                        break;
                    }
                }
            }
        });
        Ok(Self {
            send,
            recv: response_body(down).await?,
            buffered_in: Bytes::new(),
            _leases: [upload.lease, download.lease],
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
        XhttpLeg::direct(h2_client_handshake(io).await?, host, path, *padding)
            .connect(None, mode, max_each_post_bytes)
            .await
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
        XhttpLeg::direct(up_client, upload_host, upload_path, *padding)
            .connect(
                Some(XhttpLeg::direct(
                    dl_client,
                    download_host,
                    download_path,
                    *padding,
                )),
                mode,
                max_each_post_bytes,
            )
            .await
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

pub type PeerDial = Arc<
    dyn Fn() -> zurvan_common::BoxFuture<'static, Result<zurvan_common::BoxedStream>> + Send + Sync,
>;

#[derive(Clone)]
pub enum XhttpPair {
    Upload(http::HeaderValue),
    Download {
        path: String,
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
                    _leases: [None, None],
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
            path: peer_path,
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
            let peer_base = normalize_xhttp_path(peer_path);
            let Ok(forward) = http::Request::builder()
                .method("GET")
                .uri(format!("https://{host}{peer_base}/{id}"))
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
        let Ok(headers) = http::Response::builder()
            .status(http::StatusCode::OK)
            .body(())
        else {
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

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[derive(Debug)]
    struct Observation {
        uri: http::Uri,
        padding: usize,
        connection: usize,
    }

    fn observe_dial(tx: mpsc::UnboundedSender<Observation>) -> PeerDial {
        let count = Arc::new(AtomicUsize::new(0));
        Arc::new(move || {
            let connection = count.fetch_add(1, Ordering::Relaxed);
            let tx = tx.clone();
            Box::pin(async move {
                let (client, server) = tokio::io::duplex(16 * 1024);
                tokio::spawn(async move {
                    let mut server = h2::server::handshake(server).await.unwrap();
                    let mut bodies = Vec::new();
                    while let Some(Ok((req, mut respond))) = server.accept().await {
                        let uri = req.uri().clone();
                        let referer = req.headers()["referer"].to_str().unwrap();
                        let (path, padding) = referer.split_once("?x_padding=").unwrap();
                        assert_eq!(uri.host(), path.parse::<http::Uri>().unwrap().host());
                        tx.send(Observation {
                            uri,
                            padding: padding.len(),
                            connection,
                        })
                        .unwrap();
                        let send = respond
                            .send_response(http::Response::new(()), false)
                            .unwrap();
                        bodies.push((req.into_body(), send));
                    }
                });
                Ok(Box::new(client) as zurvan_common::BoxedStream)
            })
        })
    }

    fn options(pad: u32, concurrency: usize, requests: usize) -> XhttpOptions {
        XhttpOptions {
            padding: AdaptivePaddingProfile {
                range: Some((pad, pad)),
                ..AdaptivePaddingProfile::default()
            },
            pool: Some(Arc::new(XmuxPool::new(XmuxConfig {
                max_concurrency: concurrency,
                max_connections: 0,
                h_max_request_times: requests,
                ..XmuxConfig::default()
            }))),
        }
    }

    #[tokio::test]
    async fn independent_headers_and_concurrency_on_each_leg() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let (up_dial, down_dial) = (observe_dial(tx.clone()), observe_dial(tx));
            let (up, down) = (options(150, 4, 0), options(900, 1, 0));
            let mut clients = Vec::new();
            for connection in 0..3 {
                let a = XhttpLeg::dial("up.test", "/up", &up, up_dial.clone())
                    .await
                    .unwrap();
                let b = XhttpLeg::dial("down.test", "/down", &down, down_dial.clone())
                    .await
                    .unwrap();
                clients.push(a.connect(Some(b), XhttpMode::StreamUp, None).await.unwrap());
                let mut requests = [rx.recv().await.unwrap(), rx.recv().await.unwrap()];
                requests.sort_by_key(|r| r.padding);
                let [a, b] = requests;
                assert_eq!(a.uri.host(), Some("up.test"));
                assert_eq!(b.uri.host(), Some("down.test"));
                assert_eq!(
                    a.uri.path().strip_prefix("/up/").unwrap(),
                    b.uri.path().strip_prefix("/down/").unwrap()
                );
                assert_eq!((a.padding, b.padding), (150, 900));
                assert_eq!((a.connection, b.connection), (0, connection));
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn packet_up_rotates_only_upload_on_request_limit() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let a = XhttpLeg::dial(
                "up.test",
                "/up",
                &options(200, 4, 2),
                observe_dial(tx.clone()),
            )
            .await
            .unwrap();
            let b = XhttpLeg::dial("down.test", "/down", &options(700, 4, 1), observe_dial(tx))
                .await
                .unwrap();
            let mut client = a.connect(Some(b), XhttpMode::PacketUp, None).await.unwrap();
            let get = rx.recv().await.unwrap();
            assert_eq!(get.padding, 700);
            let id = get.uri.path().strip_prefix("/down/").unwrap();
            for seq in 0..5 {
                client.write_all(b"payload").await.unwrap();
                let request = rx.recv().await.unwrap();
                assert_eq!(request.uri.path(), format!("/up/{id}/{seq}"));
                assert_eq!(request.padding, 200);
                assert_eq!(request.connection, seq / 2);
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn different_paths_reuse_the_authenticated_peer_link() {
        tokio::time::timeout(Duration::from_secs(4), async {
            let registry = XhttpSessionRegistry::new(XhttpConfig::default());
            let credential = http::HeaderValue::from_static("test-only");
            let (tx, mut rx) = mpsc::unbounded_channel();
            let owner: PeerDial = Arc::new(move || {
                let tx = tx.clone();
                let registry = registry.clone();
                let pair = Some(XhttpPair::Upload(credential.clone()));
                Box::pin(async move {
                    let (client, server) = tokio::io::duplex(8192);
                    tokio::spawn(serve_paired_h2(
                        server,
                        "/owner",
                        registry,
                        pair,
                        move |io| {
                            tx.send(io).unwrap();
                        },
                    ));
                    Ok(Box::new(client) as zurvan_common::BoxedStream)
                })
            });
            let count = Arc::new(AtomicUsize::new(0));
            let relay_dials = count.clone();
            let relay = owner.clone();
            let pair = XhttpPair::Download {
                path: "/owner/".into(),
                host: "owner.test".into(),
                credential: http::HeaderValue::from_static("test-only"),
                dial: Arc::new(move || {
                    relay_dials.fetch_add(1, Ordering::Relaxed);
                    relay()
                }),
            };
            let edge: PeerDial = Arc::new(move || {
                let pair = pair.clone();
                Box::pin(async move {
                    let (client, server) = tokio::io::duplex(8192);
                    tokio::spawn(serve_paired_h2(
                        server,
                        "/edge",
                        XhttpSessionRegistry::new(XhttpConfig::default()),
                        Some(pair),
                        |_| unreachable!(),
                    ));
                    Ok(Box::new(client) as zurvan_common::BoxedStream)
                })
            });
            let (up, down) = (options(100, 5, 0), options(600, 5, 0));
            let mut sessions = Vec::new();
            for mode in [
                XhttpMode::StreamUp,
                XhttpMode::PacketUp,
                XhttpMode::StreamUp,
            ] {
                let a = XhttpLeg::dial("owner.test", "/owner", &up, owner.clone())
                    .await
                    .unwrap();
                let b = XhttpLeg::dial("edge.test", "/edge", &down, edge.clone())
                    .await
                    .unwrap();
                sessions.push((
                    a.connect(Some(b), mode, None).await.unwrap(),
                    rx.recv().await.unwrap(),
                ));
            }
            for (i, (mut client, mut server)) in sessions.into_iter().enumerate() {
                client.write_u32(i as u32).await.unwrap();
                assert_eq!(server.read_u32().await.unwrap(), i as u32);
                server.write_u32(i as u32 + 4).await.unwrap();
                assert_eq!(client.read_u32().await.unwrap(), i as u32 + 4);
            }
            assert_eq!(count.load(Ordering::Relaxed), 1);
        })
        .await
        .unwrap();
    }

    async fn mock_h2() -> Result<h2::client::SendRequest<Bytes>> {
        let (client, server) = tokio::io::duplex(4096);
        tokio::spawn(async move {
            let mut server = h2::server::handshake(server).await.unwrap();
            while let Some(Ok(_)) = server.accept().await {}
        });
        h2_client_handshake(client).await
    }

    #[tokio::test]
    async fn xmux_rotates_after_session_limit_or_age() {
        let pool = XmuxPool::from_ranges(XmuxRanges {
            max_connections: (1, 1),
            max_concurrency: (0, 0),
            c_max_reuse_times: (2, 2),
            h_max_request_times: (10, 15),
            h_max_reusable_secs: (60, 90),
        });
        let a = pool.acquire_lease(mock_h2).await.unwrap();
        let b = pool.acquire_lease(mock_h2).await.unwrap();
        assert!(Arc::ptr_eq(&a.entry, &b.entry));
        assert!((8..=13).contains(&a.entry.requests_left.load(Ordering::Acquire)));
        let c = pool.acquire_lease(mock_h2).await.unwrap();
        assert!(!Arc::ptr_eq(&a.entry, &c.entry));
        assert!((60..=90).contains(&c.entry.max_age));
        drop(c);
        Arc::get_mut(&mut pool.entries.lock().await[0])
            .unwrap()
            .created -= Duration::from_secs(91);
        let d = pool.acquire_lease(mock_h2).await.unwrap();
        assert_eq!(d.entry.uses.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn xmux_holds_capacity_until_lease_drop() {
        let pool = XmuxPool::new(XmuxConfig {
            max_connections: 1,
            max_concurrency: 1,
            ..XmuxConfig::default()
        });
        let active = pool.acquire_lease(mock_h2).await.unwrap();
        let mut pending = std::pin::pin!(pool.acquire_lease(mock_h2));
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut pending)
                .await
                .is_err()
        );
        drop(active);
        let _next = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pool.active_connections().await, 1);
    }

    #[tokio::test]
    async fn xhttp_default_request_uses_referer_padding() {
        let (client, server) = tokio::io::duplex(8192);
        let task = tokio::spawn(async move {
            let mut server = h2::server::handshake(server).await.unwrap();
            let (req, _) = server.accept().await.unwrap().unwrap();
            let referer = req.headers()["referer"].to_str().unwrap();
            let padding = referer.split_once("?x_padding=").unwrap().1;
            assert!((100..=1000).contains(&padding.len()));
        });
        let _ = XhttpH2Stream::connect(
            client,
            "edge.test",
            "/x",
            &AdaptivePaddingProfile::default(),
        )
        .await;
        task.await.unwrap();
    }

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
