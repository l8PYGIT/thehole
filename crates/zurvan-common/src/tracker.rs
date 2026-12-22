use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cancel::ConnectionCancellation;
use crate::error::{Result, ZurvanError};
use crate::session::{SessionId, SessionMeta, TrafficCounters, TrafficSnapshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutPolicy {
    pub handshake: Duration,
    pub idle: Duration,
    pub half_close: Duration,
}

impl Default for TimeoutPolicy {
    fn default() -> Self {
        Self {
            handshake: Duration::from_secs(10),
            idle: Duration::from_secs(300),
            half_close: Duration::from_secs(15),
        }
    }
}

impl TimeoutPolicy {
    pub async fn run_handshake<F, T>(&self, cancel: &CancellationToken, fut: F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(ZurvanError::Cancelled),
            res = tokio::time::timeout(self.handshake, fut) => {
                match res {
                    Ok(inner) => inner,
                    Err(_) => Err(ZurvanError::Timeout {
                        operation: "handshake",
                        duration: self.handshake,
                    }),
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct TrackerConfig {
    pub max_connections: usize,
    pub max_connections_per_user: Option<usize>,
    pub timeouts: TimeoutPolicy,
}

impl Default for TrackerConfig {
    fn default() -> Self {
        Self {
            max_connections: 100_000,
            max_connections_per_user: None,
            timeouts: TimeoutPolicy::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrackerSnapshot {
    pub active_connections: usize,
    pub active_tasks: usize,
    pub tracked_entries: usize,
    pub active_user_buckets: usize,
    pub available_global_permits: usize,
    pub total_connections: u64,
    pub rejected_connections: u64,
    pub total_bytes_up: u64,
    pub total_bytes_down: u64,
}

#[derive(Debug, Clone)]
pub struct SessionInfo {
    pub meta: SessionMeta,
    pub traffic: TrafficSnapshot,
}

#[derive(Debug)]
struct TrackedEntry {
    meta: SessionMeta,
    counters: Arc<TrafficCounters>,
    cancel: ConnectionCancellation,
}

#[derive(Debug)]
pub struct ConnectionTracker {
    config: TrackerConfig,
    global_semaphore: Arc<Semaphore>,
    per_user_semaphores: DashMap<Arc<str>, Arc<Semaphore>>,
    sessions: DashMap<SessionId, TrackedEntry>,
    active_connections: AtomicUsize,
    active_tasks: AtomicUsize,
    total_connections: AtomicU64,
    rejected_connections: AtomicU64,
    completed_bytes_up: AtomicU64,
    completed_bytes_down: AtomicU64,
}

impl ConnectionTracker {
    pub fn new(config: TrackerConfig) -> Arc<Self> {
        Arc::new(Self {
            global_semaphore: Arc::new(Semaphore::new(config.max_connections)),
            per_user_semaphores: DashMap::new(),
            sessions: DashMap::new(),
            active_connections: AtomicUsize::new(0),
            active_tasks: AtomicUsize::new(0),
            total_connections: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            completed_bytes_up: AtomicU64::new(0),
            completed_bytes_down: AtomicU64::new(0),
            config,
        })
    }

    pub const fn timeouts(&self) -> TimeoutPolicy {
        self.config.timeouts
    }

    pub fn try_register(
        self: &Arc<Self>,
        meta: SessionMeta,
        cancel: ConnectionCancellation,
    ) -> Result<SessionGuard> {
        let Ok(global_permit) = Arc::clone(&self.global_semaphore).try_acquire_owned() else {
            self.rejected_connections.fetch_add(1, Ordering::Relaxed);
            return Err(ZurvanError::LimitExceeded(format!(
                "global connection limit ({}) reached",
                self.config.max_connections
            )));
        };

        let (user_key, user_permit) = if let (Some(limit), Some(user_id)) =
            (self.config.max_connections_per_user, meta.user_id.as_ref())
        {
            let sem = self
                .per_user_semaphores
                .entry(Arc::clone(user_id))
                .or_insert_with(|| Arc::new(Semaphore::new(limit)))
                .clone();

            let Ok(permit) = sem.try_acquire_owned() else {
                self.rejected_connections.fetch_add(1, Ordering::Relaxed);
                return Err(ZurvanError::LimitExceeded(format!(
                    "per-user connection limit ({limit}) reached for user '{user_id}'"
                )));
            };
            (Some(Arc::clone(user_id)), Some(permit))
        } else {
            (None, None)
        };

        let session_id = meta.id;
        let counters = Arc::new(TrafficCounters::new());

        self.sessions.insert(
            session_id,
            TrackedEntry {
                meta,
                counters: Arc::clone(&counters),
                cancel: cancel.clone(),
            },
        );
        self.active_connections.fetch_add(1, Ordering::Relaxed);
        self.total_connections.fetch_add(1, Ordering::Relaxed);

        Ok(SessionGuard {
            session_id,
            tracker: Arc::clone(self),
            counters,
            cancel,
            user_key,
            _global_permit: global_permit,
            user_permit,
        })
    }

    pub fn track_task(self: &Arc<Self>) -> TaskGuard {
        self.active_tasks.fetch_add(1, Ordering::Relaxed);
        TaskGuard {
            tracker: Arc::clone(self),
        }
    }

    pub fn spawn_tracked<F>(
        self: &Arc<Self>,
        cancel: CancellationToken,
        fut: F,
    ) -> JoinHandle<Option<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let guard = self.track_task();
        tokio::spawn(async move {
            let _guard = guard;
            tokio::select! {
                biased;
                () = cancel.cancelled() => None,
                output = fut => Some(output),
            }
        })
    }

    pub fn kill_session(&self, id: SessionId) -> bool {
        if let Some(entry) = self.sessions.get(&id) {
            entry.cancel.cancel();
            true
        } else {
            false
        }
    }

    pub fn kill_revoked(&self, inbound: &str, users: &[Arc<str>]) {
        if users.is_empty() {
            return;
        }
        let names: std::collections::HashSet<&str> = users.iter().map(AsRef::as_ref).collect();
        for entry in &self.sessions {
            if entry.meta.inbound_tag.as_ref() == inbound
                && entry.meta.user_id.as_deref().is_some_and(|u| names.contains(u))
            {
                entry.cancel.cancel();
            }
        }
    }

    pub fn kill_user(&self, user: &str) {
        for entry in &self.sessions {
            if entry.meta.user_id.as_deref() == Some(user) {
                entry.cancel.cancel();
            }
        }
    }

    pub fn kill_all(&self) {
        for entry in &self.sessions {
            entry.value().cancel.cancel();
        }
    }

    pub fn list_sessions(&self) -> Vec<SessionInfo> {
        self.sessions
            .iter()
            .map(|entry| SessionInfo {
                meta: entry.value().meta.clone(),
                traffic: entry.value().counters.snapshot(),
            })
            .collect()
    }

    pub fn snapshot(&self) -> TrackerSnapshot {
        let mut live_up = 0_u64;
        let mut live_down = 0_u64;
        for entry in &self.sessions {
            let snap = entry.value().counters.snapshot();
            live_up = live_up.saturating_add(snap.bytes_up);
            live_down = live_down.saturating_add(snap.bytes_down);
        }

        TrackerSnapshot {
            active_connections: self.active_connections.load(Ordering::Relaxed),
            active_tasks: self.active_tasks.load(Ordering::Relaxed),
            tracked_entries: self.sessions.len(),
            active_user_buckets: self.per_user_semaphores.len(),
            available_global_permits: self.global_semaphore.available_permits(),
            total_connections: self.total_connections.load(Ordering::Relaxed),
            rejected_connections: self.rejected_connections.load(Ordering::Relaxed),
            total_bytes_up: self
                .completed_bytes_up
                .load(Ordering::Relaxed)
                .saturating_add(live_up),
            total_bytes_down: self
                .completed_bytes_down
                .load(Ordering::Relaxed)
                .saturating_add(live_down),
        }
    }

    fn cleanup_user_bucket(&self, user_key: &Arc<str>) {
        if let Some(limit) = self.config.max_connections_per_user {
            self.per_user_semaphores.remove_if(user_key, |_, sem| {
                sem.available_permits() == limit && Arc::strong_count(sem) == 1
            });
        }
    }
}

#[derive(Debug)]
pub struct SessionGuard {
    session_id: SessionId,
    tracker: Arc<ConnectionTracker>,
    counters: Arc<TrafficCounters>,
    cancel: ConnectionCancellation,
    user_key: Option<Arc<str>>,
    _global_permit: OwnedSemaphorePermit,
    user_permit: Option<OwnedSemaphorePermit>,
}

impl SessionGuard {
    pub const fn session_id(&self) -> SessionId {
        self.session_id
    }

    pub fn counters(&self) -> Arc<TrafficCounters> {
        Arc::clone(&self.counters)
    }

    pub const fn cancellation(&self) -> &ConnectionCancellation {
        &self.cancel
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
        let _ = self.tracker.sessions.remove(&self.session_id);

        let snap = self.counters.snapshot();
        self.tracker
            .completed_bytes_up
            .fetch_add(snap.bytes_up, Ordering::Relaxed);
        self.tracker
            .completed_bytes_down
            .fetch_add(snap.bytes_down, Ordering::Relaxed);
        self.tracker
            .active_connections
            .fetch_sub(1, Ordering::Relaxed);

        drop(self.user_permit.take());
        if let Some(user_key) = &self.user_key {
            self.tracker.cleanup_user_bucket(user_key);
        }
    }
}

#[derive(Debug)]
pub struct TaskGuard {
    tracker: Arc<ConnectionTracker>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.tracker.active_tasks.fetch_sub(1, Ordering::Relaxed);
    }
}
