use std::io::{self, IoSlice, Read, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::sync::Mutex;

use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;
use zurvan_common::{BoxedStream, Result, ZurvanError};

use super::reality::{RealityAcceptOutcome, RealityServerConfig};

#[derive(Debug)]
pub(crate) struct Worker {
    child: Child,
    control: UnixStream,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Worker {
    fn path() -> io::Result<PathBuf> {
        Ok(std::env::current_exe()?.with_file_name("thehole-reality"))
    }

    fn start(cfg: &RealityServerConfig) -> io::Result<Self> {
        let (control, child_sock) = UnixStream::pair()?;
        control.set_read_timeout(Some(Duration::from_secs(3)))?;
        control.set_write_timeout(Some(Duration::from_secs(3)))?;
        let child = Command::new(Self::path()?)
            .env_clear()
            .stdin(Stdio::from(OwnedFd::from(child_sock)))
            .stdout(Stdio::null())
            .spawn()?;
        let mut worker = Self { child, control };
        let settings = serde_json::json!({
            "Dest": cfg.dest.to_string(),
            "Names": cfg.server_names,
            "Key": cfg.private_key.as_bytes(),
            "IDs": cfg.short_ids,
            "Window": cfg.max_time_diff_secs,
        });
        let data = serde_json::to_vec(&settings)?;
        if data.len() > 65536 {
            return Err(io::Error::other("REALITY settings exceed worker limit"));
        }
        worker.control.write_all(&data)?;
        let mut ready = [0];
        worker.control.read_exact(&mut ready)?;
        if ready != [1] {
            return Err(io::Error::other("REALITY worker failed to initialize"));
        }
        worker.control.set_nonblocking(true)?;
        Ok(worker)
    }

    pub(crate) fn for_listener(cfg: &RealityServerConfig) -> Result<Option<Mutex<Self>>> {
        if std::env::var_os("THEHOLE_LEDGER").is_none() && !Self::path()?.try_exists()? {
            return Ok(None);
        }
        Self::start(cfg)
            .map(|w| Some(Mutex::new(w)))
            .map_err(|e| ZurvanError::Other(format!("thehole-reality startup: {e}")))
    }

    fn dispatch(&self, tcp: &tokio::net::TcpStream) -> io::Result<tokio::net::UnixStream> {
        let (reader, writer) = tokio::net::UnixStream::pair()?;
        let fds = [tcp.as_fd(), writer.as_fd()];
        let mut buf = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(2))];
        let mut control = SendAncillaryBuffer::new(&mut buf);
        if !control.push(SendAncillaryMessage::ScmRights(&fds)) {
            return Err(io::Error::other("REALITY descriptor buffer"));
        }
        let sent = sendmsg(
            &self.control,
            &[IoSlice::new(&[1])],
            &mut control,
            SendFlags::NOSIGNAL,
        )?;
        if sent != 1 {
            return Err(io::Error::other("REALITY worker disconnected"));
        }
        Ok(reader)
    }

    pub(crate) async fn accept(
        worker: &Mutex<Self>,
        cfg: &RealityServerConfig,
        stream: BoxedStream,
        cancel: CancellationToken,
    ) -> Result<RealityAcceptOutcome> {
        let mut local = {
            let mut active = tokio::select! {
                () = cancel.cancelled() => return Err(ZurvanError::Cancelled),
                active = worker.lock() => active,
            };
            if active.child.try_wait()?.is_some() {
                let settings = cfg.clone();
                let restart = tokio::task::spawn_blocking(move || Self::start(&settings));
                *active = tokio::select! {
                    () = cancel.cancelled() => return Err(ZurvanError::Cancelled),
                    result = restart => result.map_err(io::Error::other)??,
                };
            }
            let tcp = stream
                .as_tcp_stream()
                .ok_or_else(|| ZurvanError::Protocol("REALITY requires raw TCP".into()))?;
            active.dispatch(tcp)?
        };
        drop(stream);
        let timeout = cfg.handshake_timeout;
        let result = tokio::select! {
            () = cancel.cancelled() => return Err(ZurvanError::Cancelled),
            result = tokio::time::timeout(timeout, local.read_u8()) => result,
        };
        if result.map_err(|_| ZurvanError::Timeout {
            operation: "REALITY handshake",
            duration: timeout,
        })?? != 1
        {
            return Err(ZurvanError::Cancelled);
        }
        Ok(RealityAcceptOutcome::Authorized(Box::new(local)))
    }
}
