use super::fd_pass::*;
use super::*;
use std::{
    collections::VecDeque,
    fs::File,
    io::{Read, Write},
    os::{
        fd::{AsRawFd, RawFd},
        unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

mod client;
pub use client::ServerClient;

pub struct Server {
    pub(super) listener: UnixListener,
    pub(super) _lock: File,
    pub(super) path: PathBuf,
    pub(super) identity: (u64, u64),
    pub(super) welcome: Welcome,
    pub(super) next: AtomicU64,
}

impl Drop for Server {
    fn drop(&mut self) {
        use std::os::unix::fs::MetadataExt;
        if let Ok(m) = std::fs::symlink_metadata(&self.path)
            && (m.dev(), m.ino()) == self.identity
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl Server {
    pub fn raw_fd(&self) -> RawFd {
        self.listener.as_raw_fd()
    }

    pub fn bind(path: &Path, welcome: Welcome) -> Result<Self> {
        if let Some(p) = path.parent()
            && !p.as_os_str().is_empty()
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(p)?;
            // Verify private runtime directories aren't symlinks or owned by another user.
            if p.starts_with("/tmp") {
                use std::os::unix::fs::MetadataExt;
                let meta = std::fs::symlink_metadata(p)?;
                // SAFETY: geteuid takes no arguments and has no side effects.
                let euid = unsafe { libc::geteuid() };
                if !meta.file_type().is_dir()
                    || meta.uid() != euid
                    || (meta.permissions().mode() & 0o077) != 0
                {
                    return Err(Error::Protocol(
                        "IPC socket directory must be owned by current user with mode 0700",
                    ));
                }
            }
        }
        use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let mut lock = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(lock_path)?;
        // SAFETY: live owned lock FD; nonblocking advisory lock has no pointers.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if let Ok(metadata) = std::fs::symlink_metadata(path) {
            if !metadata.file_type().is_socket() {
                return Err(Error::Protocol("IPC path is not a socket"));
            }
            match UnixStream::connect(path) {
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                    std::fs::remove_file(path)?
                }
                _ => return Err(Error::Protocol("IPC socket is already owned")),
            }
        }
        let length = lock.metadata()?.len();
        if length > 65528 || length % 8 != 0 {
            return Err(Error::Protocol("IPC epoch journal invalid/full"));
        }
        let mut epochs = Vec::with_capacity(length as usize);
        lock.read_to_end(&mut epochs)?;
        if epochs
            .as_chunks::<8>()
            .0
            .iter()
            .any(|b| u64::from_le_bytes(*b) == welcome.epoch)
        {
            return Err(Error::Protocol("job epoch already used at IPC socket"));
        }
        lock.write_all(&welcome.epoch.to_le_bytes())?;
        lock.sync_all()?;
        if let Some(parent) = path.parent() {
            let _ = File::open(parent).and_then(|d| d.sync_all());
        }
        let listener = UnixListener::bind(path)?;
        let metadata = std::fs::symlink_metadata(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            _lock: lock,
            path: path.to_path_buf(),
            identity: (metadata.dev(), metadata.ino()),
            welcome,
            next: AtomicU64::new(1),
        })
    }

    pub fn accept(&self) -> Result<Option<ServerClient>> {
        let (socket, _) = match self.listener.accept() {
            Ok(v) => v,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(self.accept_client(socket).ok())
    }

    pub(super) fn accept_client(&self, socket: UnixStream) -> Result<ServerClient> {
        let uid = usb4_stream_hal::os::peer_uid(socket.as_raw_fd())?;
        // SAFETY: geteuid takes no arguments and has no memory effects.
        if uid != unsafe { libc::geteuid() } {
            return Err(Error::Protocol("IPC peer UID"));
        }
        socket.set_write_timeout(Some(Duration::from_secs(3)))?;
        let map = Mapping::new()?;
        let (wake_fd, client_send_wake) =
            usb4_stream_hal::os::WakeChannel::new()?.into_split_fds()?;
        let (client_recv_wake, client_wake_fd) =
            usb4_stream_hal::os::WakeChannel::new()?.into_split_fds()?;
        let mut welcome = self.welcome;
        welcome.client = self.next.fetch_add(1, Ordering::Relaxed);
        if welcome.client > u32::MAX as u64 {
            return Err(Error::Exhausted);
        }
        let b = welcome_bytes(welcome);
        send_bytes_with_three_fds(
            &socket,
            &b,
            [
                map._fd.as_raw_fd(),
                client_send_wake.as_raw_fd(),
                client_recv_wake.as_raw_fd(),
            ],
        )?;
        drop(client_send_wake);
        drop(client_recv_wake);
        socket.set_nonblocking(true)?;
        Ok(ServerClient {
            map,
            socket,
            wake_fd,
            client_wake_fd,
            namespace: welcome.client,
            seen_doorbell: 0,
            claimed_len: [0; SLOTS],
            ctrl_rx: [0; CTRL_MSG_BYTES],
            ctrl_rx_len: 0,
            ctrl_rx_fd: None,
            ctrl_tx: VecDeque::new(),
            ctrl_tx_off: 0,
        })
    }
}
