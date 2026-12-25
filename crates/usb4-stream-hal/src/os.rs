//! Cross-platform OS host primitives for Linux and macOS.
//!
//! Centralizes wake channels (`eventfd` on Linux, non-blocking pipes on macOS),
//! high-resolution descriptor waits (`ppoll` on Linux, `select`/`poll` on macOS),
//! Unix socket peer credential checks, and anonymous shared-memory descriptors.

use std::{
    ffi::CStr,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    time::Duration,
};

#[cfg(not(target_os = "linux"))]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(target_os = "macos")]
use std::cell::RefCell;

#[cfg(not(target_os = "linux"))]
static SHM_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(target_os = "macos")]
struct KqueueWaiter {
    fd: OwnedFd,
    changes: Vec<libc::kevent>,
    events: Vec<libc::kevent>,
    armed: Vec<(RawFd, i16)>,
    fired: Vec<(RawFd, i16)>,
    deletes: Vec<libc::kevent>,
}

#[cfg(target_os = "macos")]
impl KqueueWaiter {
    fn new() -> io::Result<Self> {
        // SAFETY: `kqueue()` takes no arguments and returns a new owned descriptor on success.
        let raw = unsafe { libc::kqueue() };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw` is a newly created owned kqueue FD.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: `fd` is live; ensure it closes across exec.
        unsafe {
            let _ = libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
        }
        Ok(Self {
            fd,
            changes: Vec::with_capacity(64),
            events: Vec::with_capacity(64),
            armed: Vec::with_capacity(64),
            fired: Vec::with_capacity(64),
            deletes: Vec::with_capacity(64),
        })
    }

    fn wait(&mut self, fds: &mut [libc::pollfd], timeout: Duration) -> io::Result<i32> {
        self.changes.clear();
        self.armed.clear();
        for (idx, p) in fds.iter_mut().enumerate() {
            p.revents = 0;
            if p.fd < 0 {
                continue;
            }
            if (p.events & libc::POLLIN) != 0 {
                // SAFETY: zeroed `kevent` is valid before setting fields.
                let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
                ev.ident = p.fd as usize;
                ev.filter = libc::EVFILT_READ;
                ev.flags = libc::EV_ADD | libc::EV_ENABLE | libc::EV_ONESHOT;
                ev.udata = idx as *mut libc::c_void;
                self.changes.push(ev);
                self.armed.push((p.fd, libc::EVFILT_READ));
            }
            if (p.events & libc::POLLOUT) != 0 {
                // SAFETY: zeroed `kevent` is valid before setting fields.
                let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
                ev.ident = p.fd as usize;
                ev.filter = libc::EVFILT_WRITE;
                ev.flags = libc::EV_ADD | libc::EV_ENABLE | libc::EV_ONESHOT;
                ev.udata = idx as *mut libc::c_void;
                self.changes.push(ev);
                self.armed.push((p.fd, libc::EVFILT_WRITE));
            }
        }
        if self.changes.is_empty() {
            return Ok(0);
        }
        let max_events = self.changes.len();
        self.events.clear();
        self.events.reserve(max_events);
        let ts = libc::timespec {
            tv_sec: timeout.as_secs().min(libc::time_t::MAX as u64) as libc::time_t,
            tv_nsec: timeout.subsec_nanos() as libc::c_long,
        };
        // SAFETY: `self.changes` is initialized with `self.changes.len()` entries,
        // `self.events` has capacity `max_events`, and `ts` is a valid stack timespec.
        let n = unsafe {
            libc::kevent(
                self.fd.as_raw_fd(),
                self.changes.as_ptr(),
                self.changes.len() as libc::c_int,
                self.events.as_mut_ptr(),
                max_events as libc::c_int,
                &ts,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            self.fired.clear();
            self.cleanup_unfired();
            if err.kind() == io::ErrorKind::Interrupted {
                return Ok(0);
            }
            return Err(err);
        }
        // SAFETY: kernel initialized the first `n` elements of `self.events`.
        unsafe {
            self.events.set_len(n as usize);
        }
        self.fired.clear();
        for ev in &self.events {
            let idx = ev.udata as usize;
            let fd = ev.ident as RawFd;
            self.fired.push((fd, ev.filter));
            if let Some(p) = fds.get_mut(idx) {
                if (ev.flags & libc::EV_ERROR) != 0 {
                    p.revents |= if ev.data == libc::EBADF as isize {
                        libc::POLLNVAL
                    } else {
                        libc::POLLERR
                    };
                } else {
                    match ev.filter {
                        libc::EVFILT_READ => {
                            p.revents |= libc::POLLIN;
                            if (ev.flags & libc::EV_EOF) != 0 {
                                p.revents |= libc::POLLHUP;
                                if ev.fflags != 0 {
                                    p.revents |= libc::POLLERR;
                                }
                            }
                        }
                        libc::EVFILT_WRITE => {
                            p.revents |= libc::POLLOUT;
                            if (ev.flags & libc::EV_EOF) != 0 {
                                p.revents |= libc::POLLHUP;
                                if ev.fflags != 0 {
                                    p.revents |= libc::POLLERR;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        self.cleanup_unfired();
        let ready = fds.iter().filter(|p| p.revents != 0).count() as i32;
        Ok(ready)
    }

    fn cleanup_unfired(&mut self) {
        self.deletes.clear();
        for &(fd, filter) in &self.armed {
            if !self.fired.contains(&(fd, filter)) {
                // SAFETY: zeroed `kevent` is valid before setting fields.
                let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
                ev.ident = fd as usize;
                ev.filter = filter;
                ev.flags = libc::EV_DELETE;
                self.deletes.push(ev);
            }
        }
        if !self.deletes.is_empty() {
            let zero = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // Best-effort cleanup of unfired EV_ONESHOT registrations so reused FDs
            // never inherit stale filters across calls.
            // SAFETY: `self.deletes` is initialized; ignoring per-fd ENOENT via NULL eventlist.
            unsafe {
                let _ = libc::kevent(
                    self.fd.as_raw_fd(),
                    self.deletes.as_ptr(),
                    self.deletes.len() as libc::c_int,
                    std::ptr::null_mut(),
                    0,
                    &zero,
                );
            }
        }
        self.armed.clear();
    }
}

#[cfg(target_os = "macos")]
thread_local! {
    static THREAD_KQ: RefCell<Option<KqueueWaiter>> = const { RefCell::new(None) };
}

/// Bidirectional-capable wake primitive backed by `eventfd` on Linux and a
/// non-blocking pipe pair on macOS.
pub struct WakeChannel {
    read: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    write: OwnedFd,
}

impl WakeChannel {
    /// Create a non-blocking, close-on-exec wake channel.
    pub fn new() -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: valid eventfd flags; returned FD is newly owned if non-negative.
            let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
            if raw < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `raw` is a newly created owned FD.
            let read = unsafe { OwnedFd::from_raw_fd(raw) };
            Ok(Self { read })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let mut fds = [-1 as libc::c_int; 2];
            // SAFETY: `fds` is a valid 2-element stack array.
            if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `fds[0]` and `fds[1]` are newly created pipe descriptors.
            let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
            // SAFETY: `fds[1]` is the write end of the newly created pipe.
            let write = unsafe { OwnedFd::from_raw_fd(fds[1]) };
            configure_nonblock_cloexec(read.as_raw_fd())?;
            configure_nonblock_cloexec(write.as_raw_fd())?;
            Ok(Self { read, write })
        }
    }

    pub fn read_fd(&self) -> RawFd {
        self.read.as_raw_fd()
    }

    pub fn write_fd(&self) -> RawFd {
        #[cfg(target_os = "linux")]
        {
            self.read.as_raw_fd()
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.write.as_raw_fd()
        }
    }

    pub fn wake(&self) {
        wake_fd(self.write_fd());
    }

    pub fn drain(&self) {
        drain_fd(self.read_fd());
    }

    /// Split into `(read_end, write_end)` descriptors suitable for `SCM_RIGHTS` passing.
    ///
    /// On Linux, `write_end` is a `dup`-ed cloexec reference to the same `eventfd`.
    /// On macOS, `read_end` and `write_end` are the two halves of the pipe.
    pub fn into_split_fds(self) -> io::Result<(OwnedFd, OwnedFd)> {
        #[cfg(target_os = "linux")]
        {
            let dup = self.read.try_clone()?;
            Ok((self.read, dup))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Ok((self.read, self.write))
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn configure_nonblock_cloexec(fd: RawFd) -> io::Result<()> {
    // SAFETY: `fd` is a live owned descriptor.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a live owned descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a live owned descriptor.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Signal a wake descriptor (`eventfd` write on Linux, 1-byte nonblocking pipe write on macOS).
pub fn wake_fd(fd: RawFd) {
    #[cfg(target_os = "linux")]
    {
        let val: u64 = 1;
        // SAFETY: `val` is an initialized 8-byte stack buffer written to a live eventfd.
        let _ = unsafe { libc::write(fd, (&val as *const u64).cast(), 8) };
    }
    #[cfg(not(target_os = "linux"))]
    {
        let byte: u8 = 1;
        // SAFETY: `byte` is an initialized 1-byte stack buffer written to a nonblocking pipe.
        let _ = unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
    }
}

/// Drain pending wake notifications from a wake descriptor.
pub fn drain_fd(fd: RawFd) {
    #[cfg(target_os = "linux")]
    {
        let mut val: u64 = 0;
        // SAFETY: `val` is an initialized 8-byte stack buffer read from a nonblocking eventfd.
        let _ = unsafe { libc::read(fd, (&mut val as *mut u64).cast(), 8) };
    }
    #[cfg(not(target_os = "linux"))]
    {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: `buf` is initialized stack storage read from a nonblocking pipe.
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if n < (buf.len() as isize) {
                break;
            }
        }
    }
}

/// Wait on `fds` up to `timeout` with sub-millisecond precision when available.
pub fn wait_fds(fds: &mut [libc::pollfd], timeout: Duration) -> io::Result<i32> {
    if fds.is_empty() {
        return Ok(0);
    }
    #[cfg(target_os = "linux")]
    {
        let ts = libc::timespec {
            tv_sec: timeout.as_secs().min(libc::time_t::MAX as u64) as libc::time_t,
            tv_nsec: timeout.subsec_nanos() as libc::c_long,
        };
        // SAFETY: `fds` and `ts` are valid initialized structures; `sigmask` is null.
        let ready = unsafe { libc::ppoll(fds.as_mut_ptr(), fds.len() as _, &ts, std::ptr::null()) };
        if ready < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                return Ok(0);
            }
            return Err(err);
        }
        Ok(ready)
    }
    #[cfg(target_os = "macos")]
    {
        if fds.len() <= 64 {
            let kq_res = THREAD_KQ.with(|slot| {
                let mut borrow = slot.borrow_mut();
                if borrow.is_none() {
                    *borrow = KqueueWaiter::new().ok();
                }
                borrow.as_mut().map(|kq| kq.wait(fds, timeout))
            });
            if let Some(res) = kq_res {
                return res;
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        #[allow(clippy::useless_conversion)]
        let fd_setsize = usize::try_from(libc::FD_SETSIZE).unwrap_or(1024);
        let use_select = !timeout.is_zero()
            && timeout < Duration::from_millis(1)
            && fds
                .iter()
                .all(|p| p.fd >= 0 && (p.fd as usize) < fd_setsize);
        if use_select {
            // SAFETY: zeroed `fd_set` is valid before `FD_ZERO`.
            let mut rfds: libc::fd_set = unsafe { std::mem::zeroed() };
            // SAFETY: zeroed `fd_set` is valid before `FD_ZERO`.
            let mut wfds: libc::fd_set = unsafe { std::mem::zeroed() };
            // SAFETY: zeroed `fd_set` is valid before `FD_ZERO`.
            let mut efds: libc::fd_set = unsafe { std::mem::zeroed() };
            // SAFETY: `FD_ZERO` initializes stack `fd_set` instances.
            unsafe {
                libc::FD_ZERO(&mut rfds);
                libc::FD_ZERO(&mut wfds);
                libc::FD_ZERO(&mut efds);
            }
            let mut max_fd: libc::c_int = -1;
            let mut want_read = false;
            let mut want_write = false;
            for p in fds.iter_mut() {
                p.revents = 0;
                if p.fd > max_fd {
                    max_fd = p.fd;
                }
                if p.events & libc::POLLIN != 0 {
                    want_read = true;
                    // SAFETY: `p.fd` is non-negative and `< FD_SETSIZE`.
                    unsafe { libc::FD_SET(p.fd, &mut rfds) };
                }
                if p.events & libc::POLLOUT != 0 {
                    want_write = true;
                    // SAFETY: `p.fd` is non-negative and `< FD_SETSIZE`.
                    unsafe { libc::FD_SET(p.fd, &mut wfds) };
                }
                // SAFETY: `p.fd` is non-negative and `< FD_SETSIZE`.
                unsafe { libc::FD_SET(p.fd, &mut efds) };
            }
            let mut tv = libc::timeval {
                tv_sec: timeout.as_secs().min(libc::time_t::MAX as u64) as libc::time_t,
                tv_usec: timeout.subsec_micros().max(1) as libc::suseconds_t,
            };
            let rptr = if want_read {
                &mut rfds as *mut libc::fd_set
            } else {
                std::ptr::null_mut()
            };
            let wptr = if want_write {
                &mut wfds as *mut libc::fd_set
            } else {
                std::ptr::null_mut()
            };
            // SAFETY: all non-null fd_sets and `tv` are initialized stack values, and `max_fd + 1` is bounded by `FD_SETSIZE`.
            let rc = unsafe { libc::select(max_fd + 1, rptr, wptr, &mut efds, &mut tv) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    return Ok(0);
                }
                return Err(err);
            }
            if rc == 0 {
                return Ok(0);
            }
            let mut count = 0i32;
            for p in fds.iter_mut() {
                // SAFETY: `p.fd` is `< FD_SETSIZE` and `fd_set` was initialized by `select`.
                unsafe {
                    if (p.events & libc::POLLIN) != 0 && libc::FD_ISSET(p.fd, &rfds) {
                        p.revents |= libc::POLLIN;
                    }
                    if (p.events & libc::POLLOUT) != 0 && libc::FD_ISSET(p.fd, &wfds) {
                        p.revents |= libc::POLLOUT;
                    }
                    if libc::FD_ISSET(p.fd, &efds) {
                        p.revents |= libc::POLLERR;
                    }
                }
                if p.revents != 0 {
                    count += 1;
                }
            }
            return Ok(count);
        }

        let ms = if timeout.is_zero() {
            0
        } else {
            timeout.as_millis().clamp(1, i32::MAX as u128) as libc::c_int
        };
        // SAFETY: `fds` is a valid initialized slice of `pollfd`.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, ms) };
        if ready < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                return Ok(0);
            }
            return Err(err);
        }
        Ok(ready)
    }
}

/// Query the effective user ID of the peer connected to a local Unix stream socket.
pub fn peer_uid(fd: RawFd) -> io::Result<libc::uid_t> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `ucred` is a POD struct zero-initialized before `getsockopt`.
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut length = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        // SAFETY: `fd` is live and `cred` has size `length`.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut cred as *mut libc::ucred).cast(),
                &mut length,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        if length as usize != std::mem::size_of::<libc::ucred>() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated SO_PEERCRED",
            ));
        }
        Ok(cred.uid)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let mut euid: libc::uid_t = 0;
        let mut egid: libc::gid_t = 0;
        // SAFETY: `fd` is a live Unix socket descriptor and both out-pointers are valid stack ints.
        if unsafe { libc::getpeereid(fd, &mut euid, &mut egid) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(euid)
    }
}

/// Create a page-sized anonymous shared-memory file descriptor of `len` bytes.
///
/// On Linux this creates a sealed `memfd`. On macOS it creates an unlinked
/// `O_CLOEXEC` file inside `std::env::temp_dir()` and truncates it to `len`.
pub fn create_shared_mem_fd(name: &CStr, len: usize) -> io::Result<OwnedFd> {
    let off_len = libc::off_t::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "shared memory size overflow"))?;
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `name` is a NUL-terminated C string; returned FD is newly owned if non-negative.
        let raw = unsafe {
            libc::memfd_create(name.as_ptr(), libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING)
        };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw` is a newly created owned descriptor.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: `fd` is live and `off_len` is validated.
        if unsafe { libc::ftruncate(fd.as_raw_fd(), off_len) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a sealable memfd; seals prevent peer truncation/resizing.
        if unsafe {
            libc::fcntl(
                fd.as_raw_fd(),
                libc::F_ADD_SEALS,
                libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL,
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(fd)
    }
    #[cfg(not(target_os = "linux"))]
    {
        use std::ffi::CString;
        let tag = name.to_string_lossy();
        if tag.is_empty() || tag.contains('/') || tag.contains('\\') || tag.contains("..") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid shared memory name",
            ));
        }
        let pid = std::process::id();
        #[cfg(target_os = "macos")]
        {
            // Prefer RAM-backed POSIX shared memory (name strictly <= 30 bytes per PSHMNAMLEN=31).
            for _ in 0..16 {
                let seq = SHM_SEQ.fetch_add(1, Ordering::Relaxed);
                let shm_name = format!("/u4r-{:x}-{:x}", pid & 0xFFFF, seq & 0xFFFF_FFFF);
                if let Ok(cname) = CString::new(shm_name) {
                    // SAFETY: `cname` is a short NUL-terminated POSIX shm object name created exclusively.
                    let raw = unsafe {
                        libc::shm_open(
                            cname.as_ptr(),
                            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
                            0o600 as libc::c_uint,
                        )
                    };
                    if raw >= 0 {
                        // SAFETY: immediately unlink so kernel frees backing pages when last FD/mapping closes.
                        unsafe {
                            libc::shm_unlink(cname.as_ptr());
                        }
                        // SAFETY: `raw` is a newly created owned descriptor.
                        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
                        // SAFETY: `fd` is live; set FD_CLOEXEC and size to `off_len`.
                        let ok = unsafe {
                            libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) == 0
                                && libc::ftruncate(fd.as_raw_fd(), off_len) == 0
                        };
                        if ok {
                            return Ok(fd);
                        }
                        // Fall through to temp-file fallback if shm_open/ftruncate rejects this size.
                        break;
                    }
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::AlreadyExists {
                        continue;
                    }
                    break;
                }
            }
        }
        let tmp = std::env::temp_dir();
        for _ in 0..64 {
            let seq = SHM_SEQ.fetch_add(1, Ordering::Relaxed);
            let path = tmp.join(format!("{tag}-{pid}-{seq}.shm"));
            let Ok(cpath) = CString::new(path.as_os_str().as_encoded_bytes()) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid temp dir path",
                ));
            };
            // SAFETY: `cpath` is a NUL-terminated path created exclusively with 0o600 permissions.
            let raw = unsafe {
                libc::open(
                    cpath.as_ptr(),
                    libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                    0o600 as libc::c_uint,
                )
            };
            if raw < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::AlreadyExists {
                    continue;
                }
                return Err(err);
            }
            // SAFETY: `cpath` was just created by us; unlink immediately so cleanup is automatic.
            unsafe {
                libc::unlink(cpath.as_ptr());
            }
            // SAFETY: `raw` is a newly created owned descriptor.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            #[cfg(target_os = "macos")]
            // SAFETY: `fd` is live; F_NOCACHE avoids polluting APFS buffer cache on fallback.
            unsafe {
                let _ = libc::fcntl(fd.as_raw_fd(), libc::F_NOCACHE, 1);
            }
            // SAFETY: `fd` is live and `off_len` is validated.
            if unsafe { libc::ftruncate(fd.as_raw_fd(), off_len) } != 0 {
                return Err(io::Error::last_os_error());
            }
            return Ok(fd);
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "unable to allocate unique anonymous shm backing file",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn wake_channel_wait_and_drain() {
        let ch = WakeChannel::new().unwrap();
        let mut pfd = [libc::pollfd {
            fd: ch.read_fd(),
            events: libc::POLLIN,
            revents: 0,
        }];
        assert_eq!(wait_fds(&mut pfd, Duration::from_micros(200)).unwrap(), 0);
        ch.wake();
        assert_eq!(wait_fds(&mut pfd, Duration::from_millis(50)).unwrap(), 1);
        assert_ne!(pfd[0].revents & libc::POLLIN, 0);
        ch.drain();
        assert_eq!(wait_fds(&mut pfd, Duration::from_micros(200)).unwrap(), 0);
    }

    #[test]
    fn shared_mem_fd_allocates_and_maps() {
        let fd = create_shared_mem_fd(c"u4rd-os-test", 4096).unwrap();
        // SAFETY: `fd` is a valid shared memory descriptor of 4096 bytes.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                4096,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        assert_ne!(ptr, libc::MAP_FAILED);
        // SAFETY: `ptr` is valid for 4096 bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(b"u4rd".as_ptr(), ptr.cast::<u8>(), 4);
            let mut out = [0u8; 4];
            std::ptr::copy_nonoverlapping(ptr.cast::<u8>(), out.as_mut_ptr(), 4);
            assert_eq!(&out, b"u4rd");
            libc::munmap(ptr, 4096);
        }
    }

    #[test]
    fn unix_peer_uid_matches_current_euid() {
        let (a, _b) = UnixStream::pair().unwrap();
        let uid = peer_uid(a.as_raw_fd()).unwrap();
        // SAFETY: `geteuid` has no preconditions.
        let euid = unsafe { libc::geteuid() };
        assert_eq!(uid, euid);
    }
}
