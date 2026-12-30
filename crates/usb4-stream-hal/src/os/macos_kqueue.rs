use super::*;
use std::cell::RefCell;

#[cfg(target_os = "macos")]
pub(super) struct KqueueWaiter {
    fd: OwnedFd,
    changes: Vec<libc::kevent>,
    events: Vec<libc::kevent>,
    armed: Vec<(RawFd, i16)>,
    fired: Vec<(RawFd, i16)>,
    deletes: Vec<libc::kevent>,
}

#[cfg(target_os = "macos")]
impl KqueueWaiter {
    pub(super) fn new() -> io::Result<Self> {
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

    pub(super) fn wait(&mut self, fds: &mut [libc::pollfd], timeout: Duration) -> io::Result<i32> {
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
    pub(super) static THREAD_KQ: RefCell<Option<KqueueWaiter>> = const { RefCell::new(None) };
}
