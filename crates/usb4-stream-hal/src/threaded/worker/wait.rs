use crate::os::{drain_fd, wait_fds};
use std::{
    os::fd::RawFd,
    sync::atomic::{AtomicBool, Ordering, fence},
    time::Duration,
};
use usb4_proto::Result;

use super::super::AlignedIndex;

pub(in crate::threaded) struct WaitSpec<'a> {
    pub(in crate::threaded) tx_wake: RawFd,
    pub(in crate::threaded) link_fd: Option<RawFd>,
    pub(in crate::threaded) want_rx: bool,
    pub(in crate::threaded) want_tx: bool,
    pub(in crate::threaded) tx_blocked: bool,
    pub(in crate::threaded) worker_sleeping: &'a AtomicBool,
    pub(in crate::threaded) tx_head: &'a AlignedIndex,
    pub(in crate::threaded) tx_tail: &'a AlignedIndex,
    pub(in crate::threaded) ctrl_tx_head: Option<&'a AlignedIndex>,
    pub(in crate::threaded) ctrl_tx_tail: Option<&'a AlignedIndex>,
    pub(in crate::threaded) stop: &'a AtomicBool,
    pub(in crate::threaded) idle_polls: u32,
}

pub(in crate::threaded) enum WaitOutcome {
    Idle,
    Ready,
    LinkReadable,
}

/// Block briefly on TX wake eventfd (and optional link FD) after the idle spin window expires.
pub(in crate::threaded) fn wait_for_work(spec: WaitSpec<'_>) -> Result<WaitOutcome> {
    spec.worker_sleeping.store(true, Ordering::SeqCst);
    fence(Ordering::SeqCst);
    let has_new_ctrl = !spec.tx_blocked
        && spec
            .ctrl_tx_head
            .zip(spec.ctrl_tx_tail)
            .is_some_and(|(h, t)| h.val.load(Ordering::Acquire) != t.val.load(Ordering::Acquire));
    let has_new_tx = has_new_ctrl
        || (!spec.tx_blocked
            && spec.tx_head.val.load(Ordering::Acquire)
                != spec.tx_tail.val.load(Ordering::Acquire));
    if has_new_tx || spec.stop.load(Ordering::Acquire) {
        spec.worker_sleeping.store(false, Ordering::Relaxed);
        return Ok(WaitOutcome::Ready);
    }
    let mut link_events = 0;
    if spec.want_rx {
        link_events |= libc::POLLIN;
    }
    if spec.want_tx {
        link_events |= libc::POLLOUT;
    }
    let mut fds = [
        libc::pollfd {
            fd: spec.tx_wake,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: spec.link_fd.unwrap_or(-1),
            events: link_events,
            revents: 0,
        },
    ];
    let use_link = spec.link_fd.is_some() && link_events != 0;
    let nfds = if use_link { 2 } else { 1 };
    let timeout = if use_link {
        Duration::from_millis(10)
    } else if spec.link_fd.is_some() {
        Duration::from_millis(1)
    } else if spec.idle_polls < 5000 {
        Duration::from_micros(10)
    } else {
        Duration::from_micros(25)
    };
    let ready = wait_fds(&mut fds[..nfds], timeout)?;
    spec.worker_sleeping.store(false, Ordering::Release);
    if ready == 0 {
        return Ok(WaitOutcome::Idle);
    }
    if use_link {
        let rev = fds[1].revents;
        if (rev & (libc::POLLERR | libc::POLLNVAL)) != 0
            || ((rev & libc::POLLHUP) != 0 && (rev & libc::POLLIN) == 0)
        {
            return Err(std::io::Error::from_raw_os_error(libc::EPIPE).into());
        }
    }
    if (fds[0].revents & libc::POLLIN) != 0 {
        drain_fd(spec.tx_wake);
    }
    if use_link && (fds[1].revents & libc::POLLIN) != 0 {
        return Ok(WaitOutcome::LinkReadable);
    }
    Ok(WaitOutcome::Ready)
}

pub(super) struct DualWaitSpec<'a> {
    pub(super) tx_wake: RawFd,
    pub(super) ctrl_fd: RawFd,
    pub(super) bulk_fd: RawFd,
    pub(super) want_ctrl_rx: bool,
    pub(super) want_ctrl_tx: bool,
    pub(super) want_bulk_rx: bool,
    pub(super) want_bulk_tx: bool,
    pub(super) ctrl_tx_blocked: bool,
    pub(super) bulk_tx_blocked: bool,
    pub(super) worker_sleeping: &'a AtomicBool,
    pub(super) tx_head: &'a AlignedIndex,
    pub(super) tx_tail: &'a AlignedIndex,
    pub(super) ctrl_tx_head: &'a AlignedIndex,
    pub(super) ctrl_tx_tail: &'a AlignedIndex,
    pub(super) stop: &'a AtomicBool,
}

/// Wait on `tx_wake`, the express control socket, and the bulk socket in a single
/// `ppoll` (Linux) or thread-local `kqueue` (macOS) syscall.
pub(super) fn wait_for_dual_tcp_work(spec: DualWaitSpec<'_>) -> Result<WaitOutcome> {
    spec.worker_sleeping.store(true, Ordering::SeqCst);
    fence(Ordering::SeqCst);
    let has_new_ctrl = !spec.ctrl_tx_blocked
        && spec.ctrl_tx_head.val.load(Ordering::Acquire)
            != spec.ctrl_tx_tail.val.load(Ordering::Acquire);
    let has_new_bulk = !spec.bulk_tx_blocked
        && spec.tx_head.val.load(Ordering::Acquire) != spec.tx_tail.val.load(Ordering::Acquire);
    if has_new_ctrl || has_new_bulk || spec.stop.load(Ordering::Acquire) {
        spec.worker_sleeping.store(false, Ordering::Relaxed);
        return Ok(WaitOutcome::Ready);
    }
    let mut ctrl_ev = 0;
    if spec.want_ctrl_rx {
        ctrl_ev |= libc::POLLIN;
    }
    if spec.want_ctrl_tx {
        ctrl_ev |= libc::POLLOUT;
    }
    let mut bulk_ev = 0;
    if spec.want_bulk_rx {
        bulk_ev |= libc::POLLIN;
    }
    if spec.want_bulk_tx {
        bulk_ev |= libc::POLLOUT;
    }
    let mut fds = [
        libc::pollfd {
            fd: spec.tx_wake,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: if ctrl_ev != 0 { spec.ctrl_fd } else { -1 },
            events: ctrl_ev,
            revents: 0,
        },
        libc::pollfd {
            fd: if bulk_ev != 0 { spec.bulk_fd } else { -1 },
            events: bulk_ev,
            revents: 0,
        },
    ];
    let timeout = if ctrl_ev != 0 || bulk_ev != 0 {
        Duration::from_millis(10)
    } else {
        Duration::from_millis(1)
    };
    let ready = wait_fds(&mut fds, timeout)?;
    spec.worker_sleeping.store(false, Ordering::Release);
    if ready == 0 {
        return Ok(WaitOutcome::Idle);
    }
    for (idx, active) in [(1, ctrl_ev != 0), (2, bulk_ev != 0)] {
        if active {
            let rev = fds[idx].revents;
            if (rev & (libc::POLLERR | libc::POLLNVAL)) != 0
                || ((rev & libc::POLLHUP) != 0 && (rev & libc::POLLIN) == 0)
            {
                return Err(std::io::Error::from_raw_os_error(libc::EPIPE).into());
            }
        }
    }
    if (fds[0].revents & libc::POLLIN) != 0 {
        drain_fd(spec.tx_wake);
    }
    if (fds[1].revents & libc::POLLIN) != 0 || (fds[2].revents & libc::POLLIN) != 0 {
        return Ok(WaitOutcome::LinkReadable);
    }
    Ok(WaitOutcome::Ready)
}
