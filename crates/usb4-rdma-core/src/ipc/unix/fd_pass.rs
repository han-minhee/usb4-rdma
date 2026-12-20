use super::*;
use crate::rdma::AccessFlags;
use std::{
    cell::{Cell, UnsafeCell},
    collections::VecDeque,
    fs::File,
    io::{Read, Write},
    marker::PhantomData,
    mem::{size_of, zeroed},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    ptr::NonNull,
    sync::atomic::{AtomicU32, AtomicU64, Ordering, fence},
    time::Duration,
};

#[allow(unused_imports)]
use super::client::*;
#[allow(unused_imports)]
use super::server::*;
#[allow(unused_imports)]
use super::*;

pub(crate) fn wait_fd_poll(fd: RawFd, timeout: Duration) -> Result<bool> {
    let mut pfd = [libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    }];
    let ready = usb4_stream_hal::os::wait_fds(&mut pfd, timeout)?;
    if ready > 0 && (pfd[0].revents & libc::POLLIN) != 0 {
        usb4_stream_hal::os::drain_fd(fd);
        return Ok(true);
    }
    Ok(false)
}

pub(super) fn welcome_bytes(w: Welcome) -> [u8; 64] {
    let mut b = [0; 64];
    b[..4].copy_from_slice(&IPC_MAGIC);
    b[4..8].copy_from_slice(&IPC_VERSION.to_le_bytes());
    b[8..12].copy_from_slice(&w.node.to_le_bytes());
    b[12..16].copy_from_slice(&(SLOTS as u32).to_le_bytes());
    b[16..24].copy_from_slice(&w.epoch.to_le_bytes());
    b[24..56].copy_from_slice(&w.digest);
    b[56..64].copy_from_slice(&w.client.to_le_bytes());
    b
}

pub(super) fn drain_cmsg_fds(msg: &libc::msghdr) -> Vec<OwnedFd> {
    let mut fds = Vec::new();
    // SAFETY: `msg` was populated by recvmsg with an aligned ancillary buffer.
    let mut c = unsafe { libc::CMSG_FIRSTHDR(msg) };
    while !c.is_null() {
        // SAFETY: `c` is a valid aligned cmsghdr inside `msg.msg_control`.
        unsafe {
            let hdr_len = libc::CMSG_LEN(0) as usize;
            if (*c).cmsg_level == libc::SOL_SOCKET
                && (*c).cmsg_type == libc::SCM_RIGHTS
                && ((*c).cmsg_len as usize) >= hdr_len
            {
                let data_len = (*c).cmsg_len as usize - hdr_len;
                let count = data_len / size_of::<RawFd>();
                let data_ptr = libc::CMSG_DATA(c);
                for idx in 0..count {
                    let raw =
                        std::ptr::read_unaligned(data_ptr.add(idx * size_of::<RawFd>()).cast());
                    if raw >= 0 {
                        let fd = OwnedFd::from_raw_fd(raw);
                        let _ = libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
                        fds.push(fd);
                    }
                }
            }
            c = libc::CMSG_NXTHDR(msg, c);
        }
    }
    fds
}

pub(super) fn send_bytes_with_fd(socket: &UnixStream, bytes: &[u8], fd: RawFd) -> Result<()> {
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    let mut control = [0usize; 8];
    // SAFETY: zero is the documented initialization for msghdr.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    // SAFETY: CMSG_SPACE is a size calculation for one RawFd.
    msg.msg_controllen = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) } as _;
    let n = loop {
        // SAFETY: aligned control buffer has sufficient CMSG_SPACE; all pointers
        // remain live until sendmsg returns, and FD is borrowed only.
        let rc = unsafe {
            let c = libc::CMSG_FIRSTHDR(&msg);
            (*c).cmsg_level = libc::SOL_SOCKET;
            (*c).cmsg_type = libc::SCM_RIGHTS;
            (*c).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as _;
            std::ptr::write_unaligned(libc::CMSG_DATA(c).cast::<RawFd>(), fd);
            libc::sendmsg(socket.as_raw_fd(), &msg, 0)
        };
        if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        break rc;
    };
    if n < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if (n as usize) < bytes.len() {
        let mut s = socket;
        s.write_all(&bytes[n as usize..])?;
    }
    Ok(())
}

pub(super) fn send_bytes_with_three_fds(
    socket: &UnixStream,
    bytes: &[u8],
    fds: [RawFd; 3],
) -> Result<()> {
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    let mut control = [0usize; 8];
    // SAFETY: zero is the documented initialization for msghdr.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    // SAFETY: CMSG_SPACE computes size for three RawFds.
    msg.msg_controllen = unsafe { libc::CMSG_SPACE(size_of::<[RawFd; 3]>() as u32) } as _;
    let n = loop {
        // SAFETY: aligned control buffer has sufficient CMSG_SPACE; pointers remain live.
        let rc = unsafe {
            let c = libc::CMSG_FIRSTHDR(&msg);
            (*c).cmsg_level = libc::SOL_SOCKET;
            (*c).cmsg_type = libc::SCM_RIGHTS;
            (*c).cmsg_len = libc::CMSG_LEN(size_of::<[RawFd; 3]>() as u32) as _;
            std::ptr::write_unaligned(libc::CMSG_DATA(c).cast::<[RawFd; 3]>(), fds);
            libc::sendmsg(socket.as_raw_fd(), &msg, 0)
        };
        if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        break rc;
    };
    if n < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if (n as usize) < bytes.len() {
        let mut s = socket;
        s.write_all(&bytes[n as usize..])?;
    }
    Ok(())
}

pub(super) fn receive_welcome_fds(
    socket: &UnixStream,
) -> Result<(OwnedFd, OwnedFd, OwnedFd, Welcome)> {
    let mut b = [0u8; 64];
    let mut iov = libc::iovec {
        iov_base: b.as_mut_ptr().cast(),
        iov_len: b.len(),
    };
    let mut control = [0usize; 16];
    // SAFETY: zero is valid initial msghdr state.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = size_of_val(&control) as _;
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_WAITALL | libc::MSG_CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_WAITALL;
    let n = loop {
        // SAFETY: writable buffers have the specified lengths and remain alive.
        let rc = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut msg, flags) };
        if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        break rc;
    };
    if n < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut fds = drain_cmsg_fds(&msg);
    if msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
        return Err(Error::Protocol("truncated IPC handshake"));
    }
    if fds.len() != 3 {
        return Err(Error::Protocol("missing arena FDs"));
    }
    let client_wake_fd = fds.pop().unwrap();
    let wake_fd = fds.pop().unwrap();
    let fd = fds.pop().unwrap();
    if (n as usize) < b.len() {
        let mut s = socket;
        s.read_exact(&mut b[n as usize..])?;
    }
    if b[..4] != IPC_MAGIC
        || b[4..8] != IPC_VERSION.to_le_bytes()
        || b[12..16] != (SLOTS as u32).to_le_bytes()
    {
        return Err(Error::Protocol("IPC version/layout"));
    }
    let w = Welcome {
        node: u32::from_le_bytes(b[8..12].try_into().unwrap()),
        epoch: u64::from_le_bytes(b[16..24].try_into().unwrap()),
        digest: b[24..56].try_into().unwrap(),
        client: u64::from_le_bytes(b[56..64].try_into().unwrap()),
    };
    Ok((fd, wake_fd, client_wake_fd, w))
}
