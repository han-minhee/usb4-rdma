use super::*;
use crate::rdma::AccessFlags;
use std::{
    cell::{Cell, UnsafeCell},
    fs::File,
    marker::PhantomData,
    mem::size_of,
    os::fd::{AsRawFd, OwnedFd},
    ptr::NonNull,
    sync::atomic::{AtomicU32, AtomicU64},
};

mod client;
mod fd_pass;
mod server;
#[cfg(test)]
mod tests;

pub use client::Client;
pub(crate) use fd_pass::wait_fd_poll;
pub use server::Server;
pub use server::ServerClient;

const IPC_MAGIC: [u8; 4] = *b"U4IP";

const IPC_VERSION: u32 = 2;

const CTRL_REG_MR: u32 = 1;

const CTRL_DEREG_MR: u32 = 2;

const CTRL_REG_DMABUF_MR: u32 = 3;

const CTRL_MSG_BYTES: usize = 24;

/// Cache-aligned IPC wakeup header: `doorbell` notifies `READY -> CONSUMED` client updates;
/// `posted_mask` bit `i` announces a newly `POSTED` slot `i` without a 64-slot scan.
#[repr(C, align(64))]
struct ArenaHeader {
    doorbell: AtomicU64,
    posted_mask: AtomicU64,
    daemon_sleeping: AtomicU32,
    client_waiting: AtomicU32,
    _pad: [u8; 40],
}

const _: () = assert!(size_of::<ArenaHeader>() == 64);

#[repr(C, align(64))]
struct Slot {
    state: AtomicU32,
    padding: [u8; 60],
    desc: UnsafeCell<Descriptor>,
    desc_pad: [u8; 24],
    data: UnsafeCell<[u8; WINDOW]>,
}

#[repr(C)]
struct Arena {
    header: ArenaHeader,
    slots: [Slot; SLOTS],
}

const MAP_BYTES: usize = size_of::<Arena>();

struct Mapping {
    ptr: NonNull<Arena>,
    _fd: OwnedFd,
    _single_owner: PhantomData<Cell<()>>,
}

// SAFETY: a mapping is moved between threads, never shared concurrently; each
// process has one serialized endpoint and state transitions transfer slot ownership.
unsafe impl Send for Mapping {}

impl Mapping {
    fn new() -> Result<Self> {
        let fd = usb4_stream_hal::os::create_shared_mem_fd(c"u4rd-ipc-v2", MAP_BYTES)?;
        Self::map(fd)
    }

    fn map(fd: OwnedFd) -> Result<Self> {
        let file = File::from(fd);
        let file_len = file.metadata()?.len();
        #[cfg(target_os = "macos")]
        let valid_len = {
            // Darwin `shm_open` rounds `ftruncate` sizes up to the 16 KiB VM page boundary.
            // SAFETY: sysconf queries a constant process property with no pointers.
            let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64;
            let expected = MAP_BYTES as u64;
            let rounded = expected.div_ceil(page) * page;
            file_len == expected || file_len == rounded
        };
        #[cfg(not(target_os = "macos"))]
        let valid_len = file_len == MAP_BYTES as u64;
        if !valid_len {
            return Err(Error::Protocol("arena size"));
        }
        let fd = OwnedFd::from(file);
        // SAFETY: FD length was checked; mapping is shared, read/write, and owned until Drop.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                MAP_BYTES,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error().into());
        }
        #[cfg(target_os = "linux")]
        if MAP_BYTES >= 2 * 1024 * 1024 {
            // SAFETY: `p` is a valid shared mmap of `MAP_BYTES` bytes; MADV_HUGEPAGE is advisory.
            unsafe {
                let _ = libc::madvise(p, MAP_BYTES, libc::MADV_HUGEPAGE);
            }
        }
        let ptr = NonNull::new(p.cast::<Arena>()).ok_or(Error::Exhausted)?;
        Ok(Self {
            ptr,
            _fd: fd,
            _single_owner: PhantomData,
        })
    }

    fn doorbell(&self) -> &AtomicU64 {
        // SAFETY: mmap is page-aligned and starts with a zero-initialized cache-aligned ArenaHeader.
        unsafe { &(*self.ptr.as_ptr()).header.doorbell }
    }

    fn posted_mask(&self) -> &AtomicU64 {
        // SAFETY: mmap is page-aligned and ArenaHeader begins with zero-initialized atomic fields.
        unsafe { &(*self.ptr.as_ptr()).header.posted_mask }
    }

    fn daemon_sleeping(&self) -> &AtomicU32 {
        // SAFETY: mmap is page-aligned and ArenaHeader begins with zero-initialized atomic fields.
        unsafe { &(*self.ptr.as_ptr()).header.daemon_sleeping }
    }

    fn client_waiting(&self) -> &AtomicU32 {
        // SAFETY: mmap is page-aligned and ArenaHeader begins with zero-initialized atomic fields.
        unsafe { &(*self.ptr.as_ptr()).header.client_waiting }
    }

    fn slot(&self, i: usize) -> Result<&Slot> {
        if i >= SLOTS {
            return Err(Error::Stale);
        }
        // SAFETY: mmap is page-aligned and contains SLOTS zero-initialized valid
        // Slot representations. Atomic state is zero/FREE on creation.
        Ok(unsafe { &(*self.ptr.as_ptr()).slots[i] })
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: this exact mapping is owned and no reference escapes the endpoint.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), MAP_BYTES);
        }
    }
}

fn descriptor(slot: &Slot) -> Descriptor {
    // SAFETY: caller holds the ownership state for descriptor reads; its peer
    // cannot write again until a release transition transfers ownership back.
    unsafe { *slot.desc.get() }
}

fn write_descriptor(slot: &Slot, d: Descriptor) {
    // SAFETY: caller owns the slot in WRITING/BUSY/CONSUMED state exclusively.
    unsafe {
        *slot.desc.get() = d;
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub enum ControlEvent {
    None,
    Disconnected,
    RegMr {
        fd: OwnedFd,
        len: usize,
        access: AccessFlags,
    },
    RegDmabufMr {
        fd: OwnedFd,
        len: usize,
        access: AccessFlags,
    },
    DeregMr {
        mr_id: u64,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct ControlReply {
    pub status: i32,
    pub mr_id: u64,
    pub rkey: u64,
}

impl ControlReply {
    fn encode(self) -> [u8; CTRL_MSG_BYTES] {
        let mut b = [0u8; CTRL_MSG_BYTES];
        b[0..4].copy_from_slice(&self.status.to_le_bytes());
        b[8..16].copy_from_slice(&self.mr_id.to_le_bytes());
        b[16..24].copy_from_slice(&self.rkey.to_le_bytes());
        b
    }

    fn decode(b: &[u8; CTRL_MSG_BYTES]) -> Self {
        Self {
            status: i32::from_le_bytes(b[0..4].try_into().unwrap()),
            mr_id: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            rkey: u64::from_le_bytes(b[16..24].try_into().unwrap()),
        }
    }
}
