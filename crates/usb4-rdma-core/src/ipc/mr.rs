//! Cross-process shared memory regions backed by sealed `memfd` or `dma-buf` files.

use crate::{Error, Result};
use std::{
    fs::File,
    os::fd::{AsRawFd, OwnedFd, RawFd},
    ptr::NonNull,
    sync::Arc,
};
use usb4_stream_hal::memory::TxBufferRef;

const DMA_BUF_SYNC_READ: u64 = 1 << 0;
const DMA_BUF_SYNC_WRITE: u64 = 1 << 1;
const DMA_BUF_SYNC_START: u64 = 0 << 2;
const DMA_BUF_SYNC_END: u64 = 1 << 2;

#[cfg(target_os = "linux")]
const DMA_BUF_IOCTL_SYNC: libc::Ioctl = 0x4008_6200u32 as libc::Ioctl;

#[cfg(target_os = "linux")]
#[repr(C)]
struct DmaBufSync {
    flags: u64,
}

fn ioctl_dmabuf_sync(fd: RawFd, flags: u64) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let mut arg = DmaBufSync { flags };
        loop {
            // SAFETY: `fd` is an open owned descriptor and `arg` matches Linux `struct dma_buf_sync`.
            let rc = unsafe { libc::ioctl(fd, DMA_BUF_IOCTL_SYNC, &mut arg) };
            if rc == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.kind() != std::io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (fd, flags);
        Err(std::io::Error::from_raw_os_error(libc::ENOTTY))
    }
}

struct SharedMapping {
    ptr: NonNull<u8>,
    mapped_len: usize,
    fd: OwnedFd,
}

// SAFETY: `SharedMapping` holds only the mmap lifetime and FD without safe byte access methods;
// callers synchronize concurrent reads/writes according to the RDMA memory ordering contract.
unsafe impl Send for SharedMapping {}
// SAFETY: `SharedMapping` only retains the mapping until all `Arc` leases drop, then unmaps once.
unsafe impl Sync for SharedMapping {}

impl Drop for SharedMapping {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.mapped_len` came from a single successful `mmap`.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), self.mapped_len);
        }
    }
}

/// Page-aligned shared memory mapping suitable for daemon-served one-sided RDMA.
pub struct SharedRegion {
    mapping: Arc<SharedMapping>,
    len: usize,
    writable: bool,
    dmabuf_sync: bool,
}

// SAFETY: SharedRegion owns its mmap range and FD; callers synchronize concurrent
// remote/local byte accesses per the RDMA memory ordering contract. It is intentionally
// `!Sync` so safe Rust cannot race unsynchronized `read_range`/`write_range` calls.
unsafe impl Send for SharedRegion {}

fn page_size() -> Result<usize> {
    // SAFETY: sysconf queries a constant process property with no pointers.
    let p = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if p <= 0 {
        return Err(Error::Protocol("invalid page size"));
    }
    Ok(p as usize)
}

fn align_up(len: usize, page: usize) -> Result<usize> {
    let min_len = len.max(1);
    let rem = min_len % page;
    if rem == 0 {
        Ok(min_len)
    } else {
        min_len.checked_add(page - rem).ok_or(Error::Exhausted)
    }
}

impl SharedRegion {
    /// Allocate a new page-aligned shared memory region of at least `len` usable bytes.
    pub fn allocate(len: usize) -> Result<Self> {
        let page = page_size()?;
        let mapped_len = align_up(len, page)?;
        let fd = usb4_stream_hal::os::create_shared_mem_fd(c"u4rd-mr", mapped_len)?;
        Self::map_fd(fd, len, true)
    }

    /// Map an existing shared-memory file descriptor with explicit byte length and writability.
    pub fn map_fd(fd: OwnedFd, len: usize, writable: bool) -> Result<Self> {
        Self::map_fd_inner(fd, len, writable, false)
    }

    /// Map a Linux `dma-buf` file descriptor (or fallback `memfd`) with explicit CPU sync bracketing.
    pub fn map_dmabuf(fd: OwnedFd, len: usize, writable: bool) -> Result<Self> {
        Self::map_fd_inner(fd, len, writable, true)
    }

    fn map_fd_inner(fd: OwnedFd, len: usize, writable: bool, probe_dmabuf: bool) -> Result<Self> {
        let file = File::from(fd);
        let mut file_len = file.metadata()?.len();
        if file_len == 0 && probe_dmabuf {
            // SAFETY: `file` is a valid open descriptor; query size via SEEK_END when st_size == 0.
            let orig = unsafe { libc::lseek(file.as_raw_fd(), 0, libc::SEEK_CUR) };
            // SAFETY: `file` is a valid open descriptor.
            let seek_end = unsafe { libc::lseek(file.as_raw_fd(), 0, libc::SEEK_END) };
            if seek_end > 0 {
                file_len = seek_end as u64;
            }
            if orig >= 0 {
                // SAFETY: restore seek position on the descriptor.
                let _ = unsafe { libc::lseek(file.as_raw_fd(), orig, libc::SEEK_SET) };
            }
        }
        let mapped_len = usize::try_from(file_len).map_err(|_| Error::Exhausted)?;
        if mapped_len == 0 || len > mapped_len {
            return Err(Error::Protocol("MR backing size smaller than length"));
        }
        #[cfg(target_os = "linux")]
        if !probe_dmabuf {
            // Require F_SEAL_SHRINK on memfd-backed MRs so a local client cannot
            // ftruncate() the backing store and SIGBUS the daemon during mmap access.
            // SAFETY: `file` is a valid open descriptor and F_GET_SEALS takes no pointer.
            let seals = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GET_SEALS) };
            if seals < 0 || (seals & libc::F_SEAL_SHRINK) == 0 {
                return Err(Error::Protocol(
                    "MR backing fd must be sealed with F_SEAL_SHRINK",
                ));
            }
        }
        let fd = OwnedFd::from(file);
        let dmabuf_sync = if probe_dmabuf {
            match ioctl_dmabuf_sync(fd.as_raw_fd(), DMA_BUF_SYNC_START | DMA_BUF_SYNC_READ) {
                Ok(()) => {
                    let _ = ioctl_dmabuf_sync(fd.as_raw_fd(), DMA_BUF_SYNC_END | DMA_BUF_SYNC_READ);
                    true
                }
                Err(err) if err.raw_os_error() == Some(libc::ENOTTY) => false,
                Err(err) => return Err(err.into()),
            }
        } else {
            false
        };
        let prot = if writable {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        // SAFETY: fd length was checked; mapping is owned exclusively until Drop.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                mapped_len,
                prot,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error().into());
        }
        #[cfg(target_os = "linux")]
        if mapped_len >= 2 * 1024 * 1024 {
            // SAFETY: `p` is a valid mmap region of `mapped_len` bytes; MADV_HUGEPAGE is advisory.
            unsafe {
                let _ = libc::madvise(p, mapped_len, libc::MADV_HUGEPAGE);
            }
        }
        let ptr = NonNull::new(p.cast::<u8>()).ok_or(Error::Exhausted)?;
        Ok(Self {
            mapping: Arc::new(SharedMapping {
                ptr,
                mapped_len,
                fd,
            }),
            len,
            writable,
            dmabuf_sync,
        })
    }

    pub fn is_dmabuf_synced(&self) -> bool {
        self.dmabuf_sync
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn mapped_len(&self) -> usize {
        self.mapping.mapped_len
    }

    pub fn writable(&self) -> bool {
        self.writable
    }

    pub fn raw_fd(&self) -> std::os::fd::RawFd {
        self.mapping.fd.as_raw_fd()
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.mapping.ptr.as_ptr()
    }

    pub fn as_mut_ptr(&self) -> Option<*mut u8> {
        self.writable.then_some(self.mapping.ptr.as_ptr())
    }

    /// Borrow a subrange for scatter-gather zero-copy TX when backed by non-`dmabuf_sync` storage.
    pub fn tx_buffer_ref(&self, offset: usize, len: usize) -> Result<Option<TxBufferRef>> {
        let end = offset.checked_add(len).ok_or(Error::AccessViolation)?;
        if end > self.len {
            return Err(Error::AccessViolation);
        }
        if self.dmabuf_sync || len == 0 {
            return Ok(None);
        }
        // SAFETY: `offset..end` is verified inside `self.len <= self.mapping.mapped_len`, and
        // `self.mapping` keeps the mapping live until the transport drops `TxBufferRef`.
        let buf = unsafe {
            TxBufferRef::from_raw_parts(
                self.mapping.clone(),
                self.mapping.ptr.as_ptr().add(offset),
                len,
            )
        };
        Ok(Some(buf))
    }

    /// Start explicit `DMA_BUF_IOCTL_SYNC` read bracketing when backed by a synced dma-buf.
    pub fn sync_read_start(&self) -> Result<()> {
        if self.dmabuf_sync {
            ioctl_dmabuf_sync(
                self.mapping.fd.as_raw_fd(),
                DMA_BUF_SYNC_START | DMA_BUF_SYNC_READ,
            )?;
        }
        Ok(())
    }

    /// End explicit `DMA_BUF_IOCTL_SYNC` read bracketing when backed by a synced dma-buf.
    pub fn sync_read_end(&self) -> Result<()> {
        if self.dmabuf_sync {
            ioctl_dmabuf_sync(
                self.mapping.fd.as_raw_fd(),
                DMA_BUF_SYNC_END | DMA_BUF_SYNC_READ,
            )?;
        }
        Ok(())
    }

    /// Start explicit `DMA_BUF_IOCTL_SYNC` write bracketing when backed by a synced dma-buf.
    pub fn sync_write_start(&self) -> Result<()> {
        if self.dmabuf_sync {
            ioctl_dmabuf_sync(
                self.mapping.fd.as_raw_fd(),
                DMA_BUF_SYNC_START | DMA_BUF_SYNC_WRITE,
            )?;
        }
        Ok(())
    }

    /// End explicit `DMA_BUF_IOCTL_SYNC` write bracketing when backed by a synced dma-buf.
    pub fn sync_write_end(&self) -> Result<()> {
        if self.dmabuf_sync {
            ioctl_dmabuf_sync(
                self.mapping.fd.as_raw_fd(),
                DMA_BUF_SYNC_END | DMA_BUF_SYNC_WRITE,
            )?;
        }
        Ok(())
    }

    /// Bounds-checked copy out of the shared mapping.
    pub fn read_range(&self, offset: usize, out: &mut [u8]) -> Result<()> {
        let end = offset
            .checked_add(out.len())
            .ok_or(Error::AccessViolation)?;
        if end > self.len {
            return Err(Error::AccessViolation);
        }
        if out.is_empty() {
            return Ok(());
        }
        self.sync_read_start()?;
        // SAFETY: `offset..end` is verified within `self.len <= self.mapped_len`;
        // `ptr::copy` is safe even if a caller passes a slice derived from `as_mut_ptr`.
        unsafe {
            std::ptr::copy(
                self.mapping.ptr.as_ptr().add(offset),
                out.as_mut_ptr(),
                out.len(),
            );
        }
        self.sync_read_end()?;
        Ok(())
    }

    /// Bounds-checked and permission-checked copy into the shared mapping.
    pub fn write_range(&self, offset: usize, data: &[u8]) -> Result<()> {
        if !self.writable {
            return Err(Error::AccessViolation);
        }
        let end = offset
            .checked_add(data.len())
            .ok_or(Error::AccessViolation)?;
        if end > self.len {
            return Err(Error::AccessViolation);
        }
        if data.is_empty() {
            return Ok(());
        }
        self.sync_write_start()?;
        // SAFETY: `self.writable` guarantees `PROT_WRITE`, `offset..end` is within
        // `self.len <= self.mapped_len`; `ptr::copy` tolerates overlap safely.
        unsafe {
            std::ptr::copy(
                data.as_ptr(),
                self.mapping.ptr.as_ptr().add(offset),
                data.len(),
            );
        }
        self.sync_write_end()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocate_read_write_and_bounds() {
        let r = SharedRegion::allocate(5000).unwrap();
        assert_eq!(r.len(), 5000);
        assert!(r.mapped_len() >= 5000);
        r.write_range(128, b"hello-rdma").unwrap();
        let mut out = [0u8; 10];
        r.read_range(128, &mut out).unwrap();
        assert_eq!(&out, b"hello-rdma");
        assert!(matches!(
            r.write_range(4995, b"123456"),
            Err(Error::AccessViolation)
        ));
    }
}
