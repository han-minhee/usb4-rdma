use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    ptr::NonNull,
    sync::Arc,
};
use usb4_proto::{Error, Result};

/// Read-only reference to externally owned TX bytes kept alive for scatter-gather `writev`.
#[derive(Clone)]
pub struct TxBufferRef {
    ptr: *const u8,
    len: usize,
    _owner: Arc<dyn Send + Sync + 'static>,
}

// SAFETY: `owner` keeps the backing mapping alive for at least as long as `TxBufferRef`;
// callers uphold RDMA send immutability until the backing transport drains the frame.
unsafe impl Send for TxBufferRef {}
// SAFETY: `TxBufferRef` exposes only immutable pointer/length access synchronized by its transport.
unsafe impl Sync for TxBufferRef {}

impl TxBufferRef {
    /// # Safety
    /// `ptr..ptr+len` must stay mapped and readable for as long as `owner` is held alive.
    pub unsafe fn from_raw_parts(
        owner: Arc<dyn Send + Sync + 'static>,
        ptr: *const u8,
        len: usize,
    ) -> Self {
        Self {
            ptr,
            len,
            _owner: owner,
        }
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Page-aligned host allocation owned until `Drop`.
pub struct AlignedRegion {
    ptr: NonNull<u8>,
    layout: Layout,
    length: usize,
}

impl AlignedRegion {
    pub fn new(length: usize) -> Result<Self> {
        if length == 0 {
            return Err(Error::Protocol("zero allocation"));
        }
        // SAFETY: sysconf takes no pointers and only queries this process's platform.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page <= 0 {
            return Err(Error::Protocol("page size"));
        }
        let page = page as usize;
        let rem = length % page;
        let alloc_len = if rem == 0 {
            length
        } else {
            length.checked_add(page - rem).ok_or(Error::Exhausted)?
        };
        let layout = Layout::from_size_align(alloc_len, page).map_err(|_| Error::Exhausted)?;
        // SAFETY: layout is nonzero and page-rounded; ownership is retained until Drop.
        let ptr = NonNull::new(unsafe { alloc_zeroed(layout) }).ok_or(Error::Exhausted)?;
        Ok(Self {
            ptr,
            layout,
            length,
        })
    }

    pub fn len(&self) -> usize {
        self.length
    }

    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    pub fn alloc_len(&self) -> usize {
        self.layout.size()
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: allocation is initialized, uniquely borrowed, and lives with self.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.length) }
    }
}

impl Drop for AlignedRegion {
    fn drop(&mut self) {
        // SAFETY: ptr was allocated once with this exact layout and remains owned.
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) }
    }
}

/// Validates a borrowed subrange without dereferencing or assuming CPU readability.
pub fn contains(base: usize, length: usize, address: usize, size: usize) -> bool {
    address >= base
        && address
            .checked_add(size)
            .zip(base.checked_add(length))
            .is_some_and(|(a, b)| a <= b)
}

/// Memory domain descriptor for future vendor-neutral accelerator / DMA-BUF plugins.
///
/// The baseline `usb4-rdma` fabric operates exclusively on host memory (`Host`).
/// Future accelerator plugins (CUDA, ROCm/HIP, Level Zero, Vulkan DMA-BUF) can
/// integrate through explicit external staging or kernel DMA-BUF hooks without
/// coupling the core fabric to any GPU vendor runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryDomain {
    Host,
    DmaBuf,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unaligned_ranges() {
        assert!(contains(4096, 100, 4097, 3));
        assert!(!contains(4096, 100, usize::MAX, 2));
    }

    #[test]
    fn aligned_region_rounds_allocation_to_page_size() {
        let r = AlignedRegion::new(100).unwrap();
        assert_eq!(r.len(), 100);
        assert!(!r.is_empty());
        assert!(r.alloc_len() >= r.len());
        // SAFETY: querying platform page size via sysconf.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        assert_eq!(r.alloc_len() % page, 0);
        assert!(AlignedRegion::new(0).is_err());
    }
}
