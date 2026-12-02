use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    ptr::NonNull,
};
use usb4_proto::{Error, Result};

/// Page-aligned host allocation owned until `Drop`.
pub struct AlignedRegion {
    ptr: NonNull<u8>,
    layout: Layout,
}

// SAFETY: `AlignedRegion` uniquely owns its heap allocation until `Drop` and exposes
// mutable access only through `&mut self`.
unsafe impl Send for AlignedRegion {}

pub fn page_size() -> Result<usize> {
    #[cfg(unix)]
    {
        // SAFETY: sysconf takes no pointers and only queries this process's platform.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page <= 0 {
            return Err(Error::Protocol("page size"));
        }
        Ok(page as usize)
    }
    #[cfg(windows)]
    {
        #[repr(C)]
        struct SystemInfo {
            oem_id: u32,
            dw_page_size: u32,
            lp_min_app_addr: *mut std::ffi::c_void,
            lp_max_app_addr: *mut std::ffi::c_void,
            dw_active_processor_mask: usize,
            dw_number_of_processors: u32,
            dw_processor_type: u32,
            dw_allocation_granularity: u32,
            w_processor_level: u16,
            w_processor_revision: u16,
        }

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetSystemInfo(lp_system_info: *mut SystemInfo);
        }

        let mut info = std::mem::MaybeUninit::<SystemInfo>::zeroed();
        // SAFETY: `info` points to properly aligned, writable `SystemInfo` stack storage.
        unsafe { GetSystemInfo(info.as_mut_ptr()) };
        // SAFETY: `GetSystemInfo` initializes all fields of `SystemInfo`.
        let page = unsafe { info.assume_init().dw_page_size } as usize;
        if page == 0 {
            return Err(Error::Protocol("page size"));
        }
        Ok(page)
    }
}

impl AlignedRegion {
    pub fn new(length: usize) -> Result<Self> {
        if length == 0 {
            return Err(Error::Protocol("zero allocation"));
        }
        let page = page_size()?;
        let layout = Layout::from_size_align(length, page).map_err(|_| Error::Exhausted)?;
        // SAFETY: layout is nonzero and validated; ownership is retained until Drop.
        let ptr = NonNull::new(unsafe { alloc_zeroed(layout) }).ok_or(Error::Exhausted)?;
        Ok(Self { ptr, layout })
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: allocation is initialized, uniquely borrowed, and lives with self.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.layout.size()) }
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
}
