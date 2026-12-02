//! Shared memory backed by Linux memfd, macOS unlinked files, or Windows file mappings.

#[cfg(unix)]
mod imp {
    use crate::{Error, Result};
    use std::{
        fs::File,
        os::fd::{AsRawFd, OwnedFd},
        ptr::NonNull,
    };

    /// Page-aligned shared memory mapping suitable for daemon-served one-sided RDMA.
    pub struct SharedRegion {
        ptr: NonNull<u8>,
        mapped_len: usize,
        len: usize,
        writable: bool,
        fd: OwnedFd,
    }

    // SAFETY: SharedRegion owns its mmap range and FD; callers synchronize concurrent
    // remote/local byte accesses per the RDMA memory ordering contract.
    unsafe impl Send for SharedRegion {}
    // SAFETY: Read/write helpers perform bounds-checked raw pointer operations without
    // exposing aliasing `&mut [u8]` references across threads or processes.
    unsafe impl Sync for SharedRegion {}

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

            #[cfg(target_os = "linux")]
            let fd = {
                use std::os::fd::FromRawFd;
                // SAFETY: static NUL-terminated C string; returned FD is newly owned.
                let raw = unsafe {
                    libc::memfd_create(
                        c"u4rd-mr".as_ptr(),
                        libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
                    )
                };
                if raw < 0 {
                    return Err(std::io::Error::last_os_error().into());
                }
                // SAFETY: raw is a valid newly created FD with no other Rust owner.
                unsafe { OwnedFd::from_raw_fd(raw) }
            };

            #[cfg(target_os = "macos")]
            let fd = super::create_anonymous_shm_fd("u4rd-mr")?;

            // SAFETY: fd is live and mapped_len fits in off_t on 64-bit targets.
            if unsafe { libc::ftruncate(fd.as_raw_fd(), mapped_len as libc::off_t) } != 0 {
                return Err(std::io::Error::last_os_error().into());
            }

            #[cfg(target_os = "linux")]
            // SAFETY: prevent peer resizing/truncation while keeping shared writes enabled.
            if unsafe {
                libc::fcntl(
                    fd.as_raw_fd(),
                    libc::F_ADD_SEALS,
                    libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL,
                )
            } < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }

            Self::map_fd(fd, len, true)
        }

        /// Map an existing shared-memory file descriptor with explicit byte length and writability.
        pub fn map_fd(fd: OwnedFd, len: usize, writable: bool) -> Result<Self> {
            let file = File::from(fd);
            let file_len = file.metadata()?.len();
            let mapped_len = usize::try_from(file_len).map_err(|_| Error::Exhausted)?;
            if mapped_len == 0 || len > mapped_len {
                return Err(Error::Protocol("MR backing size smaller than length"));
            }
            let fd = OwnedFd::from(file);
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
            let ptr = NonNull::new(p.cast::<u8>()).ok_or(Error::Exhausted)?;
            Ok(Self {
                ptr,
                mapped_len,
                len,
                writable,
                fd,
            })
        }

        pub fn len(&self) -> usize {
            self.len
        }

        pub fn is_empty(&self) -> bool {
            self.len == 0
        }

        pub fn mapped_len(&self) -> usize {
            self.mapped_len
        }

        pub fn writable(&self) -> bool {
            self.writable
        }

        pub fn raw_fd(&self) -> std::os::fd::RawFd {
            self.fd.as_raw_fd()
        }

        pub fn as_ptr(&self) -> *const u8 {
            self.ptr.as_ptr()
        }

        pub fn as_mut_ptr(&self) -> Option<*mut u8> {
            self.writable.then_some(self.ptr.as_ptr())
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
            // SAFETY: `offset..end` is verified within `self.len <= self.mapped_len`
            // and `out` is a distinct Rust buffer not aliasing the shared mapping.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.ptr.as_ptr().add(offset),
                    out.as_mut_ptr(),
                    out.len(),
                );
            }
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
            // SAFETY: `self.writable` guarantees `PROT_WRITE`, `offset..end` is within
            // `self.len <= self.mapped_len`, and `data` does not overlap this mapping.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    data.as_ptr(),
                    self.ptr.as_ptr().add(offset),
                    data.len(),
                );
            }
            Ok(())
        }
    }

    impl Drop for SharedRegion {
        fn drop(&mut self) {
            // SAFETY: `self.ptr` and `self.mapped_len` came from a single successful `mmap`.
            unsafe {
                libc::munmap(self.ptr.as_ptr().cast(), self.mapped_len);
            }
        }
    }
}

#[cfg(windows)]
mod imp {
    use crate::{Error, Result};
    use libc::c_void;
    use std::{
        ptr::NonNull,
        sync::atomic::{AtomicU64, Ordering},
    };

    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;
    const PAGE_READWRITE: u32 = 0x04;
    const FILE_MAP_ALL_ACCESS: u32 = 0x000F_001F;
    const FILE_MAP_READ: u32 = 0x0004;
    const FILE_MAP_WRITE: u32 = 0x0002;
    const ERROR_ALREADY_EXISTS: u32 = 183;

    static NEXT_MR_SEQ: AtomicU64 = AtomicU64::new(1);

    #[repr(C)]
    struct SystemInfo {
        oem_id: u32,
        dw_page_size: u32,
        lp_min_app_addr: *mut c_void,
        lp_max_app_addr: *mut c_void,
        dw_active_processor_mask: usize,
        dw_number_of_processors: u32,
        dw_processor_type: u32,
        dw_allocation_granularity: u32,
        w_processor_level: u16,
        w_processor_revision: u16,
    }

    #[repr(C)]
    struct MemoryBasicInformation {
        base_address: *mut c_void,
        allocation_base: *mut c_void,
        allocation_protect: u32,
        partition_id: u16,
        region_size: usize,
        state: u32,
        protect: u32,
        mem_type: u32,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetSystemInfo(lp_system_info: *mut SystemInfo);
        fn CreateFileMappingW(
            h_file: *mut c_void,
            lp_file_mapping_attributes: *mut c_void,
            fl_protect: u32,
            dw_maximum_size_high: u32,
            dw_maximum_size_low: u32,
            lp_name: *const u16,
        ) -> *mut c_void;
        fn OpenFileMappingW(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            lp_name: *const u16,
        ) -> *mut c_void;
        fn MapViewOfFile(
            h_file_mapping_object: *mut c_void,
            dw_desired_access: u32,
            dw_file_offset_high: u32,
            dw_file_offset_low: u32,
            dw_number_of_bytes_to_map: usize,
        ) -> *mut c_void;
        fn UnmapViewOfFile(lp_base_address: *const c_void) -> i32;
        fn VirtualQuery(
            lp_address: *const c_void,
            lp_buffer: *mut MemoryBasicInformation,
            dw_length: usize,
        ) -> usize;
        fn GetLastError() -> u32;
        fn CloseHandle(h_object: *mut c_void) -> i32;
    }

    fn page_size() -> Result<usize> {
        let mut info = std::mem::MaybeUninit::<SystemInfo>::zeroed();
        // SAFETY: `info` points to valid stack `SystemInfo` storage.
        unsafe { GetSystemInfo(info.as_mut_ptr()) };
        // SAFETY: `GetSystemInfo` initializes all fields.
        let page = unsafe { info.assume_init().dw_page_size } as usize;
        if page == 0 {
            return Err(Error::Protocol("invalid page size"));
        }
        Ok(page)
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

    fn name_bytes_to_wide(name: &[u8; 64]) -> Result<Vec<u16>> {
        let end = name.iter().position(|&b| b == 0).unwrap_or(name.len());
        let s = std::str::from_utf8(&name[..end])
            .map_err(|_| Error::Protocol("invalid mapping name"))?;
        if s.is_empty() {
            return Err(Error::Protocol("empty mapping name"));
        }
        Ok(s.encode_utf16().chain(std::iter::once(0)).collect())
    }

    pub struct SharedRegion {
        ptr: NonNull<u8>,
        mapped_len: usize,
        len: usize,
        writable: bool,
        handle: NonNull<c_void>,
        name: [u8; 64],
    }

    // SAFETY: `SharedRegion` owns its Win32 section handle and view pointer until `Drop`.
    unsafe impl Send for SharedRegion {}
    // SAFETY: `read_range`/`write_range` perform bounds-checked raw pointer copies without
    // exposing aliasing `&mut [u8]` references across threads or processes.
    unsafe impl Sync for SharedRegion {}

    impl SharedRegion {
        pub fn allocate(len: usize) -> Result<Self> {
            let page = page_size()?;
            let mapped_len = align_up(len, page)?;
            let seq = NEXT_MR_SEQ.fetch_add(1, Ordering::Relaxed);
            let rand = crate::os_random::random_u64()?;
            let name_str = format!("Local\\u4rd-mr-{}-{seq}-{rand:016x}", std::process::id());
            let mut name = [0u8; 64];
            if name_str.len() >= name.len() {
                return Err(Error::Exhausted);
            }
            name[..name_str.len()].copy_from_slice(name_str.as_bytes());
            let wide = name_bytes_to_wide(&name)?;
            let high = ((mapped_len as u64) >> 32) as u32;
            let low = (mapped_len as u64 & 0xFFFF_FFFF) as u32;
            // SAFETY: `wide` is NUL-terminated UTF-16 and `INVALID_HANDLE_VALUE` backs by pagefile.
            let raw_handle = unsafe {
                CreateFileMappingW(
                    INVALID_HANDLE_VALUE,
                    std::ptr::null_mut(),
                    PAGE_READWRITE,
                    high,
                    low,
                    wide.as_ptr(),
                )
            };
            let Some(handle) = NonNull::new(raw_handle) else {
                return Err(std::io::Error::last_os_error().into());
            };
            // SAFETY: `GetLastError` reads the calling thread's Win32 error slot.
            if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
                // SAFETY: `handle` is a newly returned handle we must release before failing.
                unsafe { CloseHandle(handle.as_ptr()) };
                return Err(Error::Protocol("mapping name collision"));
            }
            // SAFETY: `handle` is a live pagefile section of size `mapped_len`.
            let view =
                unsafe { MapViewOfFile(handle.as_ptr(), FILE_MAP_ALL_ACCESS, 0, 0, mapped_len) };
            let Some(ptr) = NonNull::new(view.cast::<u8>()) else {
                let err = std::io::Error::last_os_error();
                // SAFETY: closing `handle` on map failure.
                unsafe { CloseHandle(handle.as_ptr()) };
                return Err(err.into());
            };
            Ok(Self {
                ptr,
                mapped_len,
                len,
                writable: true,
                handle,
                name,
            })
        }

        pub fn open_backing(name: &[u8; 64], len: usize, writable: bool) -> Result<Self> {
            let wide = name_bytes_to_wide(name)?;
            let access = if writable {
                FILE_MAP_READ | FILE_MAP_WRITE
            } else {
                FILE_MAP_READ
            };
            // SAFETY: `wide` is NUL-terminated UTF-16 for `OpenFileMappingW`.
            let raw_handle = unsafe { OpenFileMappingW(access, 0, wide.as_ptr()) };
            let Some(handle) = NonNull::new(raw_handle) else {
                return Err(std::io::Error::last_os_error().into());
            };
            // SAFETY: `handle` is live; passing 0 maps the full section.
            let view = unsafe { MapViewOfFile(handle.as_ptr(), access, 0, 0, 0) };
            let Some(ptr) = NonNull::new(view.cast::<u8>()) else {
                let err = std::io::Error::last_os_error();
                // SAFETY: closing `handle` on map failure.
                unsafe { CloseHandle(handle.as_ptr()) };
                return Err(err.into());
            };
            let mut mbi = std::mem::MaybeUninit::<MemoryBasicInformation>::zeroed();
            // SAFETY: `ptr` is a live mapped view and `mbi` has size `size_of::<MemoryBasicInformation>()`.
            let queried = unsafe {
                VirtualQuery(
                    ptr.as_ptr().cast(),
                    mbi.as_mut_ptr(),
                    std::mem::size_of::<MemoryBasicInformation>(),
                )
            };
            if queried < std::mem::size_of::<MemoryBasicInformation>() {
                // SAFETY: clean up mapped view and handle on `VirtualQuery` failure.
                unsafe {
                    UnmapViewOfFile(ptr.as_ptr().cast());
                    CloseHandle(handle.as_ptr());
                }
                return Err(std::io::Error::last_os_error().into());
            }
            // SAFETY: `VirtualQuery` succeeded and populated `MemoryBasicInformation`.
            let mapped_len = unsafe { mbi.assume_init().region_size };
            if mapped_len == 0 || len > mapped_len {
                // SAFETY: clean up mapped view and handle on bounds mismatch.
                unsafe {
                    UnmapViewOfFile(ptr.as_ptr().cast());
                    CloseHandle(handle.as_ptr());
                }
                return Err(Error::Protocol("MR backing size smaller than length"));
            }
            Ok(Self {
                ptr,
                mapped_len,
                len,
                writable,
                handle,
                name: *name,
            })
        }

        pub fn backing_name(&self) -> [u8; 64] {
            self.name
        }

        pub fn len(&self) -> usize {
            self.len
        }

        pub fn is_empty(&self) -> bool {
            self.len == 0
        }

        pub fn mapped_len(&self) -> usize {
            self.mapped_len
        }

        pub fn writable(&self) -> bool {
            self.writable
        }

        pub fn as_ptr(&self) -> *const u8 {
            self.ptr.as_ptr()
        }

        pub fn as_mut_ptr(&self) -> Option<*mut u8> {
            self.writable.then_some(self.ptr.as_ptr())
        }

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
            // SAFETY: `offset..end` is within `self.len <= self.mapped_len` and `out` does not alias.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.ptr.as_ptr().add(offset),
                    out.as_mut_ptr(),
                    out.len(),
                );
            }
            Ok(())
        }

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
            // SAFETY: `self.writable` guarantees write permission and bounds were checked.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    data.as_ptr(),
                    self.ptr.as_ptr().add(offset),
                    data.len(),
                );
            }
            Ok(())
        }
    }

    impl Drop for SharedRegion {
        fn drop(&mut self) {
            // SAFETY: `self.ptr` and `self.handle` were created together and remain owned until Drop.
            unsafe {
                UnmapViewOfFile(self.ptr.as_ptr().cast());
                CloseHandle(self.handle.as_ptr());
            }
        }
    }
}

pub use imp::SharedRegion;

#[cfg(target_os = "macos")]
pub(crate) fn create_anonymous_shm_fd(prefix: &str) -> crate::Result<std::os::fd::OwnedFd> {
    use std::os::fd::OwnedFd;
    use std::os::unix::fs::OpenOptionsExt;
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(1);

    let dir = std::env::temp_dir();
    for _ in 0..16 {
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("{prefix}-{}-{seq}.shm", std::process::id()));
        match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)
        {
            Ok(file) => {
                std::fs::remove_file(&path)?;
                return Ok(OwnedFd::from(file));
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(crate::Error::Exhausted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;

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
