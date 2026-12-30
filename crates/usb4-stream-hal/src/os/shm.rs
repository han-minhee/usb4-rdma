use super::*;

#[cfg(not(target_os = "linux"))]
static SHM_SEQ: AtomicU64 = AtomicU64::new(0);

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
