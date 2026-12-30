use super::*;

pub unsafe extern "C" fn reg_mr(
    c: *mut c_void,
    d: *mut c_void,
    n: usize,
    t: c_int,
    o: *mut *mut c_void,
) -> c_int {
    register(c, d, n, t, o)
}

pub unsafe extern "C" fn reg_mr_dmabuf(
    comm: *mut c_void,
    data: *mut c_void,
    size: usize,
    kind: c_int,
    offset: u64,
    fd: c_int,
    out: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        if out.is_null() || fd < 0 || size > isize::MAX as usize {
            return Err(USAGE);
        }
        // SAFETY: `out` is non-null writable output.
        unsafe {
            *out = std::ptr::null_mut();
        }
        let allowed_kinds = NCCL_PTR_HOST | NCCL_PTR_CUDA | NCCL_PTR_DMABUF;
        if kind == 0
            || (kind & !allowed_kinds) != 0
            || (data as usize).checked_add(size).is_none()
            || offset.checked_add(size as u64).is_none()
        {
            return Err(USAGE);
        }
        let mut s = required()?;
        let cid = id(comm);
        let c = *s.comms.get(cid).map_err(map_error)?;
        if c.kind == CommKind::Listen || c.pending.is_some() {
            return Err(USAGE);
        }
        let dmabuf = if size == 0 {
            None
        } else {
            // SAFETY: `fd >= 0` was validated above; F_DUPFD_CLOEXEC duplicates without consuming caller ownership.
            let dup_raw = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
            if dup_raw < 0 {
                return Err(SYSTEM);
            }
            // SAFETY: `dup_raw` is a newly duplicated owned descriptor.
            let dup_fd = unsafe { OwnedFd::from_raw_fd(dup_raw) };
            let end = offset.checked_add(size as u64).ok_or(USAGE)?;
            let mapped_len = usize::try_from(end).map_err(|_| USAGE)?;
            let backing_size =
                usb4_gpu_staging::dmabuf::dmabuf_size(dup_fd.as_raw_fd()).map_err(|_| SYSTEM)?;
            if end > backing_size {
                return Err(USAGE);
            }
            // SAFETY: zeroed `libc::stat` is valid writable storage for `fstat`.
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: `dup_fd` is a live descriptor and `st` is valid writable stat storage.
            if unsafe { libc::fstat(dup_fd.as_raw_fd(), &mut st) } != 0 {
                return Err(SYSTEM);
            }
            let dev = st.st_dev as u64;
            let ino = st.st_ino as u64;
            let key = (dev, ino, mapped_len);
            let mr_id = if ino != 0
                && let Some(cached_id) = s.dmabuf_cache.invalidate(&key)
            {
                cached_id
            } else {
                let access = AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE;
                match s
                    .client
                    .register_dmabuf_mr(dup_fd.as_raw_fd(), mapped_len, access)
                {
                    Ok((id, _)) => id,
                    Err(Error::Exhausted) if !s.dmabuf_cache.is_empty() => {
                        for (_, evicted_id) in s.dmabuf_cache.take_all() {
                            let _ = s.client.deregister_mr(evicted_id);
                        }
                        s.client
                            .register_dmabuf_mr(dup_fd.as_raw_fd(), mapped_len, access)
                            .map_err(map_error)?
                            .0
                    }
                    Err(err) => return Err(map_error(err)),
                }
            };
            Some(DmabufMr {
                mr_id,
                dev,
                ino,
                mapped_len,
                offset,
            })
        };
        let mid = s
            .mrs
            .insert(Mr {
                comm: cid,
                base: data as usize,
                length: size,
                kind,
                refs: 0,
                dmabuf,
            })
            .map_err(|err| {
                if let Some(d) = dmabuf {
                    let _ = s.client.deregister_mr(d.mr_id);
                }
                map_error(err)
            })?;
        s.comms.get_mut(cid).map_err(map_error)?.registrations += 1;
        // SAFETY: `out` receives an opaque registration handle.
        unsafe {
            *out = pointer(mid);
        }
        Ok(())
    })
}

pub unsafe extern "C" fn dereg(comm: *mut c_void, mr: *mut c_void) -> c_int {
    ffi(|| {
        let mut s = required()?;
        let mid = id(mr);
        let m = *s.mrs.get(mid).map_err(map_error)?;
        if m.comm != id(comm) || m.refs != 0 {
            return Err(USAGE);
        }
        s.mrs.remove(mid).map_err(map_error)?;
        s.comms.get_mut(m.comm).map_err(map_error)?.registrations -= 1;
        if let Some(dmabuf) = m.dmabuf {
            if dmabuf.ino != 0 {
                if let Some((_, evicted_id)) = s
                    .dmabuf_cache
                    .put((dmabuf.dev, dmabuf.ino, dmabuf.mapped_len), dmabuf.mr_id)
                {
                    let _ = s.client.deregister_mr(evicted_id);
                }
            } else {
                let _ = s.client.deregister_mr(dmabuf.mr_id);
            }
        }
        Ok(())
    })
}
