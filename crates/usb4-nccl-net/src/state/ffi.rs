use std::{
    ffi::{c_int, c_void},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    sync::Mutex,
    time::Instant,
};
use usb4_gpu_staging::cache::RegistrationCache;
use usb4_rdma_core::{AccessFlags, Error, pool::Pool};

use super::ops::*;
use super::*;

fn query_daemon_speed_mbps(client: &mut Client) -> c_int {
    let fallback: c_int = 40000;
    let Ok(Some(slot)) = client.post(
        Descriptor {
            op: OP_STATS,
            flags: STATS_LINKS_V2,
            ..Default::default()
        },
        &[],
    ) else {
        return fallback;
    };
    let start = Instant::now();
    let deadline = std::time::Duration::from_millis(200);
    while start.elapsed() < deadline {
        match client.state(slot) {
            Ok(COMPLETE | FAILED) => break,
            Ok(_) => std::thread::sleep(std::time::Duration::from_millis(1)),
            Err(_) => return fallback,
        }
    }
    let mut speed_sum: u64 = 0;
    if matches!(client.state(slot), Ok(COMPLETE))
        && let Ok(resp) = client.response(slot)
    {
        let len = resp.length as usize;
        if (LINK_STATS_V2_BYTES..=WINDOW).contains(&len) && len.is_multiple_of(LINK_STATS_V2_BYTES)
        {
            let mut bytes = vec![0u8; len];
            if client.read_completed_stats(slot, &mut bytes).is_ok() {
                for rec in bytes.as_chunks::<LINK_STATS_V2_BYTES>().0 {
                    let stat = decode_link_stats_v2(rec);
                    speed_sum = speed_sum.saturating_add(u64::from(stat.tx_speed_mbps));
                }
            }
        }
    }
    let _ = client.finish(slot);
    if speed_sum > 0 {
        speed_sum.min(c_int::MAX as u64) as c_int
    } else {
        fallback
    }
}

pub unsafe extern "C" fn init(
    out: *mut *mut c_void,
    _comm_id: u64,
    _config: *mut c_void,
    logger: Logger,
    _profiler: Profiler,
) -> c_int {
    ffi(|| {
        if out.is_null() {
            return Err(USAGE);
        }
        // SAFETY: the caller provides a writable context output.
        unsafe { out.write(std::ptr::null_mut()) };
        let state = STATE.get_or_init(|| Mutex::new(None));
        let mut state = state.lock().map_err(|_| INTERNAL)?;
        if state.is_none() {
            let path = usb4_rdma_core::default_socket_path();
            let mut client = Client::connect(&path).map_err(map_error)?;
            let speed = std::env::var("USB4_RDMA_SPEED_MBPS")
                .ok()
                .and_then(|s| s.parse::<c_int>().ok())
                .filter(|&n| n > 0)
                .unwrap_or_else(|| query_daemon_speed_mbps(&mut client));
            #[cfg(any(feature = "rocm", feature = "cuda"))]
            let hip = {
                let runtime = match std::env::var("USB4_RDMA_GPU_RUNTIME").as_deref() {
                    Ok("host") => None,
                    #[cfg(feature = "rocm")]
                    Ok("rocm") => Some(usb4_gpu_staging::Runtime::Rocm),
                    #[cfg(feature = "cuda")]
                    Ok("cuda") => Some(usb4_gpu_staging::Runtime::Cuda),
                    Ok(_) => return Err(USAGE),
                    #[cfg(all(feature = "rocm", not(feature = "cuda")))]
                    Err(_) => Some(usb4_gpu_staging::Runtime::Rocm),
                    #[cfg(all(feature = "cuda", not(feature = "rocm")))]
                    Err(_) => Some(usb4_gpu_staging::Runtime::Cuda),
                    #[cfg(all(feature = "rocm", feature = "cuda"))]
                    Err(_) => None,
                };
                runtime
                    .map(|runtime| usb4_gpu_staging::Staging::load(runtime, WINDOW))
                    .transpose()
                    .map_err(map_error)?
            };
            let now = Instant::now();
            *state = Some(State {
                client,
                last_alive: now,
                last_now: now,
                poll_count: 0,
                contexts: Pool::new(256),
                comms: Pool::new(256),
                mrs: Pool::new(2048),
                requests: Pool::new(256),
                listener_counter: 0,
                speed,
                failed: false,
                tx_stage: None,
                rx_stage: None,
                stage_disabled: false,
                dmabuf_cache: RegistrationCache::new(DMABUF_CACHE_CAP),
                #[cfg(any(feature = "rocm", feature = "cuda"))]
                hip,
            });
        }
        let ctx = state
            .as_mut()
            .filter(|s| !s.failed)
            .ok_or(SYSTEM)?
            .contexts
            .insert(())
            .map_err(map_error)?;
        drop(state);
        // SAFETY: output remains writable and the logger follows the vendor variadic ABI.
        unsafe {
            out.write(pointer(ctx));
            u4rd_rccl_log(logger, c"Usb4Rdma network plugin initialized".as_ptr());
        }
        Ok(())
    })
}

pub unsafe extern "C" fn finalize(ctx: *mut c_void) -> c_int {
    ffi(|| {
        let mut state = STATE.get().ok_or(USAGE)?.lock().map_err(|_| INTERNAL)?;
        let s = state.as_mut().ok_or(USAGE)?;
        s.contexts.remove(id(ctx)).map_err(map_error)?;
        if s.contexts.is_empty() {
            let retired = state.take();
            drop(state);
            drop(retired);
        }
        Ok(())
    })
}

pub unsafe extern "C" fn set_net_attr(ctx: *mut c_void, _attributes: *mut c_void) -> c_int {
    ffi(|| {
        required()?
            .contexts
            .get(id(ctx))
            .map(|_| ())
            .map_err(map_error)
    })
}

pub unsafe extern "C" fn devices(out: *mut c_int) -> c_int {
    ffi(|| {
        if out.is_null() {
            return Err(USAGE);
        }
        let mut s = required()?;
        s.client.alive().map_err(map_error)?;
        // SAFETY: RCCL supplies a valid non-null writable int output.
        unsafe {
            *out = 1;
        }
        Ok(())
    })
}

pub unsafe extern "C" fn get_properties(dev: c_int, out: *mut ncclNetProperties_v12_t) -> c_int {
    ffi(|| {
        if dev != 0 || out.is_null() {
            return Err(USAGE);
        }
        let s = required()?;
        // SAFETY: `out` is non-null and writable per net v12 ABI.
        unsafe {
            *out = properties(&s);
        }
        Ok(())
    })
}

pub unsafe extern "C" fn listen(
    ctx: *mut c_void,
    dev: c_int,
    handle: *mut c_void,
    out: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        if out.is_null() || handle.is_null() || dev != 0 {
            return Err(USAGE);
        }
        // SAFETY: `out` is non-null and writable.
        unsafe {
            *out = std::ptr::null_mut();
        }
        let mut s = required()?;
        s.contexts.get(id(ctx)).map_err(map_error)?;
        if s.comms.available() == 0 {
            return Err(SYSTEM);
        }
        s.listener_counter = s.listener_counter.checked_add(1).ok_or(SYSTEM)?;
        let listener = (s.client.welcome.client << 32) | s.listener_counter as u64;
        let d = Descriptor {
            op: OP_LISTEN,
            listener,
            ..Default::default()
        };
        let slot = s.client.post(d, &[]).map_err(map_error)?.ok_or(SYSTEM)?;
        let mut comm = empty_comm(CommKind::Listen);
        comm.listener = listener;
        comm.pending = Some(slot);
        let cid = s.comms.insert(comm).map_err(map_error)?;
        // SAFETY: `handle` points to NCCL_NET_HANDLE_MAXSIZE (128) writable bytes.
        unsafe {
            let h = std::slice::from_raw_parts_mut(handle.cast::<u8>(), 128);
            h.fill(0);
            h[..4].copy_from_slice(&HANDLE_MAGIC);
            h[4..8].copy_from_slice(&1u32.to_le_bytes());
            h[8..12].copy_from_slice(&s.client.welcome.node.to_le_bytes());
            h[16..24].copy_from_slice(&s.client.welcome.epoch.to_le_bytes());
            h[24..32].copy_from_slice(&listener.to_le_bytes());
            h[32..64].copy_from_slice(&s.client.welcome.digest);
            *out = pointer(cid);
        }
        Ok(())
    })
}

pub unsafe extern "C" fn connect(
    ctx: *mut c_void,
    dev: c_int,
    handle: *mut c_void,
    out: *mut *mut c_void,
    offload: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        clear_offload(offload);
        if dev != 0 || handle.is_null() || out.is_null() {
            return Err(USAGE);
        }
        // SAFETY: RCCL owns the 128-byte opaque handle and writable output.
        let h = unsafe {
            *out = std::ptr::null_mut();
            std::slice::from_raw_parts_mut(handle.cast::<u8>(), 128)
        };
        let Some(mut s) = lock()? else { return Ok(()) };
        s.contexts.get(id(ctx)).map_err(map_error)?;
        s.client.alive().map_err(map_error)?;
        if h[..4] != HANDLE_MAGIC
            || h[4..8] != 1u32.to_le_bytes()
            || h[16..24] != s.client.welcome.epoch.to_le_bytes()
            || h[32..64] != s.client.welcome.digest
        {
            return Err(USAGE);
        }
        let peer = u32::from_le_bytes(h[8..12].try_into().unwrap());
        let listener = u64::from_le_bytes(h[24..32].try_into().unwrap());
        let cookie = u64::from_le_bytes(h[64..72].try_into().unwrap());
        if cookie == 0 {
            if s.comms.available() == 0 {
                return Ok(());
            }
            let d = Descriptor {
                op: OP_CONNECT,
                peer,
                total: listener,
                ..Default::default()
            };
            if let Some(slot) = s.client.post(d, &[]).map_err(map_error)? {
                let mut c = empty_comm(CommKind::Send);
                c.peer = peer;
                c.listener = listener;
                c.pending = Some(slot);
                let cid = s.comms.insert(c).map_err(map_error)?;
                h[64..72].copy_from_slice(&cid.to_le_bytes());
            }
        } else {
            let mut c = *s.comms.get(cookie).map_err(map_error)?;
            if c.kind != CommKind::Send || c.peer != peer || c.listener != listener {
                return Err(USAGE);
            }
            let slot = c.pending.ok_or(USAGE)?;
            if matches!(s.client.state(slot).map_err(map_error)?, COMPLETE | FAILED) {
                let d = s.client.finish(slot).map_err(map_error)?;
                if d.status != STATUS_OK {
                    s.comms.remove(cookie).map_err(map_error)?;
                    h[64..72].fill(0);
                    return Err(SYSTEM);
                }
                c.connection = d.connection;
                c.pending = None;
                *s.comms.get_mut(cookie).map_err(map_error)? = c;
                h[64..72].fill(0);
                // SAFETY: `out` is validated writable output.
                unsafe {
                    *out = pointer(cookie);
                }
            }
        }
        Ok(())
    })
}

pub unsafe extern "C" fn accept(
    listen: *mut c_void,
    out: *mut *mut c_void,
    offload: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        clear_offload(offload);
        if out.is_null() {
            return Err(USAGE);
        }
        // SAFETY: `out` is non-null writable output.
        unsafe {
            *out = std::ptr::null_mut();
        }
        let Some(mut s) = lock()? else { return Ok(()) };
        let cid = id(listen);
        let mut c = *s.comms.get(cid).map_err(map_error)?;
        if c.kind != CommKind::Listen {
            return Err(USAGE);
        }
        if let Some(slot) = c.pending {
            if !matches!(s.client.state(slot).map_err(map_error)?, COMPLETE | FAILED) {
                return Ok(());
            }
            let d = s.client.finish(slot).map_err(map_error)?;
            c.pending = None;
            *s.comms.get_mut(cid).map_err(map_error)? = c;
            if d.status != STATUS_OK {
                return Err(SYSTEM);
            }
        }
        if let Some(slot) = c.accept {
            if matches!(s.client.state(slot).map_err(map_error)?, COMPLETE | FAILED) {
                if s.comms.available() == 0 {
                    return Ok(());
                }
                let d = s.client.finish(slot).map_err(map_error)?;
                c.accept = None;
                *s.comms.get_mut(cid).map_err(map_error)? = c;
                if d.status != STATUS_OK {
                    return Err(SYSTEM);
                }
                let mut recv = empty_comm(CommKind::Recv);
                recv.connection = d.connection;
                recv.peer = d.peer;
                let rid = s.comms.insert(recv).map_err(map_error)?;
                // SAFETY: `out` is validated writable output.
                unsafe {
                    *out = pointer(rid);
                }
            }
        } else {
            c.accept = s
                .client
                .post(
                    Descriptor {
                        op: OP_ACCEPT,
                        listener: c.listener,
                        ..Default::default()
                    },
                    &[],
                )
                .map_err(map_error)?;
        }
        *s.comms.get_mut(cid).map_err(map_error)? = c;
        Ok(())
    })
}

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

pub unsafe extern "C" fn isend(
    comm: *mut c_void,
    data: *mut c_void,
    size: usize,
    tag: c_int,
    mr: *mut c_void,
    _profiler: *mut c_void,
    out: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        if out.is_null() || size > i32::MAX as usize {
            return Err(USAGE);
        }
        // SAFETY: RCCL supplies a writable request output.
        unsafe {
            *out = std::ptr::null_mut();
        }
        let Some(mut s) = lock()? else { return Ok(()) };
        let cid = id(comm);
        let mut c = *s.comms.get(cid).map_err(map_error)?;
        if c.kind != CommKind::Send || c.pending.is_some() {
            return Err(USAGE);
        }
        valid_buffer(&s, cid, data as usize, size, id(mr))?;
        if s.requests.available() == 0 || s.client.available() == 0 {
            return Ok(());
        }
        let mut buffers = [Buffer::default(); MAX_RECVS];
        buffers[0] = Buffer {
            address: data as usize,
            capacity: size,
            total: size,
            mr: id(mr),
            tag: u64::from(tag as u32),
            sequence: c.next_send,
            ..Default::default()
        };
        let rid = s
            .requests
            .insert(Request {
                comm: cid,
                send: true,
                n: 1,
                buffers,
                started: Instant::now(),
            })
            .map_err(map_error)?;
        s.mrs.get_mut(id(mr)).map_err(map_error)?.refs += 1;
        c.inflight += 1;
        c.next_send += 1;
        *s.comms.get_mut(cid).map_err(map_error)? = c;
        let now = Instant::now();
        s.last_now = now;
        if let Err(err) = s.progress(rid, now) {
            if let Ok(mut removed) = s.requests.remove(rid) {
                for b in &mut removed.buffers[..removed.n] {
                    s.release_stage(true, b);
                }
            }
            if let Ok(mr_entry) = s.mrs.get_mut(id(mr)) {
                mr_entry.refs = mr_entry.refs.saturating_sub(1);
            }
            if let Ok(comm_entry) = s.comms.get_mut(cid) {
                comm_entry.inflight = comm_entry.inflight.saturating_sub(1);
                comm_entry.next_send = comm_entry.next_send.saturating_sub(1);
            }
            return Err(err);
        }
        // SAFETY: opaque registry token written to validated output.
        unsafe {
            *out = pointer(rid);
        }
        Ok(())
    })
}

pub unsafe extern "C" fn irecv(
    comm: *mut c_void,
    n: c_int,
    data: *mut *mut c_void,
    sizes: *mut usize,
    tags: *mut c_int,
    mrs: *mut *mut c_void,
    _profilers: *mut *mut c_void,
    out: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        if out.is_null()
            || !(1..=MAX_RECVS as c_int).contains(&n)
            || data.is_null()
            || sizes.is_null()
            || tags.is_null()
            || mrs.is_null()
        {
            return Err(USAGE);
        }
        // SAFETY: `out` is validated non-null writable output.
        unsafe {
            *out = std::ptr::null_mut();
        }
        let Some(mut s) = lock()? else { return Ok(()) };
        let cid = id(comm);
        let mut c = *s.comms.get(cid).map_err(map_error)?;
        if c.kind != CommKind::Recv {
            return Err(USAGE);
        }
        // The daemon matches receives by tag while scanning reusable IPC slots.
        // Backpressure this communicator until RCCL retires the previous receive.
        // Otherwise equal-tag transfers can land in each other's destination.
        if c.inflight != 0 {
            return Ok(());
        }
        let count = n as usize;
        let mut buffers = [Buffer::default(); MAX_RECVS];
        for (i, b) in buffers[..count].iter_mut().enumerate() {
            // SAFETY: caller provides `n` valid entries in each array.
            let (address, size, tag, mid) = unsafe {
                (
                    *data.add(i) as usize,
                    *sizes.add(i),
                    *tags.add(i),
                    id(*mrs.add(i)),
                )
            };
            if size > i32::MAX as usize {
                return Err(USAGE);
            }
            valid_buffer(&s, cid, address, size, mid)?;
            *b = Buffer {
                address,
                capacity: size,
                total: size,
                tag: u64::from(tag as u32),
                mr: mid,
                ..Default::default()
            };
        }
        if s.requests.available() == 0 || s.client.available() < count {
            return Ok(());
        }
        let rid = s
            .requests
            .insert(Request {
                comm: cid,
                send: false,
                n: count,
                buffers,
                started: Instant::now(),
            })
            .map_err(map_error)?;
        for b in &buffers[..count] {
            s.mrs.get_mut(b.mr).map_err(map_error)?.refs += 1;
        }
        c.inflight += 1;
        *s.comms.get_mut(cid).map_err(map_error)? = c;
        let now = Instant::now();
        s.last_now = now;
        if let Err(err) = s.progress(rid, now) {
            if let Ok(mut removed) = s.requests.remove(rid) {
                for b in &mut removed.buffers[..removed.n] {
                    s.release_stage(false, b);
                    if let Ok(mr_entry) = s.mrs.get_mut(b.mr) {
                        mr_entry.refs = mr_entry.refs.saturating_sub(1);
                    }
                }
            }
            if let Ok(comm_entry) = s.comms.get_mut(cid) {
                comm_entry.inflight = comm_entry.inflight.saturating_sub(1);
            }
            return Err(err);
        }
        // SAFETY: opaque token written to validated output.
        unsafe {
            *out = pointer(rid);
        }
        Ok(())
    })
}

pub unsafe extern "C" fn test(request: *mut c_void, done: *mut c_int, sizes: *mut c_int) -> c_int {
    ffi(|| {
        if done.is_null() {
            return Err(USAGE);
        }
        // SAFETY: `done` is non-null writable int output.
        unsafe {
            *done = 0;
        }
        let Some(mut s) = lock()? else { return Ok(()) };
        let rid = id(request);
        s.requests.get(rid).map_err(map_error)?;
        let now = if (s.poll_count & 31) == 0 {
            let t = Instant::now();
            s.last_now = t;
            t
        } else {
            s.last_now
        };
        s.poll_count = s.poll_count.wrapping_add(1);
        let mut ids = [0u64; 256];
        let count = s.requests.active_ids(&mut ids);
        for &active in &ids[..count] {
            s.progress(active, now)?;
        }
        let r = *s.requests.get(rid).map_err(map_error)?;
        if r.buffers[..r.n].iter().all(|b| b.done) {
            for (i, b) in r.buffers[..r.n].iter().enumerate() {
                if !sizes.is_null() {
                    // SAFETY: RCCL provides `n` writable ints when `sizes` is non-null.
                    unsafe {
                        *sizes.add(i) = b.total as c_int;
                    }
                }
                s.mrs.get_mut(b.mr).map_err(map_error)?.refs -= 1;
            }
            s.comms.get_mut(r.comm).map_err(map_error)?.inflight -= 1;
            s.requests.remove(rid).map_err(map_error)?;
            // SAFETY: `done` is validated writable output.
            unsafe {
                *done = 1;
            }
        }
        Ok(())
    })
}

pub unsafe extern "C" fn iflush(
    comm: *mut c_void,
    n: c_int,
    _data: *mut *mut c_void,
    _sizes: *mut c_int,
    _mrs: *mut *mut c_void,
    out: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        if out.is_null() || !(1..=MAX_RECVS as c_int).contains(&n) {
            return Err(USAGE);
        }
        let s = required()?;
        if s.comms.get(id(comm)).map_err(map_error)?.kind != CommKind::Recv {
            return Err(USAGE);
        }
        std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
        // SAFETY: null request indicates synchronous flush completion.
        unsafe {
            *out = std::ptr::null_mut();
        }
        Ok(())
    })
}

pub unsafe extern "C" fn close_send(c: *mut c_void) -> c_int {
    close(c, CommKind::Send)
}

pub unsafe extern "C" fn close_recv(c: *mut c_void) -> c_int {
    close(c, CommKind::Recv)
}

pub unsafe extern "C" fn close_listen(c: *mut c_void) -> c_int {
    close(c, CommKind::Listen)
}
