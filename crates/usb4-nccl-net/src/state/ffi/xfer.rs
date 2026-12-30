use super::*;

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
