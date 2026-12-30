use super::*;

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

pub unsafe extern "C" fn close_send(c: *mut c_void) -> c_int {
    close(c, CommKind::Send)
}

pub unsafe extern "C" fn close_recv(c: *mut c_void) -> c_int {
    close(c, CommKind::Recv)
}

pub unsafe extern "C" fn close_listen(c: *mut c_void) -> c_int {
    close(c, CommKind::Listen)
}
