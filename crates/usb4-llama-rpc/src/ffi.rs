use crate::{
    PendingAccept, USB4_RPC_HANDLE_BYTES, Usb4RpcConnection, Usb4RpcListener, Usb4RpcTransaction,
    guard, open_context,
    stream::{Stream, TIMEOUT},
};
use std::{ffi::c_char, ptr, sync::Mutex, time::Duration};
use usb4_rdma_core::{EndpointHandle, Error};

/// # Safety
/// The socket path is null or a live NUL-terminated path.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_listen(socket: *const c_char) -> *mut Usb4RpcListener {
    guard(ptr::null_mut(), || {
        // SAFETY: this call has the same socket contract as open_context.
        let context = unsafe { open_context(socket) }?;
        let listener = context.alloc_pd().listen()?;
        Ok(Box::into_raw(Box::new(Usb4RpcListener {
            listener,
            context,
            pending_accept: Mutex::new(None),
        })))
    })
}

/// # Safety
/// `listener` is live and `out` holds `USB4_RPC_HANDLE_BYTES` writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_listener_handle(
    listener: *const Usb4RpcListener,
    out: *mut u8,
) -> bool {
    guard(false, || {
        // SAFETY: a non-null listener is a live shared handle under the ABI contract.
        let listener = unsafe { listener.as_ref() }.ok_or(Error::Stale)?;
        if out.is_null() {
            return Err(Error::InvalidArg("null handle output"));
        }
        let bytes = listener.listener.handle().to_bytes();
        // SAFETY: the caller provides the required output size and the source is local.
        unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), out, bytes.len()) };
        Ok(true)
    })
}

/// # Safety
/// `listener` is a live handle. Only one caller may accept at a time.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_accept(
    listener: *const Usb4RpcListener,
) -> *mut Usb4RpcConnection {
    guard(ptr::null_mut(), || {
        // SAFETY: the caller keeps the listener live for accept.
        let listener = unsafe { listener.as_ref() }.ok_or(Error::Stale)?;
        let mut slot = listener
            .pending_accept
            .lock()
            .map_err(|_| Error::Disconnected)?;
        if slot.is_none() {
            let tx = listener.context.create_cq()?;
            let rx = listener.context.create_cq()?;
            let req = listener.listener.begin_accept(&tx, &rx)?;
            *slot = Some(PendingAccept { req, tx, rx });
        }
        let start = std::time::Instant::now();
        loop {
            let polled = {
                let pending = slot.as_mut().expect("pending accept");
                pending.req.poll()
            };
            match polled {
                Ok(Some(qp)) => {
                    let pending = slot.take().expect("pending accept");
                    let conn =
                        Usb4RpcConnection::new(&listener.context, qp, pending.tx, pending.rx)?;
                    return Ok(Box::into_raw(Box::new(conn)));
                }
                Ok(None) => {
                    if start.elapsed() >= TIMEOUT {
                        return Err(Error::Timeout);
                    }
                    std::thread::sleep(Duration::from_micros(100));
                }
                Err(err) => {
                    slot.take();
                    return Err(err);
                }
            }
        }
    })
}

/// # Safety
/// `handle` holds `USB4_RPC_HANDLE_BYTES` readable bytes and socket follows `usb4_rpc_listen`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_connect(
    socket: *const c_char,
    handle: *const u8,
) -> *mut Usb4RpcConnection {
    guard(ptr::null_mut(), || {
        if handle.is_null() {
            return Err(Error::InvalidArg("null peer handle"));
        }
        // SAFETY: the ABI supplies the fixed-size readable handle and optional socket path.
        let (bytes, context) = unsafe {
            (
                std::slice::from_raw_parts(handle, USB4_RPC_HANDLE_BYTES),
                open_context(socket),
            )
        };
        let context = context?;
        let handle = EndpointHandle::from_bytes(bytes)?;
        let tx = context.create_cq()?;
        let rx = context.create_cq()?;
        let qp = context.alloc_pd().connect(&handle, &tx, &rx)?;
        Ok(Box::into_raw(Box::new(Usb4RpcConnection::new(
            &context, qp, tx, rx,
        )?)))
    })
}

/// # Safety
/// `conn` is live until begin returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_begin(conn: *const Usb4RpcConnection) -> *mut Usb4RpcTransaction {
    guard(ptr::null_mut(), || {
        // SAFETY: a non-null connection handle is live for this call.
        let conn = unsafe { conn.as_ref() }.ok_or(Error::Stale)?;
        Ok(Box::into_raw(Box::new(conn.0.begin()?)))
    })
}

/// # Safety
/// `txn` is live. `data` points to `len` readable bytes, or can be null when `len` is zero.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_stage_send(
    txn: *const Usb4RpcTransaction,
    data: *const u8,
    len: usize,
) -> bool {
    guard(false, || {
        // SAFETY: a non-null transaction handle is live for this call.
        let txn = unsafe { txn.as_ref() }.ok_or(Error::Stale)?;
        if len == 0 {
            txn.use_stream(|_| Ok(()))?;
            return Ok(true);
        }
        if data.is_null() || len > isize::MAX as usize {
            return Err(Error::InvalidArg("send range"));
        }
        // SAFETY: the caller provides a live readable range with the checked length.
        txn.use_stream(|stream| stream.stage(unsafe { std::slice::from_raw_parts(data, len) }))?;
        Ok(true)
    })
}

/// # Safety
/// `txn` is live for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_flush(txn: *const Usb4RpcTransaction) -> bool {
    guard(false, || {
        // SAFETY: a non-null transaction handle is live for this call.
        let txn = unsafe { txn.as_ref() }.ok_or(Error::Stale)?;
        txn.use_stream(Stream::submit)?;
        Ok(true)
    })
}

/// # Safety
/// `txn` is live. `data` points to `len` exclusively writable bytes, or can be null at length zero.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_recv_exact(
    txn: *const Usb4RpcTransaction,
    data: *mut u8,
    len: usize,
) -> bool {
    // SAFETY: this entry point has the same handle and buffer contract as receive_raw.
    unsafe { receive_raw(txn, data, len, false) }
}

/// Wait for the first byte of a new request while the peer remains connected.
/// Subsequent reads still use the regular receive deadline.
///
/// # Safety
/// `txn` is live. `data` points to one exclusively writable byte.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_recv_after_idle(
    txn: *const Usb4RpcTransaction,
    data: *mut u8,
) -> bool {
    // SAFETY: the caller provides one writable byte and a live transaction.
    unsafe { receive_raw(txn, data, 1, true) }
}

unsafe fn receive_raw(
    txn: *const Usb4RpcTransaction,
    data: *mut u8,
    len: usize,
    allow_idle: bool,
) -> bool {
    guard(false, || {
        // SAFETY: a non-null transaction handle is live for this call.
        let txn = unsafe { txn.as_ref() }.ok_or(Error::Stale)?;
        if len == 0 {
            txn.use_stream(|_| Ok(()))?;
            return Ok(true);
        }
        if data.is_null() || len > isize::MAX as usize {
            return Err(Error::InvalidArg("receive range"));
        }
        txn.use_stream(|stream| {
            // SAFETY: the caller retains exclusive access over this writable range.
            stream.receive(
                unsafe { std::slice::from_raw_parts_mut(data, len) },
                allow_idle,
            )
        })?;
        Ok(true)
    })
}

/// # Safety
/// `txn` is null or a uniquely owned live transaction. This consumes it exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_end(txn: *mut Usb4RpcTransaction, commit: bool) -> bool {
    guard(false, || {
        if txn.is_null() {
            return Err(Error::Stale);
        }
        // SAFETY: ownership is transferred exactly once by the ABI contract.
        let mut txn = unsafe { Box::from_raw(txn) };
        if commit {
            txn.use_stream(Stream::submit)?;
            txn.committed = true;
        }
        Ok(true)
    })
}

/// # Safety
/// `conn` is null or a uniquely owned connection handle, consumed exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_close(conn: *mut Usb4RpcConnection) {
    guard((), || {
        if !conn.is_null() {
            // SAFETY: ownership is transferred exactly once by the ABI contract.
            drop(unsafe { Box::from_raw(conn) });
        }
        Ok(())
    });
}

/// # Safety
/// `listener` is null or a uniquely owned listener handle. No accept may be active.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn usb4_rpc_close_listener(listener: *mut Usb4RpcListener) {
    guard((), || {
        if !listener.is_null() {
            // SAFETY: ownership is transferred exactly once by the ABI contract.
            drop(unsafe { Box::from_raw(listener) });
        }
        Ok(())
    });
}
