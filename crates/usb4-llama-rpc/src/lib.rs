//! Synchronous ggml-rpc byte stream over a credit-based `RDMA_WRITE_WITH_IMM` ring.

use std::{
    collections::VecDeque,
    ffi::{CStr, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{Arc, Condvar, Mutex},
};
use usb4_rdma_core::{
    AccessFlags, CompletionQueue, ConnectionRequest, Context, EndpointHandle, Error, Listener,
    QueuePair, Result,
};

mod ffi;
mod stream;
#[cfg(test)]
mod tests;

pub use ffi::*;
use stream::{
    BATCH_WR_BASE, DEFAULT_BULK_BATCH, MAX_INFLIGHT_OPS, PREPOST_RECVS, RING_SLOTS, SLOT_SIZE,
    Stream, TIMEOUT, exchange_ring_params, idle_spin_from_env,
};

pub const USB4_RPC_HANDLE_BYTES: usize = 20;
const _: () = assert!(USB4_RPC_HANDLE_BYTES == EndpointHandle::SIZE);

struct PendingAccept {
    req: ConnectionRequest,
    tx: CompletionQueue,
    rx: CompletionQueue,
}

pub struct Usb4RpcListener {
    listener: Listener,
    context: Context,
    pending_accept: Mutex<Option<PendingAccept>>,
}

pub struct Usb4RpcConnection(Arc<Connection>);

pub struct Usb4RpcTransaction {
    connection: Arc<Connection>,
    committed: bool,
}

struct Connection {
    stream: Mutex<Stream>,
    transaction: Mutex<TransactionState>,
    available: Condvar,
}

#[derive(Default)]
struct TransactionState {
    busy: bool,
    failed: bool,
}

impl Usb4RpcConnection {
    fn new(
        context: &Context,
        qp: QueuePair,
        tx: CompletionQueue,
        rx: CompletionQueue,
    ) -> Result<Self> {
        let pd = context.alloc_pd();
        let bulk_batch = if matches!(std::env::var("USB4_RPC_PIPELINE_SEND").as_deref(), Ok("0")) {
            1
        } else {
            DEFAULT_BULK_BATCH
        };
        let tx_mr = pd.alloc_mr(
            RING_SLOTS * SLOT_SIZE,
            AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE,
        )?;
        let rx_mr = pd.alloc_mr(
            RING_SLOTS * SLOT_SIZE,
            AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE,
        )?;
        let imm_mr = pd.alloc_mr(64, AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE)?;
        let peer_rkey = exchange_ring_params(&qp, &tx, &rx, &tx_mr, &rx_mr, &imm_mr)?;
        Ok(Self(Arc::new(Connection {
            stream: Mutex::new(Stream {
                qp,
                tx,
                rx,
                tx_mr,
                rx_mr,
                imm_mr,
                peer_rkey,
                bulk_batch,
                idle_spin: idle_spin_from_env(),
                tx_head: 0,
                tx_slot_busy: [false; RING_SLOTS],
                tx_op_slots: VecDeque::with_capacity(MAX_INFLIGHT_OPS),
                next_batch_wr: BATCH_WR_BASE,
                tx_inflight_ops: 0,
                peer_credits: RING_SLOTS,
                staged: 0,
                posted_recvs: PREPOST_RECVS,
                rx_expected_slot: 0,
                rx_ready: VecDeque::with_capacity(RING_SLOTS),
                rx_unread_slots: 0,
                rx_cursor: 0,
                credits_to_return: 0,
                failed: false,
            }),
            transaction: Mutex::default(),
            available: Condvar::new(),
        })))
    }
}

impl Connection {
    fn begin(self: &Arc<Self>) -> Result<Usb4RpcTransaction> {
        let state = self.transaction.lock().map_err(|_| Error::Disconnected)?;
        let (mut state, _) = self
            .available
            .wait_timeout_while(state, TIMEOUT, |state| state.busy && !state.failed)
            .map_err(|_| Error::Disconnected)?;
        if state.failed {
            return Err(Error::Disconnected);
        }
        if state.busy {
            return Err(Error::Timeout);
        }
        state.busy = true;
        Ok(Usb4RpcTransaction {
            connection: self.clone(),
            committed: false,
        })
    }
}

impl Usb4RpcTransaction {
    fn use_stream(&self, f: impl FnOnce(&mut Stream) -> Result<()>) -> Result<()> {
        let mut stream = self
            .connection
            .stream
            .lock()
            .map_err(|_| Error::Disconnected)?;
        if stream.failed {
            return Err(Error::Disconnected);
        }
        let result = f(&mut stream);
        if result.is_err() {
            stream.failed = true;
        }
        result
    }
}

impl Drop for Usb4RpcTransaction {
    fn drop(&mut self) {
        let failed = self.connection.stream.lock().map_or(true, |stream| {
            stream.failed || !self.committed || stream.staged != 0 || stream.tx_inflight_ops != 0
        });
        if let Ok(mut state) = self.connection.transaction.lock() {
            state.failed = failed;
            state.busy = false;
        }
        self.connection.available.notify_all();
    }
}

fn guard<T>(fallback: T, action: impl FnOnce() -> Result<T>) -> T {
    match catch_unwind(AssertUnwindSafe(action)) {
        Ok(Ok(value)) => value,
        Ok(Err(err)) => {
            eprintln!("usb4-llama-rpc error: {err}");
            fallback
        }
        Err(_) => {
            eprintln!("usb4-llama-rpc panic");
            fallback
        }
    }
}

unsafe fn open_context(socket: *const c_char) -> Result<Context> {
    if socket.is_null() {
        return Context::open_default();
    }
    // SAFETY: the ABI requires a live NUL-terminated path for the duration of this call.
    let raw = unsafe { CStr::from_ptr(socket) }.to_bytes();
    if raw.is_empty() {
        return Context::open_default();
    }
    #[cfg(unix)]
    let path = {
        use std::os::unix::ffi::OsStrExt;
        Path::new(std::ffi::OsStr::from_bytes(raw))
    };
    #[cfg(not(unix))]
    let path = Path::new(std::str::from_utf8(raw).map_err(|_| Error::InvalidArg("socket path"))?);
    Context::open(path)
}
