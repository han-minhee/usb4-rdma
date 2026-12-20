//! Synchronous ggml-rpc byte stream over a credit-based `RDMA_WRITE_WITH_IMM` ring.

use std::{
    collections::VecDeque,
    ffi::{CStr, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    ptr,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};
use usb4_rdma_core::{
    AccessFlags, CompletionQueue, ConnectionRequest, Context, EndpointHandle, Error, Listener,
    OwnedMr, ProtectionDomain, QueuePair, Result, WcOpcode, WcStatus, WorkCompletion,
};

pub const USB4_RPC_HANDLE_BYTES: usize = 20;
const _: () = assert!(USB4_RPC_HANDLE_BYTES == EndpointHandle::SIZE);
const SLOT_SIZE: usize = usb4_rdma_core::ipc::WINDOW;
const RING_SLOTS: usize = 32;
const DEFAULT_BULK_BATCH: usize = 16;
const PREPOST_RECVS: usize = 4;
const CREDIT_RETURN_THRESHOLD: u16 = (RING_SLOTS / 2) as u16;
const MAX_INFLIGHT_OPS: usize = 24;
const TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_IDLE_SPIN_US: u64 = 200;

const HANDSHAKE_BYTES: usize = 16;
const HANDSHAKE_MAGIC: [u8; 4] = *b"U4R3";
const HANDSHAKE_TAG: u64 = 0;
const IMM_TAG: u64 = 1;

const HANDSHAKE_SEND_WR: u64 = 100;
const HANDSHAKE_RECV_WR: u64 = 101;
const RECV_WR: u64 = 200;
const CREDIT_WR: u64 = 201;
const BORROWED_WR: u64 = 202;

const _: () = assert!(RING_SLOTS <= 32);
const _: () = assert!(DEFAULT_BULK_BATCH <= RING_SLOTS);
const _: () = assert!((HANDSHAKE_SEND_WR as usize) >= RING_SLOTS);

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RxSpan {
    start_slot: usize,
    len: usize,
    slots_used: usize,
}

struct Stream {
    pd: ProtectionDomain,
    qp: QueuePair,
    tx: CompletionQueue,
    rx: CompletionQueue,
    tx_mr: OwnedMr,
    rx_mr: OwnedMr,
    imm_mr: OwnedMr,
    peer_rkey: u64,
    bulk_batch: usize,
    idle_spin: Duration,
    tx_head: usize,
    tx_slot_busy: [bool; RING_SLOTS],
    tx_inflight_ops: usize,
    peer_credits: usize,
    staged: usize,
    rx_expected_slot: usize,
    rx_ready: VecDeque<RxSpan>,
    rx_unread_slots: usize,
    rx_cursor: usize,
    credits_to_return: u16,
    failed: bool,
}

#[inline]
fn encode_imm(payload_bytes: u32, slots_used: u16, credits_returned: u16) -> u64 {
    (payload_bytes as u64) | ((slots_used as u64) << 32) | ((credits_returned as u64) << 48)
}

#[inline]
fn decode_imm(imm: u64) -> (usize, usize, u16) {
    let payload_bytes = (imm & 0xffff_ffff) as usize;
    let slots_used = ((imm >> 32) & 0xffff) as usize;
    let credits_returned = ((imm >> 48) & 0xffff) as u16;
    (payload_bytes, slots_used, credits_returned)
}

#[inline]
fn compute_batch_slots(
    remaining_bytes: usize,
    tx_head: usize,
    peer_credits: usize,
    bulk_batch: usize,
) -> usize {
    let avail_slots = remaining_bytes / SLOT_SIZE;
    let max_contiguous = RING_SLOTS - tx_head;
    avail_slots
        .min(bulk_batch)
        .min(max_contiguous)
        .min(peer_credits)
}

fn idle_spin_from_env() -> Duration {
    let micros = std::env::var("USB4_RPC_IDLE_SPIN_US")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_IDLE_SPIN_US);
    Duration::from_micros(micros)
}

impl Stream {
    fn take_credits(&mut self) -> u16 {
        let credits = self.credits_to_return;
        self.credits_to_return = 0;
        credits
    }

    fn handle_tx_completion(&mut self, wc: WorkCompletion) -> Result<()> {
        if wc.status != WcStatus::Success {
            return Err(Error::Disconnected);
        }
        if wc.opcode != WcOpcode::RdmaWrite || wc.qp_id != self.qp.id() {
            return Err(Error::Protocol("unexpected RPC RDMA write completion"));
        }
        if self.tx_inflight_ops == 0 {
            return Err(Error::Protocol("unexpected extra RPC TX completion"));
        }
        self.tx_inflight_ops -= 1;
        if wc.wr_id == CREDIT_WR {
            if wc.byte_len != 0 {
                return Err(Error::Protocol("unexpected RPC credit write length"));
            }
            return Ok(());
        }
        if wc.wr_id == BORROWED_WR {
            return Ok(());
        }
        let slot =
            usize::try_from(wc.wr_id).map_err(|_| Error::Protocol("invalid RPC TX wr_id"))?;
        if slot >= RING_SLOTS || !self.tx_slot_busy[slot] {
            return Err(Error::Protocol("unexpected RPC TX slot completion"));
        }
        self.tx_slot_busy[slot] = false;
        Ok(())
    }

    fn handle_rx_completion(&mut self, wc: WorkCompletion) -> Result<()> {
        if wc.status != WcStatus::Success {
            return Err(Error::Disconnected);
        }
        if wc.wr_id != RECV_WR
            || wc.opcode != WcOpcode::RecvRdmaWithImm
            || wc.qp_id != self.qp.id()
            || !wc.has_imm
        {
            return Err(Error::Protocol("unexpected RPC immediate completion"));
        }
        self.qp
            .post_standing_recv(RECV_WR, &self.imm_mr, 0..0, IMM_TAG)?;
        let (payload_bytes, slots_used, credits_returned) = decode_imm(wc.tag_or_imm);
        if credits_returned > 0 {
            self.peer_credits = self
                .peer_credits
                .checked_add(credits_returned as usize)
                .filter(|&c| c <= RING_SLOTS)
                .ok_or(Error::Protocol("peer credit overflow"))?;
        }
        if slots_used > 0 {
            if slots_used > RING_SLOTS
                || payload_bytes == 0
                || payload_bytes > slots_used * SLOT_SIZE
                || self.rx_expected_slot + slots_used > RING_SLOTS
            {
                return Err(Error::Protocol("invalid RPC immediate descriptor"));
            }
            if self
                .rx_unread_slots
                .saturating_add(self.credits_to_return as usize)
                .saturating_add(slots_used)
                > RING_SLOTS
            {
                return Err(Error::Protocol("RPC receive ring overflow"));
            }
            self.rx_ready.push_back(RxSpan {
                start_slot: self.rx_expected_slot,
                len: payload_bytes,
                slots_used,
            });
            self.rx_unread_slots += slots_used;
            self.rx_expected_slot = (self.rx_expected_slot + slots_used) % RING_SLOTS;
        } else if payload_bytes != 0 {
            return Err(Error::Protocol("nonzero payload with zero slots"));
        }
        Ok(())
    }

    fn drain_tx_nonblocking(&mut self) -> Result<()> {
        let mut buf = [WorkCompletion {
            wr_id: 0,
            status: WcStatus::Success,
            opcode: WcOpcode::RdmaWrite,
            byte_len: 0,
            tag_or_imm: 0,
            has_imm: false,
            qp_id: 0,
        }; 16];
        loop {
            let n = self.tx.poll(&mut buf)?;
            if n == 0 {
                break;
            }
            for &wc in &buf[..n] {
                self.handle_tx_completion(wc)?;
            }
        }
        Ok(())
    }

    fn drain_rx_nonblocking(&mut self) -> Result<()> {
        let mut buf = [WorkCompletion {
            wr_id: 0,
            status: WcStatus::Success,
            opcode: WcOpcode::RecvRdmaWithImm,
            byte_len: 0,
            tag_or_imm: 0,
            has_imm: false,
            qp_id: 0,
        }; 16];
        loop {
            let n = self.rx.poll(&mut buf)?;
            if n == 0 {
                break;
            }
            for &wc in &buf[..n] {
                self.handle_rx_completion(wc)?;
            }
        }
        Ok(())
    }

    fn drain_nonblocking(&mut self) -> Result<()> {
        self.drain_tx_nonblocking()?;
        self.drain_rx_nonblocking()
    }

    fn wait_one_tx(&mut self) -> Result<()> {
        let wc = self.tx.poll_blocking(TIMEOUT)?;
        self.handle_tx_completion(wc)
    }

    fn wait_tx_slot_free(&mut self, slot: usize) -> Result<()> {
        if self.tx_slot_busy[slot] || self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.drain_tx_nonblocking()?;
        }
        while self.tx_slot_busy[slot] || self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.wait_one_tx()?;
        }
        Ok(())
    }

    fn complete_all_sends(&mut self) -> Result<()> {
        if self.tx_inflight_ops > 0 {
            self.drain_tx_nonblocking()?;
        }
        while self.tx_inflight_ops > 0 {
            self.wait_one_tx()?;
        }
        Ok(())
    }

    fn send_credit_return(&mut self) -> Result<()> {
        let credits = self.take_credits();
        if credits == 0 {
            return Ok(());
        }
        while self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.wait_one_tx()?;
        }
        let imm = encode_imm(0, 0, credits);
        self.tx_inflight_ops += 1;
        self.qp
            .post_rdma_write_imm(CREDIT_WR, &self.tx_mr, 0..0, self.peer_rkey, 0, imm)
    }

    fn ensure_peer_credits(&mut self, needed: usize) -> Result<()> {
        while self.peer_credits < needed {
            self.drain_nonblocking()?;
            if self.peer_credits >= needed {
                break;
            }
            if self.credits_to_return > 0 {
                self.send_credit_return()?;
            }
            let wc = self.rx.poll_blocking(TIMEOUT)?;
            self.handle_rx_completion(wc)?;
        }
        Ok(())
    }

    fn send_staged(&mut self) -> Result<()> {
        if self.staged == 0 {
            return Ok(());
        }
        self.ensure_peer_credits(1)?;
        let slot = self.tx_head;
        self.wait_tx_slot_free(slot)?;
        let off = slot * SLOT_SIZE;
        let len = self.staged;
        let imm = encode_imm(len as u32, 1, self.take_credits());
        self.tx_slot_busy[slot] = true;
        self.tx_inflight_ops += 1;
        self.peer_credits -= 1;
        self.tx_head = (slot + 1) % RING_SLOTS;
        self.staged = 0;
        self.qp.post_rdma_write_imm(
            slot as u64,
            &self.tx_mr,
            off..off + len,
            self.peer_rkey,
            off as u64,
            imm,
        )
    }

    fn submit(&mut self) -> Result<()> {
        self.send_staged()?;
        self.complete_all_sends()
    }

    fn stage(&mut self, mut data: &[u8]) -> Result<()> {
        while !data.is_empty() {
            if self.staged == 0 && data.len() >= 2 * SLOT_SIZE && self.bulk_batch > 1 {
                self.ensure_peer_credits(1)?;
                let batch = compute_batch_slots(
                    data.len(),
                    self.tx_head,
                    self.peer_credits,
                    self.bulk_batch,
                );
                if batch >= 2 {
                    self.complete_all_sends()?;
                    let base_slot = self.tx_head;
                    let batch_bytes = batch * SLOT_SIZE;
                    let remote_off = (base_slot * SLOT_SIZE) as u64;
                    let imm = encode_imm(batch_bytes as u32, batch as u16, self.take_credits());
                    // SAFETY: `data[..batch_bytes]` remains live and immutable for the duration
                    // of `stage()`, and any error or unwind cancels `BORROWED_WR` before
                    // `borrowed_mr` drops.
                    let borrowed_mr = unsafe {
                        self.pd.reg_mr_local(
                            data.as_ptr() as *mut u8,
                            batch_bytes,
                            AccessFlags::LOCAL_READ,
                        )?
                    };
                    self.tx_inflight_ops += 1;
                    let post_res = self.qp.post_rdma_write_imm(
                        BORROWED_WR,
                        &borrowed_mr,
                        0..batch_bytes,
                        self.peer_rkey,
                        remote_off,
                        imm,
                    );
                    if let Err(err) = post_res {
                        self.tx_inflight_ops -= 1;
                        return Err(err);
                    }
                    self.peer_credits -= batch;
                    self.tx_head = (base_slot + batch) % RING_SLOTS;
                    let wait_res = catch_unwind(AssertUnwindSafe(|| self.complete_all_sends()));
                    match wait_res {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            self.qp.cancel_pending_wr(BORROWED_WR);
                            return Err(err);
                        }
                        Err(payload) => {
                            self.qp.cancel_pending_wr(BORROWED_WR);
                            std::panic::resume_unwind(payload);
                        }
                    }
                    data = &data[batch_bytes..];
                    self.drain_rx_nonblocking()?;
                    continue;
                }
            }

            if self.staged > 0 || data.len() < SLOT_SIZE {
                if self.staged == 0 {
                    self.wait_tx_slot_free(self.tx_head)?;
                }
                let take = data.len().min(SLOT_SIZE - self.staged);
                self.tx_mr
                    .write_bytes(self.tx_head * SLOT_SIZE + self.staged, &data[..take])?;
                self.staged += take;
                data = &data[take..];
                if self.staged == SLOT_SIZE {
                    self.send_staged()?;
                }
                continue;
            }

            self.ensure_peer_credits(1)?;
            let batch =
                compute_batch_slots(data.len(), self.tx_head, self.peer_credits, self.bulk_batch);
            let base_slot = self.tx_head;
            let batch_bytes = batch * SLOT_SIZE;
            self.peer_credits -= batch;
            self.tx_head = (base_slot + batch) % RING_SLOTS;

            for k in 0..batch {
                let slot = base_slot + k;
                let off = slot * SLOT_SIZE;
                self.wait_tx_slot_free(slot)?;
                self.tx_mr
                    .write_bytes(off, &data[k * SLOT_SIZE..(k + 1) * SLOT_SIZE])?;
                self.tx_slot_busy[slot] = true;
                self.tx_inflight_ops += 1;
                if k + 1 < batch {
                    self.qp.post_rdma_write(
                        slot as u64,
                        &self.tx_mr,
                        off..off + SLOT_SIZE,
                        self.peer_rkey,
                        off as u64,
                    )?;
                } else {
                    let imm = encode_imm(batch_bytes as u32, batch as u16, self.take_credits());
                    self.qp.post_rdma_write_imm(
                        slot as u64,
                        &self.tx_mr,
                        off..off + SLOT_SIZE,
                        self.peer_rkey,
                        off as u64,
                        imm,
                    )?;
                }
            }
            data = &data[batch_bytes..];
            self.drain_nonblocking()?;
        }
        Ok(())
    }

    fn receive(&mut self, mut data: &mut [u8], mut allow_idle: bool) -> Result<()> {
        // Flush pending request bytes without waiting on TX ACK so request TX
        // overlaps with peer compute and reply.
        if self.staged > 0 {
            self.send_staged()?;
        }
        while !data.is_empty() {
            while self.rx_ready.is_empty() {
                self.drain_rx_nonblocking()?;
                if !self.rx_ready.is_empty() {
                    break;
                }
                if self.credits_to_return > 0 {
                    self.send_credit_return()?;
                }
                let wc = if allow_idle {
                    self.rx.poll_blocking_idle(self.idle_spin, None)?
                } else {
                    self.rx.poll_blocking(TIMEOUT)?
                };
                self.handle_rx_completion(wc)?;
            }
            allow_idle = false;
            let span = *self.rx_ready.front().unwrap();
            let take = data.len().min(span.len - self.rx_cursor);
            let read_off = span.start_slot * SLOT_SIZE + self.rx_cursor;
            self.rx_mr.read_bytes(read_off, &mut data[..take])?;
            self.rx_cursor += take;
            data = &mut data[take..];
            if self.rx_cursor == span.len {
                self.rx_ready.pop_front();
                self.rx_unread_slots = self.rx_unread_slots.saturating_sub(span.slots_used);
                self.rx_cursor = 0;
                self.credits_to_return += span.slots_used as u16;
                if self.credits_to_return >= CREDIT_RETURN_THRESHOLD {
                    self.send_credit_return()?;
                }
            }
        }
        if self.tx_inflight_ops > 0 {
            self.drain_tx_nonblocking()?;
        }
        Ok(())
    }
}

fn exchange_ring_params(
    qp: &QueuePair,
    tx: &CompletionQueue,
    rx: &CompletionQueue,
    tx_mr: &OwnedMr,
    rx_mr: &OwnedMr,
    imm_mr: &OwnedMr,
) -> Result<u64> {
    let mut local_hs = [0u8; HANDSHAKE_BYTES];
    local_hs[0..4].copy_from_slice(&HANDSHAKE_MAGIC);
    local_hs[4..12].copy_from_slice(&rx_mr.rkey().to_le_bytes());
    local_hs[12..14].copy_from_slice(&(RING_SLOTS as u16).to_le_bytes());
    local_hs[14..16].copy_from_slice(&((SLOT_SIZE / 1024) as u16).to_le_bytes());

    tx_mr.write_bytes(0, &local_hs)?;
    qp.post_recv(HANDSHAKE_RECV_WR, rx_mr, 0..HANDSHAKE_BYTES, HANDSHAKE_TAG)?;
    qp.post_send(HANDSHAKE_SEND_WR, tx_mr, 0..HANDSHAKE_BYTES, HANDSHAKE_TAG)?;

    let tx_wc = tx.poll_blocking(TIMEOUT)?;
    if tx_wc.status != WcStatus::Success {
        return Err(Error::Disconnected);
    }
    if tx_wc.wr_id != HANDSHAKE_SEND_WR
        || tx_wc.opcode != WcOpcode::Send
        || tx_wc.qp_id != qp.id()
        || tx_wc.byte_len != HANDSHAKE_BYTES as u64
    {
        return Err(Error::Protocol("unexpected RPC handshake send completion"));
    }

    let rx_wc = rx.poll_blocking(TIMEOUT)?;
    if rx_wc.status != WcStatus::Success {
        return Err(Error::Disconnected);
    }
    if rx_wc.wr_id != HANDSHAKE_RECV_WR
        || rx_wc.opcode != WcOpcode::Recv
        || rx_wc.qp_id != qp.id()
        || rx_wc.tag_or_imm != HANDSHAKE_TAG
        || rx_wc.byte_len != HANDSHAKE_BYTES as u64
    {
        return Err(Error::Protocol("unexpected RPC handshake recv completion"));
    }

    let mut peer_hs = [0u8; HANDSHAKE_BYTES];
    rx_mr.read_bytes(0, &mut peer_hs)?;
    if peer_hs[0..4] != HANDSHAKE_MAGIC {
        return Err(Error::Protocol("RPC handshake magic mismatch"));
    }
    let peer_rkey = u64::from_le_bytes(peer_hs[4..12].try_into().unwrap());
    let peer_slots = u16::from_le_bytes(peer_hs[12..14].try_into().unwrap()) as usize;
    let peer_slot_kib = u16::from_le_bytes(peer_hs[14..16].try_into().unwrap()) as usize;
    if peer_rkey == 0 || peer_slots != RING_SLOTS || peer_slot_kib != SLOT_SIZE / 1024 {
        return Err(Error::Protocol("incompatible RPC ring parameters"));
    }

    for _ in 0..PREPOST_RECVS {
        qp.post_standing_recv(RECV_WR, imm_mr, 0..0, IMM_TAG)?;
    }
    Ok(peer_rkey)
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
                pd,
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
                tx_inflight_ops: 0,
                peer_credits: RING_SLOTS,
                staged: 0,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn imm_encoding_round_trips() {
        let cases = [
            (0u32, 0u16, 16u16),
            (64, 1, 0),
            (SLOT_SIZE as u32, 1, 1),
            (
                (DEFAULT_BULK_BATCH * SLOT_SIZE) as u32,
                DEFAULT_BULK_BATCH as u16,
                8,
            ),
        ];
        for (bytes, slots, credits) in cases {
            let imm = encode_imm(bytes, slots, credits);
            assert_eq!(decode_imm(imm), (bytes as usize, slots as usize, credits));
        }
    }

    #[test]
    fn batch_slots_respect_wrap_credits_and_limit() {
        assert_eq!(
            compute_batch_slots(32 * SLOT_SIZE, 0, RING_SLOTS, DEFAULT_BULK_BATCH),
            DEFAULT_BULK_BATCH
        );
        assert_eq!(
            compute_batch_slots(32 * SLOT_SIZE, 29, RING_SLOTS, DEFAULT_BULK_BATCH),
            3
        );
        assert_eq!(
            compute_batch_slots(32 * SLOT_SIZE, 0, 5, DEFAULT_BULK_BATCH),
            5
        );
        assert_eq!(
            compute_batch_slots(3 * SLOT_SIZE + 512, 0, RING_SLOTS, DEFAULT_BULK_BATCH),
            3
        );
        assert_eq!(compute_batch_slots(32 * SLOT_SIZE, 0, RING_SLOTS, 1), 1);
    }

    #[test]
    fn credit_ring_transfers_never_exceed_ring_bounds() {
        let mut tx_head = 0usize;
        let mut peer_credits = RING_SLOTS;
        let mut remaining = 64 * SLOT_SIZE;
        let mut batches = Vec::new();
        while remaining >= SLOT_SIZE {
            if peer_credits == 0 {
                // Simulate peer consuming half the ring and returning credits.
                peer_credits += CREDIT_RETURN_THRESHOLD as usize;
            }
            let batch = compute_batch_slots(remaining, tx_head, peer_credits, DEFAULT_BULK_BATCH);
            assert!(batch >= 1);
            assert!(tx_head + batch <= RING_SLOTS);
            batches.push((tx_head, batch));
            tx_head = (tx_head + batch) % RING_SLOTS;
            peer_credits -= batch;
            remaining -= batch * SLOT_SIZE;
        }
        assert_eq!(remaining, 0);
        assert_eq!(tx_head, 0);
        assert_eq!(batches.iter().map(|&(_, b)| b).sum::<usize>(), 64);
    }

    #[test]
    fn open_context_empty_path_uses_default_socket() {
        let empty = std::ffi::CString::new("").unwrap();
        // SAFETY: empty NUL-terminated C string lives for this call.
        let res = unsafe { open_context(empty.as_ptr()) };
        // On a host without a running daemon, both empty and null follow the default path.
        assert!(res.is_err() == Context::open_default().is_err());
    }
}
