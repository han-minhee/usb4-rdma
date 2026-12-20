//! Context, ProtectionDomain, CompletionQueue, and multi-window RDMA progress engine.

use crate::fast_hash::FastMap;
use crate::ipc::*;
use crate::{
    ChecksumMode, Error, Result,
    protocol::{CHUNK, EAGER_INLINE_MAX},
    rdma::{AccessFlags, DeviceAttr, EndpointHandle, WcOpcode, WcStatus, WorkCompletion},
};
use crate::{
    mr::{BorrowedMr, OwnedMr},
    qp::{ConnectionRequest, Listener, QueuePair},
};
use std::{
    collections::VecDeque,
    ffi::OsString,
    os::fd::OwnedFd,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub(crate) const MAX_PENDING_OPS: usize = 256;
pub(crate) const DEFAULT_OP_TIMEOUT: Duration = Duration::from_secs(30);
const PIPELINE_WINDOWS: usize = 8;

#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct FabricStats {
    pub node: u32,
    pub epoch: u64,
    pub ready: bool,
    pub tx_frames: u64,
    pub rx_frames: u64,
    pub forwarded_frames: u64,
    pub tx_payload_bytes: u64,
    pub rx_payload_bytes: u64,
    pub checksum_mode: ChecksumMode,
    pub oob_enabled: bool,
    pub oob_tx_packets: u64,
    pub oob_rx_packets: u64,
    pub max_hops: u32,
    pub transit_vcs: u32,
    pub link_count: u32,
}

#[derive(Clone, Copy)]
pub(crate) enum OpKind {
    Send {
        tag: u64,
        seq: u64,
    },
    Recv {
        tag: u64,
        standing: bool,
        mr_id: u64,
        mr_offset: u64,
    },
    RdmaWrite {
        rkey: u64,
        remote_offset: u64,
        imm: Option<u64>,
    },
    RdmaRead {
        rkey: u64,
        remote_offset: u64,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum LocalTarget {
    SharedMr { mr_id: u64, base_offset: u64 },
    RawPtr { addr: usize },
}

#[derive(Clone, Copy)]
pub(crate) struct InFlightSlots {
    items: [(usize, usize, usize); PIPELINE_WINDOWS],
    len: usize,
}

impl InFlightSlots {
    pub(crate) const fn new() -> Self {
        Self {
            items: [(0, 0, 0); PIPELINE_WINDOWS],
            len: 0,
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub(crate) fn get(&self, idx: usize) -> (usize, usize, usize) {
        self.items[idx]
    }

    #[inline]
    pub(crate) fn push(&mut self, item: (usize, usize, usize)) {
        debug_assert!(self.len < PIPELINE_WINDOWS);
        self.items[self.len] = item;
        self.len += 1;
    }

    #[inline]
    pub(crate) fn remove(&mut self, idx: usize) {
        debug_assert!(idx < self.len);
        for i in idx + 1..self.len {
            self.items[i - 1] = self.items[i];
        }
        self.len -= 1;
    }

    #[inline]
    pub(crate) fn iter(&self) -> std::slice::Iter<'_, (usize, usize, usize)> {
        self.items[..self.len].iter()
    }
}

pub(crate) struct PendingOp {
    pub id: u64,
    pub wr_id: u64,
    pub cq_id: u64,
    pub qp_id: u64,
    pub peer: u32,
    pub connection: u64,
    pub kind: OpKind,
    pub target: LocalTarget,
    pub total_len: usize,
    pub cursor: usize,
    pub completed: usize,
    pub current_window: usize,
    pub wire_request: u64,
    pub slot: Option<usize>,
    pub in_flight: InFlightSlots,
    pub posted_zero: bool,
    pub err_status: Option<i32>,
    pub started: Instant,
}

pub(crate) struct ContextInner {
    pub client: Client,
    pub last_alive: Instant,
    pub last_now: Instant,
    pub poll_count: u32,
    failed: bool,
    pub next_cq_id: u64,
    pub next_listener_low: u32,
    pub next_local_mr_key: u64,
    pub next_wire_request: u32,
    pub next_op_id: u64,
    pub cqs: FastMap<u64, VecDeque<WorkCompletion>>,
    pub qp_send_seq: FastMap<u64, u64>,
    pub qp_ordered_ops: FastMap<u64, VecDeque<(u64, bool)>>,
    pub ops: Vec<PendingOp>,
    pub reap_slots: Vec<usize>,
    finished_ops: Vec<(u64, WorkCompletion)>,
    pub op_timeout: Duration,
}

impl ContextInner {
    pub fn alloc_wire_request(&mut self) -> u64 {
        let low = self.next_wire_request;
        self.next_wire_request = low.wrapping_add(1).max(1);
        ((self.client.welcome.node as u64) << 48)
            | ((self.client.welcome.client & 0xFFFF) << 32)
            | (low as u64)
    }

    pub fn push_wc(&mut self, cq_id: u64, wc: WorkCompletion) {
        if let Some(q) = self.cqs.get_mut(&cq_id) {
            q.push_back(wc);
        }
    }

    pub(crate) fn can_enqueue(&self) -> Result<()> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        if self.ops.len() >= MAX_PENDING_OPS {
            return Err(Error::Exhausted);
        }
        Ok(())
    }

    pub fn enqueue_op(&mut self, op: PendingOp) -> Result<()> {
        self.can_enqueue()?;
        let id = op.id;
        let qp_id = op.qp_id;
        let ordered_send = matches!(op.kind, OpKind::Send { .. } | OpKind::RdmaWrite { .. });
        let is_barrier = matches!(
            op.kind,
            OpKind::Send { .. } | OpKind::RdmaWrite { imm: Some(_), .. }
        );
        self.ops.push(op);
        if ordered_send {
            self.qp_ordered_ops
                .entry(qp_id)
                .or_default()
                .push_back((id, is_barrier));
        }
        self.last_now = Instant::now();
        self.drive_all()
    }

    fn can_step_ordered(&self, qp_id: u64, op_id: u64, is_barrier: bool) -> bool {
        let Some(q) = self.qp_ordered_ops.get(&qp_id) else {
            return true;
        };
        if is_barrier {
            return q.front().is_some_and(|&(fid, _)| fid == op_id);
        }
        // Plain RDMA writes without immediate fence can pipeline up to 16 ops concurrently
        // behind no unfinished Send or WithImm barrier.
        for &(qid, qbarrier) in q.iter().take(16) {
            if qid == op_id {
                return true;
            }
            if qbarrier {
                return false;
            }
        }
        false
    }

    pub(crate) fn fail_pending(&mut self) {
        self.failed = true;
        self.qp_ordered_ops.clear();
        let ops = std::mem::take(&mut self.ops);
        for op in ops {
            self.push_wc(
                op.cq_id,
                WorkCompletion {
                    wr_id: op.wr_id,
                    status: WcStatus::TransportErr,
                    opcode: op_to_wc_opcode(op.kind, false),
                    byte_len: 0,
                    tag_or_imm: 0,
                    has_imm: false,
                    qp_id: op.qp_id,
                },
            );
        }
    }

    pub(crate) fn reap_abandoned_slots(&mut self) {
        let mut i = 0;
        while i < self.reap_slots.len() {
            let slot = self.reap_slots[i];
            match self.client.state(slot) {
                Ok(COMPLETE | FAILED) => {
                    let _ = self.client.finish(slot);
                    self.reap_slots.swap_remove(i);
                }
                Ok(READY) => {
                    let _ = self.client.consume(slot);
                    i += 1;
                }
                Err(_) => {
                    self.reap_slots.swap_remove(i);
                }
                _ => i += 1,
            }
        }
    }

    /// Drive all active operations across every QP/CQ so out-of-order polling never deadlocks.
    pub fn drive_all(&mut self) -> Result<()> {
        if self.failed {
            return Ok(());
        }
        if !self.reap_slots.is_empty() {
            self.reap_abandoned_slots();
        }
        let now = if (self.poll_count & 31) == 0 {
            let t = Instant::now();
            self.last_now = t;
            t
        } else {
            self.last_now
        };
        self.poll_count = self.poll_count.wrapping_add(1);
        if now.saturating_duration_since(self.last_alive) >= Duration::from_millis(20) {
            if self.client.alive().is_err() {
                self.fail_pending();
                return Ok(());
            }
            self.last_alive = now;
        }
        let mut ops = std::mem::take(&mut self.ops);
        let mut finished = std::mem::take(&mut self.finished_ops);
        let mut timed_out_mr_live = false;
        let result = (|| {
            for op in &mut ops {
                let id = op.id;
                let (ordered, is_barrier) = match op.kind {
                    OpKind::Send { .. } => (true, true),
                    OpKind::RdmaWrite { imm, .. } => (true, imm.is_some()),
                    _ => (false, false),
                };
                if ordered && !self.can_step_ordered(op.qp_id, id, is_barrier) {
                    continue;
                }
                // The daemon bounds the transfer once a standing receive has matched.
                let completion = if !matches!(op.kind, OpKind::Recv { standing: true, .. })
                    && now.saturating_duration_since(op.started) > self.op_timeout
                {
                    if let Some(slot) = op.slot.take() {
                        self.reap_slots.push(slot);
                        if matches!(op.kind, OpKind::Recv { mr_id, .. } if mr_id != 0) {
                            timed_out_mr_live = true;
                        }
                    }
                    for &(slot, _, _) in op.in_flight.iter() {
                        self.reap_slots.push(slot);
                        if matches!(op.kind, OpKind::RdmaRead { .. })
                            && matches!(op.target, LocalTarget::SharedMr { .. })
                        {
                            timed_out_mr_live = true;
                        }
                    }
                    op.in_flight = InFlightSlots::new();
                    Some(WorkCompletion {
                        wr_id: op.wr_id,
                        status: WcStatus::TransportErr,
                        opcode: op_to_wc_opcode(op.kind, false),
                        byte_len: 0,
                        tag_or_imm: 0,
                        has_imm: false,
                        qp_id: op.qp_id,
                    })
                } else {
                    self.step_op(op, now)?
                };
                if let Some(wc) = completion {
                    finished.push((id, wc));
                }
            }
            Ok(())
        })();

        if !finished.is_empty() {
            self.last_now = Instant::now();
        }
        for (id, wc) in finished.drain(..) {
            if let Some(pos) = ops.iter().position(|o| o.id == id) {
                let op = ops.swap_remove(pos);
                self.push_wc(op.cq_id, wc);
                if let Some(q) = self.qp_ordered_ops.get_mut(&op.qp_id) {
                    if let Some(qpos) = q.iter().position(|&(qid, _)| qid == id) {
                        q.remove(qpos);
                    }
                    if matches!(op.kind, OpKind::RdmaWrite { .. }) && wc.status != WcStatus::Success
                    {
                        let mut canceled_sends = 0usize;
                        let mut i = 0usize;
                        while i < q.len() {
                            let queued_id = q[i].0;
                            if let Some(opos) = ops.iter().position(|o| {
                                o.id == queued_id && o.slot.is_none() && o.in_flight.is_empty()
                            }) {
                                q.remove(i);
                                let dependent = ops.swap_remove(opos);
                                canceled_sends +=
                                    usize::from(matches!(dependent.kind, OpKind::Send { .. }));
                                if let Some(cq) = self.cqs.get_mut(&dependent.cq_id) {
                                    cq.push_back(WorkCompletion {
                                        wr_id: dependent.wr_id,
                                        status: wc.status,
                                        opcode: op_to_wc_opcode(dependent.kind, false),
                                        byte_len: 0,
                                        tag_or_imm: 0,
                                        has_imm: false,
                                        qp_id: dependent.qp_id,
                                    });
                                }
                            } else {
                                i += 1;
                            }
                        }
                        if canceled_sends > 0
                            && let Some(seq) = self.qp_send_seq.get_mut(&op.qp_id)
                        {
                            *seq -= canceled_sends as u64;
                        }
                    }
                    if q.is_empty() {
                        self.qp_ordered_ops.remove(&op.qp_id);
                    }
                }
            }
        }
        self.ops = ops;
        self.finished_ops = finished;
        if timed_out_mr_live
            || matches!(
                result,
                Err(Error::Io(_) | Error::Disconnected | Error::Protocol(_))
            )
        {
            self.fail_pending();
            if timed_out_mr_live || matches!(result, Err(Error::Io(_) | Error::Disconnected)) {
                return Ok(());
            }
        }
        result
    }

    fn step_op(&mut self, op: &mut PendingOp, now: Instant) -> Result<Option<WorkCompletion>> {
        match op.kind {
            OpKind::Send { tag, seq } => {
                if let Some(slot) = op.slot {
                    match self.client.state(slot)? {
                        COMPLETE | FAILED => {
                            let d = self.client.finish(slot)?;
                            op.slot = None;
                            if d.status != STATUS_OK {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::from_ipc_status(d.status),
                                    opcode: WcOpcode::Send,
                                    byte_len: 0,
                                    tag_or_imm: tag,
                                    has_imm: false,
                                    qp_id: op.qp_id,
                                }));
                            }
                            if matches!(op.target, LocalTarget::SharedMr { .. })
                                && d.length == 0
                                && d.offset == op.total_len as u64
                            {
                                op.cursor = op.total_len;
                            } else {
                                op.cursor += op.current_window;
                            }
                            op.started = now;
                            if op.cursor == op.total_len {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::Success,
                                    opcode: WcOpcode::Send,
                                    byte_len: op.total_len as u64,
                                    tag_or_imm: tag,
                                    has_imm: false,
                                    qp_id: op.qp_id,
                                }));
                            }
                        }
                        _ => return Ok(None),
                    }
                }
                let win = (op.total_len - op.cursor).min(WINDOW);
                let (local_mr_id, local_offset, inline): (u64, u64, &[u8]) = match op.target {
                    LocalTarget::SharedMr { mr_id, base_offset } => {
                        (mr_id, base_offset + op.cursor as u64, &[])
                    }
                    LocalTarget::RawPtr { addr } => {
                        let slice = if win == 0 {
                            &[]
                        } else {
                            // SAFETY: caller's `BorrowedMr` remains readable until send completion.
                            unsafe {
                                std::slice::from_raw_parts((addr as *const u8).add(op.cursor), win)
                            }
                        };
                        (0, 0, slice)
                    }
                };
                let d = Descriptor {
                    op: OP_SEND,
                    peer: op.peer,
                    connection: op.connection,
                    request: op.wire_request,
                    listener: if op.cursor == 0 { seq } else { 0 },
                    offset: op.cursor as u64,
                    total: op.total_len as u64,
                    tag_or_imm: tag,
                    local_mr_id,
                    local_offset,
                    length: win as u32,
                    flags: if local_mr_id != 0 && op.cursor == 0 && op.total_len > WINDOW {
                        FLAG_IPC_SEND_REGISTERED
                    } else {
                        0
                    },
                    ..Default::default()
                };
                if let Some(slot) = self.client.post(d, inline)? {
                    op.slot = Some(slot);
                    op.current_window = win;
                    op.started = now;
                }
                Ok(None)
            }
            OpKind::Recv {
                tag,
                standing,
                mr_id,
                mr_offset,
            } => {
                if let Some(slot) = op.slot {
                    match self.client.state(slot)? {
                        READY => {
                            let (payload, _) = self.client.ready_payload(slot)?;
                            let n = payload.len();
                            if op.cursor.checked_add(n).is_none_or(|e| e > op.total_len) {
                                return Err(Error::Protocol("recv overflow"));
                            }
                            if n > 0 {
                                match op.target {
                                    LocalTarget::RawPtr { addr } => {
                                        // SAFETY: the application-owned target is writable until
                                        // completion and disjoint from the private IPC arena.
                                        unsafe {
                                            std::ptr::copy_nonoverlapping(
                                                payload.as_ptr(),
                                                (addr as *mut u8).add(op.cursor),
                                                n,
                                            );
                                        }
                                    }
                                    LocalTarget::SharedMr { .. } => {
                                        unreachable!("recv target stores raw mapping address");
                                    }
                                }
                            }
                            op.cursor += n;
                            op.started = now;
                            self.client.consume(slot)?;
                            return Ok(None);
                        }
                        COMPLETE | FAILED => {
                            if self.client.state(slot)? == COMPLETE
                                && mr_id == 0
                                && let LocalTarget::RawPtr { addr } = op.target
                            {
                                let (payload, inline_d) = self.client.completed_payload(slot)?;
                                if inline_d.flags & FLAG_IPC_INLINE_READY != 0
                                    && !payload.is_empty()
                                {
                                    let n = payload.len();
                                    if op.cursor.checked_add(n).is_none_or(|e| e > op.total_len) {
                                        return Err(Error::Protocol("recv overflow"));
                                    }
                                    // SAFETY: application target remains writable until completion
                                    // and is disjoint from the IPC shared-memory slot.
                                    unsafe {
                                        std::ptr::copy_nonoverlapping(
                                            payload.as_ptr(),
                                            (addr as *mut u8).add(op.cursor),
                                            n,
                                        );
                                    }
                                    op.cursor += n;
                                }
                            }
                            let d = self.client.finish(slot)?;
                            op.slot = None;
                            if d.status != STATUS_OK {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::from_ipc_status(d.status),
                                    opcode: WcOpcode::Recv,
                                    byte_len: 0,
                                    tag_or_imm: tag,
                                    has_imm: false,
                                    qp_id: op.qp_id,
                                }));
                            }
                            if d.flags & FLAG_IPC_RECV_IMM != 0 {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::Success,
                                    opcode: WcOpcode::RecvRdmaWithImm,
                                    byte_len: d.total,
                                    tag_or_imm: d.tag_or_imm,
                                    has_imm: true,
                                    qp_id: op.qp_id,
                                }));
                            }
                            return Ok(Some(WorkCompletion {
                                wr_id: op.wr_id,
                                status: WcStatus::Success,
                                opcode: WcOpcode::Recv,
                                byte_len: d.total,
                                tag_or_imm: d.tag_or_imm,
                                has_imm: false,
                                qp_id: op.qp_id,
                            }));
                        }
                        _ => return Ok(None),
                    }
                }
                let inline_flag = if mr_id == 0 && matches!(op.target, LocalTarget::RawPtr { .. }) {
                    FLAG_IPC_INLINE_READY
                } else {
                    0
                };
                let d = Descriptor {
                    op: OP_RECV,
                    peer: op.peer,
                    connection: op.connection,
                    request: op.id,
                    total: op.total_len as u64,
                    tag_or_imm: tag,
                    local_mr_id: mr_id,
                    local_offset: mr_offset,
                    flags: if standing { FLAG_IPC_RECV_STANDING } else { 0 } | inline_flag,
                    ..Default::default()
                };
                if let Some(slot) = self.client.post(d, &[])? {
                    op.slot = Some(slot);
                    op.started = now;
                }
                Ok(None)
            }
            OpKind::RdmaWrite {
                rkey,
                remote_offset,
                imm,
            } => {
                let mut i = 0;
                while i < op.in_flight.len() {
                    let (slot, _off, win) = op.in_flight.get(i);
                    if matches!(self.client.state(slot)?, COMPLETE | FAILED) {
                        let d = self.client.finish(slot)?;
                        op.in_flight.remove(i);
                        op.started = now;
                        if d.status != STATUS_OK {
                            op.err_status.get_or_insert(d.status);
                        } else {
                            op.completed += win;
                        }
                    } else {
                        i += 1;
                    }
                }
                if op.in_flight.is_empty() {
                    if let Some(status) = op.err_status {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::from_ipc_status(status),
                            opcode: WcOpcode::RdmaWrite,
                            byte_len: 0,
                            tag_or_imm: imm.unwrap_or(0),
                            has_imm: imm.is_some(),
                            qp_id: op.qp_id,
                        }));
                    }
                    if op.completed == op.total_len
                        && (op.total_len > 0 || op.posted_zero)
                        && (imm.is_none() || op.posted_zero)
                    {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::Success,
                            opcode: WcOpcode::RdmaWrite,
                            byte_len: op.total_len as u64,
                            tag_or_imm: imm.unwrap_or(0),
                            has_imm: imm.is_some(),
                            qp_id: op.qp_id,
                        }));
                    }
                }
                if op.err_status.is_some() {
                    return Ok(None);
                }
                let max_inflight = if op.total_len > WINDOW {
                    PIPELINE_WINDOWS
                } else {
                    1
                };
                while op.in_flight.len() < max_inflight {
                    let post_imm_fence = imm.is_some()
                        && op.total_len > WINDOW
                        && op.cursor == op.total_len
                        && op.in_flight.is_empty()
                        && !op.posted_zero;
                    let post_zero = op.total_len == 0 && !op.posted_zero;
                    if op.cursor >= op.total_len && !post_imm_fence && !post_zero {
                        break;
                    }
                    let win = if post_imm_fence || post_zero {
                        0
                    } else {
                        (op.total_len - op.cursor).min(WINDOW)
                    };
                    let attach_imm =
                        imm.is_some() && (post_imm_fence || post_zero || op.total_len <= WINDOW);
                    let wire_req = self.alloc_wire_request();
                    let (local_mr_id, local_offset, inline): (u64, u64, &[u8]) = if win == 0 {
                        match op.target {
                            LocalTarget::SharedMr { mr_id, .. } => (mr_id, 0, &[]),
                            LocalTarget::RawPtr { .. } => (0, 0, &[]),
                        }
                    } else {
                        match op.target {
                            LocalTarget::SharedMr { mr_id, base_offset } => {
                                (mr_id, base_offset + op.cursor as u64, &[])
                            }
                            LocalTarget::RawPtr { addr } => {
                                // SAFETY: caller's `BorrowedMr` remains valid and readable until completion.
                                let slice = unsafe {
                                    std::slice::from_raw_parts(
                                        (addr as *const u8).add(op.cursor),
                                        win,
                                    )
                                };
                                (0, 0, slice)
                            }
                        }
                    };
                    let rem_off = remote_offset
                        .checked_add(op.cursor as u64)
                        .ok_or(Error::InvalidArg("remote offset overflow"))?;
                    let d = Descriptor {
                        op: OP_RDMA_WRITE,
                        peer: op.peer,
                        connection: op.connection,
                        request: wire_req,
                        listener: op.total_len as u64,
                        offset: 0,
                        total: win as u64,
                        rkey,
                        remote_offset: rem_off,
                        local_mr_id,
                        local_offset,
                        length: win as u32,
                        tag_or_imm: if attach_imm { imm.unwrap_or(0) } else { 0 },
                        flags: if attach_imm { FLAG_IPC_WITH_IMM } else { 0 },
                        ..Default::default()
                    };
                    if let Some(slot) = self.client.post(d, inline)? {
                        op.in_flight.push((slot, op.cursor, win));
                        op.cursor += win;
                        if attach_imm || post_zero {
                            op.posted_zero = true;
                        }
                        op.started = now;
                    } else {
                        break;
                    }
                }
                Ok(None)
            }
            OpKind::RdmaRead {
                rkey,
                remote_offset,
            } => {
                let mut i = 0;
                while i < op.in_flight.len() {
                    let (slot, off, win) = op.in_flight.get(i);
                    match self.client.state(slot)? {
                        READY => {
                            let (payload, _) = self.client.ready_payload(slot)?;
                            if payload.len() != win {
                                return Err(Error::Protocol("RDMA read payload length mismatch"));
                            }
                            if win > 0
                                && let LocalTarget::RawPtr { addr } = op.target
                            {
                                // SAFETY: borrowed destination range stays valid and writable until completion.
                                unsafe {
                                    std::ptr::copy_nonoverlapping(
                                        payload.as_ptr(),
                                        (addr as *mut u8).add(off),
                                        win,
                                    );
                                }
                            }
                            op.started = now;
                            self.client.consume(slot)?;
                            i += 1;
                        }
                        COMPLETE | FAILED => {
                            let state = self.client.state(slot)?;
                            if state == COMPLETE
                                && let LocalTarget::RawPtr { addr } = op.target
                            {
                                let (payload, inline_d) = self.client.completed_payload(slot)?;
                                if inline_d.flags & FLAG_IPC_INLINE_READY != 0 {
                                    if payload.len() != win {
                                        let _ = self.client.finish(slot);
                                        op.in_flight.remove(i);
                                        return Err(Error::Protocol(
                                            "RDMA read inline payload length mismatch",
                                        ));
                                    }
                                    if win > 0 {
                                        // SAFETY: borrowed destination stays valid until completion.
                                        unsafe {
                                            std::ptr::copy_nonoverlapping(
                                                payload.as_ptr(),
                                                (addr as *mut u8).add(off),
                                                win,
                                            );
                                        }
                                    }
                                }
                            }
                            let d = self.client.finish(slot)?;
                            op.in_flight.remove(i);
                            op.started = now;
                            if d.status != STATUS_OK {
                                op.err_status.get_or_insert(d.status);
                            } else {
                                op.completed += win;
                            }
                        }
                        _ => i += 1,
                    }
                }
                if op.in_flight.is_empty() {
                    if let Some(status) = op.err_status {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::from_ipc_status(status),
                            opcode: WcOpcode::RdmaRead,
                            byte_len: 0,
                            tag_or_imm: 0,
                            has_imm: false,
                            qp_id: op.qp_id,
                        }));
                    }
                    if op.completed == op.total_len && (op.total_len > 0 || op.posted_zero) {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::Success,
                            opcode: WcOpcode::RdmaRead,
                            byte_len: op.total_len as u64,
                            tag_or_imm: 0,
                            has_imm: false,
                            qp_id: op.qp_id,
                        }));
                    }
                }
                if op.err_status.is_some() {
                    return Ok(None);
                }
                let max_inflight = if op.total_len > WINDOW {
                    PIPELINE_WINDOWS
                } else {
                    1
                };
                while op.in_flight.len() < max_inflight
                    && (op.cursor < op.total_len || (op.total_len == 0 && !op.posted_zero))
                {
                    let win = (op.total_len - op.cursor).min(WINDOW);
                    let wire_req = self.alloc_wire_request();
                    let (local_mr_id, local_offset) = match op.target {
                        LocalTarget::SharedMr { mr_id, base_offset } => {
                            (mr_id, base_offset + op.cursor as u64)
                        }
                        LocalTarget::RawPtr { .. } => (0, 0),
                    };
                    let rem_off = remote_offset
                        .checked_add(op.cursor as u64)
                        .ok_or(Error::InvalidArg("remote offset overflow"))?;
                    let d = Descriptor {
                        op: OP_RDMA_READ,
                        peer: op.peer,
                        connection: op.connection,
                        request: wire_req,
                        offset: 0,
                        total: win as u64,
                        rkey,
                        remote_offset: rem_off,
                        local_mr_id,
                        local_offset,
                        length: win as u32,
                        flags: if local_mr_id == 0 {
                            FLAG_IPC_INLINE_READY
                        } else {
                            0
                        },
                        ..Default::default()
                    };
                    if let Some(slot) = self.client.post(d, &[])? {
                        op.in_flight.push((slot, op.cursor, win));
                        op.cursor += win;
                        op.posted_zero = true;
                        op.started = now;
                    } else {
                        break;
                    }
                }
                Ok(None)
            }
        }
    }
}

fn op_to_wc_opcode(kind: OpKind, recv_imm: bool) -> WcOpcode {
    match kind {
        OpKind::Send { .. } => WcOpcode::Send,
        OpKind::Recv { .. } if recv_imm => WcOpcode::RecvRdmaWithImm,
        OpKind::Recv { .. } => WcOpcode::Recv,
        OpKind::RdmaWrite { .. } => WcOpcode::RdmaWrite,
        OpKind::RdmaRead { .. } => WcOpcode::RdmaRead,
    }
}

/// Connection to a local `usb4-rdmad` daemon.
#[derive(Clone)]
pub struct Context {
    pub(crate) inner: Arc<Mutex<ContextInner>>,
}

impl Context {
    /// Connect to a daemon at the given Unix socket path.
    ///
    /// # Errors
    /// Returns an error if the socket cannot be opened or the daemon rejects
    /// the IPC handshake.
    pub fn open(socket: impl AsRef<Path>) -> Result<Self> {
        let client = Client::connect(socket.as_ref())?;
        let now = Instant::now();
        Ok(Self {
            inner: Arc::new(Mutex::new(ContextInner {
                client,
                last_alive: now,
                last_now: now,
                poll_count: 0,
                failed: false,
                next_cq_id: 1,
                next_listener_low: 1,
                next_local_mr_key: 1u64 << 63,
                next_wire_request: 1,
                next_op_id: 1,
                cqs: FastMap::with_capacity_and_hasher(8, Default::default()),
                qp_send_seq: FastMap::with_capacity_and_hasher(8, Default::default()),
                qp_ordered_ops: FastMap::with_capacity_and_hasher(8, Default::default()),
                ops: Vec::with_capacity(MAX_PENDING_OPS),
                reap_slots: Vec::new(),
                finished_ops: Vec::with_capacity(MAX_PENDING_OPS),
                op_timeout: DEFAULT_OP_TIMEOUT,
            })),
        })
    }

    /// Connect to the daemon at [`default_socket_path`].
    ///
    /// Uses `USB4_RDMA_SOCKET` when set and non-empty, otherwise
    /// `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`.
    ///
    /// # Errors
    /// Propagates any error from [`Self::open`].
    pub fn open_default() -> Result<Self> {
        Self::open(default_socket_path())
    }

    pub fn query_device(&self) -> Result<DeviceAttr> {
        let inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let w = inner.client.welcome;
        Ok(DeviceAttr {
            node_id: w.node,
            epoch: w.epoch,
            topology_digest: w.digest,
            max_window_bytes: WINDOW as u32,
            max_chunk_bytes: CHUNK as u32,
            max_eager_bytes: EAGER_INLINE_MAX as u32,
            max_mr_count: MAX_CLIENT_MRS as u32,
            supports_one_sided_rdma: true,
            supports_dmabuf: true,
            zero_copy_dma: false,
        })
    }

    pub fn stats(&self) -> Result<FabricStats> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let slot = inner
            .client
            .post(
                Descriptor {
                    op: OP_STATS,
                    ..Default::default()
                },
                &[],
            )?
            .ok_or(Error::Exhausted)?;
        let start = Instant::now();
        let mut last_alive = start;
        while !matches!(inner.client.state(slot)?, COMPLETE | FAILED) {
            let now = Instant::now();
            if now.saturating_duration_since(start) > Duration::from_secs(5) {
                inner.reap_slots.push(slot);
                return Err(Error::Timeout);
            }
            if now.saturating_duration_since(last_alive) >= Duration::from_millis(10) {
                inner.client.alive()?;
                last_alive = now;
            }
            std::thread::yield_now();
        }
        let d = inner.client.finish(slot)?;
        if d.status != STATUS_OK {
            return Err(Error::RemoteError(d.status));
        }
        let meta = unpack_stats_meta(d.rkey);
        Ok(FabricStats {
            node: inner.client.welcome.node,
            epoch: inner.client.welcome.epoch,
            ready: d.flags == 1,
            tx_frames: d.connection,
            rx_frames: d.request,
            forwarded_frames: d.listener,
            tx_payload_bytes: d.total,
            rx_payload_bytes: d.offset,
            checksum_mode: if meta.checksum_full {
                ChecksumMode::FullPayload
            } else {
                ChecksumMode::HeaderOnly
            },
            oob_enabled: meta.oob_enabled,
            oob_tx_packets: d.remote_offset,
            oob_rx_packets: d.tag_or_imm,
            max_hops: u32::from(meta.max_hops),
            transit_vcs: u32::from(meta.transit_vcs),
            link_count: u32::from(meta.link_count),
        })
    }

    pub fn alloc_pd(&self) -> ProtectionDomain {
        ProtectionDomain {
            inner: self.inner.clone(),
        }
    }

    pub fn create_cq(&self) -> Result<CompletionQueue> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let id = inner.next_cq_id;
        inner.next_cq_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        inner.cqs.insert(id, VecDeque::new());
        Ok(CompletionQueue {
            inner: self.inner.clone(),
            id,
        })
    }
}

/// Protection domain owning memory registrations, listeners, and queue pairs.
#[derive(Clone)]
pub struct ProtectionDomain {
    pub(crate) inner: Arc<Mutex<ContextInner>>,
}

impl ProtectionDomain {
    /// Allocate a shared-memory region mapped into both the caller and the daemon.
    /// Supports `LOCAL_READ`, `LOCAL_WRITE`, `REMOTE_READ`, and `REMOTE_WRITE`.
    pub fn alloc_mr(&self, len: usize, access: AccessFlags) -> Result<OwnedMr> {
        OwnedMr::allocate(self.inner.clone(), len, access)
    }

    /// Register an existing caller-owned `memfd`/shared-memory FD with the daemon.
    pub fn reg_mr_fd(&self, fd: OwnedFd, len: usize, access: AccessFlags) -> Result<OwnedMr> {
        OwnedMr::from_fd(self.inner.clone(), fd, len, access)
    }

    /// Register a Linux `dma-buf` FD (e.g. GPU/UMA export) with `DMA_BUF_IOCTL_SYNC` coherency.
    pub fn reg_mr_dmabuf(&self, fd: OwnedFd, len: usize, access: AccessFlags) -> Result<OwnedMr> {
        OwnedMr::from_dmabuf_fd(self.inner.clone(), fd, len, access)
    }

    /// Borrow an arbitrary host buffer for local operations (`LOCAL_READ | LOCAL_WRITE` only).
    ///
    /// # Safety
    /// `ptr..ptr+len` must remain valid and live until the returned `BorrowedMr` and all
    /// operations using it have completed.
    pub unsafe fn reg_mr_local(
        &self,
        ptr: *mut u8,
        len: usize,
        access: AccessFlags,
    ) -> Result<BorrowedMr> {
        let lkey = {
            let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
            let k = inner.next_local_mr_key;
            inner.next_local_mr_key = k.checked_add(1).ok_or(Error::Exhausted)?;
            k
        };
        // SAFETY: caller upholds buffer lifetime and access contract.
        unsafe { BorrowedMr::new(ptr, len, access, lkey) }
    }

    pub fn listen(&self) -> Result<Listener> {
        Listener::new(self.inner.clone())
    }

    pub fn connect(
        &self,
        remote: &EndpointHandle,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
    ) -> Result<QueuePair> {
        self.begin_connect(remote, send_cq, recv_cq)?
            .wait(Duration::from_secs(15))
    }

    /// Post a connection request without waiting for the remote accept.
    pub fn begin_connect(
        &self,
        remote: &EndpointHandle,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
    ) -> Result<ConnectionRequest> {
        {
            let state = self.inner.lock().map_err(|_| Error::Disconnected)?;
            if remote.epoch != state.client.welcome.epoch {
                return Err(Error::Protocol("remote handle epoch mismatch"));
            }
        }
        ConnectionRequest::post(
            self.inner.clone(),
            Descriptor {
                op: OP_CONNECT,
                peer: remote.node_id,
                total: remote.listener_id,
                ..Default::default()
            },
            send_cq,
            recv_cq,
        )
    }
}

/// Queue receiving completed work requests (`WorkCompletion`).
pub struct CompletionQueue {
    pub(crate) inner: Arc<Mutex<ContextInner>>,
    pub(crate) id: u64,
}

impl CompletionQueue {
    pub fn poll(&self, out: &mut [WorkCompletion]) -> Result<usize> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        inner.drive_all()?;
        let Some(q) = inner.cqs.get_mut(&self.id) else {
            return Err(Error::Stale);
        };
        let mut n = 0;
        while n < out.len() {
            let Some(wc) = q.pop_front() else {
                break;
            };
            out[n] = wc;
            n += 1;
        }
        Ok(n)
    }

    pub fn poll_one(&self) -> Result<Option<WorkCompletion>> {
        let mut buf = [WorkCompletion {
            wr_id: 0,
            status: WcStatus::Success,
            opcode: WcOpcode::Send,
            byte_len: 0,
            tag_or_imm: 0,
            has_imm: false,
            qp_id: 0,
        }; 1];
        let n = self.poll(&mut buf)?;
        Ok((n == 1).then_some(buf[0]))
    }

    /// Pop one completion without re-driving the progress engine.
    pub(crate) fn poll_cached_one(&self) -> Result<Option<WorkCompletion>> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let Some(q) = inner.cqs.get_mut(&self.id) else {
            return Err(Error::Stale);
        };
        Ok(q.pop_front())
    }

    /// Drive progress once and pop up to one completion from each queue under a single lock.
    pub(crate) fn poll_pair(
        &self,
        other: &CompletionQueue,
    ) -> Result<(Option<WorkCompletion>, Option<WorkCompletion>)> {
        if !Arc::ptr_eq(&self.inner, &other.inner) {
            return Err(Error::InvalidArg(
                "completion queues belong to different contexts",
            ));
        }
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        inner.drive_all()?;
        let first = inner.cqs.get_mut(&self.id).ok_or(Error::Stale)?.pop_front();
        let second = inner
            .cqs
            .get_mut(&other.id)
            .ok_or(Error::Stale)?
            .pop_front();
        Ok((first, second))
    }

    pub fn poll_blocking(&self, timeout: Duration) -> Result<WorkCompletion> {
        self.poll_blocking_idle(Duration::from_micros(500), Some(timeout))
    }

    pub fn poll_blocking_idle(
        &self,
        spin_budget: Duration,
        timeout: Option<Duration>,
    ) -> Result<WorkCompletion> {
        if let Some(wc) = self.poll_one()? {
            return Ok(wc);
        }
        let start = Instant::now();
        let spin_limit = timeout.map_or(spin_budget, |t| spin_budget.min(t));
        let mut spins: u32 = 0;
        if spin_limit > Duration::ZERO {
            loop {
                if let Some(wc) = self.poll_one()? {
                    return Ok(wc);
                }
                spins = spins.wrapping_add(1);
                if (spins & 31) == 0 && start.elapsed() >= spin_limit {
                    break;
                }
                std::hint::spin_loop();
            }
        }
        loop {
            if let Some(t) = timeout
                && start.elapsed() >= t
            {
                return Err(Error::Timeout);
            }
            let wake_fd = {
                let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
                inner.last_now = Instant::now();
                inner.client.enter_client_wait();
                let res = (|| {
                    inner.drive_all()?;
                    let q = inner.cqs.get_mut(&self.id).ok_or(Error::Stale)?;
                    let wc = q.pop_front();
                    if wc.is_none() && inner.failed {
                        return Err(Error::Disconnected);
                    }
                    Ok(wc)
                })();
                match res {
                    Ok(Some(wc)) => {
                        inner.client.leave_client_wait();
                        return Ok(wc);
                    }
                    Ok(None) => inner.client.client_wake_fd(),
                    Err(e) => {
                        inner.client.leave_client_wait();
                        return Err(e);
                    }
                }
            };
            let wait_dur = match timeout {
                Some(t) => t
                    .saturating_sub(start.elapsed())
                    .min(Duration::from_millis(10)),
                None => Duration::from_millis(10),
            };
            let poll_res = wait_fd_poll(wake_fd, wait_dur);
            if let Ok(mut inner) = self.inner.lock() {
                inner.client.leave_client_wait();
                inner.last_now = Instant::now();
            }
            poll_res?;
            if let Some(wc) = self.poll_one()? {
                return Ok(wc);
            }
        }
    }
}

impl Drop for CompletionQueue {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.cqs.remove(&self.id);
        }
    }
}

fn resolve_default_socket(
    env_socket: Option<OsString>,
    xdg_runtime_dir: Option<OsString>,
    uid: u32,
) -> PathBuf {
    if let Some(socket) = env_socket.filter(|v| !v.is_empty()) {
        return PathBuf::from(socket);
    }
    if let Some(runtime_dir) = xdg_runtime_dir.filter(|v| !v.is_empty()) {
        return PathBuf::from(runtime_dir).join("usb4-rdma/node.sock");
    }
    PathBuf::from(format!("/tmp/usb4-rdma-{uid}/node.sock"))
}

/// Resolve the default daemon Unix socket path.
///
/// Checks `USB4_RDMA_SOCKET`, then `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`,
/// and finally `/tmp/usb4-rdma-<uid>/node.sock`.
pub fn default_socket_path() -> PathBuf {
    // SAFETY: `geteuid` takes no pointers and always succeeds returning the caller's EUID.
    let uid = unsafe { libc::geteuid() };
    resolve_default_socket(
        std::env::var_os("USB4_RDMA_SOCKET"),
        std::env::var_os("XDG_RUNTIME_DIR"),
        uid,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_socket_prefers_env_then_xdg_then_uid_tmp() {
        assert_eq!(
            resolve_default_socket(
                Some(OsString::from("/custom/node.sock")),
                Some(OsString::from("/run/user/1000")),
                1000,
            ),
            PathBuf::from("/custom/node.sock")
        );
        assert_eq!(
            resolve_default_socket(
                Some(OsString::new()),
                Some(OsString::from("/run/user/1000")),
                1000,
            ),
            PathBuf::from("/run/user/1000/usb4-rdma/node.sock")
        );
        assert_eq!(
            resolve_default_socket(None, Some(OsString::new()), 1000),
            PathBuf::from("/tmp/usb4-rdma-1000/node.sock")
        );
        assert_eq!(
            resolve_default_socket(None, None, 0),
            PathBuf::from("/tmp/usb4-rdma-0/node.sock")
        );
    }
}
