//! Context, ProtectionDomain, CompletionQueue, and multi-window RDMA progress engine.

use crate::fast_hash::FastMap;
use crate::{
    Error, Result,
    rdma::{WcOpcode, WcStatus, WorkCompletion},
};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

#[allow(unused_imports)]
use super::handles::*;
#[allow(unused_imports)]
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrderedKind {
    Write,
    WriteImm,
    Send,
}

pub(crate) struct ContextInner {
    pub client: Client,
    pub last_alive: Instant,
    pub last_now: Instant,
    pub poll_count: u32,
    pub(super) failed: bool,
    pub next_cq_id: u64,
    pub next_listener_low: u32,
    pub next_local_mr_key: u64,
    pub next_wire_request: u32,
    pub next_op_id: u64,
    pub cqs: FastMap<u64, VecDeque<WorkCompletion>>,
    pub qp_send_seq: FastMap<u64, u64>,
    pub qp_ordered_ops: FastMap<u64, VecDeque<(u64, OrderedKind)>>,
    pub held_send_wcs: FastMap<u64, (u64, WorkCompletion)>,
    pub recv_ordered_ops: FastMap<(u64, u64), VecDeque<u64>>,
    pub held_recv_wcs: FastMap<u64, (u64, WorkCompletion)>,
    pub ops: Vec<PendingOp>,
    pub reap_slots: Vec<usize>,
    pub(super) finished_ops: Vec<(u64, WorkCompletion)>,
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
        let ordered_kind = match op.kind {
            OpKind::Send { .. } => Some(OrderedKind::Send),
            OpKind::RdmaWrite { imm: None, .. } => Some(OrderedKind::Write),
            OpKind::RdmaWrite { imm: Some(_), .. } => Some(OrderedKind::WriteImm),
            _ => None,
        };
        let recv_tag = match op.kind {
            OpKind::Recv {
                tag,
                standing: false,
                ..
            } => Some(tag),
            _ => None,
        };
        self.ops.push(op);
        if let Some(kind) = ordered_kind {
            self.qp_ordered_ops
                .entry(qp_id)
                .or_default()
                .push_back((id, kind));
        } else if let Some(tag) = recv_tag {
            self.recv_ordered_ops
                .entry((qp_id, tag))
                .or_default()
                .push_back(id);
        }
        self.last_now = Instant::now();
        self.drive_all()
    }

    pub(super) fn can_step_ordered(&self, qp_id: u64, op_id: u64, kind: OrderedKind) -> bool {
        let Some(q) = self.qp_ordered_ops.get(&qp_id) else {
            return true;
        };
        if kind == OrderedKind::WriteImm {
            return q.front().is_some_and(|&(fid, _)| fid == op_id);
        }
        // Consecutive plain RDMA writes or consecutive Sends can pipeline up to 16 ops;
        // writes and sends still act as mutual ordering barriers (preserving write-before-send).
        for &(qid, qkind) in q.iter().take(16) {
            if qid == op_id {
                return true;
            }
            if qkind != kind {
                return false;
            }
        }
        false
    }

    pub(crate) fn fail_pending(&mut self) {
        self.failed = true;
        if !self.held_send_wcs.is_empty() {
            for q in self.qp_ordered_ops.values() {
                for &(id, _) in q {
                    if let Some((cq_id, wc)) = self.held_send_wcs.remove(&id)
                        && let Some(cq) = self.cqs.get_mut(&cq_id)
                    {
                        cq.push_back(wc);
                    }
                }
            }
        }
        if !self.held_recv_wcs.is_empty() {
            for q in self.recv_ordered_ops.values() {
                for &id in q {
                    if let Some((cq_id, wc)) = self.held_recv_wcs.remove(&id)
                        && let Some(cq) = self.cqs.get_mut(&cq_id)
                    {
                        cq.push_back(wc);
                    }
                }
            }
        }
        self.qp_ordered_ops.clear();
        self.held_send_wcs.clear();
        self.recv_ordered_ops.clear();
        self.held_recv_wcs.clear();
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
                let ordered_kind = match op.kind {
                    OpKind::Send { .. } => Some(OrderedKind::Send),
                    OpKind::RdmaWrite { imm: None, .. } => Some(OrderedKind::Write),
                    OpKind::RdmaWrite { imm: Some(_), .. } => Some(OrderedKind::WriteImm),
                    _ => None,
                };
                if let Some(kind) = ordered_kind
                    && !self.can_step_ordered(op.qp_id, id, kind)
                {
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
                if matches!(op.kind, OpKind::Send { .. }) {
                    let mut remove_q = false;
                    if let Some(q) = self.qp_ordered_ops.get_mut(&op.qp_id) {
                        if q.front().is_some_and(|&(fid, _)| fid == id) {
                            q.pop_front();
                            if let Some(cq) = self.cqs.get_mut(&op.cq_id) {
                                cq.push_back(wc);
                            }
                            if !self.held_send_wcs.is_empty() {
                                while let Some(&(fid, _)) = q.front() {
                                    let Some((hcq, hwc)) = self.held_send_wcs.remove(&fid) else {
                                        break;
                                    };
                                    q.pop_front();
                                    if let Some(cq) = self.cqs.get_mut(&hcq) {
                                        cq.push_back(hwc);
                                    }
                                }
                            }
                            remove_q = q.is_empty();
                        } else {
                            self.held_send_wcs.insert(id, (op.cq_id, wc));
                        }
                    } else {
                        self.push_wc(op.cq_id, wc);
                    }
                    if remove_q {
                        self.qp_ordered_ops.remove(&op.qp_id);
                    }
                    continue;
                }
                if let OpKind::Recv {
                    tag,
                    standing: false,
                    ..
                } = op.kind
                {
                    let key = (op.qp_id, tag);
                    let mut remove_q = false;
                    if let Some(q) = self.recv_ordered_ops.get_mut(&key) {
                        if q.front() == Some(&id) {
                            q.pop_front();
                            if let Some(cq) = self.cqs.get_mut(&op.cq_id) {
                                cq.push_back(wc);
                            }
                            if !self.held_recv_wcs.is_empty() {
                                while let Some(&fid) = q.front() {
                                    let Some((hcq, hwc)) = self.held_recv_wcs.remove(&fid) else {
                                        break;
                                    };
                                    q.pop_front();
                                    if let Some(cq) = self.cqs.get_mut(&hcq) {
                                        cq.push_back(hwc);
                                    }
                                }
                            }
                            remove_q = q.is_empty();
                        } else {
                            self.held_recv_wcs.insert(id, (op.cq_id, wc));
                        }
                    } else {
                        self.push_wc(op.cq_id, wc);
                    }
                    if remove_q {
                        self.recv_ordered_ops.remove(&key);
                    }
                    continue;
                }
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
                    if !self.held_send_wcs.is_empty() {
                        while let Some(&(fid, _)) = q.front() {
                            let Some((hcq, hwc)) = self.held_send_wcs.remove(&fid) else {
                                break;
                            };
                            q.pop_front();
                            if let Some(cq) = self.cqs.get_mut(&hcq) {
                                cq.push_back(hwc);
                            }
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

    pub(super) fn step_op(
        &mut self,
        op: &mut PendingOp,
        now: Instant,
    ) -> Result<Option<WorkCompletion>> {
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
