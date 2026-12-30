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

use super::*;

mod drive;
mod step;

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
    pub recv_ordered_ops: FastMap<(u64, u64, bool), VecDeque<u64>>,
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
        let recv_key = match op.kind {
            OpKind::Recv { tag, standing, .. } => Some((tag, standing)),
            _ => None,
        };
        let started = op.started;
        self.ops.push(op);
        if let Some(kind) = ordered_kind {
            self.qp_ordered_ops
                .entry(qp_id)
                .or_default()
                .push_back((id, kind));
        } else if let Some((tag, standing)) = recv_key {
            self.recv_ordered_ops
                .entry((qp_id, tag, standing))
                .or_default()
                .push_back(id);
        }
        self.last_now = started;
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
}
