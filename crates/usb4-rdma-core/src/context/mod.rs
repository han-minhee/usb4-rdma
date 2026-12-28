//! Context, ProtectionDomain, CompletionQueue, and multi-window RDMA progress engine.

use crate::ipc::*;
use crate::{ChecksumMode, rdma::WcOpcode};
use std::time::{Duration, Instant};

mod handles;
mod inner;
#[cfg(test)]
mod tests;

pub use handles::CompletionQueue;
pub use handles::Context;
pub use handles::ProtectionDomain;
pub use handles::default_socket_path;
pub(crate) use inner::ContextInner;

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

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LinkStats {
    pub peer: crate::NodeId,
    pub transport_kind: usb4_stream_hal::TransportKind,
    pub tx_speed_mbps: u32,
    pub rx_speed_mbps: u32,
    pub controller_group: u64,
    pub tx_payload_bytes: u64,
    pub rx_payload_bytes: u64,
    pub ready: bool,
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

fn op_to_wc_opcode(kind: OpKind, recv_imm: bool) -> WcOpcode {
    match kind {
        OpKind::Send { .. } => WcOpcode::Send,
        OpKind::Recv { .. } if recv_imm => WcOpcode::RecvRdmaWithImm,
        OpKind::Recv { .. } => WcOpcode::Recv,
        OpKind::RdmaWrite { .. } => WcOpcode::RdmaWrite,
        OpKind::RdmaRead { .. } => WcOpcode::RdmaRead,
    }
}
