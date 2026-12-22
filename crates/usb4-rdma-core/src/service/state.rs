use crate::fast_hash::FastMap;
use crate::mr_table::MrTable;
use crate::oob::{OobConfig, OobDevice};
use crate::protocol::{CHUNK, EAGER_INLINE_MAX, FrameHeader};
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

#[allow(unused_imports)]
use super::ops::*;
#[allow(unused_imports)]
use super::*;

pub(super) const LIMIT: usize = 2048;

pub(super) const MAX_INBOUND_RDMA_WRITES: usize = 256;

pub(super) const MAX_READ_RESPONDERS: usize = 256;

pub(super) const PIPE_WINDOWS: usize = 8;

pub(super) const ERR_OP_SEND: u32 = 1;

pub(super) const ERR_OP_RDMA_WRITE: u32 = 2;

pub(super) const ERR_OP_RDMA_READ: u32 = 3;

#[derive(Clone, Copy)]
pub(super) struct Job {
    pub(super) d: Descriptor,
    pub(super) seq: u64,
    pub(super) phase: u8,
    pub(super) started: Instant,
    pub(super) cursor: usize,
    pub(super) progress: usize,
    pub(super) limit: usize,
    pub(super) received: u32,
    pub(super) mr_pinned: bool,
}

pub(super) struct LocalClient {
    pub(super) ipc: ServerClient,
    pub(super) jobs: [Option<Job>; SLOTS],
    pub(super) next_seq: u64,
    pub(super) active_jobs: u64,
    pub(super) pending_dereg_replies: VecDeque<u64>,
    pub(super) sorted_slots: [u8; SLOTS],
    pub(super) sorted_len: usize,
    pub(super) order_dirty: bool,
}

impl LocalClient {
    pub(super) fn set_job(&mut self, si: usize, job: Option<Job>) {
        let was_some = self.jobs[si].is_some();
        let is_some = job.is_some();
        if is_some {
            self.active_jobs |= 1u64 << si;
        } else {
            self.active_jobs &= !(1u64 << si);
        }
        self.jobs[si] = job;
        if was_some != is_some {
            self.order_dirty = true;
        }
    }

    pub(super) fn sorted_active_slots(&mut self) -> &[u8] {
        if self.order_dirty {
            let mut order = [((0u8, 0u64, 0u64), 0u8); SLOTS];
            let mut count = 0usize;
            let mut m = self.active_jobs;
            while m != 0 {
                let si = m.trailing_zeros() as usize;
                m &= m - 1;
                if let Some(job) = self.jobs[si] {
                    let priority = match job.d.op {
                        OP_RECV => 1u8,
                        OP_SEND if job.d.total > EAGER_INLINE_MAX as u64 => 2u8,
                        OP_RDMA_WRITE if job.d.length as usize > CHUNK => 2u8,
                        _ => 0u8,
                    };
                    let primary = if job.d.op == OP_RECV && job.d.request != 0 {
                        job.d.request
                    } else {
                        job.seq
                    };
                    order[count] = ((priority, primary, job.seq), si as u8);
                    count += 1;
                }
            }
            if count > 1 {
                order[..count].sort_unstable_by_key(|&(key, _)| key);
            }
            for (dst, &(_, si)) in self.sorted_slots[..count].iter_mut().zip(&order[..count]) {
                *dst = si;
            }
            self.sorted_len = count;
            self.order_dirty = false;
        }
        &self.sorted_slots[..self.sorted_len]
    }
}

#[derive(Clone, Copy)]
pub(super) struct Connection {
    pub(super) client: usize,
    pub(super) next_send: u64,
}

#[derive(Clone, Copy)]
pub(super) struct InboundRdmaWrite {
    pub(super) header: FrameHeader,
    pub(super) received_bytes: usize,
    pub(super) bitmap: u32,
    pub(super) started: Instant,
}

#[derive(Clone, Copy)]
pub(super) struct ImmNotice {
    pub(super) peer: u32,
    pub(super) connection: u64,
    pub(super) byte_len: u64,
    pub(super) imm_data: u64,
}

#[derive(Clone, Copy)]
pub(super) struct ReadResponder {
    pub(super) peer: u32,
    pub(super) connection: u64,
    pub(super) request: u64,
    pub(super) target_client: usize,
    pub(super) mr_id: u64,
    pub(super) rkey: u64,
    pub(super) remote_offset: u64,
    pub(super) total: usize,
    pub(super) sent: usize,
    pub(super) sent_zero: bool,
}

pub(super) struct RtsEntry {
    pub(super) header: FrameHeader,
    pub(super) eager_data: Option<Vec<u8>>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct PipeSendWin {
    pub(super) offset: usize,
    pub(super) len: usize,
    pub(super) sent: usize,
    pub(super) active: bool,
}

pub(super) struct PipeSendState {
    pub(super) next_grant_off: usize,
    pub(super) completed_bytes: usize,
    pub(super) windows: [PipeSendWin; PIPE_WINDOWS],
}

impl PipeSendState {
    pub(super) fn new() -> Self {
        Self {
            next_grant_off: 0,
            completed_bytes: 0,
            windows: [PipeSendWin::default(); PIPE_WINDOWS],
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct PipeRecvWin {
    pub(super) offset: usize,
    pub(super) len: usize,
    pub(super) received: usize,
    pub(super) bitmap: u32,
    pub(super) active: bool,
}

pub(super) struct PipeRecvState {
    pub(super) total: usize,
    pub(super) granted_until: usize,
    pub(super) completed_bytes: usize,
    pub(super) windows: [PipeRecvWin; PIPE_WINDOWS],
}

pub(super) struct OobState {
    pub(super) device: Box<dyn OobDevice>,
    pub(super) config: OobConfig,
    pub(super) scratch: Vec<u8>,
    pub(super) tx_packets: u64,
    pub(super) rx_packets: u64,
}

pub(super) struct ServiceState {
    pub(super) node: u32,
    pub(super) epoch: u64,
    pub(super) server: Server,
    pub(super) clients: Vec<Option<LocalClient>>,
    pub(super) active_clients: Vec<usize>,
    pub(super) mrs: MrTable,
    pub(super) next: u64,
    pub(super) listeners: BTreeMap<u64, usize>,
    pub(super) connections: FastMap<(u32, u64), Connection>,
    pub(super) opens: VecDeque<FrameHeader>,
    pub(super) rts: VecDeque<RtsEntry>,
    pub(super) eager_free: Vec<Vec<u8>>,
    pub(super) pipe_sends: FastMap<(usize, usize), PipeSendState>,
    pub(super) pipe_recvs: FastMap<(usize, usize), PipeRecvState>,
    pub(super) grants: FastMap<(u32, u64, u64, u64), FrameHeader>,
    pub(super) acks: FastMap<(u32, u64, u64, u64), FrameHeader>,
    pub(super) rdma_write_acks: FastMap<(u32, u64, u64), FrameHeader>,
    pub(super) rdma_errors: FastMap<(u32, u64, u64, u32), i32>,
    pub(super) recv_index: FastMap<(u32, u64, u64), (usize, usize)>,
    pub(super) send_index: FastMap<(u32, u64, u64, u64), (usize, usize)>,
    pub(super) read_index: FastMap<(u32, u64, u64), (usize, usize)>,
    pub(super) write_index: FastMap<(u32, u64, u64), (usize, usize)>,
    pub(super) inbound_writes: FastMap<(u32, u64, u64), InboundRdmaWrite>,
    pub(super) failed_inbound_writes: VecDeque<(u32, u64, u64)>,
    pub(super) failed_inbound_set: FastMap<(u32, u64, u64), ()>,
    pub(super) imm_notices: VecDeque<ImmNotice>,
    pub(super) read_responders: VecDeque<ReadResponder>,
    pub(super) outgoing: VecDeque<FrameHeader>,
    pub(super) oob: Option<OobState>,
    pub(super) timeout: Duration,
}
