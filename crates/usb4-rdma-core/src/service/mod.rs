use crate::fast_hash::FastMap;
use crate::ipc::*;
use crate::mr_table::MrTable;
use crate::oob::{OobConfig, OobDest, OobDevice, route_ipv4_packet};
use crate::{
    Error, Result,
    protocol::{CHUNK, FrameHeader, Kind},
};
use crate::{Fabric, LinkFailure};
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

mod state;
mod two_sided;
use state::*;
mod ops;
use ops::*;

mod run;
#[cfg(test)]
mod stripe_tests;
mod tick;

pub struct Service {
    fabric: Fabric,
    state: ServiceState,
}

impl Service {
    pub fn with_max_mr_bytes(
        fabric: Fabric,
        server: Server,
        timeout_ms: u64,
        max_mr_bytes: usize,
    ) -> Self {
        let node = fabric.node;
        let epoch = fabric.routes.epoch;
        Self {
            fabric,
            state: ServiceState {
                node,
                epoch,
                server,
                clients: (0..32).map(|_| None).collect(),
                active_clients: Vec::with_capacity(32),
                mrs: MrTable::new(max_mr_bytes),
                next: 1,
                listeners: BTreeMap::new(),
                connections: FastMap::with_capacity_and_hasher(64, Default::default()),
                opens: VecDeque::with_capacity(LIMIT),
                rts: VecDeque::with_capacity(LIMIT),
                eager_free: Vec::with_capacity(64),
                pipe_sends: FastMap::with_capacity_and_hasher(64, Default::default()),
                pipe_recvs: FastMap::with_capacity_and_hasher(64, Default::default()),
                grants: FastMap::with_capacity_and_hasher(LIMIT, Default::default()),
                acks: FastMap::with_capacity_and_hasher(LIMIT, Default::default()),
                rdma_write_acks: FastMap::with_capacity_and_hasher(LIMIT, Default::default()),
                rdma_errors: FastMap::with_capacity_and_hasher(64, Default::default()),
                recv_index: FastMap::with_capacity_and_hasher(LIMIT, Default::default()),
                send_index: FastMap::with_capacity_and_hasher(LIMIT, Default::default()),
                read_index: FastMap::with_capacity_and_hasher(LIMIT, Default::default()),
                write_index: FastMap::with_capacity_and_hasher(LIMIT, Default::default()),
                inbound_writes: FastMap::with_capacity_and_hasher(
                    MAX_INBOUND_RDMA_WRITES,
                    Default::default(),
                ),
                failed_inbound_writes: VecDeque::with_capacity(256),
                failed_inbound_set: FastMap::with_capacity_and_hasher(256, Default::default()),
                imm_notices: VecDeque::with_capacity(LIMIT),
                read_responders: VecDeque::with_capacity(MAX_READ_RESPONDERS),
                outgoing: VecDeque::with_capacity(LIMIT),
                oob: None,
                timeout: Duration::from_millis(timeout_ms),
            },
        }
    }

    /// Attach an out-of-band IPv4 virtual interface (`usb4-oob0`) multiplexed over `Kind::OobPacket`.
    pub fn with_oob(mut self, device: Box<dyn OobDevice>, mut config: OobConfig) -> Self {
        let local = self.state.node;
        config.peers.retain(|&p| p != local);
        config.peers.sort_unstable();
        config.peers.dedup();
        let scratch = vec![0u8; config.mtu.clamp(20, CHUNK)];
        self.state.oob = Some(OobState {
            device,
            config,
            scratch,
            tx_packets: 0,
            rx_packets: 0,
        });
        self
    }
}
