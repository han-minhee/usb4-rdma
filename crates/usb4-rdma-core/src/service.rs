mod two_sided;

use crate::fast_hash::FastMap;
use crate::ipc::*;
use crate::mr_table::MrTable;
use crate::oob::{OobConfig, OobDest, OobDevice, route_ipv4_packet};
use crate::{
    Error, Result,
    protocol::{
        CHUNK, EAGER_INLINE_MAX, FLAG_EAGER, FLAG_WITH_IMM, FrameHeader, Kind, TRANSPORT_FLAGS,
    },
    rdma::AccessFlags,
    reassembly::mark_window_bitmap,
};
use crate::{Fabric, LinkFailure};
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

const LIMIT: usize = 2048;
const MAX_INBOUND_RDMA_WRITES: usize = 256;
const MAX_READ_RESPONDERS: usize = 256;
pub(super) const PIPE_WINDOWS: usize = 8;

const ERR_OP_SEND: u32 = 1;
const ERR_OP_RDMA_WRITE: u32 = 2;
const ERR_OP_RDMA_READ: u32 = 3;

#[derive(Clone, Copy)]
struct Job {
    d: Descriptor,
    seq: u64,
    phase: u8,
    started: Instant,
    cursor: usize,
    progress: usize,
    limit: usize,
    received: u32,
    mr_pinned: bool,
}

struct LocalClient {
    ipc: ServerClient,
    jobs: [Option<Job>; SLOTS],
    next_seq: u64,
    active_jobs: u64,
    pending_dereg_replies: VecDeque<u64>,
    sorted_slots: [u8; SLOTS],
    sorted_len: usize,
    order_dirty: bool,
}

impl LocalClient {
    fn set_job(&mut self, si: usize, job: Option<Job>) {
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

    fn sorted_active_slots(&mut self) -> &[u8] {
        if self.order_dirty {
            let mut order = [((0u8, 0u64, 0u64), 0u8); SLOTS];
            let mut count = 0usize;
            let mut m = self.active_jobs;
            while m != 0 {
                let si = m.trailing_zeros() as usize;
                m &= m - 1;
                if let Some(job) = self.jobs[si] {
                    let is_recv = u8::from(job.d.op == OP_RECV);
                    let primary = if job.d.op == OP_RECV && job.d.request != 0 {
                        job.d.request
                    } else {
                        job.seq
                    };
                    order[count] = ((is_recv, primary, job.seq), si as u8);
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
struct Connection {
    client: usize,
    next_send: u64,
}

#[derive(Clone, Copy)]
struct InboundRdmaWrite {
    header: FrameHeader,
    received_bytes: usize,
    bitmap: u32,
    started: Instant,
}

#[derive(Clone, Copy)]
struct ImmNotice {
    peer: u32,
    connection: u64,
    byte_len: u64,
    imm_data: u64,
}

#[derive(Clone, Copy)]
struct ReadResponder {
    peer: u32,
    connection: u64,
    request: u64,
    target_client: usize,
    mr_id: u64,
    rkey: u64,
    remote_offset: u64,
    total: usize,
    sent: usize,
    sent_zero: bool,
}

struct RtsEntry {
    header: FrameHeader,
    eager_data: Option<Vec<u8>>,
}

#[derive(Clone, Copy, Default)]
struct PipeSendWin {
    offset: usize,
    len: usize,
    sent: usize,
    active: bool,
}

struct PipeSendState {
    next_grant_off: usize,
    completed_bytes: usize,
    windows: [PipeSendWin; PIPE_WINDOWS],
}

impl PipeSendState {
    fn new() -> Self {
        Self {
            next_grant_off: 0,
            completed_bytes: 0,
            windows: [PipeSendWin::default(); PIPE_WINDOWS],
        }
    }
}

#[derive(Clone, Copy, Default)]
struct PipeRecvWin {
    offset: usize,
    len: usize,
    received: usize,
    bitmap: u32,
    active: bool,
}

struct PipeRecvState {
    total: usize,
    granted_until: usize,
    completed_bytes: usize,
    windows: [PipeRecvWin; PIPE_WINDOWS],
}

struct OobState {
    device: Box<dyn OobDevice>,
    config: OobConfig,
    scratch: Vec<u8>,
    tx_packets: u64,
    rx_packets: u64,
}

struct ServiceState {
    node: u32,
    epoch: u64,
    server: Server,
    clients: Vec<Option<LocalClient>>,
    active_clients: Vec<usize>,
    mrs: MrTable,
    next: u64,
    listeners: BTreeMap<u64, usize>,
    connections: FastMap<(u32, u64), Connection>,
    opens: VecDeque<FrameHeader>,
    rts: VecDeque<RtsEntry>,
    eager_free: Vec<Vec<u8>>,
    pipe_sends: FastMap<(usize, usize), PipeSendState>,
    pipe_recvs: FastMap<(usize, usize), PipeRecvState>,
    grants: FastMap<(u32, u64, u64, u64), FrameHeader>,
    acks: FastMap<(u32, u64, u64, u64), FrameHeader>,
    rdma_write_acks: FastMap<(u32, u64, u64), FrameHeader>,
    rdma_errors: FastMap<(u32, u64, u64, u32), i32>,
    recv_index: FastMap<(u32, u64, u64), (usize, usize)>,
    read_index: FastMap<(u32, u64, u64), (usize, usize)>,
    write_index: FastMap<(u32, u64, u64), (usize, usize)>,
    inbound_writes: FastMap<(u32, u64, u64), InboundRdmaWrite>,
    failed_inbound_writes: VecDeque<(u32, u64, u64)>,
    failed_inbound_set: FastMap<(u32, u64, u64), ()>,
    imm_notices: VecDeque<ImmNotice>,
    read_responders: VecDeque<ReadResponder>,
    outgoing: VecDeque<FrameHeader>,
    oob: Option<OobState>,
    timeout: Duration,
}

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

    pub fn run(self, spin_us: u64, stopping: impl Fn() -> bool) -> Result<()> {
        self.run_with_link_failure_report(spin_us, stopping, |_| {})
    }

    /// Runs the service and reports link-specific evidence on terminal failure when available.
    pub fn run_with_link_failure_report(
        self,
        spin_us: u64,
        stopping: impl Fn() -> bool,
        report_failure: impl FnOnce(LinkFailure),
    ) -> Result<()> {
        self.run_with_stop_barrier(
            spin_us,
            stopping,
            report_failure,
            None::<fn() -> Result<()>>,
        )
    }

    /// Runs the private daemon supervisor's stop barrier with link descriptors still held.
    /// A terminal error from the final transport poll takes precedence over the barrier.
    #[doc(hidden)]
    pub fn run_with_stop_barrier(
        mut self,
        spin_us: u64,
        stopping: impl Fn() -> bool,
        report_failure: impl FnOnce(LinkFailure),
        stop_barrier: Option<impl FnOnce() -> Result<()>>,
    ) -> Result<()> {
        #[cfg(target_os = "linux")]
        // SAFETY: PR_SET_TIMERSLACK takes only scalar integer arguments and no pointers.
        unsafe {
            libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
        }
        let budget = Duration::from_micros(spin_us);
        let mut active = Instant::now();
        let link_fds = self.fabric.link_port_fds();
        let mut pollfds: Vec<libc::pollfd> = Vec::with_capacity(1 + link_fds.len() + 32);
        let mut ctrlfds: Vec<libc::pollfd> = Vec::with_capacity(1 + 32);
        let mut force_fd_check = true;
        let mut last_ctrl_poll = Instant::now();
        let mut last_expire = last_ctrl_poll;
        let mut last_now = last_expire;
        let mut idle_spins: u32 = 0;
        let mut spinning = true;

        loop {
            if stopping() {
                if let Some(stop_barrier) = stop_barrier {
                    let stop = self.tick(Instant::now(), false, 0, false).and_then(|_| {
                        if !self.fabric.ready() {
                            return Err(Error::Protocol("shutdown barrier requires ready fabric"));
                        }
                        stop_barrier()
                    });
                    if let Err(error) = stop {
                        return self.fail(error, report_failure);
                    }
                }
                for &ci in &self.state.active_clients {
                    if let Some(c) = self.state.clients[ci].as_mut() {
                        c.ipc.fail_all(STATUS_CONNECTION_CLOSED);
                    }
                }
                return self.fabric.shutdown();
            }

            let mut check_accept = false;
            let mut ctrl_mask: u32 = 0;
            if force_fd_check
                || last_now.saturating_duration_since(last_ctrl_poll) >= Duration::from_micros(500)
            {
                force_fd_check = false;
                last_ctrl_poll = last_now;
                ctrlfds.clear();
                ctrlfds.push(libc::pollfd {
                    fd: self.state.server.raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                });
                for &ci in &self.state.active_clients {
                    if let Some(c) = self.state.clients[ci].as_ref() {
                        ctrlfds.push(libc::pollfd {
                            fd: c.ipc.raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        });
                    }
                }
                // SAFETY: ctrlfds points to initialized pollfd entries of length ctrlfds.len().
                let ready = unsafe { libc::poll(ctrlfds.as_mut_ptr(), ctrlfds.len() as _, 0) };
                if ready > 0 {
                    check_accept = (ctrlfds[0].revents & libc::POLLIN) != 0;
                    for (idx, &ci) in self.state.active_clients.iter().enumerate() {
                        if let Some(pfd) = ctrlfds.get(1 + idx)
                            && pfd.revents != 0
                        {
                            ctrl_mask |= 1u32 << ci;
                        }
                    }
                }
            }

            let now = if check_accept || ctrl_mask != 0 || (idle_spins & 15) == 0 {
                let t = Instant::now();
                last_now = t;
                t
            } else {
                last_now
            };
            let expire_inbound =
                now.saturating_duration_since(last_expire) >= Duration::from_millis(50);
            if expire_inbound {
                last_expire = now;
            }

            match self.tick(now, check_accept, ctrl_mask, expire_inbound) {
                Ok(true) => {
                    idle_spins = 0;
                    spinning = true;
                    active = now;
                }
                Ok(false)
                    if spinning
                        && ((idle_spins & 15) != 0
                            || now.saturating_duration_since(active) < budget) =>
                {
                    idle_spins = idle_spins.wrapping_add(1);
                    std::hint::spin_loop();
                }
                Ok(false) => {
                    spinning = false;
                    idle_spins = 0;
                    pollfds.clear();
                    pollfds.push(libc::pollfd {
                        fd: self.state.server.raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    });
                    let link_start = pollfds.len();
                    for &(port_idx, fd) in &link_fds {
                        let mut events = libc::POLLIN;
                        if self.fabric.port_has_pending_tx(port_idx) {
                            events |= libc::POLLOUT;
                        }
                        pollfds.push(libc::pollfd {
                            fd,
                            events,
                            revents: 0,
                        });
                    }
                    let link_end = pollfds.len();
                    let wake_start = pollfds.len();
                    for &ci in &self.state.active_clients {
                        if let Some(c) = self.state.clients[ci].as_ref() {
                            pollfds.push(libc::pollfd {
                                fd: c.ipc.wake_fd(),
                                events: libc::POLLIN,
                                revents: 0,
                            });
                            c.ipc.set_daemon_sleeping(true);
                        }
                    }
                    let ctrl_start = pollfds.len();
                    for &ci in &self.state.active_clients {
                        if let Some(c) = self.state.clients[ci].as_ref() {
                            let mut events = libc::POLLIN;
                            if c.ipc.has_pending_control_tx() {
                                events |= libc::POLLOUT;
                            }
                            pollfds.push(libc::pollfd {
                                fd: c.ipc.raw_fd(),
                                events,
                                revents: 0,
                            });
                        }
                    }
                    let ctrl_end = pollfds.len();
                    if let Some(oob) = self.state.oob.as_ref() {
                        pollfds.push(libc::pollfd {
                            fd: oob.device.raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        });
                    }
                    self.fabric.set_consumer_sleeping(true);
                    let client_posted = self.state.active_clients.iter().any(|&ci| {
                        self.state.clients[ci]
                            .as_ref()
                            .is_some_and(|c| c.ipc.has_doorbell())
                    });
                    let link_pending = self.fabric.has_pending_rx();
                    if client_posted || link_pending {
                        self.fabric.set_consumer_sleeping(false);
                        for &ci in &self.state.active_clients {
                            if let Some(c) = self.state.clients[ci].as_ref() {
                                c.ipc.set_daemon_sleeping(false);
                            }
                        }
                        active = Instant::now();
                        last_now = active;
                        spinning = true;
                        continue;
                    }
                    let ready = {
                        let delay = if link_fds.len() == self.fabric.port_count() {
                            self.fabric
                                .next_timer_delay(now)
                                .min(Duration::from_millis(10))
                        } else {
                            Duration::from_micros(25)
                        };
                        usb4_stream_hal::os::wait_fds(&mut pollfds, delay)?
                    };
                    self.fabric.set_consumer_sleeping(false);
                    if ready > 0 {
                        for (&(port_idx, _), pfd) in
                            link_fds.iter().zip(&pollfds[link_start..link_end])
                        {
                            if pfd.revents & libc::POLLIN != 0 {
                                self.fabric.drain_port_wake(port_idx);
                            }
                        }
                    }
                    let mut wake_idx = wake_start;
                    for &ci in &self.state.active_clients {
                        if let Some(c) = self.state.clients[ci].as_ref() {
                            c.ipc.set_daemon_sleeping(false);
                            if ready > 0 && (pollfds[wake_idx].revents & libc::POLLIN) != 0 {
                                c.ipc.drain_wake();
                            }
                            wake_idx += 1;
                        }
                    }
                    if ready > 0 {
                        active = Instant::now();
                        last_now = active;
                        spinning = true;
                        if pollfds[0].revents != 0
                            || pollfds[ctrl_start..ctrl_end].iter().any(|p| p.revents != 0)
                        {
                            force_fd_check = true;
                        }
                    }
                }
                Err(error) => return self.fail(error, report_failure),
            }
        }
    }

    fn fail(&mut self, error: Error, report_failure: impl FnOnce(LinkFailure)) -> Result<()> {
        for &ci in &self.state.active_clients {
            if let Some(client) = self.state.clients[ci].as_mut() {
                client.ipc.fail_all(STATUS_TRANSPORT_ERR);
            }
        }
        let _ = self.fabric.shutdown();
        if let Some(failure) = self.fabric.link_failure() {
            report_failure(failure);
        }
        Err(error)
    }

    pub fn tick(
        &mut self,
        now: Instant,
        check_accept: bool,
        ctrl_mask: u32,
        expire_inbound: bool,
    ) -> Result<bool> {
        let mut progress = {
            let state = &mut self.state;
            self.fabric
                .poll_and_deliver_at(now, |h, payload| state.incoming_raw(h, payload, now))?
        };
        if !self.state.outgoing.is_empty()
            && Self::flush_outgoing(&mut self.fabric, &mut self.state.outgoing, now)?
        {
            self.fabric.flush_tx()?;
            progress = true;
        }
        if !self.state.read_responders.is_empty() {
            progress |= self.state.advance_read_responders(&mut self.fabric, now)?;
        }
        let mut oob_failed = false;
        if self.fabric.ready()
            && let Some(oob) = self.state.oob.as_mut()
        {
            for _ in 0..16 {
                let n = match oob.device.try_read_packet(&mut oob.scratch) {
                    Ok(Some(n)) => n,
                    Ok(None) => break,
                    Err(_) => {
                        oob_failed = true;
                        break;
                    }
                };
                let Some(dest) =
                    route_ipv4_packet(&oob.scratch[..n], oob.config.prefix, oob.config.local_node)
                else {
                    continue;
                };
                let pkt = &oob.scratch[..n];
                for &peer in &oob.config.peers {
                    if !matches!(dest, OobDest::Broadcast) && dest != OobDest::Node(peer) {
                        continue;
                    }
                    if self.fabric.routes.routes(self.state.node, peer).is_err() {
                        continue;
                    }
                    let h = FrameHeader::control(
                        Kind::OobPacket,
                        self.state.node,
                        peer,
                        self.state.epoch,
                    );
                    match self.fabric.try_send_direct_at(h, n, now, &mut |out| {
                        out.copy_from_slice(pkt);
                        Ok(())
                    }) {
                        Ok(true) => {
                            oob.tx_packets = oob.tx_packets.saturating_add(1);
                            progress = true;
                        }
                        Ok(false) | Err(Error::Exhausted) => {}
                        Err(err) => return Err(err),
                    }
                    if matches!(dest, OobDest::Node(_)) {
                        break;
                    }
                }
            }
        }
        if oob_failed {
            self.state.oob = None;
        }

        if check_accept && let Some(ipc) = self.state.server.accept()? {
            if let Some(i) = self.state.clients.iter().position(Option::is_none) {
                self.state.clients[i] = Some(LocalClient {
                    ipc,
                    jobs: [None; SLOTS],
                    next_seq: 1,
                    active_jobs: 0,
                    pending_dereg_replies: VecDeque::new(),
                    sorted_slots: [0; SLOTS],
                    sorted_len: 0,
                    order_dirty: false,
                });
                self.state.active_clients.push(i);
            }
            progress = true;
        }

        let mut idx = 0;
        while idx < self.state.active_clients.len() {
            let ci = self.state.active_clients[idx];
            if self.state.clients[ci].is_none() {
                idx += 1;
                continue;
            }
            if self.state.clients[ci]
                .as_ref()
                .is_some_and(|c| c.ipc.has_pending_control_tx())
                && self.state.clients[ci]
                    .as_mut()
                    .unwrap()
                    .ipc
                    .flush_control_replies()
                    .is_err()
            {
                self.state.drop_client(ci)?;
                progress = true;
                continue;
            }
            if (ctrl_mask & (1u32 << ci)) != 0 {
                let event = match self.state.clients[ci].as_mut().unwrap().ipc.poll_control() {
                    Ok(ev) => ev,
                    Err(_) => ControlEvent::Disconnected,
                };
                match event {
                    ControlEvent::None => {}
                    ControlEvent::Disconnected => {
                        self.state.drop_client(ci)?;
                        progress = true;
                        continue;
                    }
                    ControlEvent::RegMr { fd, len, access } => {
                        progress = true;
                        let reply = mr_reg_reply(self.state.mrs.register(ci, fd, len, access));
                        if !self.state.reply_or_drop(ci, reply)? {
                            continue;
                        }
                    }
                    ControlEvent::RegDmabufMr { fd, len, access } => {
                        progress = true;
                        let reply =
                            mr_reg_reply(self.state.mrs.register_dmabuf(ci, fd, len, access));
                        if !self.state.reply_or_drop(ci, reply)? {
                            continue;
                        }
                    }
                    ControlEvent::DeregMr { mr_id } => {
                        progress = true;
                        match self.state.mrs.deregister(ci, mr_id) {
                            Ok(true) => {
                                let reply = ControlReply {
                                    status: STATUS_OK,
                                    mr_id,
                                    rkey: 0,
                                };
                                if !self.state.reply_or_drop(ci, reply)? {
                                    continue;
                                }
                            }
                            Ok(false) => {
                                let c = self.state.clients[ci].as_mut().unwrap();
                                if c.pending_dereg_replies.len() >= MAX_CLIENT_MRS {
                                    self.state.drop_client(ci)?;
                                    continue;
                                }
                                c.pending_dereg_replies.push_back(mr_id);
                            }
                            Err(_) => {
                                let reply = ControlReply {
                                    status: STATUS_GENERAL_ERR,
                                    mr_id,
                                    rkey: 0,
                                };
                                if !self.state.reply_or_drop(ci, reply)? {
                                    continue;
                                }
                            }
                        }
                    }
                }
            }

            let mut m = {
                let c = self.state.clients[ci].as_mut().unwrap();
                let _ = c.ipc.poll_doorbell();
                c.ipc.take_posted_mask() & !c.active_jobs
            };
            let mut dropped_client = false;
            while m != 0 {
                let si = m.trailing_zeros() as usize;
                m &= m - 1;
                let claimed = match self.state.clients[ci].as_mut().unwrap().ipc.claim(si) {
                    Ok(opt) => opt,
                    Err(_) => {
                        self.state.drop_client(ci)?;
                        progress = true;
                        dropped_client = true;
                        break;
                    }
                };
                if let Some(mut d) = claimed {
                    progress = true;
                    if d.op == OP_STATS {
                        let mut payload = Vec::new();
                        if d.flags == STATS_LINKS {
                            let count = self.fabric.link_payload_bytes().len();
                            if count > WINDOW / LINK_STATS_BYTES {
                                self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                                continue;
                            }
                            payload.reserve_exact(count * LINK_STATS_BYTES);
                            for (tx, rx) in self.fabric.link_payload_bytes() {
                                payload.extend_from_slice(&tx.to_le_bytes());
                                payload.extend_from_slice(&rx.to_le_bytes());
                            }
                        }
                        let (oob_enabled, oob_tx_packets, oob_rx_packets) =
                            match self.state.oob.as_ref() {
                                Some(oob) => (true, oob.tx_packets, oob.rx_packets),
                                None => (false, 0, 0),
                            };
                        let meta = StatsMeta {
                            max_hops: u16::try_from(self.fabric.routes.max_hops())
                                .unwrap_or(u16::MAX),
                            transit_vcs: u16::try_from(self.fabric.routes.transit_vc_count())
                                .unwrap_or(u16::MAX),
                            link_count: u16::try_from(self.fabric.link_count()).unwrap_or(u16::MAX),
                            checksum_full: self.fabric.checksum_mode()
                                == crate::ChecksumMode::FullPayload,
                            oob_enabled,
                        };
                        d.length = payload.len() as u32;
                        d.peer = self.fabric.node;
                        d.connection = self.fabric.transmitted;
                        d.request = self.fabric.received;
                        d.listener = self.fabric.forwarded;
                        d.flags = u32::from(self.fabric.ready());
                        d.total = self.fabric.data_tx_bytes;
                        d.offset = self.fabric.data_rx_bytes;
                        d.rkey = pack_stats_meta(meta);
                        d.remote_offset = oob_tx_packets;
                        d.tag_or_imm = oob_rx_packets;
                        self.state.clients[ci]
                            .as_mut()
                            .unwrap()
                            .ipc
                            .publish(si, d, &payload, COMPLETE)?;
                    } else if d.op == OP_LISTEN {
                        if self.state.listeners.len() >= LIMIT {
                            self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                            continue;
                        }
                        if d.listener >> 32
                            != self.state.clients[ci].as_ref().unwrap().ipc.namespace
                            || self.state.listeners.contains_key(&d.listener)
                        {
                            self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                            continue;
                        }
                        self.state.listeners.insert(d.listener, ci);
                        self.state.clients[ci].as_mut().unwrap().ipc.publish(
                            si,
                            d,
                            &[],
                            COMPLETE,
                        )?;
                    } else {
                        if d.op == OP_CONNECT {
                            if d.peer == self.state.node
                                || self.fabric.routes.routes(self.state.node, d.peer).is_err()
                            {
                                self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                                continue;
                            }
                            d.connection = self.state.next_id()?;
                            d.listener = d.total;
                        }
                        let client = self.state.clients[ci].as_mut().unwrap();
                        let seq = client.next_seq;
                        client.next_seq += 1;
                        client.set_job(
                            si,
                            Some(Job {
                                d,
                                seq,
                                phase: 0,
                                started: now,
                                cursor: 0,
                                progress: 0,
                                limit: 0,
                                received: 0,
                                mr_pinned: false,
                            }),
                        );
                    }
                }
            }
            if !dropped_client {
                idx += 1;
            }
        }

        for _ in 0..128 {
            let Some(p) = self.fabric.receive()? else {
                break;
            };
            self.state.incoming_raw(p.header, p.data(), now)?;
            progress = true;
        }

        if expire_inbound && !self.state.inbound_writes.is_empty() {
            let timeout = self.state.timeout;
            self.state
                .inbound_writes
                .retain(|_, w| now.saturating_duration_since(w.started) <= timeout);
        }

        if !self.state.read_responders.is_empty() {
            progress |= self.state.advance_read_responders(&mut self.fabric, now)?;
        }

        let mut i = 0;
        while i < self.state.active_clients.len() {
            let ci = self.state.active_clients[i];
            let Some(c) = self.state.clients[ci].as_mut() else {
                i += 1;
                continue;
            };
            if c.active_jobs == 0 {
                i += 1;
                continue;
            }
            let mut dropped_client = false;
            if c.active_jobs.is_power_of_two() {
                let si = c.active_jobs.trailing_zeros() as usize;
                if let Some(job) = c.jobs[si] {
                    let (progressed, dropped) = self.step_job(ci, si, job, now, expire_inbound)?;
                    progress |= progressed;
                    dropped_client = dropped;
                }
                if !dropped_client {
                    i += 1;
                }
                continue;
            }
            // Process active jobs in cached deterministic submission order (`op.id` for `OP_RECV`,
            // daemon intake `seq` otherwise) so wrapped IPC slot indices never reorder receives.
            let mut local_slots = [0u8; SLOTS];
            let count = {
                let slice = c.sorted_active_slots();
                let n = slice.len();
                local_slots[..n].copy_from_slice(slice);
                n
            };
            for &si_u8 in &local_slots[..count] {
                let si = si_u8 as usize;
                let Some(job) = self.state.clients[ci].as_ref().and_then(|c| c.jobs[si]) else {
                    continue;
                };
                let (progressed, dropped) = self.step_job(ci, si, job, now, expire_inbound)?;
                progress |= progressed;
                if dropped {
                    dropped_client = true;
                    break;
                }
            }
            if !dropped_client {
                i += 1;
            }
        }

        progress |= Self::flush_outgoing(&mut self.fabric, &mut self.state.outgoing, now)?;

        self.fabric.flush_tx()?;

        Ok(progress)
    }

    fn step_job(
        &mut self,
        ci: usize,
        si: usize,
        job: Job,
        now: Instant,
        expire_inbound: bool,
    ) -> Result<(bool, bool)> {
        let idle_wait = job.d.op == OP_ACCEPT || (job.d.op == OP_RECV && job.phase == 0);
        if !idle_wait
            && expire_inbound
            && now.saturating_duration_since(job.started) > self.state.timeout
        {
            eprintln!(
                "IPC operation timed out (op={}, phase={}, peer={}, connection={})",
                job.d.op, job.phase, job.d.peer, job.d.connection
            );
            self.state.drop_client(ci)?;
            return Ok((true, true));
        }
        Ok((
            self.state.advance(&mut self.fabric, ci, si, job, now)?,
            false,
        ))
    }

    fn flush_outgoing(
        fabric: &mut Fabric,
        outgoing: &mut VecDeque<FrameHeader>,
        now: Instant,
    ) -> Result<bool> {
        if outgoing.is_empty() {
            return Ok(false);
        }
        let mut progress = false;
        let mut blocked = [0; 64];
        let mut blocked_count = 0;
        let mut blocked_overflow = false;
        for _ in 0..outgoing.len() {
            let h = outgoing.pop_front().expect("bounded queue iteration");
            if blocked_overflow || blocked[..blocked_count].contains(&h.destination) {
                outgoing.push_back(h);
            } else if fabric.try_send_direct_at(h, 0, now, &mut |_| Ok(()))? {
                progress = true;
            } else {
                if blocked_count < blocked.len() {
                    blocked[blocked_count] = h.destination;
                    blocked_count += 1;
                } else {
                    blocked_overflow = true;
                }
                outgoing.push_back(h);
            }
        }
        Ok(progress)
    }
}

fn mr_reg_reply(res: Result<(u64, u64)>) -> ControlReply {
    match res {
        Ok((mr_id, rkey)) => ControlReply {
            status: STATUS_OK,
            mr_id,
            rkey,
        },
        Err(Error::AccessViolation) => ControlReply {
            status: STATUS_REMOTE_ACCESS_ERR,
            mr_id: 0,
            rkey: 0,
        },
        Err(_) => ControlReply {
            status: STATUS_GENERAL_ERR,
            mr_id: 0,
            rkey: 0,
        },
    }
}

impl ServiceState {
    fn reply_or_drop(&mut self, ci: usize, reply: ControlReply) -> Result<bool> {
        if self.clients[ci]
            .as_mut()
            .unwrap()
            .ipc
            .reply_control(reply)
            .is_err()
        {
            self.drop_client(ci)?;
            return Ok(false);
        }
        Ok(true)
    }

    fn header(&self, kind: Kind, d: Descriptor) -> FrameHeader {
        let mut h = FrameHeader::control(kind, self.node, d.peer, self.epoch);
        h.connection = d.connection;
        h.request = d.request;
        h.offset = d.offset;
        h.total = d.total;
        h.tag_or_imm = d.tag_or_imm;
        h.rkey = d.rkey;
        h.remote_offset = d.remote_offset;
        h.aux = d.listener;
        h
    }

    fn push<T>(q: &mut VecDeque<T>, item: T) -> Result<()> {
        if q.len() == LIMIT {
            return Err(Error::Exhausted);
        }
        q.push_back(item);
        Ok(())
    }

    fn advance_read_responders(&mut self, fabric: &mut Fabric, now: Instant) -> Result<bool> {
        let mut progress = false;
        let count = self.read_responders.len();
        for _ in 0..count {
            let Some(mut resp) = self.read_responders.pop_front() else {
                break;
            };
            if !self.connections.contains_key(&(resp.peer, resp.connection)) {
                self.finish_read_responder(resp);
                progress = true;
                continue;
            }
            let done = if resp.total == 0 {
                if !resp.sent_zero {
                    let mut h =
                        FrameHeader::control(Kind::RdmaReadResp, self.node, resp.peer, self.epoch);
                    h.connection = resp.connection;
                    h.request = resp.request;
                    h.rkey = resp.rkey;
                    h.remote_offset = resp.remote_offset;
                    h.offset = 0;
                    h.total = 0;
                    if fabric.try_send_direct_at(h, 0, now, &mut |_| Ok(()))? {
                        resp.sent_zero = true;
                        progress = true;
                    }
                }
                resp.sent_zero
            } else {
                for _ in 0..64 {
                    if resp.sent >= resp.total {
                        break;
                    }
                    let n = (resp.total - resp.sent).min(CHUNK);
                    let mut h =
                        FrameHeader::control(Kind::RdmaReadResp, self.node, resp.peer, self.epoch);
                    h.connection = resp.connection;
                    h.request = resp.request;
                    h.rkey = resp.rkey;
                    h.remote_offset = resp.remote_offset;
                    h.offset = resp.sent as u64;
                    h.total = resp.total as u64;
                    let read_off = resp.remote_offset + resp.sent as u64;
                    let mrs = &self.mrs;
                    let mut fill = |out: &mut [u8]| {
                        mrs.read_for_responder(resp.target_client, resp.mr_id, read_off, out)
                    };
                    if !fabric.try_send_direct_at(h, n, now, &mut fill)? {
                        break;
                    }
                    resp.sent += n;
                    progress = true;
                }
                resp.sent >= resp.total
            };
            if done {
                self.finish_read_responder(resp);
            } else {
                self.read_responders.push_back(resp);
            }
        }
        Ok(progress)
    }

    fn finish_read_responder(&mut self, resp: ReadResponder) {
        self.finish_mr_operation(resp.target_client, resp.mr_id);
    }

    fn finish_mr_operation(&mut self, client: usize, mr_id: u64) {
        if let Some(finished_mr_id) = self.mrs.end_operation(client, mr_id)
            && let Some(c) = self.clients[client].as_mut()
            && let Some(pos) = c
                .pending_dereg_replies
                .iter()
                .position(|&id| id == finished_mr_id)
        {
            c.pending_dereg_replies.remove(pos);
            let _ = c.ipc.reply_control(ControlReply {
                status: STATUS_OK,
                mr_id: finished_mr_id,
                rkey: 0,
            });
        }
    }

    fn control(&mut self, kind: Kind, d: Descriptor) -> Result<()> {
        let h = self.header(kind, d);
        Self::push(&mut self.outgoing, h)
    }

    fn send_op_error(
        &mut self,
        peer: u32,
        connection: u64,
        request: u64,
        op_tag: u32,
        status: i32,
    ) -> Result<()> {
        let mut h = FrameHeader::control(Kind::Error, self.node, peer, self.epoch);
        h.connection = connection;
        h.request = request;
        h.flags = op_tag;
        h.aux = status as i64 as u64;
        Self::push(&mut self.outgoing, h)
    }

    fn next_id(&mut self) -> Result<u64> {
        let n = u32::try_from(self.next).map_err(|_| Error::Exhausted)?;
        self.next += 1;
        Ok(((self.node as u64) << 32) | n as u64)
    }

    fn complete(&mut self, ci: usize, si: usize, mut d: Descriptor, status: i32) -> Result<()> {
        if !self.pipe_sends.is_empty() {
            self.pipe_sends.remove(&(ci, si));
        }
        if !self.pipe_recvs.is_empty() {
            self.pipe_recvs.remove(&(ci, si));
        }
        if let Some(j) = self.clients[ci].as_ref().unwrap().jobs[si] {
            if j.mr_pinned {
                self.finish_mr_operation(ci, d.local_mr_id);
            }
            if j.d.op == OP_RECV && matches!(j.phase, 1 | 3) {
                self.recv_index
                    .remove(&(j.d.peer, j.d.connection, j.d.request));
            } else if j.d.op == OP_RDMA_READ && j.phase == 1 {
                self.read_index
                    .remove(&(j.d.peer, j.d.connection, j.d.request));
            } else if j.d.op == OP_RDMA_WRITE && j.phase == 1 {
                self.write_index
                    .remove(&(j.d.peer, j.d.connection, j.d.request));
            }
        }
        d.status = status;
        let c = self.clients[ci].as_mut().unwrap();
        c.ipc
            .publish(si, d, &[], if status == 0 { COMPLETE } else { FAILED })?;
        c.set_job(si, None);
        Ok(())
    }

    fn push_rts(&mut self, header: FrameHeader, eager: Option<&[u8]>) -> Result<()> {
        if self.rts.len() == LIMIT {
            return Err(Error::Exhausted);
        }
        let eager_data = if let Some(bytes) = eager {
            let mut buf = self
                .eager_free
                .pop()
                .unwrap_or_else(|| Vec::with_capacity(EAGER_INLINE_MAX));
            buf.clear();
            buf.extend_from_slice(bytes);
            Some(buf)
        } else {
            None
        };
        self.rts.push_back(RtsEntry { header, eager_data });
        Ok(())
    }

    pub(super) fn release_eager(&mut self, eager: Option<Vec<u8>>) {
        if let Some(mut buf) = eager {
            buf.clear();
            if self.eager_free.len() < LIMIT {
                self.eager_free.push(buf);
            }
        }
    }

    fn try_direct_imm_notice(
        &mut self,
        ci: usize,
        peer: u32,
        connection: u64,
        byte_len: u64,
        imm_data: u64,
    ) -> Result<bool> {
        if self
            .imm_notices
            .iter()
            .any(|n| n.peer == peer && n.connection == connection)
        {
            return Ok(false);
        }
        let Some(c) = self.clients[ci].as_ref() else {
            return Ok(false);
        };
        if c.active_jobs == 0 {
            return Ok(false);
        }
        let mut m = c.active_jobs;
        let mut best: Option<((u64, u64), usize, Job)> = None;
        while m != 0 {
            let si = m.trailing_zeros() as usize;
            m &= m - 1;
            if let Some(j) = c.jobs[si]
                && j.d.op == OP_RECV
                && j.phase == 0
                && j.d.peer == peer
                && j.d.connection == connection
            {
                let key = (if j.d.request != 0 { j.d.request } else { j.seq }, j.seq);
                if best.is_none_or(|(best_key, _, _)| key < best_key) {
                    best = Some((key, si, j));
                }
            }
        }
        let Some((_, si, j)) = best else {
            return Ok(false);
        };
        let mut reply = j.d;
        reply.total = byte_len;
        reply.length = 0;
        reply.tag_or_imm = imm_data;
        reply.flags = FLAG_IPC_RECV_IMM;
        self.complete(ci, si, reply, STATUS_OK)?;
        Ok(true)
    }

    fn try_direct_eager_rts(
        &mut self,
        ci: usize,
        h: FrameHeader,
        data: &[u8],
        now: Instant,
    ) -> Result<bool> {
        if self
            .imm_notices
            .iter()
            .any(|n| n.peer == h.source && n.connection == h.connection)
            || self.rts.iter().any(|r| {
                r.header.source == h.source
                    && r.header.connection == h.connection
                    && r.header.tag_or_imm == h.tag_or_imm
            })
        {
            return Ok(false);
        }
        let Some(c) = self.clients[ci].as_ref() else {
            return Ok(false);
        };
        if c.active_jobs == 0 {
            return Ok(false);
        }
        let mut m = c.active_jobs;
        let mut best: Option<((u64, u64), usize, Job)> = None;
        while m != 0 {
            let si = m.trailing_zeros() as usize;
            m &= m - 1;
            if let Some(j) = c.jobs[si]
                && j.d.op == OP_RECV
                && j.phase == 0
                && j.d.peer == h.source
                && j.d.connection == h.connection
                && j.d.tag_or_imm == h.tag_or_imm
            {
                let key = (if j.d.request != 0 { j.d.request } else { j.seq }, j.seq);
                if best.is_none_or(|(best_key, _, _)| key < best_key) {
                    best = Some((key, si, j));
                }
            }
        }
        let Some((_, si, mut j)) = best else {
            return Ok(false);
        };
        if h.total > j.d.total || (j.d.local_mr_id == 0 && (j.d.flags & FLAG_IPC_INLINE_READY) == 0)
        {
            return Ok(false);
        }
        if j.d.local_mr_id != 0 {
            if self
                .mrs
                .begin_local_transfer(
                    ci,
                    j.d.local_mr_id,
                    j.d.local_offset,
                    h.total,
                    AccessFlags::LOCAL_WRITE,
                )
                .is_err()
            {
                return Ok(false);
            }
            if !data.is_empty() {
                self.mrs
                    .write_local(ci, j.d.local_mr_id, j.d.local_offset, data)?;
            }
            j.mr_pinned = true;
        }
        j.d.total = h.total;
        j.d.request = h.request;
        j.d.offset = h.total;
        j.d.length = h.length;
        j.started = now;
        if j.d.local_mr_id == 0 {
            j.d.flags |= FLAG_IPC_INLINE_READY;
            self.clients[ci]
                .as_mut()
                .unwrap()
                .ipc
                .publish(si, j.d, data, COMPLETE)?;
            self.clients[ci].as_mut().unwrap().set_job(si, None);
        } else {
            self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
            self.complete(ci, si, j.d, STATUS_OK)?;
        }
        let mut ack = FrameHeader::control(Kind::Ack, self.node, h.source, self.epoch);
        ack.connection = h.connection;
        ack.request = h.request;
        ack.aux = h.total;
        Self::push(&mut self.outgoing, ack)?;
        Ok(true)
    }

    fn incoming_pipe_data(
        &mut self,
        ci: usize,
        si: usize,
        mut j: Job,
        h: FrameHeader,
        data: &[u8],
        now: Instant,
    ) -> Result<()> {
        let key = (h.source, h.connection, h.request);
        let Some(ps) = self.pipe_recvs.get_mut(&(ci, si)) else {
            return Err(Error::Protocol("missing pipelined receive state"));
        };
        if h.total != ps.total as u64 {
            return Err(Error::Protocol("receive total"));
        }
        let mut completed_window = None;
        let mut matched = false;
        for (w_idx, w) in ps.windows.iter_mut().enumerate() {
            if w.active && h.offset >= w.offset as u64 && h.offset < (w.offset + w.len) as u64 {
                let off_in_win = (h.offset - w.offset as u64) as usize;
                w.bitmap = mark_window_bitmap(w.len, off_in_win, h.length as usize, w.bitmap)?;
                self.mrs
                    .write_local(ci, j.d.local_mr_id, j.d.local_offset + h.offset, data)?;
                w.received += h.length as usize;
                if w.received == w.len {
                    completed_window = Some((w_idx, w.offset, w.len));
                }
                matched = true;
                break;
            }
        }
        if !matched {
            return Err(Error::Protocol("pipelined data outside granted window"));
        }
        if let Some((w_idx, win_off, win_len)) = completed_window {
            let mut ack = self.header(Kind::Ack, j.d);
            ack.offset = win_off as u64;
            ack.aux = win_len as u64;
            Self::push(&mut self.outgoing, ack)?;

            let ps = self.pipe_recvs.get_mut(&(ci, si)).unwrap();
            ps.completed_bytes += win_len;
            ps.windows[w_idx].active = false;
            if ps.granted_until < ps.total {
                let next_off = ps.granted_until;
                let next_len = WINDOW.min(ps.total - next_off);
                ps.windows[w_idx] = PipeRecvWin {
                    offset: next_off,
                    len: next_len,
                    received: 0,
                    bitmap: 0,
                    active: true,
                };
                ps.granted_until += next_len;
                let mut grant = self.header(Kind::Grant, j.d);
                grant.offset = next_off as u64;
                grant.aux = next_len as u64;
                Self::push(&mut self.outgoing, grant)?;
            }
        }
        let done = self.pipe_recvs.get(&(ci, si)).unwrap().completed_bytes == j.d.total as usize;
        j.started = now;
        self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
        if done {
            self.pipe_recvs.remove(&(ci, si));
            self.recv_index.remove(&key);
            j.d.offset = j.d.total;
            j.d.length = 0;
            self.complete(ci, si, j.d, STATUS_OK)?;
        }
        Ok(())
    }

    fn record_failed_inbound_write(&mut self, key: (u32, u64, u64)) {
        if self.failed_inbound_set.contains_key(&key) {
            return;
        }
        if self.failed_inbound_writes.len() == 256
            && let Some(old) = self.failed_inbound_writes.pop_front()
        {
            self.failed_inbound_set.remove(&old);
        }
        self.failed_inbound_writes.push_back(key);
        self.failed_inbound_set.insert(key, ());
    }

    fn fail_inbound_rdma_write(
        &mut self,
        h: FrameHeader,
        key: (u32, u64, u64),
        status: i32,
    ) -> Result<()> {
        if !self.inbound_writes.is_empty() {
            self.inbound_writes.remove(&key);
        }
        self.record_failed_inbound_write(key);
        self.send_op_error(h.source, h.connection, h.request, ERR_OP_RDMA_WRITE, status)
    }

    fn finish_inbound_rdma_write(&mut self, client: usize, h: FrameHeader) -> Result<()> {
        if h.flags & FLAG_WITH_IMM != 0
            && !self.try_direct_imm_notice(client, h.source, h.connection, h.aux, h.tag_or_imm)?
        {
            Self::push(
                &mut self.imm_notices,
                ImmNotice {
                    peer: h.source,
                    connection: h.connection,
                    byte_len: h.aux,
                    imm_data: h.tag_or_imm,
                },
            )?;
        }
        let mut ack = FrameHeader::control(Kind::RdmaWriteAck, self.node, h.source, self.epoch);
        ack.connection = h.connection;
        ack.request = h.request;
        ack.aux = h.total;
        Self::push(&mut self.outgoing, ack)
    }

    fn incoming_raw(&mut self, h: FrameHeader, data: &[u8], now: Instant) -> Result<()> {
        match h.kind {
            Kind::Open => Self::push(&mut self.opens, h)?,
            Kind::OpenAck => {
                for &ci in &self.active_clients {
                    if let Some(c) = self.clients[ci].as_mut() {
                        let mut m = c.active_jobs;
                        while m != 0 {
                            let i = m.trailing_zeros() as usize;
                            m &= m - 1;
                            if let Some(j) = c.jobs[i]
                                && j.d.op == OP_CONNECT
                                && j.d.peer == h.source
                                && j.d.connection == h.connection
                                && j.phase == 1
                            {
                                self.connections.insert(
                                    (h.source, h.connection),
                                    Connection {
                                        client: ci,
                                        next_send: 1,
                                    },
                                );
                                c.ipc.publish(i, j.d, &[], COMPLETE)?;
                                c.set_job(i, None);
                            }
                        }
                    }
                }
            }
            Kind::Rts => {
                if let Some(&conn) = self.connections.get(&(h.source, h.connection)) {
                    if (h.flags & FLAG_EAGER) != 0 {
                        if data.len() != h.length as usize
                            || h.total != data.len() as u64
                            || data.len() > EAGER_INLINE_MAX
                        {
                            return Err(Error::Protocol("eager rts length"));
                        }
                        if !self.try_direct_eager_rts(conn.client, h, data, now)? {
                            self.push_rts(h, Some(data))?;
                        }
                    } else {
                        self.push_rts(h, None)?;
                    }
                }
            }
            Kind::Grant => {
                if self.connections.contains_key(&(h.source, h.connection)) {
                    if self.grants.len() >= LIMIT {
                        return Err(Error::Exhausted);
                    }
                    self.grants
                        .insert((h.source, h.connection, h.request, h.offset), h);
                }
            }
            Kind::Ack => {
                if !self.connections.contains_key(&(h.source, h.connection)) {
                    return Ok(());
                }
                if self.acks.len() >= LIMIT {
                    return Err(Error::Exhausted);
                }
                self.acks
                    .insert((h.source, h.connection, h.request, h.offset), h);
            }
            Kind::Data => {
                if !self.connections.contains_key(&(h.source, h.connection)) {
                    return Ok(());
                }
                let key = (h.source, h.connection, h.request);
                let found = self.recv_index.get(&key).copied().and_then(|(ci, si)| {
                    let j = self.clients[ci].as_ref()?.jobs[si]?;
                    if j.d.op == OP_RECV
                        && matches!(j.phase, 1 | 3)
                        && j.d.peer == h.source
                        && j.d.connection == h.connection
                        && j.d.request == h.request
                        && (j.phase == 3
                            || (h.offset >= j.d.offset
                                && h.offset - j.d.offset
                                    < (j.limit as u64).min(j.d.total - j.d.offset).max(1)))
                    {
                        Some((ci, si, j))
                    } else {
                        None
                    }
                });
                let (ci, si, mut j) = found.ok_or(Error::Protocol("data without receive grant"))?;
                if j.phase == 3 {
                    return self.incoming_pipe_data(ci, si, j, h, data, now);
                }
                let window = j.limit.min((j.d.total - j.d.offset) as usize);
                let offset = (h.offset - j.d.offset) as usize;
                if h.total != j.d.total {
                    return Err(Error::Protocol("receive total"));
                }
                let received = mark_window_bitmap(window, offset, h.length as usize, j.received)?;
                j.started = now;
                let c = self.clients[ci].as_mut().unwrap();
                if j.d.local_mr_id == 0 {
                    c.ipc.write_range(si, offset, data)?;
                } else {
                    self.mrs
                        .write_local(ci, j.d.local_mr_id, j.d.local_offset + h.offset, data)?;
                }
                j.received = received;
                j.cursor += h.length as usize;
                if j.cursor == window {
                    j.d.length = window as u32;
                    self.recv_index.remove(&key);
                    if (j.d.local_mr_id != 0 || (j.d.flags & FLAG_IPC_INLINE_READY) != 0)
                        && j.d.offset + window as u64 == j.d.total
                    {
                        let mut ack = self.header(Kind::Ack, j.d);
                        ack.aux = j.d.length as u64;
                        Self::push(&mut self.outgoing, ack)?;
                        j.d.offset += j.d.length as u64;
                        self.complete(ci, si, j.d, STATUS_OK)?;
                        return Ok(());
                    }
                    j.phase = 2;
                    if j.d.local_mr_id == 0 {
                        c.ipc.publish(si, j.d, &[], READY)?;
                    }
                }
                c.set_job(si, Some(j));
            }
            Kind::RdmaWrite => {
                let Some(&conn) = self.connections.get(&(h.source, h.connection)) else {
                    return Ok(());
                };
                let key = (h.source, h.connection, h.request);
                if !self.failed_inbound_set.is_empty() && self.failed_inbound_set.contains_key(&key)
                {
                    return Ok(());
                }
                if h.offset == 0 && data.len() as u64 == h.total && h.total <= WINDOW as u64 {
                    if !self.inbound_writes.is_empty() && self.inbound_writes.contains_key(&key) {
                        return self.fail_inbound_rdma_write(h, key, STATUS_REMOTE_INVALID_REQ);
                    }
                    if self
                        .mrs
                        .validate_and_write_remote(
                            conn.client,
                            h.rkey,
                            h.remote_offset,
                            h.total,
                            0,
                            data,
                        )
                        .is_err()
                    {
                        return self.fail_inbound_rdma_write(h, key, STATUS_REMOTE_ACCESS_ERR);
                    }
                    return self.finish_inbound_rdma_write(conn.client, h);
                }
                let previous = if self.inbound_writes.is_empty() {
                    None
                } else {
                    self.inbound_writes.get(&key).copied()
                };
                let total = h.total as usize;
                let consistent = previous.is_none_or(|entry| {
                    let first = entry.header;
                    first.total == h.total
                        && first.rkey == h.rkey
                        && first.remote_offset == h.remote_offset
                        && first.flags & FLAG_WITH_IMM == h.flags & FLAG_WITH_IMM
                        && first.tag_or_imm == h.tag_or_imm
                        && first.aux == h.aux
                });
                let bitmap = mark_window_bitmap(
                    total,
                    h.offset as usize,
                    data.len(),
                    previous.map_or(0, |entry| entry.bitmap),
                );
                let status = if h.total > WINDOW as u64 || !consistent || bitmap.is_err() {
                    Some(STATUS_REMOTE_INVALID_REQ)
                } else if previous.is_none()
                    && data.len() < total
                    && self.inbound_writes.len() >= MAX_INBOUND_RDMA_WRITES
                {
                    Some(STATUS_GENERAL_ERR)
                } else if self
                    .mrs
                    .validate_and_write_remote(
                        conn.client,
                        h.rkey,
                        h.remote_offset,
                        h.total,
                        h.offset,
                        data,
                    )
                    .is_err()
                {
                    Some(STATUS_REMOTE_ACCESS_ERR)
                } else {
                    None
                };
                if let Some(status) = status {
                    return self.fail_inbound_rdma_write(h, key, status);
                }
                let received_bytes = previous.map_or(0, |entry| entry.received_bytes) + data.len();
                let complete = received_bytes == total;
                if complete {
                    if previous.is_some() {
                        self.inbound_writes.remove(&key);
                    }
                    self.finish_inbound_rdma_write(conn.client, h)?;
                } else if let Some(entry) = self.inbound_writes.get_mut(&key) {
                    entry.received_bytes = received_bytes;
                    entry.bitmap = bitmap?;
                    entry.started = now;
                } else {
                    self.inbound_writes.insert(
                        key,
                        InboundRdmaWrite {
                            header: h,
                            received_bytes,
                            bitmap: bitmap?,
                            started: now,
                        },
                    );
                }
            }
            Kind::RdmaWriteAck => {
                if self.connections.contains_key(&(h.source, h.connection)) {
                    let key = (h.source, h.connection, h.request);
                    if let Some((ci, si)) = self.write_index.remove(&key)
                        && let Some(j) = self.clients[ci].as_ref().and_then(|c| c.jobs[si])
                        && j.d.op == OP_RDMA_WRITE
                        && j.phase == 1
                        && j.d.peer == h.source
                        && j.d.connection == h.connection
                        && j.d.request == h.request
                    {
                        if h.aux != j.d.length as u64 {
                            return Err(Error::Protocol("RDMA write ACK size"));
                        }
                        self.complete(ci, si, j.d, STATUS_OK)?;
                        return Ok(());
                    }
                    if self.rdma_write_acks.len() >= LIMIT {
                        return Err(Error::Exhausted);
                    }
                    self.rdma_write_acks.insert(key, h);
                }
            }
            Kind::OobPacket => {
                if !data.is_empty()
                    && let Some(oob) = self.oob.as_mut()
                    && data.len() >= 20
                    && data.len() <= oob.config.mtu
                    && (data[0] >> 4) == 4
                    && usize::from(data[0] & 0x0F) * 4 >= 20
                    && usize::from(u16::from_be_bytes([data[2], data[3]])) == data.len()
                    && let Ok(src_ip) = crate::oob::node_ipv4(oob.config.prefix, h.source)
                    && let Ok(dst_ip) =
                        crate::oob::node_ipv4(oob.config.prefix, oob.config.local_node)
                    && data[12..16] == src_ip
                    && (data[16..20] == dst_ip
                        || (data[16..19] == oob.config.prefix && data[19] == 255)
                        || data[16..20] == [255, 255, 255, 255])
                    && matches!(oob.device.try_write_packet(data), Ok(true))
                {
                    oob.rx_packets = oob.rx_packets.saturating_add(1);
                }
            }
            Kind::RdmaReadReq => {
                let Some(&conn) = self.connections.get(&(h.source, h.connection)) else {
                    return Ok(());
                };
                if h.total as usize > WINDOW {
                    self.send_op_error(
                        h.source,
                        h.connection,
                        h.request,
                        ERR_OP_RDMA_READ,
                        STATUS_REMOTE_INVALID_REQ,
                    )?;
                    return Ok(());
                }
                if self.read_responders.len() >= MAX_READ_RESPONDERS {
                    self.send_op_error(
                        h.source,
                        h.connection,
                        h.request,
                        ERR_OP_RDMA_READ,
                        STATUS_GENERAL_ERR,
                    )?;
                    return Ok(());
                }
                match self
                    .mrs
                    .begin_remote_read(conn.client, h.rkey, h.remote_offset, h.total)
                {
                    Ok(mr_id) => {
                        self.read_responders.push_back(ReadResponder {
                            peer: h.source,
                            connection: h.connection,
                            request: h.request,
                            target_client: conn.client,
                            mr_id,
                            rkey: h.rkey,
                            remote_offset: h.remote_offset,
                            total: h.total as usize,
                            sent: 0,
                            sent_zero: false,
                        });
                    }
                    Err(_) => {
                        self.send_op_error(
                            h.source,
                            h.connection,
                            h.request,
                            ERR_OP_RDMA_READ,
                            STATUS_REMOTE_ACCESS_ERR,
                        )?;
                    }
                }
            }
            Kind::RdmaReadResp => {
                if !self.connections.contains_key(&(h.source, h.connection)) {
                    return Ok(());
                }
                let key = (h.source, h.connection, h.request);
                let Some((ci, si, mut j)) =
                    self.read_index.get(&key).copied().and_then(|(ci, si)| {
                        let j = self.clients[ci].as_ref()?.jobs[si]?;
                        if j.d.op == OP_RDMA_READ
                            && j.phase == 1
                            && j.d.peer == h.source
                            && j.d.connection == h.connection
                            && j.d.request == h.request
                        {
                            Some((ci, si, j))
                        } else {
                            None
                        }
                    })
                else {
                    return Ok(());
                };
                let window = j.d.length as usize;
                if h.total as usize != window {
                    return Err(Error::Protocol("RDMA read response total mismatch"));
                }
                let offset = h.offset as usize;
                let received = mark_window_bitmap(window, offset, h.length as usize, j.received)?;
                j.started = now;
                if j.d.local_mr_id != 0 {
                    let write_off = j.d.local_offset + offset as u64;
                    if self
                        .mrs
                        .write_local(ci, j.d.local_mr_id, write_off, data)
                        .is_err()
                    {
                        self.complete(ci, si, j.d, STATUS_LOCAL_LEN_ERR)?;
                        return Ok(());
                    }
                } else {
                    self.clients[ci]
                        .as_mut()
                        .unwrap()
                        .ipc
                        .write_range(si, offset, data)?;
                }
                j.received = received;
                j.cursor += h.length as usize;
                if j.cursor == window {
                    self.read_index.remove(&key);
                    if j.d.local_mr_id != 0 || (j.d.flags & FLAG_IPC_INLINE_READY) != 0 {
                        self.complete(ci, si, j.d, STATUS_OK)?;
                        return Ok(());
                    } else {
                        j.phase = 2;
                        self.clients[ci]
                            .as_mut()
                            .unwrap()
                            .ipc
                            .publish(si, j.d, &[], READY)?;
                    }
                }
                self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
            }
            Kind::Error => {
                let op_tag = h.flags & !TRANSPORT_FLAGS;
                if matches!(op_tag, ERR_OP_RDMA_WRITE | ERR_OP_RDMA_READ | ERR_OP_SEND) {
                    if self.connections.contains_key(&(h.source, h.connection))
                        && self.rdma_errors.len() < LIMIT
                    {
                        self.rdma_errors.insert(
                            (h.source, h.connection, h.request, op_tag),
                            h.aux as i64 as i32,
                        );
                    }
                    return Ok(());
                }
                self.handle_connection_close(h.source, h.connection)?;
            }
            Kind::Close => {
                self.handle_connection_close(h.source, h.connection)?;
            }
            _ => return Err(Error::Protocol("unexpected local control")),
        }
        Ok(())
    }

    fn handle_connection_close(&mut self, peer: u32, connection: u64) -> Result<()> {
        let active = self.active_clients.clone();
        for ci in active {
            let Some(c) = &self.clients[ci] else {
                continue;
            };
            let mut m = c.active_jobs;
            while m != 0 {
                let si = m.trailing_zeros() as usize;
                m &= m - 1;
                let Some(c) = &self.clients[ci] else {
                    break;
                };
                if let Some(j) = c.jobs[si]
                    && j.d.op != OP_CLOSE
                    && j.d.peer == peer
                    && j.d.connection == connection
                    && matches!(c.ipc.state(si)?, BUSY | CONSUMED)
                {
                    self.complete(ci, si, j.d, STATUS_CONNECTION_CLOSED)?;
                }
            }
        }
        self.connections.remove(&(peer, connection));
        self.purge_connection(peer, connection);
        Ok(())
    }

    fn take_op_error(
        &mut self,
        peer: u32,
        connection: u64,
        request: u64,
        op_tag: u32,
    ) -> Option<i32> {
        if self.rdma_errors.is_empty() {
            return None;
        }
        self.rdma_errors
            .remove(&(peer, connection, request, op_tag))
    }

    fn advance(
        &mut self,
        fabric: &mut Fabric,
        ci: usize,
        si: usize,
        mut j: Job,
        now: Instant,
    ) -> Result<bool> {
        let d = j.d;
        let mut progressed = false;
        match d.op {
            OP_CONNECT => {
                if j.phase == 0 {
                    if self.connections.len() >= LIMIT {
                        self.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                        return Ok(true);
                    }
                    self.control(Kind::Open, d)?;
                    self.connections.insert(
                        (d.peer, d.connection),
                        Connection {
                            client: ci,
                            next_send: 1,
                        },
                    );
                    j.phase = 1;
                    progressed = true;
                } else {
                    return Ok(false);
                }
            }
            OP_ACCEPT => {
                if self.listeners.get(&d.listener) != Some(&ci) {
                    self.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                    return Ok(true);
                }
                if self.connections.len() >= LIMIT {
                    return Ok(false);
                }
                if let Some(i) = self.opens.iter().position(|h| {
                    h.aux == d.listener && !self.connections.contains_key(&(h.source, h.connection))
                }) {
                    let h = self.opens.remove(i).unwrap();
                    j.d.connection = h.connection;
                    j.d.peer = h.source;
                    self.connections.insert(
                        (h.source, h.connection),
                        Connection {
                            client: ci,
                            next_send: 1,
                        },
                    );
                    self.control(Kind::OpenAck, j.d)?;
                    self.complete(ci, si, j.d, STATUS_OK)?;
                    return Ok(true);
                }
                return Ok(false);
            }
            OP_SEND => return self.advance_send(fabric, ci, si, j, now),
            OP_PEEK => {
                if !self
                    .connections
                    .get(&(d.peer, d.connection))
                    .is_some_and(|c| c.client == ci)
                {
                    self.complete(ci, si, d, STATUS_CONNECTION_CLOSED)?;
                    return Ok(true);
                }
                let mut reply = d;
                let has_rts = self.rts.iter().any(|h| {
                    h.header.source == d.peer
                        && h.header.connection == d.connection
                        && h.header.tag_or_imm == d.tag_or_imm
                });
                let has_imm = self
                    .imm_notices
                    .iter()
                    .any(|n| n.peer == d.peer && n.connection == d.connection);
                reply.flags = u32::from(has_rts || has_imm);
                self.complete(ci, si, reply, STATUS_OK)?;
                return Ok(true);
            }
            OP_RECV => return self.advance_recv(ci, si, j, now),
            OP_RDMA_WRITE => {
                if !self
                    .connections
                    .get(&(d.peer, d.connection))
                    .is_some_and(|c| c.client == ci)
                {
                    self.complete(ci, si, d, STATUS_CONNECTION_CLOSED)?;
                    return Ok(true);
                }
                if let Some(err_status) =
                    self.take_op_error(d.peer, d.connection, d.request, ERR_OP_RDMA_WRITE)
                {
                    self.complete(ci, si, d, err_status)?;
                    return Ok(true);
                }
                let window = d.length as usize;
                if j.phase == 0 {
                    if d.local_mr_id != 0 && !j.mr_pinned {
                        if self
                            .mrs
                            .begin_local_transfer(
                                ci,
                                d.local_mr_id,
                                d.local_offset,
                                window as u64,
                                AccessFlags::LOCAL_READ,
                            )
                            .is_err()
                        {
                            self.complete(ci, si, d, STATUS_LOCAL_LEN_ERR)?;
                            return Ok(true);
                        }
                        j.mr_pinned = true;
                        self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
                    }
                    // Stream up to 64 chunks per tick directly to the remote MR (1 RTT, no RTS/Grant).
                    for _ in 0..64 {
                        let n = if window == 0 {
                            0
                        } else {
                            (window - j.progress).min(CHUNK)
                        };
                        let mut h =
                            FrameHeader::control(Kind::RdmaWrite, self.node, d.peer, self.epoch);
                        h.connection = d.connection;
                        h.request = d.request;
                        h.offset = j.progress as u64;
                        h.total = window as u64;
                        h.rkey = d.rkey;
                        h.remote_offset = d.remote_offset;
                        h.tag_or_imm = d.tag_or_imm;
                        if d.flags & FLAG_IPC_WITH_IMM != 0 {
                            h.flags |= FLAG_WITH_IMM;
                            h.aux = d.listener; // carries full multi-window op byte length for WITH_IMM
                        } else {
                            h.aux = 0;
                        }
                        let sent = if d.local_mr_id != 0 {
                            let read_off = d.local_offset + j.progress as u64;
                            let mrs = &self.mrs;
                            let mut fill =
                                |out: &mut [u8]| mrs.read_local(ci, d.local_mr_id, read_off, out);
                            match fabric.try_send_direct_at(h, n, now, &mut fill) {
                                Ok(b) => b,
                                Err(
                                    Error::AccessViolation
                                    | Error::UnsupportedAccess
                                    | Error::Stale,
                                ) => {
                                    self.complete(ci, si, d, STATUS_LOCAL_LEN_ERR)?;
                                    return Ok(true);
                                }
                                Err(error) => return Err(error),
                            }
                        } else {
                            let ipc = &self.clients[ci].as_ref().unwrap().ipc;
                            let off = j.progress;
                            let mut fill = |out: &mut [u8]| ipc.read_range(si, off, out);
                            fabric.try_send_direct_at(h, n, now, &mut fill)?
                        };
                        if !sent {
                            break;
                        }
                        j.progress += n;
                        j.started = now;
                        progressed = true;
                        if j.progress == window {
                            j.phase = 1;
                            self.write_index
                                .insert((d.peer, d.connection, d.request), (ci, si));
                            break;
                        }
                    }
                } else if j.phase == 1 {
                    if let Some(ack) =
                        self.rdma_write_acks
                            .remove(&(d.peer, d.connection, d.request))
                    {
                        if ack.aux != window as u64 {
                            return Err(Error::Protocol("RDMA write ACK size"));
                        }
                        self.complete(ci, si, d, STATUS_OK)?;
                        return Ok(true);
                    }
                    return Ok(false);
                } else {
                    return Ok(false);
                }
            }
            OP_RDMA_READ => {
                if !self
                    .connections
                    .get(&(d.peer, d.connection))
                    .is_some_and(|c| c.client == ci)
                {
                    // The application still owns a published receive window.
                    if self.clients[ci].as_ref().unwrap().ipc.state(si)? == READY {
                        return Ok(false);
                    }
                    self.complete(ci, si, d, STATUS_CONNECTION_CLOSED)?;
                    return Ok(true);
                }
                if let Some(err_status) =
                    self.take_op_error(d.peer, d.connection, d.request, ERR_OP_RDMA_READ)
                {
                    self.complete(ci, si, d, err_status)?;
                    return Ok(true);
                }
                if j.phase == 0 {
                    if d.local_mr_id != 0 && !j.mr_pinned {
                        if self
                            .mrs
                            .begin_local_transfer(
                                ci,
                                d.local_mr_id,
                                d.local_offset,
                                d.length as u64,
                                AccessFlags::LOCAL_WRITE,
                            )
                            .is_err()
                        {
                            self.complete(ci, si, d, STATUS_LOCAL_LEN_ERR)?;
                            return Ok(true);
                        }
                        j.mr_pinned = true;
                    }
                    let mut req =
                        FrameHeader::control(Kind::RdmaReadReq, self.node, d.peer, self.epoch);
                    req.connection = d.connection;
                    req.request = d.request;
                    req.rkey = d.rkey;
                    req.remote_offset = d.remote_offset;
                    req.total = d.length as u64;
                    req.aux = d.length as u64;
                    Self::push(&mut self.outgoing, req)?;
                    j.phase = 1;
                    j.started = now;
                    self.read_index
                        .insert((d.peer, d.connection, d.request), (ci, si));
                    progressed = true;
                } else if j.phase == 2 {
                    // Borrowed local pointer path: wait until client copied out of IPC slot.
                    if self.clients[ci]
                        .as_ref()
                        .unwrap()
                        .ipc
                        .consumed(si)?
                        .is_none()
                    {
                        return Ok(false);
                    }
                    self.complete(ci, si, d, STATUS_OK)?;
                    return Ok(true);
                } else {
                    return Ok(false);
                }
            }
            OP_CLOSE => {
                if d.flags == 2 {
                    if self.listeners.get(&d.listener) == Some(&ci) {
                        self.listeners.remove(&d.listener);
                        self.opens.retain(|h| h.aux != d.listener);
                    }
                    self.complete(ci, si, d, STATUS_OK)?;
                } else {
                    match self.connections.get(&(d.peer, d.connection)) {
                        Some(c) if c.client == ci => {
                            self.connections.remove(&(d.peer, d.connection));
                            self.control(Kind::Close, d)?;
                            self.purge_connection(d.peer, d.connection);
                            self.complete(ci, si, d, STATUS_OK)?;
                        }
                        Some(_) => {
                            self.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                        }
                        None => {
                            self.complete(ci, si, d, STATUS_OK)?;
                        }
                    }
                }
                return Ok(true);
            }
            _ => {
                self.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                return Ok(true);
            }
        }
        if progressed {
            self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
        }
        Ok(progressed)
    }

    fn purge_connection(&mut self, peer: u32, connection: u64) {
        self.opens
            .retain(|h| h.source != peer || h.connection != connection);
        self.rdma_errors
            .retain(|&(p, c, _, _), _| p != peer || c != connection);
        let mut rts_idx = 0;
        while rts_idx < self.rts.len() {
            if self.rts[rts_idx].header.source == peer
                && self.rts[rts_idx].header.connection == connection
            {
                let removed = self.rts.remove(rts_idx).unwrap();
                self.release_eager(removed.eager_data);
            } else {
                rts_idx += 1;
            }
        }
        self.grants
            .retain(|&(p, c, _, _), _| p != peer || c != connection);
        self.acks
            .retain(|&(p, c, _, _), _| p != peer || c != connection);
        self.rdma_write_acks
            .retain(|&(p, c, _), _| p != peer || c != connection);
        self.recv_index
            .retain(|&(p, c, _), _| p != peer || c != connection);
        self.read_index
            .retain(|&(p, c, _), _| p != peer || c != connection);
        self.write_index
            .retain(|&(p, c, _), _| p != peer || c != connection);
        self.inbound_writes
            .retain(|&(p, c, _), _| p != peer || c != connection);
        self.failed_inbound_writes
            .retain(|&(p, c, _)| p != peer || c != connection);
        self.failed_inbound_set
            .retain(|&(p, c, _), _| p != peer || c != connection);
        self.imm_notices
            .retain(|n| n.peer != peer || n.connection != connection);
        let mut resp_idx = 0;
        while resp_idx < self.read_responders.len() {
            if self.read_responders[resp_idx].peer == peer
                && self.read_responders[resp_idx].connection == connection
            {
                let resp = self.read_responders.remove(resp_idx).unwrap();
                self.finish_read_responder(resp);
            } else {
                resp_idx += 1;
            }
        }
    }

    fn drop_client(&mut self, ci: usize) -> Result<()> {
        let mut closing = Vec::new();
        for (&(peer, connection), c) in &self.connections {
            if c.client == ci {
                closing.push((peer, connection));
            }
        }
        for (peer, connection) in closing {
            self.purge_connection(peer, connection);
            self.control(
                Kind::Close,
                Descriptor {
                    peer,
                    connection,
                    ..Default::default()
                },
            )?;
        }
        self.connections.retain(|_, c| c.client != ci);
        self.opens
            .retain(|h| self.listeners.get(&h.aux) != Some(&ci));
        self.listeners.retain(|_, owner| *owner != ci);
        self.read_responders.retain(|r| r.target_client != ci);
        self.pipe_sends.retain(|&(c, _), _| c != ci);
        self.pipe_recvs.retain(|&(c, _), _| c != ci);
        self.recv_index.retain(|_, &mut (c, _)| c != ci);
        self.read_index.retain(|_, &mut (c, _)| c != ci);
        self.write_index.retain(|_, &mut (c, _)| c != ci);
        self.mrs.drop_client(ci);
        self.clients[ci] = None;
        self.active_clients.retain(|&c| c != ci);
        Ok(())
    }
}
