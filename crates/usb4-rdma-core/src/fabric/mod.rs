use crate::{
    Error, NodeId, Result,
    config::Cluster,
    fast_hash::FastMap,
    protocol::{
        FLAG_EAGER, FLAG_HEADER_CRC, FrameHeader, Kind, MAX_ROUTE_PATHS, MAX_VCS, Packet,
        PacketPool,
    },
};
pub use routes::{Route, Routes, USB4_MAX_ROUTERS};
use std::{
    collections::{BTreeMap, VecDeque},
    os::fd::RawFd,
    time::{Duration, Instant},
};
use usb4_stream_hal::{Event, StreamTransport};

mod data_path;
mod route_table;
mod routes;
#[cfg(test)]
mod tests;
use route_table::*;

mod init;
mod lifecycle;
type LocalRxCallback<'a> = &'a mut dyn FnMut(FrameHeader, &[u8]) -> Result<()>;

/// Wire CRC32 coverage mode for data-plane and inline payload frames.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChecksumMode {
    /// Validate header fields only; rely on USB4 RS-FEC, Transport HEC, and PCIe LCRC for bulk payloads.
    #[default]
    HeaderOnly,
    /// Compute software CRC32 over both header and payload bytes.
    FullPayload,
}

/// The event observed on a link when a fabric epoch failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LinkFailureCause {
    StartupTimeout,
    HeartbeatTimeout,
    Closed,
    PollError,
}

/// Local observation of a terminal link failure in a fabric epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct LinkFailure {
    /// Zero-based position in the link list supplied to the fabric.
    pub port: usize,
    pub peer: NodeId,
    pub cause: LinkFailureCause,
}

pub struct Fabric {
    pub(super) pool: PacketPool,
    pub node: NodeId,
    pub routes: Routes,
    route_table: RouteTable,
    ports: Vec<Port>,
    pub(super) depth: usize,
    pub(super) delivered: VecDeque<(usize, Packet)>,
    pub(super) delivered_control: VecDeque<Packet>,
    pub(super) failed: bool,
    pub(super) link_failure: Option<LinkFailure>,
    pub(super) started: Instant,
    pub(super) startup_timeout: Duration,
    pub(super) active_probe_interval: Duration,
    pub(super) last_timers_check: Option<Instant>,
    pub(super) assignments: FastMap<AssignmentKey, (usize, u8)>,
    pub(super) assignments_order: VecDeque<AssignmentKey>,
    pub(super) pending_events: Vec<Event>,
    pub(super) forwarded_ports: Vec<usize>,
    pub(super) checksum_mode: ChecksumMode,
    pub transmitted: u64,
    pub received: u64,
    pub forwarded: u64,
    pub data_tx_bytes: u64,
    pub data_rx_bytes: u64,
}

impl Fabric {
    /// Limit the idle gap between progress probes after a recent transfer.
    /// The failure deadline and fully idle heartbeat cadence are independent.
    pub fn with_active_probe_interval(mut self, interval: Duration) -> Self {
        self.active_probe_interval =
            interval.clamp(Duration::from_micros(50), Duration::from_millis(1));
        self
    }

    /// Select whether bulk data-plane and inline frames use header-only or full-payload CRC32.
    pub fn with_checksum_mode(mut self, mode: ChecksumMode) -> Self {
        self.checksum_mode = mode;
        self
    }

    pub fn checksum_mode(&self) -> ChecksumMode {
        self.checksum_mode
    }

    pub fn link_count(&self) -> usize {
        self.ports.len()
    }

    /// Count ready, healthy physical links currently usable to reach `peer`.
    pub fn healthy_peer_links(&self, peer: NodeId) -> usize {
        self.ports
            .iter()
            .filter(|port| port.peer == peer && port.ready)
            .count()
    }

    #[inline]
    fn apply_checksum_flag(&self, header: &mut FrameHeader) {
        if self.checksum_mode == ChecksumMode::HeaderOnly
            && (header.kind.is_data_plane()
                || (header.kind == Kind::Rts && (header.flags & FLAG_EAGER) != 0)
                || header.kind == Kind::OobPacket)
        {
            header.flags |= FLAG_HEADER_CRC;
        }
    }

    pub fn packet_with(
        &mut self,
        h: FrameHeader,
        length: usize,
        fill: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<Packet> {
        self.pool.packet_with(h, length, fill)
    }

    pub fn ready(&self) -> bool {
        !self.failed && self.ports.iter().all(|p| p.ready)
    }

    pub fn failed(&self) -> bool {
        self.failed
    }

    /// Returns link-specific evidence when fabric polling observed a terminal link failure.
    pub fn link_failure(&self) -> Option<LinkFailure> {
        self.link_failure
    }

    fn record_link_failure(&mut self, port: usize, cause: LinkFailureCause) {
        self.link_failure = Some(LinkFailure {
            port,
            peer: self.ports[port].peer,
            cause,
        });
    }

    /// Data counters in the order the caller supplied the link backends.
    pub fn link_payload_bytes(&self) -> impl ExactSizeIterator<Item = (u64, u64)> + '_ {
        self.ports
            .iter()
            .map(|p| (p.data_tx_bytes, p.data_rx_bytes))
    }

    /// Structured per-link telemetry in the order the caller supplied the link backends.
    pub fn link_stats_v2(&self) -> Vec<crate::LinkStats> {
        self.ports
            .iter()
            .map(|p| crate::LinkStats {
                peer: p.peer,
                transport_kind: p.transport_kind,
                tx_speed_mbps: p.tx_speed_mbps,
                rx_speed_mbps: p.rx_speed_mbps,
                controller_group: p.controller_group,
                tx_payload_bytes: p.data_tx_bytes,
                rx_payload_bytes: p.data_rx_bytes,
                ready: p.ready,
            })
            .collect()
    }

    pub fn link_fds(&self) -> Vec<RawFd> {
        self.ports
            .iter()
            .filter_map(|p| p.backend.raw_fd())
            .collect()
    }

    pub fn link_port_fds(&self) -> Vec<(usize, RawFd)> {
        self.ports
            .iter()
            .enumerate()
            .filter_map(|(idx, p)| p.backend.raw_fd().map(|fd| (idx, fd)))
            .collect()
    }

    pub fn shutdown(&mut self) -> Result<()> {
        self.failed = true;
        let mut error = None;
        for port in &mut self.ports {
            if let Err(e) = port.backend.shutdown() {
                error = Some(e);
            }
        }
        error.map_or(Ok(()), Err)
    }

    pub fn set_consumer_sleeping(&self, sleeping: bool) {
        for p in &self.ports {
            p.backend.set_consumer_sleeping(sleeping);
        }
    }

    pub fn port_count(&self) -> usize {
        self.ports.len()
    }

    pub fn has_pending_rx(&self) -> bool {
        self.ports.iter().any(|p| p.backend.has_pending_rx())
    }

    pub fn port_has_pending_tx(&self, index: usize) -> bool {
        self.ports
            .get(index)
            .is_some_and(|p| p.backend.has_pending_tx())
    }

    pub fn drain_port_wake(&self, index: usize) {
        if let Some(p) = self.ports.get(index) {
            p.backend.drain_wake_fd();
        }
    }

    pub fn next_timer_delay(&self, now: Instant) -> Duration {
        let base_interval = (self.startup_timeout / 4).max(Duration::from_millis(1));
        let mut min_delay = base_interval;
        for p in &self.ports {
            if p.ready {
                let hb_rem = self
                    .startup_timeout
                    .saturating_sub(now.saturating_duration_since(p.last_pong));
                min_delay = min_delay.min(hb_rem);
                let recent = p
                    .last_transfer
                    .is_some_and(|t| now.saturating_duration_since(t) < Duration::from_secs(1));
                let probe_interval = if recent {
                    base_interval.min(self.active_probe_interval)
                } else {
                    base_interval
                };
                let probe_rem =
                    probe_interval.saturating_sub(now.saturating_duration_since(p.last_probe));
                min_delay = min_delay.min(probe_rem);
                if let Some(last) = p.last_transfer
                    && recent
                {
                    let active_rem =
                        Duration::from_secs(1).saturating_sub(now.saturating_duration_since(last));
                    min_delay = min_delay.min(active_rem);
                }
            } else {
                let startup_rem = self
                    .startup_timeout
                    .saturating_sub(now.saturating_duration_since(self.started));
                let probe_rem =
                    base_interval.saturating_sub(now.saturating_duration_since(p.last_probe));
                min_delay = min_delay.min(startup_rem).min(probe_rem);
            }
        }
        min_delay.max(Duration::from_micros(25))
    }
}
