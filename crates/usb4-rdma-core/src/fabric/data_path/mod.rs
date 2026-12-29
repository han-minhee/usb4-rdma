use crate::{Error, NodeId, Result, protocol::FrameHeader};
use std::time::Instant;

use super::route_table::*;
use super::*;

mod progress;
mod send;

impl Fabric {
    pub(super) fn initial_hops(&self) -> u32 {
        if self.routes.max_hops() < crate::protocol::DEFAULT_HOPS as usize {
            crate::protocol::DEFAULT_HOPS
        } else {
            crate::protocol::MAX_HOPS
        }
    }

    pub fn poll(&mut self) -> Result<bool> {
        self.poll_at(Instant::now())
    }

    pub fn poll_and_deliver(
        &mut self,
        mut on_local: impl FnMut(FrameHeader, &[u8]) -> Result<()>,
    ) -> Result<bool> {
        self.poll_with(Instant::now(), Some(&mut on_local))
    }

    pub fn poll_and_deliver_at(
        &mut self,
        now: Instant,
        mut on_local: impl FnMut(FrameHeader, &[u8]) -> Result<()>,
    ) -> Result<bool> {
        self.poll_with(now, Some(&mut on_local))
    }

    pub fn poll_at(&mut self, now: Instant) -> Result<bool> {
        self.poll_with(now, None)
    }

    pub fn flush_tx(&mut self) -> Result<()> {
        for p in &mut self.ports {
            p.backend.flush()?;
        }
        Ok(())
    }

    fn poll_with(&mut self, now: Instant, on_local: Option<LocalRxCallback<'_>>) -> Result<bool> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        let result = if !self.ready()
            && now.saturating_duration_since(self.started) >= self.startup_timeout
        {
            if let Some(index) = self.ports.iter().position(|port| !port.ready) {
                self.record_link_failure(index, LinkFailureCause::StartupTimeout);
            }
            Err(Error::Timeout)
        } else {
            self.progress(now, on_local)
        };
        match result {
            Ok(p) => Ok(p),
            Err(e) => {
                self.failed = true;
                for p in &mut self.ports {
                    let _ = p.backend.shutdown();
                }
                Err(e)
            }
        }
    }

    pub(super) fn try_select_transit(
        &self,
        header: &FrameHeader,
        blocked: &mut BlockedHops,
    ) -> Result<Option<(u32, SelectedPort, Option<NodeId>)>> {
        let next_hop = self
            .route_table
            .tx_route(header.source, header.destination, header.route_path())
            .map(|(n, _)| n);
        if blocked.is_blocked(next_hop) {
            return Ok(None);
        }
        let Some(next_hops) = header.hops.checked_sub(1).filter(|&hops| hops > 0) else {
            return Err(Error::Protocol("expired hop limit"));
        };
        let Some(selected) = self.route_table.select_port(
            &self.ports,
            usize::MAX,
            &[],
            self.node,
            &self.routes,
            self.depth,
            &self.assignments,
            header,
        )?
        else {
            blocked.record(next_hop);
            return Ok(None);
        };
        Ok(Some((next_hops, selected, next_hop)))
    }
}
