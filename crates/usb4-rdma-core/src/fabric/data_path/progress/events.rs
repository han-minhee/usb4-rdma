use crate::{
    Error, Result,
    protocol::{Kind, TRANSPORT_FLAGS},
};
use std::time::Instant;
use usb4_stream_hal::Event;

use super::super::super::*;

impl Fabric {
    pub(super) fn handle_port_events(
        &mut self,
        i: usize,
        num_vcs: usize,
        now: Instant,
    ) -> Result<()> {
        let mut events = std::mem::take(&mut self.pending_events);
        let event_res = (|| -> Result<()> {
            for event in events.drain(..) {
                match event {
                    Event::Closed => {
                        self.record_link_failure(i, LinkFailureCause::Closed);
                        return Err(Error::Disconnected);
                    }
                    Event::Sent(_, bytes) => {
                        self.ports[i].inflight_bytes = self.ports[i]
                            .inflight_bytes
                            .checked_sub(bytes as u64)
                            .ok_or(Error::Protocol("completion bytes"))?;
                    }
                    Event::Received(packet) => {
                        let h = packet.header;
                        if !matches!(
                            h.kind,
                            Kind::Hello | Kind::HelloAck | Kind::Ping | Kind::Pong
                        ) {
                            self.ports[i].last_transfer = Some(now);
                        }
                        self.received += 1;
                        if h.epoch != self.routes.epoch {
                            return Err(Error::Protocol("epoch mismatch"));
                        }
                        if matches!(h.kind, Kind::Hello | Kind::HelloAck) {
                            self.handshake(i, &packet, now)?;
                        } else if matches!(h.kind, Kind::Ping | Kind::Pong) {
                            self.heartbeat(i, h, now)?;
                        } else if h.kind == Kind::Credit {
                            if self.ports[i].peer_nonce.is_none() {
                                return Err(Error::Protocol("credit before hello"));
                            }
                            let credit_class = h.flags & !TRANSPORT_FLAGS;
                            if h.source != self.ports[i].peer
                                || h.destination != self.node
                                || (credit_class as usize) >= num_vcs
                                || h.aux == 0
                            {
                                return Err(Error::Protocol("credit identity"));
                            }
                            let credit = &mut self.ports[i].credits[credit_class as usize];
                            *credit = credit
                                .checked_add(h.aux as usize)
                                .filter(|&n| n <= self.depth)
                                .ok_or(Error::Protocol("credit overflow"))?;
                        } else {
                            if self.ports[i].peer_nonce.is_none() {
                                return Err(Error::Protocol("traffic before hello"));
                            }
                            let peer = self.ports[i].peer;
                            let path_id = h.route_path();
                            let (expected_prev, expected_vc) =
                                match self.route_table.rx_route(h.source, h.destination, path_id) {
                                    Some(entry) => entry,
                                    None => {
                                        self.routes.verify_previous_on_path(
                                            h.source,
                                            h.destination,
                                            path_id,
                                            self.node,
                                            peer,
                                        )?;
                                        unreachable!()
                                    }
                                };
                            if expected_prev != peer {
                                return Err(Error::Protocol("unexpected previous hop"));
                            }
                            if h.kind.is_data_plane() {
                                if h.virtual_channel() != expected_vc {
                                    return Err(Error::Protocol("incorrect traffic class"));
                                }
                                let available = &mut self.ports[i].receive_credits[expected_vc];
                                *available = available
                                    .checked_sub(1)
                                    .ok_or(Error::Protocol("data without hop credit"))?;
                            }
                            if h.counts_data_bytes() {
                                self.data_rx_bytes += h.length as u64;
                                self.ports[i].data_rx_bytes += h.length as u64;
                            }
                            let port = &mut self.ports[i];
                            let (queue, limit) = if h.kind.is_data_plane() {
                                (&mut port.incoming_vc[expected_vc], self.depth * 2)
                            } else {
                                (&mut port.incoming_control, self.depth * 4)
                            };
                            if queue.len() >= limit {
                                return Err(Error::Exhausted);
                            }
                            queue.push_back(packet);
                        }
                    }
                }
            }
            Ok(())
        })();
        events.clear();
        self.pending_events = events;
        event_res
    }
}
