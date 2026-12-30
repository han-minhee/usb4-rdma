use crate::{Error, Result, protocol::Kind};
use std::time::Instant;

use super::super::super::route_table::*;
use super::super::super::*;

impl Fabric {
    /// Pass 2: Drain incoming control and per-VC queues without cross-neighbor HOL blocking.
    pub(super) fn drain_incoming_queues(
        &mut self,
        num_vcs: usize,
        on_local: &mut Option<LocalRxCallback<'_>>,
    ) -> Result<bool> {
        let mut progress = false;
        for i in 0..self.ports.len() {
            // Drain incoming_control
            {
                let mut local_blocked = false;
                let mut blocked = BlockedHops::default();
                let mut idx = 0usize;
                let mut moved = 0usize;
                while moved < 64 && idx < self.ports[i].incoming_control.len() {
                    let header = self.ports[i].incoming_control[idx].header;
                    if header.destination == self.node {
                        if local_blocked {
                            idx += 1;
                            continue;
                        }
                        if let Some(cb) = on_local.as_deref_mut() {
                            let packet = self.ports[i].incoming_control.remove(idx).unwrap();
                            cb(packet.header, packet.data())?;
                            moved += 1;
                            progress = true;
                        } else if self.delivered_control.len() < self.delivered_control.capacity() {
                            let packet = self.ports[i].incoming_control.remove(idx).unwrap();
                            self.delivered_control.push_back(packet);
                            moved += 1;
                            progress = true;
                        } else {
                            local_blocked = true;
                            idx += 1;
                        }
                    } else {
                        let Some((next_hops, selected, _)) =
                            self.try_select_transit(&header, &mut blocked)?
                        else {
                            idx += 1;
                            continue;
                        };
                        let mut packet = self.ports[i].incoming_control.remove(idx).unwrap();
                        packet.header.hops = next_hops;
                        let enqueued = self.enqueue_selected(
                            packet,
                            selected.port_idx,
                            selected.vc,
                            selected.path_id,
                            selected.assigned,
                        )?;
                        debug_assert!(enqueued);
                        self.forwarded += 1;
                        moved += 1;
                        progress = true;
                    }
                }
            }

            // Drain each data VC independently so a stalled transit VC never blocks direct or other VCs.
            for vc in 0..num_vcs {
                let mut local_blocked = false;
                let mut blocked = BlockedHops::default();
                let mut idx = 0usize;
                let mut moved = 0usize;
                while moved < 64 && idx < self.ports[i].incoming_vc[vc].len() {
                    let header = self.ports[i].incoming_vc[vc][idx].header;
                    if header.destination == self.node {
                        if local_blocked {
                            idx += 1;
                            continue;
                        }
                        if let Some(cb) = on_local.as_deref_mut() {
                            let packet = self.ports[i].incoming_vc[vc].remove(idx).unwrap();
                            cb(packet.header, packet.data())?;
                            self.return_credit(i, vc, 1)?;
                            moved += 1;
                            progress = true;
                        } else if self.delivered.len() < self.delivered.capacity() {
                            let packet = self.ports[i].incoming_vc[vc].remove(idx).unwrap();
                            self.delivered.push_back((i, packet));
                            moved += 1;
                            progress = true;
                        } else {
                            local_blocked = true;
                            idx += 1;
                        }
                    } else {
                        let Some((next_hops, selected, next_hop)) =
                            self.try_select_transit(&header, &mut blocked)?
                        else {
                            idx += 1;
                            continue;
                        };
                        if !can_assign_packet(&self.assignments, &header, selected.assigned) {
                            blocked.record(next_hop);
                            idx += 1;
                            continue;
                        }
                        let mut packet = self.ports[i].incoming_vc[vc].remove(idx).unwrap();
                        packet.header.hops = next_hops;
                        if self.enqueue_selected(
                            packet,
                            selected.port_idx,
                            selected.vc,
                            selected.path_id,
                            selected.assigned,
                        )? {
                            self.forwarded += 1;
                            self.return_credit(i, vc, 1)?;
                            moved += 1;
                            progress = true;
                        } else {
                            return Err(Error::Exhausted);
                        }
                    }
                }
            }
        }
        Ok(progress)
    }

    pub(super) fn drain_tx_queues(&mut self, now: Instant) -> Result<bool> {
        let mut progress = false;
        let num_vcs = self.route_table.num_vcs;

        // Pass 3: Drain buffered TX queues round-robin across VCs with control priority.
        for p in &mut self.ports {
            for _ in 0..64 {
                let mut data_choice = (num_vcs, None);
                if p.backend.can_submit_data() {
                    for step in 0..num_vcs {
                        let vc = (p.vc_turn + step) % num_vcs;
                        if p.credits[vc] > 0
                            && let Some(packet) = p.tx_vc[vc].front()
                        {
                            data_choice = (vc, Some(packet));
                            break;
                        }
                    }
                }
                let first = if let Some(packet) = p.link_control.front() {
                    (num_vcs + 1, Some(packet))
                } else if p.control_burst < 16 || data_choice.1.is_none() {
                    p.control
                        .front()
                        .map_or(data_choice, |packet| (num_vcs, Some(packet)))
                } else {
                    data_choice
                };
                let chosen = if let (class, Some(packet)) = first {
                    if p.backend.try_submit(packet)?.is_some() {
                        Some((class, packet.header))
                    } else if class < num_vcs
                        && let Some(ctrl) = p.control.front()
                        && p.backend.try_submit(ctrl)?.is_some()
                    {
                        Some((num_vcs, ctrl.header))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((class, header)) = chosen {
                    if !matches!(
                        header.kind,
                        Kind::Hello | Kind::HelloAck | Kind::Ping | Kind::Pong
                    ) {
                        p.last_transfer = Some(now);
                    }
                    p.inflight_bytes += header.wire_len() as u64;
                    if class == num_vcs + 1 {
                        p.link_control.pop_front();
                    } else if class == num_vcs {
                        p.control.pop_front();
                        p.control_burst += 1;
                    } else {
                        p.tx_vc[class].pop_front();
                        p.credits[class] -= 1;
                        p.vc_turn = (class + 1) % num_vcs;
                        p.control_burst = 0;
                    }
                    self.transmitted += 1;
                    if header.counts_data_bytes() {
                        self.data_tx_bytes += header.length as u64;
                        p.data_tx_bytes += header.length as u64;
                    }
                    progress = true;
                } else {
                    break;
                }
            }
        }
        Ok(progress)
    }
}
