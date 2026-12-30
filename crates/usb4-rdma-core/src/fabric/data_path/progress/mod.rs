use crate::{
    Error, Result,
    protocol::{FrameHeader, Kind, MAX_VCS},
};
use std::time::Instant;

use super::super::route_table::*;
use super::super::*;

mod drain;
mod events;

impl Fabric {
    pub(super) fn progress(
        &mut self,
        now: Instant,
        mut on_local: Option<LocalRxCallback<'_>>,
    ) -> Result<bool> {
        self.timers(now)?;
        let mut progress = false;
        let num_vcs = self.route_table.num_vcs;
        self.forwarded_ports.clear();

        for i in 0..self.ports.len() {
            let completed = self.ports[i].backend.drain_completed_bytes();
            if completed > 0 {
                self.ports[i].inflight_bytes = self.ports[i]
                    .inflight_bytes
                    .checked_sub(completed)
                    .ok_or(Error::Protocol("completion bytes"))?;
                progress = true;
            }
            let mut credit_delta = [0usize; MAX_VCS];
            if !self.pending_events.is_empty() {
                self.pending_events.clear();
            }

            let polled = {
                let (left, rest) = self.ports.split_at_mut(i);
                let (ingress, right) = rest.split_first_mut().unwrap();
                let node = self.node;
                let epoch = self.routes.epoch;
                let depth = self.depth;
                let routes = &self.routes;
                let route_table = &self.route_table;
                let delivered_empty = self.delivered.is_empty();
                let delivered_control_empty = self.delivered_control.is_empty();
                let assignments = &mut self.assignments;
                let assignments_order = &mut self.assignments_order;
                let f_received = &mut self.received;
                let f_forwarded = &mut self.forwarded;
                let f_transmitted = &mut self.transmitted;
                let f_data_rx = &mut self.data_rx_bytes;
                let f_data_tx = &mut self.data_tx_bytes;
                let forwarded_ports = &mut self.forwarded_ports;
                let events = &mut self.pending_events;

                let peer = ingress.peer;
                let peer_nonce = ingress.peer_nonce;
                let rx_credits = &mut ingress.receive_credits;
                let p_data_rx = &mut ingress.data_rx_bytes;
                let p_last_transfer = &mut ingress.last_transfer;
                let mut incoming_vc_empty: [bool; MAX_VCS] =
                    std::array::from_fn(|vc| vc >= num_vcs || ingress.incoming_vc[vc].is_empty());
                let mut incoming_control_empty = ingress.incoming_control.is_empty();

                let mut on_rx = |h: FrameHeader, payload: &[u8]| -> Result<bool> {
                    if matches!(
                        h.kind,
                        Kind::Hello | Kind::HelloAck | Kind::Ping | Kind::Pong | Kind::Credit
                    ) {
                        return Ok(false);
                    }
                    if h.epoch != epoch {
                        return Err(Error::Protocol("epoch mismatch"));
                    }
                    if peer_nonce.is_none() {
                        return Err(Error::Protocol("traffic before hello"));
                    }
                    let path_id = h.route_path();
                    let (expected_prev, expected_vc) =
                        match route_table.rx_route(h.source, h.destination, path_id) {
                            Some(entry) => entry,
                            None => {
                                routes.verify_previous_on_path(
                                    h.source,
                                    h.destination,
                                    path_id,
                                    node,
                                    peer,
                                )?;
                                unreachable!()
                            }
                        };
                    if expected_prev != peer {
                        return Err(Error::Protocol("unexpected previous hop"));
                    }
                    let data_credit = h.kind.is_data_plane();
                    if data_credit && h.virtual_channel() != expected_vc {
                        return Err(Error::Protocol("incorrect traffic class"));
                    }

                    let mark_deferred =
                        |incoming_vc_empty: &mut [bool; MAX_VCS],
                         incoming_control_empty: &mut bool| {
                            if data_credit {
                                incoming_vc_empty[expected_vc] = false;
                            } else {
                                *incoming_control_empty = false;
                            }
                        };
                    if h.destination == node {
                        let Some(cb) = on_local.as_deref_mut() else {
                            mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                            return Ok(false);
                        };
                        let can_deliver = if data_credit {
                            delivered_empty && incoming_vc_empty[expected_vc]
                        } else {
                            delivered_control_empty && incoming_control_empty
                        };
                        if !can_deliver {
                            mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                            return Ok(false);
                        }
                        *p_last_transfer = Some(now);
                        *f_received += 1;
                        if data_credit {
                            rx_credits[expected_vc] = rx_credits[expected_vc]
                                .checked_sub(1)
                                .ok_or(Error::Protocol("data without hop credit"))?;
                            credit_delta[expected_vc] += 1;
                        }
                        if h.counts_data_bytes() {
                            *f_data_rx += h.length as u64;
                            *p_data_rx += h.length as u64;
                        }
                        cb(h, payload)?;
                        return Ok(true);
                    }

                    // Transit cut-through forwarding directly from RX slab into egress TX ring.
                    let next_hops = h
                        .hops
                        .checked_sub(1)
                        .filter(|&hops| hops > 0)
                        .ok_or(Error::Protocol("expired hop limit"))?;
                    let ingress_empty = if data_credit {
                        incoming_vc_empty[expected_vc]
                    } else {
                        incoming_control_empty
                    };
                    if !ingress_empty {
                        return Ok(false);
                    }
                    if data_credit && rx_credits[expected_vc] == 0 {
                        return Err(Error::Protocol("data without hop credit"));
                    }
                    let Some(SelectedPort {
                        port_idx: egress_idx,
                        vc: tx_vc,
                        path_id: tx_path_id,
                        assigned: assigned_port,
                    }) = route_table.select_port(
                        left,
                        i,
                        right,
                        node,
                        routes,
                        depth,
                        assignments,
                        &h,
                    )?
                    else {
                        mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                        return Ok(false);
                    };
                    if tx_vc != expected_vc || tx_path_id != path_id {
                        return Err(Error::Protocol("incorrect traffic class"));
                    }
                    let egress = port_mut(left, i, right, egress_idx)
                        .ok_or(Error::Protocol("routing loop"))?;
                    let direct_ready = if data_credit {
                        egress.credits[tx_vc] > 0
                            && egress.tx_vc[tx_vc].is_empty()
                            && egress.link_control.is_empty()
                            && (egress.control.is_empty() || egress.control_burst >= 16)
                            && egress.backend.can_submit_data()
                    } else {
                        egress.link_control.is_empty()
                            && egress.control.is_empty()
                            && egress.control_burst < 16
                            && egress.backend.can_submit_control()
                    };
                    if !direct_ready || !can_assign_packet(assignments, &h, assigned_port) {
                        mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                        return Ok(false);
                    }
                    let mut fwd_h = h;
                    fwd_h.hops = next_hops;
                    if egress
                        .backend
                        .try_submit_with(&fwd_h, &mut |out| {
                            out.copy_from_slice(payload);
                            Ok(())
                        })?
                        .is_none()
                    {
                        mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                        return Ok(false);
                    }

                    *p_last_transfer = Some(now);
                    egress.last_transfer = Some(now);
                    *f_received += 1;
                    *f_forwarded += 1;
                    *f_transmitted += 1;
                    egress.inflight_bytes += fwd_h.wire_len() as u64;
                    if data_credit {
                        rx_credits[expected_vc] -= 1;
                        credit_delta[expected_vc] += 1;
                        egress.credits[tx_vc] -= 1;
                        egress.vc_turn = (tx_vc + 1) % num_vcs;
                        egress.control_burst = 0;
                    } else {
                        egress.control_burst += 1;
                    }
                    if fwd_h.counts_data_bytes() {
                        let bytes = fwd_h.length as u64;
                        *f_data_rx += bytes;
                        *p_data_rx += bytes;
                        *f_data_tx += bytes;
                        egress.data_tx_bytes += bytes;
                    }
                    update_assignments(
                        assignments,
                        assignments_order,
                        &fwd_h,
                        egress_idx,
                        tx_path_id,
                        assigned_port,
                    );
                    if !forwarded_ports.contains(&egress_idx) {
                        forwarded_ports.push(egress_idx);
                    }
                    Ok(true)
                };

                ingress
                    .backend
                    .poll_fast_batch(64, &mut on_rx, &mut |ev| {
                        events.push(ev);
                        Ok(())
                    })
                    .map(|n| n > 0)
            };

            let had_activity = polled.inspect_err(|_| {
                self.record_link_failure(i, LinkFailureCause::PollError);
            })?;
            if had_activity {
                progress = true;
            }
            self.handle_port_events(i, num_vcs, now)?;
            for (class, &delta) in credit_delta[..num_vcs].iter().enumerate() {
                if delta > 0 {
                    self.return_credit(i, class, delta)?;
                }
            }
        }

        // Push cut-through forwarded frames onto their egress transports immediately.
        for idx in 0..self.forwarded_ports.len() {
            let egress_idx = self.forwarded_ports[idx];
            self.ports[egress_idx].backend.flush()?;
        }

        if self.drain_incoming_queues(num_vcs, &mut on_local)? {
            progress = true;
        }
        if self.drain_tx_queues(now)? {
            progress = true;
        }
        Ok(progress)
    }
}
