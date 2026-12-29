use super::super::super::wire::{EAGER_LIMIT, Header, Kind, Link, MAX_MESSAGE, invalid};
use super::super::rma::{self, RMA_MAX_CHUNK};
use std::io;

use super::super::*;

impl Endpoint {
    pub(super) fn attach_eager_ack(&mut self, peer: usize, header: &mut Header) {
        let pending = &mut self.peers[peer].pending_eager_acks;
        let ack = (*pending).min(255);
        header.ack_eager = ack as u8;
        *pending -= ack;
    }

    pub(super) fn retire_eager(&mut self, peer: usize, count: u32) -> io::Result<()> {
        for _ in 0..count {
            let index = self
                .sends
                .iter()
                .position(|s| s.peer == peer && s.offered && s.buffer.len <= EAGER_LIMIT)
                .ok_or_else(invalid)?;
            let send = self.sends.remove(index).expect("eager send exists");
            if send.notify && !send.transmitted {
                self.completions.push_back(send_completion(&send, 0));
            }
        }
        Ok(())
    }

    pub(super) fn schedule(&mut self, peer: usize, link: &mut Link) -> io::Result<bool> {
        if link.can_send_small()
            && let Some(mut header) = self.peers[peer].control.pop_front()
        {
            self.attach_eager_ack(peer, &mut header);
            link.stage(header, &[])?;
            return Ok(true);
        }
        let outstanding_peer = self.offers.iter().filter(|o| o.peer == peer).count()
            + self
                .incoming
                .iter()
                .filter(|i| i.offer.peer == peer)
                .count();
        let urgent_eager_ack = self.peers[peer].pending_eager_acks >= CREDITS / 2
            || (self.peers[peer].pending_eager_acks > 0
                && outstanding_peer + self.peers[peer].pending_eager_acks >= CREDITS / 2);
        if link.needs_credit_return() || urgent_eager_ack {
            let mut header = Header::control(Kind::Credit, 0, 0);
            self.attach_eager_ack(peer, &mut header);
            link.stage(header, &[])?;
            return Ok(true);
        }
        if let Some(mut reply) = self.peers[peer].rma_reply.front().copied() {
            if reply.status == 0
                && reply.len != 0
                && self
                    .memory
                    .can_read(reply.key, reply.offset, reply.len)
                    .is_err()
            {
                reply.status = ACCESS;
                reply.len = 0;
                self.peers[peer].rma_reply[0] = reply;
            }
            let mut header = reply.header();
            let can_send = if header.body <= EAGER_LIMIT {
                link.can_send_small()
            } else {
                link.can_send_bulk()
            };
            if can_send {
                self.peers[peer].rma_reply.pop_front();
                self.attach_eager_ack(peer, &mut header);
                let memory = &self.memory;
                link.stage_with(header, None, |dst| reply.write_body(memory, dst))?;
                return Ok(true);
            }
        }
        let max_rma = link.payload_capacity().min(RMA_MAX_CHUNK) - 8;
        let rma = self.rma.iter_mut().find(|job| job.peer == peer);
        let rma_id = rma.as_ref().map_or(u64::MAX, |job| job.id);
        if let Some(job) = rma
            && !self
                .sends
                .iter()
                .any(|send| send.peer == peer && send.id < job.id)
            && ((job.next_is_bulk(max_rma) && link.can_send_bulk())
                || (!job.next_is_bulk(max_rma) && link.can_send_small()))
            && let Some((mut header, offset, len)) = job.prepare_header(max_rma)
        {
            self.attach_eager_ack(peer, &mut header);
            // Borrow `job` from `self.rma` after `attach_eager_ack` so the closure reads directly
            // from the user buffer into `link` without an intermediate `rma_scratch` copy.
            let job = self
                .rma
                .iter()
                .find(|job| job.peer == peer && job.id == header.id)
                .expect("prepared RMA job exists");
            link.stage_with(header, None, |dst| {
                job.encode_body(offset, len, dst);
                Ok(())
            })?;
            return Ok(true);
        }
        if link.can_send_bulk()
            && let Some(send) = self
                .sends
                .iter_mut()
                .find(|s| s.peer == peer && s.granted && s.cursor < s.buffer.len)
        {
            let len = link.payload_capacity().min(send.buffer.len - send.cursor);
            let done_offset = send.cursor + len;
            let tag = (send.notify && done_offset == send.buffer.len && link.usb_node().is_some())
                .then_some(send.id);
            let mut header = Header {
                body: len,
                ..Header::control(Kind::Data, send.id, send.cursor as u64)
            };
            let bytes = send.bytes(send.cursor, len);
            let ack = self.peers[peer].pending_eager_acks.min(255);
            header.ack_eager = ack as u8;
            self.peers[peer].pending_eager_acks -= ack;
            link.stage_tagged(header, bytes, tag)?;
            send.cursor = done_offset;
            return Ok(true);
        }
        if link.can_send_small()
            && self
                .sends
                .iter()
                .filter(|s| s.peer == peer && s.offered)
                .count()
                < CREDITS
            && let Some(send) = self
                .sends
                .iter_mut()
                .find(|s| s.peer == peer && !s.offered && s.id < rma_id)
        {
            let len = send.buffer.len;
            if len <= EAGER_LIMIT {
                let tag = (send.notify && link.usb_node().is_some()).then_some(send.id);
                let mut header = Header {
                    kind: Kind::Eager,
                    id: send.id,
                    value: send.tag,
                    tagged: send.tagged,
                    body: len,
                    ..Header::control(Kind::Eager, send.id, send.tag)
                };
                let bytes = send.bytes(0, len);
                let ack = self.peers[peer].pending_eager_acks.min(255);
                header.ack_eager = ack as u8;
                self.peers[peer].pending_eager_acks -= ack;
                link.stage_tagged(header, bytes, tag)?;
                send.offered = true;
                send.granted = true;
                send.cursor = len;
            } else {
                let mut header = Header {
                    kind: Kind::Offer,
                    id: send.id,
                    value: send.tag,
                    tagged: send.tagged,
                    body: 8,
                    ..Header::control(Kind::Offer, send.id, send.tag)
                };
                send.offered = true;
                let ack = self.peers[peer].pending_eager_acks.min(255);
                header.ack_eager = ack as u8;
                self.peers[peer].pending_eager_acks -= ack;
                link.stage(header, &(len as u64).to_le_bytes())?;
            }
            return Ok(true);
        }
        if self.peers[peer].pending_eager_acks > 0 {
            let mut header = Header::control(Kind::Credit, 0, 0);
            self.attach_eager_ack(peer, &mut header);
            link.stage(header, &[])?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn inbound(
        &mut self,
        peer: usize,
        h: Header,
        body: &[u8],
        max_chunk: usize,
    ) -> io::Result<()> {
        match h.kind {
            Kind::Offer | Kind::Eager => {
                let len = if h.kind == Kind::Eager {
                    body.len() as u64
                } else {
                    u64::from_le_bytes(body.try_into().map_err(|_| invalid())?)
                };
                let outstanding = self.offers.iter().filter(|o| o.peer == peer).count()
                    + self
                        .incoming
                        .iter()
                        .filter(|i| i.offer.peer == peer)
                        .count();
                if len > MAX_MESSAGE as u64
                    || h.id <= self.peers[peer].last_offer
                    || outstanding >= CREDITS
                {
                    return Err(invalid());
                }
                self.peers[peer].last_offer = h.id;
                if h.kind == Kind::Eager {
                    if let Some(rq) = self.posted.iter().position(|r| {
                        r.tagged == h.tagged
                            && (r.source == ANY || r.source == peer as u64)
                            && ((h.value ^ r.tag) & !r.ignore) == 0
                            && !self.offers.iter().any(|o| o.matches(*r))
                    }) {
                        let recv = self.posted.remove(rq).expect("posted receive exists");
                        recv.buffer.copy_from(0, body);
                        let offer = Offer {
                            peer,
                            id: h.id,
                            tag: h.value,
                            tagged: h.tagged,
                            len: len as usize,
                            claim: None,
                            eager_slot: None,
                        };
                        let out_of_order = self
                            .offers
                            .iter()
                            .any(|o| o.peer == peer && o.eager_slot.is_some() && o.id < h.id);
                        if out_of_order {
                            self.control(peer, Header::control(Kind::Done, h.id, 0))?;
                        } else {
                            self.peers[peer].pending_eager_acks += 1;
                        }
                        self.complete_receive(recv, offer);
                        return Ok(());
                    }
                    let slot = self.free_eager_slots.pop().ok_or_else(invalid)?;
                    let start = slot * EAGER_LIMIT;
                    self.eager_bytes[start..start + body.len()].copy_from_slice(body);
                    self.offers.push_back(Offer {
                        peer,
                        id: h.id,
                        tag: h.value,
                        tagged: h.tagged,
                        len: len as usize,
                        claim: None,
                        eager_slot: Some(slot),
                    });
                } else {
                    self.offers.push_back(Offer {
                        peer,
                        id: h.id,
                        tag: h.value,
                        tagged: h.tagged,
                        len: len as usize,
                        claim: None,
                        eager_slot: None,
                    });
                }
            }
            Kind::Grant => {
                let send = self
                    .sends
                    .iter_mut()
                    .find(|s| s.peer == peer && s.id == h.id && s.offered && !s.granted)
                    .ok_or_else(|| invalid())?;
                if h.value != send.buffer.len as u64 {
                    return Err(invalid());
                }
                send.granted = true;
            }
            Kind::Done => {
                let index = self
                    .sends
                    .iter()
                    .position(|s| s.peer == peer && s.id == h.id && s.offered)
                    .ok_or_else(|| invalid())?;
                let send = self.sends.remove(index).expect("send exists");
                if send.granted && send.cursor != send.buffer.len || h.value != 0 {
                    return Err(invalid());
                }
                if send.notify && !send.transmitted {
                    self.completions.push_back(send_completion(&send, 0));
                }
            }
            Kind::Data => {
                let index = self
                    .incoming
                    .iter()
                    .position(|i| i.offer.peer == peer && i.offer.id == h.id)
                    .ok_or_else(|| invalid())?;
                let incoming = &mut self.incoming[index];
                if h.value != incoming.cursor as u64
                    || body.len() > incoming.offer.len - incoming.cursor
                {
                    return Err(invalid());
                }
                incoming.recv.buffer.copy_from(incoming.cursor, body);
                incoming.cursor += body.len();
                if incoming.cursor == incoming.offer.len {
                    let incoming = self.incoming.swap_remove(index);
                    self.done(incoming.offer)?;
                    self.complete_receive(incoming.recv, incoming.offer);
                }
            }
            Kind::RmaRead | Kind::RmaWrite => {
                let peer = &mut self.peers[peer];
                if peer.rma_reply.len() >= 8 {
                    return Err(invalid());
                }
                peer.rma_reply
                    .push_back(rma::parse_target(&mut self.memory, h, body, max_chunk)?);
            }
            Kind::RmaResult => {
                let index = self
                    .rma
                    .iter()
                    .position(|job| job.peer == peer && job.id == h.id)
                    .ok_or_else(invalid)?;
                if self.rma[index].complete_chunk(h, body)? {
                    self.finish_rma(index, h.value as i32);
                }
            }
            Kind::Credit => {}
            Kind::Hello | Kind::HelloAck => return Err(invalid()),
        }
        Ok(())
    }

    pub(super) fn start_receive(&mut self, offer: Offer, recv: Recv) -> io::Result<()> {
        if self.peers[offer.peer].address == self.address {
            let index = self
                .sends
                .iter()
                .position(|s| s.id == offer.id)
                .ok_or_else(|| invalid())?;
            let send = self.sends.remove(index).expect("local send exists");
            recv.buffer
                .copy_from(0, send.bytes(0, send.buffer.len.min(recv.buffer.len)));
            if send.notify {
                self.completions.push_back(send_completion(&send, 0));
            }
            self.complete_receive(recv, offer);
        } else if let Some(slot) = offer.eager_slot {
            let start = slot * EAGER_LIMIT;
            recv.buffer
                .copy_from(0, &self.eager_bytes[start..start + offer.len]);
            self.done(offer)?;
            self.complete_receive(recv, offer);
        } else if offer.len == 0 {
            self.done(offer)?;
            self.complete_receive(recv, offer);
        } else {
            self.control(
                offer.peer,
                Header::control(Kind::Grant, offer.id, offer.len as u64),
            )?;
            self.incoming.push(Incoming {
                offer,
                recv,
                cursor: 0,
            });
        }
        Ok(())
    }

    pub(super) fn done(&mut self, offer: Offer) -> io::Result<()> {
        if self.peers[offer.peer].address == self.address {
            let index = self
                .sends
                .iter()
                .position(|s| s.peer == offer.peer && s.id == offer.id)
                .ok_or_else(invalid)?;
            let send = self.sends.remove(index).expect("local send exists");
            if send.notify {
                self.completions.push_back(send_completion(&send, 0));
            }
        } else if let Some(slot) = offer.eager_slot {
            self.free_eager_slots.push(slot);
            let out_of_order = self
                .offers
                .iter()
                .any(|o| o.peer == offer.peer && o.eager_slot.is_some() && o.id < offer.id);
            if out_of_order {
                self.control(offer.peer, Header::control(Kind::Done, offer.id, 0))?;
            } else {
                self.peers[offer.peer].pending_eager_acks += 1;
            }
        } else {
            self.control(offer.peer, Header::control(Kind::Done, offer.id, 0))?;
        }
        Ok(())
    }

    pub(super) fn control(&mut self, peer: usize, header: Header) -> io::Result<()> {
        let pending = &mut self.peers[peer].control;
        if pending.len() >= 2 * CREDITS {
            return Err(invalid());
        }
        pending.push_back(header);
        Ok(())
    }

    pub(super) fn complete_receive(&mut self, recv: Recv, offer: Offer) {
        let overflow = offer.len.saturating_sub(recv.buffer.len);
        if recv.notify || overflow > 0 {
            self.completions
                .push_back(recv_completion(recv, offer, overflow, false));
        }
    }
}
