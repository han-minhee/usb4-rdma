use super::super::super::wire::{
    ADDRESS_BYTES, Address, EAGER_LIMIT, HELLO_BYTES, Header, Kind, Link, Transport, Usb, invalid,
    sdk,
};
use super::super::rma;
#[cfg(target_os = "linux")]
use std::os::{linux::net::SocketAddrExt, unix::net::SocketAddr};
use std::{
    io,
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

use super::super::*;

impl Endpoint {
    pub(super) fn drive(&mut self) -> io::Result<()> {
        self.connect()?;
        for _ in 0..16 {
            if !self.drive_step()? {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn drain_matches(&mut self) -> io::Result<bool> {
        let mut matched = false;
        while let Some((rq, msg)) = self.posted.iter().enumerate().find_map(|(rq, r)| {
            self.offers
                .iter()
                .position(|m| m.matches(*r))
                .map(|msg| (rq, msg))
        }) {
            let recv = self.posted.remove(rq).expect("posted receive exists");
            let offer = self.offers.remove(msg).expect("offer exists");
            self.start_receive(offer, recv)?;
            matched = true;
        }
        Ok(matched)
    }

    pub(super) fn drive_step(&mut self) -> io::Result<bool> {
        let mut active = self.drain_matches()?;
        for index in 0..self.sessions.len() {
            let Some(mut session) = self.sessions[index].take() else {
                continue;
            };
            session.link.progress()?;
            if let Some(peer) = session.peer {
                let eager_acks = session.link.take_ack_eager();
                if eager_acks > 0 {
                    self.retire_eager(peer, eager_acks)?;
                    active = true;
                }
            }
            while let Some(id) = session.link.take_sent_tag() {
                if let Some(send) = self.sends.iter_mut().find(|s| s.id == id && s.notify) {
                    // One-sided RDMA_WRITE_WITH_IMM placed the payload directly in
                    // the peer's receive MR; notify the caller while Done/ack_eager returns credit.
                    self.completions.push_back(send_completion(send, 0));
                    send.transmitted = true;
                    active = true;
                }
            }
            for _ in 0..16 {
                let Some((header, body)) = session.link.incoming() else {
                    break;
                };
                if let Some(peer) = session.peer {
                    if session.link.is_rdma_ready() {
                        let max_chunk = session.link.payload_capacity();
                        self.inbound(peer, header, body, max_chunk)?;
                        session.link.consume();
                        active = true;
                        session.link.progress()?;
                        let eager_acks = session.link.take_ack_eager();
                        if eager_acks > 0 {
                            self.retire_eager(peer, eager_acks)?;
                        }
                    } else {
                        break;
                    }
                } else if let Some((peer, rkey)) = self.verify_hello(&session, header, body)? {
                    session.peer = Some(peer);
                    session.link.set_peer_rkey(rkey);
                    self.peers[peer].connected = true;
                    session.link.consume();
                    active = true;
                    break;
                } else {
                    break;
                }
            }
            if session.peer.is_none() && session.started.elapsed() > CONNECT_TIMEOUT {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let is_usb = session.link.usb_node().is_some();
            if !session.hello_sent && session.link.can_stage() {
                let mut hello = [0u8; HELLO_BYTES];
                hello[..ADDRESS_BYTES].copy_from_slice(&self.address.0);
                hello[ADDRESS_BYTES..HELLO_BYTES]
                    .copy_from_slice(&session.link.local_rx_rkey().to_le_bytes());
                session.link.stage(
                    Header {
                        body: HELLO_BYTES,
                        ..Header::control(Kind::Hello, 0, 0)
                    },
                    &hello,
                )?;
                session.hello_sent = true;
                active = true;
            }
            if is_usb && !session.link.is_rdma_ready() {
                if session.hello_sent && session.peer.is_some() && session.link.idle() {
                    session.link.enable_rdma()?;
                    active = true;
                }
                session.link.progress()?;
            }
            if session.link.is_rdma_ready()
                && let Some(peer) = session.peer
            {
                let mut scheduled = false;
                for _ in 0..4 {
                    if !session.link.can_stage() || !self.schedule(peer, &mut session.link)? {
                        break;
                    }
                    scheduled = true;
                    active = true;
                }
                if scheduled || !session.link.idle() {
                    session.link.progress()?;
                }
            }
            self.sessions[index] = Some(session);
        }

        for i in 0..self.peers.len() {
            if self.peers[i].address == self.address {
                let rma_index = self.rma.iter().position(|job| job.peer == i);
                let rma_id = rma_index.map_or(u64::MAX, |index| self.rma[index].id);
                if let Some(index) = rma_index
                    && !self
                        .sends
                        .iter()
                        .any(|send| send.peer == i && send.id < rma_id)
                {
                    let job = &mut self.rma[index];
                    if let Some(header) = job.prepare(&mut self.rma_scratch, EAGER_LIMIT - 8) {
                        let slave = &mut self.peers[i].reply_bytes;
                        let result = rma::target(
                            &mut self.memory,
                            header,
                            &self.rma_scratch[..header.body],
                            slave,
                            EAGER_LIMIT - 8,
                        )?;
                        if job.complete_chunk(result, &slave[..result.body])? {
                            self.finish_rma(index, result.value as i32);
                        }
                        active = true;
                    }
                }
                let available =
                    CREDITS.saturating_sub(self.offers.iter().filter(|o| o.peer == i).count());
                for send in self
                    .sends
                    .iter_mut()
                    .filter(|s| s.peer == i && !s.offered && s.id < rma_id)
                    .take(available)
                {
                    send.offered = true;
                    self.offers.push_back(Offer {
                        peer: i,
                        id: send.id,
                        tag: send.tag,
                        tagged: send.tagged,
                        len: send.buffer.len,
                        claim: None,
                        eager_slot: None,
                    });
                    active = true;
                }
            }
        }
        if self.drain_matches()? {
            active = true;
        }
        Ok(active)
    }

    pub(super) fn connect(&mut self) -> io::Result<()> {
        let has_pending_peers = self
            .peers
            .iter()
            .any(|p| !p.connected && !p.removed && p.address != self.address);
        if has_pending_peers {
            let mine_node_id = self.mine_node_id;
            for index in 0..self.peers.len() {
                let addr = self.peers[index].address;
                if addr == self.address || self.peers[index].connected || self.peers[index].removed
                {
                    continue;
                }
                if let Some(started) = self.peers[index].started {
                    if started.elapsed() > CONNECT_TIMEOUT {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                    continue;
                }
                if self.address < addr {
                    if addr.handle()?.node_id == mine_node_id {
                        #[cfg(target_os = "linux")]
                        let socket = UnixStream::connect_addr(&SocketAddr::from_abstract_name(
                            addr.abstract_name(),
                        )?)?;
                        #[cfg(not(target_os = "linux"))]
                        let socket = UnixStream::connect(local_socket_path(addr))?;
                        self.session(Transport::Unix(check_local(socket)?), Some(index))?;
                    } else {
                        let send = self.context.create_cq().map_err(sdk)?;
                        let recv = self.context.create_cq().map_err(sdk)?;
                        let request = self
                            .pd
                            .begin_connect(&addr.handle()?, &send, &recv)
                            .map_err(sdk)?;
                        self.connecting.push(Connection {
                            peer: Some(index),
                            send,
                            recv,
                            request,
                        });
                    }
                }
                self.peers[index].started = Some(Instant::now());
            }

            let expected = self
                .peers
                .iter()
                .filter(|p| {
                    !p.connected
                        && !p.removed
                        && p.address < self.address
                        && p.address.handle().is_ok_and(|h| h.node_id != mine_node_id)
                })
                .count();
            let accepting = self.connecting.iter().filter(|c| c.peer.is_none()).count();
            let identifying = self
                .sessions
                .iter()
                .flatten()
                .filter(|s| s.expected.is_none() && s.peer.is_none() && s.link.usb_node().is_some())
                .count();
            for _ in accepting + identifying..expected {
                let send = self.context.create_cq().map_err(sdk)?;
                let recv = self.context.create_cq().map_err(sdk)?;
                let request = self.sdk_listener.begin_accept(&send, &recv).map_err(sdk)?;
                self.connecting.push(Connection {
                    peer: None,
                    send,
                    recv,
                    request,
                });
            }
        }
        let mut i = 0;
        while i < self.connecting.len() {
            if let Some(pair) = self.connecting[i].request.poll().map_err(sdk)? {
                let pending = self.connecting.swap_remove(i);
                let usb = Usb::new(&self.pd, pair, pending.send, pending.recv)?;
                self.session(Transport::Usb(Box::new(usb)), pending.peer)?;
            } else {
                i += 1;
            }
        }
        if self.sessions.len() < PEERS {
            let expect_local = self.peers.iter().any(|p| {
                !p.connected
                    && !p.removed
                    && p.address < self.address
                    && p.address
                        .handle()
                        .is_ok_and(|h| h.node_id == self.mine_node_id)
            });
            if expect_local || self.last_local_accept.elapsed() >= Duration::from_micros(500) {
                self.last_local_accept = Instant::now();
                match self.local_listener.accept() {
                    Ok((socket, _)) => self.session(Transport::Unix(check_local(socket)?), None)?,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    pub(super) fn session(
        &mut self,
        transport: Transport,
        expected: Option<usize>,
    ) -> io::Result<()> {
        if self.sessions.len() == PEERS {
            return Err(invalid());
        }
        self.sessions.push(Some(Session {
            link: Link::new(transport),
            expected,
            peer: None,
            started: Instant::now(),
            hello_sent: false,
        }));
        Ok(())
    }

    pub(super) fn verify_hello(
        &self,
        session: &Session,
        h: Header,
        body: &[u8],
    ) -> io::Result<Option<(usize, u64)>> {
        if h.kind != Kind::Hello
            || h.id != 0
            || h.value != 0
            || h.tagged
            || body.len() != HELLO_BYTES
        {
            return Err(invalid());
        }
        let address = Address::parse(body[..ADDRESS_BYTES].try_into().map_err(|_| invalid())?)?;
        let peer_rkey = u64::from_le_bytes(body[ADDRESS_BYTES..HELLO_BYTES].try_into().unwrap());
        let handle = address.handle()?;
        let mine = self.address.handle()?;
        if handle.epoch != mine.epoch
            || match session.link.usb_node() {
                Some(node) => node != handle.node_id || node == mine.node_id,
                None => handle.node_id != mine.node_id,
            }
        {
            return Err(invalid());
        }
        let Some(peer) = self
            .peers
            .iter()
            .position(|p| p.address == address && !p.removed)
        else {
            return Ok(None);
        };
        if self.peers[peer].connected
            || match session.expected {
                Some(expected) => expected != peer || self.address >= address,
                None => address >= self.address,
            }
        {
            return Err(invalid());
        }
        Ok(Some((peer, peer_rkey)))
    }
}
