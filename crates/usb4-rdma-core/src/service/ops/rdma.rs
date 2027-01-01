use super::super::*;
use crate::Fabric;
use crate::{
    Error, Result,
    protocol::{CHUNK, FLAG_WITH_IMM, FrameHeader, Kind},
    rdma::AccessFlags,
};
use std::time::Instant;
use usb4_stream_hal::memory::{DUAL_STRIPE_CHUNK, DUAL_STRIPE_THRESHOLD, StripeSchedule};

impl ServiceState {
    pub(in crate::service) fn advance_read_responders(
        &mut self,
        fabric: &mut Fabric,
        now: Instant,
    ) -> Result<bool> {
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
                for _ in 0..32 {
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
                    let sent = match mrs.tx_buffer_for_responder(
                        resp.target_client,
                        resp.mr_id,
                        read_off,
                        n,
                    )? {
                        Some(buf) => fabric.try_send_zero_copy_at(h, buf, now, &mut fill)?,
                        None => fabric.try_send_direct_at(h, n, now, &mut fill)?,
                    };
                    if !sent {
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

    pub(in crate::service) fn finish_read_responder(&mut self, resp: ReadResponder) {
        self.finish_mr_operation(resp.target_client, resp.mr_id);
    }

    pub(in crate::service) fn finish_mr_operation(&mut self, client: usize, mr_id: u64) {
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

    pub(super) fn record_failed_inbound_write(&mut self, key: (u32, u64, u64)) {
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

    pub(super) fn fail_inbound_rdma_write(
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

    pub(super) fn finish_inbound_rdma_write(
        &mut self,
        client: usize,
        h: FrameHeader,
    ) -> Result<()> {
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

    pub(super) fn advance_rdma_write(
        &mut self,
        fabric: &mut Fabric,
        ci: usize,
        si: usize,
        mut j: Job,
        now: Instant,
    ) -> Result<bool> {
        let d = j.d;
        let mut progressed = false;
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
            // A single client WR >= 1 MiB is striped internally into 64 KiB chunks
            // round-robin across active healthy links, keeping one client WR and one
            // immediate completion. Smaller windows stream 64 KiB chunks as before.
            let stripe = if window >= DUAL_STRIPE_THRESHOLD {
                let healthy_links = fabric.healthy_peer_links(d.peer);
                (healthy_links >= 2).then(|| StripeSchedule::new(window, healthy_links))
            } else {
                None
            };
            let max_chunks = stripe
                .as_ref()
                .map_or(32, |plan| plan.chunk_count().min(32));
            for _ in 0..max_chunks {
                let n = if window == 0 {
                    0
                } else if let Some(plan) = stripe {
                    let idx = j.progress / DUAL_STRIPE_CHUNK;
                    let chunk = plan
                        .chunk_at(idx)
                        .ok_or(Error::Protocol("RDMA write stripe plan"))?;
                    if chunk.offset != j.progress {
                        return Err(Error::Protocol("RDMA write stripe offset"));
                    }
                    chunk.len
                } else {
                    (window - j.progress).min(CHUNK)
                };
                let mut h = FrameHeader::control(Kind::RdmaWrite, self.node, d.peer, self.epoch);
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
                    let res = match mrs.tx_buffer_local(ci, d.local_mr_id, read_off, n) {
                        Ok(Some(buf)) => fabric.try_send_zero_copy_at(h, buf, now, &mut fill),
                        Ok(None) => fabric.try_send_direct_at(h, n, now, &mut fill),
                        Err(e) => Err(e),
                    };
                    match res {
                        Ok(b) => b,
                        Err(Error::AccessViolation | Error::UnsupportedAccess | Error::Stale) => {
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
            if let Some(ack) = self
                .rdma_write_acks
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
        if progressed {
            self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
        }
        Ok(progressed)
    }

    pub(super) fn advance_rdma_read(
        &mut self,
        fabric: &mut Fabric,
        ci: usize,
        si: usize,
        mut j: Job,
        now: Instant,
    ) -> Result<bool> {
        let d = j.d;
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
            let mut req = FrameHeader::control(Kind::RdmaReadReq, self.node, d.peer, self.epoch);
            req.connection = d.connection;
            req.request = d.request;
            req.rkey = d.rkey;
            req.remote_offset = d.remote_offset;
            req.total = d.length as u64;
            req.aux = d.length as u64;
            if !fabric.try_send_direct_at(req, 0, now, &mut |_| Ok(()))? {
                Self::push(&mut self.outgoing, req)?;
            }
            j.phase = 1;
            j.started = now;
            self.read_index
                .insert((d.peer, d.connection, d.request), (ci, si));
            self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
            Ok(true)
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
            Ok(true)
        } else {
            Ok(false)
        }
    }
}
