use crate::Fabric;
use crate::{
    Error, Result,
    protocol::{
        CHUNK, EAGER_INLINE_MAX, FLAG_EAGER, FLAG_WITH_IMM, FrameHeader, Kind, TRANSPORT_FLAGS,
    },
    rdma::AccessFlags,
    reassembly::mark_window_bitmap,
};
use std::{collections::VecDeque, time::Instant};

use super::*;

pub(super) fn mr_reg_reply(res: Result<(u64, u64)>) -> ControlReply {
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
    pub(super) fn reply_or_drop(&mut self, ci: usize, reply: ControlReply) -> Result<bool> {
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

    pub(super) fn header(&self, kind: Kind, d: Descriptor) -> FrameHeader {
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

    pub(super) fn push<T>(q: &mut VecDeque<T>, item: T) -> Result<()> {
        if q.len() == LIMIT {
            return Err(Error::Exhausted);
        }
        q.push_back(item);
        Ok(())
    }

    pub(super) fn advance_read_responders(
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

    pub(super) fn finish_read_responder(&mut self, resp: ReadResponder) {
        self.finish_mr_operation(resp.target_client, resp.mr_id);
    }

    pub(super) fn finish_mr_operation(&mut self, client: usize, mr_id: u64) {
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

    pub(super) fn control(&mut self, kind: Kind, d: Descriptor) -> Result<()> {
        let h = self.header(kind, d);
        Self::push(&mut self.outgoing, h)
    }

    pub(super) fn send_op_error(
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

    pub(super) fn next_id(&mut self) -> Result<u64> {
        let n = u32::try_from(self.next).map_err(|_| Error::Exhausted)?;
        self.next += 1;
        Ok(((self.node as u64) << 32) | n as u64)
    }

    pub(super) fn complete(
        &mut self,
        ci: usize,
        si: usize,
        d: Descriptor,
        status: i32,
    ) -> Result<()> {
        self.complete_inner(ci, si, d, status, true)
    }

    pub(super) fn complete_unindexed(
        &mut self,
        ci: usize,
        si: usize,
        d: Descriptor,
        status: i32,
    ) -> Result<()> {
        self.complete_inner(ci, si, d, status, false)
    }

    fn complete_inner(
        &mut self,
        ci: usize,
        si: usize,
        mut d: Descriptor,
        status: i32,
        remove_index: bool,
    ) -> Result<()> {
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
            if remove_index {
                if j.d.op == OP_RECV && matches!(j.phase, 1 | 3) {
                    self.recv_index
                        .remove(&(j.d.peer, j.d.connection, j.d.request));
                } else if j.d.op == OP_SEND && j.phase == 3 {
                    self.send_index.remove(&(
                        j.d.peer,
                        j.d.connection,
                        j.d.request,
                        j.d.offset + j.cursor as u64,
                    ));
                } else if j.d.op == OP_RDMA_READ && j.phase == 1 {
                    self.read_index
                        .remove(&(j.d.peer, j.d.connection, j.d.request));
                } else if j.d.op == OP_RDMA_WRITE && j.phase == 1 {
                    self.write_index
                        .remove(&(j.d.peer, j.d.connection, j.d.request));
                }
            }
        }
        d.status = status;
        let c = self.clients[ci].as_mut().unwrap();
        c.ipc
            .publish(si, d, &[], if status == 0 { COMPLETE } else { FAILED })?;
        c.set_job(si, None);
        Ok(())
    }

    pub(super) fn push_rts(&mut self, header: FrameHeader, eager: Option<&[u8]>) -> Result<()> {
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

    pub(super) fn try_direct_imm_notice(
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

    pub(super) fn try_direct_eager_rts(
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

    pub(super) fn incoming_pipe_data(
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
            self.complete_unindexed(ci, si, j.d, STATUS_OK)?;
        }
        Ok(())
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

    pub(super) fn incoming_raw(&mut self, h: FrameHeader, data: &[u8], now: Instant) -> Result<()> {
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
                let key = (h.source, h.connection, h.request, h.offset);
                if let Some((ci, si)) = self.send_index.remove(&key)
                    && let Some(mut j) = self.clients[ci].as_ref().and_then(|c| c.jobs[si])
                    && j.d.op == OP_SEND
                    && j.phase == 3
                    && j.d.peer == h.source
                    && j.d.connection == h.connection
                    && j.d.request == h.request
                    && j.d.offset + j.cursor as u64 == h.offset
                {
                    let registered = j.d.local_mr_id != 0
                        && j.d.offset == 0
                        && j.d.flags & FLAG_IPC_SEND_REGISTERED != 0;
                    let send_len = if registered {
                        usize::try_from(j.d.total).map_err(|_| Error::Exhausted)?
                    } else {
                        j.d.length as usize
                    };
                    if h.aux != j.limit as u64 {
                        return Err(Error::Protocol("ACK size"));
                    }
                    j.cursor += j.limit;
                    if j.cursor == send_len {
                        let mut reply = j.d;
                        if registered {
                            reply.offset = j.d.total;
                            reply.length = 0;
                        }
                        self.complete_unindexed(ci, si, reply, STATUS_OK)?;
                        return Ok(());
                    }
                    j.phase = 1;
                    j.started = now;
                    self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
                    return Ok(());
                }
                if self.acks.len() >= LIMIT {
                    return Err(Error::Exhausted);
                }
                self.acks.insert(key, h);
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
                        self.complete_unindexed(ci, si, j.d, STATUS_OK)?;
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
                        self.complete_unindexed(ci, si, j.d, STATUS_OK)?;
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
                        self.complete_unindexed(ci, si, j.d, STATUS_OK)?;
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

    pub(super) fn handle_connection_close(&mut self, peer: u32, connection: u64) -> Result<()> {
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

    pub(super) fn take_op_error(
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

    pub(super) fn advance(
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
                    // Stream up to 32 chunks per tick directly to the remote MR (1 RTT, no RTS/Grant)
                    // so 4 links can fill 8 chunks each while priority-0 latency ops run first.
                    for _ in 0..32 {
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
                            let res = match mrs.tx_buffer_local(ci, d.local_mr_id, read_off, n) {
                                Ok(Some(buf)) => {
                                    fabric.try_send_zero_copy_at(h, buf, now, &mut fill)
                                }
                                Ok(None) => fabric.try_send_direct_at(h, n, now, &mut fill),
                                Err(e) => Err(e),
                            };
                            match res {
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
                    if !fabric.try_send_direct_at(req, 0, now, &mut |_| Ok(()))? {
                        Self::push(&mut self.outgoing, req)?;
                    }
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

    pub(super) fn purge_connection(&mut self, peer: u32, connection: u64) {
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
        self.send_index
            .retain(|&(p, c, _, _), _| p != peer || c != connection);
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

    pub(super) fn drop_client(&mut self, ci: usize) -> Result<()> {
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
        self.send_index.retain(|_, &mut (c, _)| c != ci);
        self.read_index.retain(|_, &mut (c, _)| c != ci);
        self.write_index.retain(|_, &mut (c, _)| c != ci);
        self.mrs.drop_client(ci);
        self.clients[ci] = None;
        self.active_clients.retain(|&c| c != ci);
        Ok(())
    }
}
