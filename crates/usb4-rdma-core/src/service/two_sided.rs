use super::{ERR_OP_SEND, Job, PipeRecvState, PipeRecvWin, PipeSendState, ServiceState};
use crate::Fabric;
use crate::ipc::{
    BUSY, FLAG_IPC_INLINE_READY, FLAG_IPC_RECV_IMM, FLAG_IPC_SEND_REGISTERED, READY,
    STATUS_CONNECTION_CLOSED, STATUS_LOCAL_LEN_ERR, STATUS_OK, WINDOW,
};
use crate::{
    Error, Result,
    protocol::{CHUNK, EAGER_INLINE_MAX, FLAG_EAGER, Kind},
    rdma::AccessFlags,
};
use std::time::Instant;

impl ServiceState {
    pub(super) fn advance_send(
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
        if let Some(err_status) = self.take_op_error(d.peer, d.connection, d.request, ERR_OP_SEND) {
            self.complete(ci, si, d, err_status)?;
            return Ok(true);
        }
        let registered =
            d.local_mr_id != 0 && d.offset == 0 && d.flags & FLAG_IPC_SEND_REGISTERED != 0;
        let send_len = if registered {
            usize::try_from(d.total).map_err(|_| Error::Exhausted)?
        } else {
            d.length as usize
        };
        if j.phase == 0 {
            if d.offset == 0 {
                let expected_seq = self
                    .connections
                    .get(&(d.peer, d.connection))
                    .unwrap()
                    .next_send;
                if d.listener != 0 && d.listener != expected_seq {
                    return Ok(false);
                }
                let has_queued_rts = self.outgoing.iter().any(|o| {
                    o.kind == Kind::Rts && o.destination == d.peer && o.connection == d.connection
                });
                if send_len <= EAGER_INLINE_MAX {
                    if has_queued_rts {
                        return Ok(false);
                    }
                    let mut h = self.header(Kind::Rts, d);
                    h.flags |= FLAG_EAGER;
                    h.remote_offset = d.listener;
                    h.aux = WINDOW as u64;
                    h.total = send_len as u64;
                    h.length = send_len as u32;
                    let sent = if d.local_mr_id != 0 {
                        let mrs = &self.mrs;
                        let mut fill =
                            |out: &mut [u8]| mrs.read_local(ci, d.local_mr_id, d.local_offset, out);
                        match fabric.try_send_direct_at(h, send_len, now, &mut fill) {
                            Ok(b) => b,
                            Err(
                                Error::AccessViolation | Error::UnsupportedAccess | Error::Stale,
                            ) => {
                                if d.listener != 0
                                    && let Some(conn) =
                                        self.connections.get_mut(&(d.peer, d.connection))
                                {
                                    conn.next_send += 1;
                                }
                                self.complete(ci, si, d, STATUS_LOCAL_LEN_ERR)?;
                                return Ok(true);
                            }
                            Err(error) => return Err(error),
                        }
                    } else {
                        let ipc = &self.clients[ci].as_ref().unwrap().ipc;
                        let mut fill = |out: &mut [u8]| ipc.read_range(si, 0, out);
                        fabric.try_send_direct_at(h, send_len, now, &mut fill)?
                    };
                    if !sent {
                        return Ok(false);
                    }
                    if d.listener != 0 {
                        self.connections
                            .get_mut(&(d.peer, d.connection))
                            .unwrap()
                            .next_send += 1;
                    }
                    j.phase = 3;
                    j.limit = send_len;
                    j.cursor = 0;
                    j.started = now;
                    self.send_index
                        .insert((d.peer, d.connection, d.request, d.offset), (ci, si));
                    self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
                    return Ok(true);
                }
                if d.listener != 0 {
                    self.connections
                        .get_mut(&(d.peer, d.connection))
                        .unwrap()
                        .next_send += 1;
                }
                if d.local_mr_id != 0 && !j.mr_pinned {
                    if self
                        .mrs
                        .begin_local_transfer(
                            ci,
                            d.local_mr_id,
                            d.local_offset,
                            if registered { d.total } else { d.length as u64 },
                            AccessFlags::LOCAL_READ,
                        )
                        .is_err()
                    {
                        self.complete(ci, si, d, STATUS_LOCAL_LEN_ERR)?;
                        return Ok(true);
                    }
                    j.mr_pinned = true;
                    if registered && send_len > WINDOW {
                        self.pipe_sends.insert((ci, si), PipeSendState::new());
                    }
                }
                let mut h = self.header(Kind::Rts, d);
                h.remote_offset = d.listener;
                h.aux = if d.flags == CHUNK as u32 {
                    CHUNK as u64
                } else {
                    WINDOW as u64
                };
                if has_queued_rts || !fabric.try_send_direct_at(h, 0, now, &mut |_| Ok(()))? {
                    Self::push(&mut self.outgoing, h)?;
                }
            }
            j.phase = 1;
            progressed = true;
        } else if j.phase == 1 && self.pipe_sends.contains_key(&(ci, si)) {
            return self.advance_pipe_send(fabric, ci, si, j, send_len, now);
        } else if j.phase == 1 {
            let key = (d.peer, d.connection, d.request, d.offset + j.cursor as u64);
            if let Some(grant) = self.grants.remove(&key) {
                let remaining = send_len - j.cursor;
                if grant.aux > remaining.min(WINDOW) as u64 || (grant.aux == 0 && remaining != 0) {
                    return Err(Error::Protocol("grant window"));
                }
                j.limit = grant.aux as usize;
                j.progress = 0;
                j.phase = 2;
                progressed = true;
            } else {
                return Ok(false);
            }
        }
        if j.phase == 2 {
            for _ in 0..16 {
                let n = (j.limit - j.progress).min(CHUNK);
                let mut h = self.header(Kind::Data, d);
                h.offset += (j.cursor + j.progress) as u64;
                let sent = if d.local_mr_id != 0 {
                    let read_off = d.local_offset + (j.cursor + j.progress) as u64;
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
                        Err(err) => return Err(err),
                    }
                } else {
                    let ipc = &self.clients[ci].as_ref().unwrap().ipc;
                    let off = j.cursor + j.progress;
                    let mut fill = |out: &mut [u8]| ipc.read_range(si, off, out);
                    fabric.try_send_direct_at(h, n, now, &mut fill)?
                };
                if !sent {
                    break;
                }
                j.progress += n;
                j.started = now;
                progressed = true;
                if j.progress == j.limit {
                    j.phase = 3;
                    self.send_index.insert(
                        (d.peer, d.connection, d.request, d.offset + j.cursor as u64),
                        (ci, si),
                    );
                    break;
                }
                if j.limit == 0 {
                    break;
                }
            }
        } else if j.phase == 3 {
            let key = (d.peer, d.connection, d.request, d.offset + j.cursor as u64);
            if let Some(ack) = self.acks.remove(&key) {
                if ack.aux != j.limit as u64 {
                    return Err(Error::Protocol("ACK size"));
                }
                j.cursor += j.limit;
                if j.cursor == send_len {
                    let mut reply = d;
                    if registered {
                        reply.offset = d.total;
                        reply.length = 0;
                    }
                    self.complete(ci, si, reply, STATUS_OK)?;
                    return Ok(true);
                }
                j.phase = 1;
                j.started = now;
                progressed = true;
            } else {
                return Ok(false);
            }
        }
        if progressed {
            self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
        }
        Ok(progressed)
    }

    fn advance_pipe_send(
        &mut self,
        fabric: &mut Fabric,
        ci: usize,
        si: usize,
        mut j: Job,
        send_len: usize,
        now: Instant,
    ) -> Result<bool> {
        let d = j.d;
        let mut progressed = false;
        {
            let ps = self.pipe_sends.get_mut(&(ci, si)).unwrap();
            for w in &mut ps.windows {
                if w.active
                    && let Some(ack) =
                        self.acks
                            .remove(&(d.peer, d.connection, d.request, w.offset as u64))
                {
                    if ack.aux != w.len as u64 {
                        return Err(Error::Protocol("ACK size"));
                    }
                    w.active = false;
                    ps.completed_bytes += w.len;
                    progressed = true;
                }
            }
            while ps.next_grant_off < send_len {
                let Some(w_idx) = ps.windows.iter().position(|w| !w.active) else {
                    break;
                };
                let key = (d.peer, d.connection, d.request, ps.next_grant_off as u64);
                let Some(grant) = self.grants.remove(&key) else {
                    break;
                };
                let remaining = send_len - ps.next_grant_off;
                if grant.aux > remaining.min(WINDOW) as u64 || grant.aux == 0 {
                    return Err(Error::Protocol("grant window"));
                }
                let win_len = grant.aux as usize;
                ps.windows[w_idx] = super::PipeSendWin {
                    offset: ps.next_grant_off,
                    len: win_len,
                    sent: 0,
                    active: true,
                };
                ps.next_grant_off += win_len;
                progressed = true;
            }
            if ps.completed_bytes == send_len {
                self.pipe_sends.remove(&(ci, si));
                let mut reply = d;
                reply.offset = d.total;
                reply.length = 0;
                self.complete(ci, si, reply, STATUS_OK)?;
                return Ok(true);
            }
        }
        let header_base = self.header(Kind::Data, d);
        let ps = self.pipe_sends.get_mut(&(ci, si)).unwrap();
        let mrs = &self.mrs;
        for _ in 0..16 {
            let next_chunk = ps
                .windows
                .iter()
                .enumerate()
                .filter(|(_, w)| w.active && w.sent < w.len)
                .min_by_key(|(_, w)| w.offset + w.sent)
                .map(|(idx, w)| (idx, w.offset + w.sent, (w.len - w.sent).min(CHUNK)));
            let Some((w_idx, data_off, n)) = next_chunk else {
                break;
            };
            let mut h = header_base;
            h.offset = data_off as u64;
            let read_off = d.local_offset + data_off as u64;
            let mut fill = |out: &mut [u8]| mrs.read_local(ci, d.local_mr_id, read_off, out);
            let sent = match mrs.tx_buffer_local(ci, d.local_mr_id, read_off, n)? {
                Some(buf) => fabric.try_send_zero_copy_at(h, buf, now, &mut fill)?,
                None => fabric.try_send_direct_at(h, n, now, &mut fill)?,
            };
            if !sent {
                break;
            }
            ps.windows[w_idx].sent += n;
            j.started = now;
            progressed = true;
        }
        if progressed {
            self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
        }
        Ok(progressed)
    }

    pub(super) fn advance_recv(
        &mut self,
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
        if j.phase == 0 {
            // Check for a pending RDMA_WRITE_WITH_IMM immediate notification first.
            if !self.imm_notices.is_empty()
                && let Some(pos) = self
                    .imm_notices
                    .iter()
                    .position(|n| n.peer == d.peer && n.connection == d.connection)
            {
                let notice = self.imm_notices.remove(pos).unwrap();
                let mut reply = j.d;
                reply.total = notice.byte_len;
                reply.length = 0;
                reply.tag_or_imm = notice.imm_data;
                reply.flags = FLAG_IPC_RECV_IMM;
                self.complete(ci, si, reply, STATUS_OK)?;
                return Ok(true);
            }
            if !self.rts.is_empty()
                && let Some((i, _)) = self
                    .rts
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| {
                        r.header.source == d.peer
                            && r.header.connection == d.connection
                            && r.header.tag_or_imm == d.tag_or_imm
                    })
                    .min_by_key(|&(idx, r)| (r.header.remote_offset, idx))
            {
                let entry = self.rts.remove(i).unwrap();
                let h = entry.header;
                if h.total > d.total
                    || self
                        .recv_index
                        .contains_key(&(d.peer, d.connection, h.request))
                    || (d.local_mr_id != 0
                        && self
                            .mrs
                            .begin_local_transfer(
                                ci,
                                d.local_mr_id,
                                d.local_offset,
                                h.total,
                                AccessFlags::LOCAL_WRITE,
                            )
                            .is_err())
                {
                    self.release_eager(entry.eager_data);
                    self.send_op_error(
                        d.peer,
                        d.connection,
                        h.request,
                        ERR_OP_SEND,
                        STATUS_LOCAL_LEN_ERR,
                    )?;
                    self.complete(ci, si, d, STATUS_LOCAL_LEN_ERR)?;
                    return Ok(true);
                }
                if let Some(buf) = entry.eager_data {
                    j.mr_pinned = d.local_mr_id != 0;
                    j.limit = WINDOW;
                    j.d.total = h.total;
                    j.d.request = h.request;
                    j.d.offset = 0;
                    j.d.length = buf.len() as u32;
                    j.started = now;
                    if d.local_mr_id != 0 {
                        let wres = self
                            .mrs
                            .write_local(ci, d.local_mr_id, d.local_offset, &buf);
                        self.release_eager(Some(buf));
                        wres?;
                        let mut ack = self.header(Kind::Ack, j.d);
                        ack.aux = j.d.total;
                        Self::push(&mut self.outgoing, ack)?;
                        j.d.offset = j.d.total;
                        self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
                        self.complete(ci, si, j.d, STATUS_OK)?;
                        return Ok(true);
                    }
                    if (d.flags & FLAG_IPC_INLINE_READY) != 0 {
                        let wres = self.clients[ci]
                            .as_mut()
                            .unwrap()
                            .ipc
                            .write_range(si, 0, &buf);
                        self.release_eager(Some(buf));
                        wres?;
                        let mut ack = self.header(Kind::Ack, j.d);
                        ack.aux = j.d.total;
                        Self::push(&mut self.outgoing, ack)?;
                        j.d.offset = j.d.total;
                        self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
                        self.complete(ci, si, j.d, STATUS_OK)?;
                        return Ok(true);
                    }
                    let pres = self.clients[ci]
                        .as_mut()
                        .unwrap()
                        .ipc
                        .publish(si, j.d, &buf, READY);
                    self.release_eager(Some(buf));
                    pres?;
                    j.phase = 2;
                    self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
                    return Ok(true);
                }
                let recv_cap = if (d.flags & !FLAG_IPC_INLINE_READY) == CHUNK as u32 {
                    CHUNK
                } else {
                    WINDOW
                };
                let ceiling = (h.aux as usize).clamp(CHUNK, WINDOW).min(recv_cap);
                j.mr_pinned = d.local_mr_id != 0;
                j.limit = ceiling;
                j.d.total = h.total;
                j.d.request = h.request;
                j.d.offset = 0;
                j.d.length = 0;
                j.started = now;
                self.recv_index
                    .insert((d.peer, d.connection, h.request), (ci, si));
                if d.local_mr_id != 0 && h.total > WINDOW as u64 && ceiling == WINDOW {
                    let total = h.total as usize;
                    let mut ps = PipeRecvState {
                        total,
                        granted_until: 0,
                        completed_bytes: 0,
                        windows: [PipeRecvWin::default(); super::PIPE_WINDOWS],
                    };
                    for w_idx in 0..super::PIPE_WINDOWS {
                        if ps.granted_until >= total {
                            break;
                        }
                        let off = ps.granted_until;
                        let len = WINDOW.min(total - off);
                        ps.windows[w_idx] = PipeRecvWin {
                            offset: off,
                            len,
                            received: 0,
                            bitmap: 0,
                            active: true,
                        };
                        ps.granted_until += len;
                        let mut grant = self.header(Kind::Grant, j.d);
                        grant.offset = off as u64;
                        grant.aux = len as u64;
                        Self::push(&mut self.outgoing, grant)?;
                    }
                    self.pipe_recvs.insert((ci, si), ps);
                    j.phase = 3;
                } else {
                    j.phase = 1;
                    let mut grant = self.header(Kind::Grant, j.d);
                    grant.aux = (j.limit as u64).min(j.d.total - j.d.offset);
                    Self::push(&mut self.outgoing, grant)?;
                }
            } else {
                return Ok(false);
            }
        } else if j.phase == 2 {
            if d.local_mr_id == 0
                && self.clients[ci]
                    .as_ref()
                    .unwrap()
                    .ipc
                    .consumed(si)?
                    .is_none()
            {
                return Ok(false);
            }
            let mut ack = self.header(Kind::Ack, d);
            ack.aux = d.length as u64;
            Self::push(&mut self.outgoing, ack)?;
            j.d.offset += d.length as u64;
            if j.d.offset == j.d.total {
                self.complete(ci, si, j.d, STATUS_OK)?;
                return Ok(true);
            }
            j.d.length = 0;
            j.phase = 1;
            self.recv_index
                .insert((j.d.peer, j.d.connection, j.d.request), (ci, si));
            if d.local_mr_id == 0 {
                self.clients[ci]
                    .as_mut()
                    .unwrap()
                    .ipc
                    .publish(si, j.d, &[], BUSY)?;
            }
            j.cursor = 0;
            j.received = 0;
            let mut grant = self.header(Kind::Grant, j.d);
            grant.aux = (j.limit as u64).min(j.d.total - j.d.offset);
            Self::push(&mut self.outgoing, grant)?;
        } else {
            return Ok(false);
        }
        self.clients[ci].as_mut().unwrap().set_job(si, Some(j));
        Ok(true)
    }
}
