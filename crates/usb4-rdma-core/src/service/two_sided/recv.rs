use super::super::{ERR_OP_SEND, Job, PIPE_WINDOWS, PipeRecvState, PipeRecvWin, ServiceState};
use crate::ipc::{
    BUSY, FLAG_IPC_INLINE_READY, FLAG_IPC_RECV_IMM, READY, STATUS_CONNECTION_CLOSED,
    STATUS_LOCAL_LEN_ERR, STATUS_OK, WINDOW,
};
use crate::{
    Result,
    protocol::{CHUNK, Kind},
    rdma::AccessFlags,
};
use std::time::Instant;

impl ServiceState {
    pub(in crate::service) fn advance_recv(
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
                        windows: [PipeRecvWin::default(); PIPE_WINDOWS],
                    };
                    for w_idx in 0..PIPE_WINDOWS {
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
