use super::{ERR_OP_SEND, Job, PipeSendState, PipeSendWin, ServiceState};
use crate::Fabric;
use crate::ipc::{
    FLAG_IPC_SEND_REGISTERED, STATUS_CONNECTION_CLOSED, STATUS_LOCAL_LEN_ERR, STATUS_OK, WINDOW,
};
use crate::{
    Error, Result,
    protocol::{CHUNK, EAGER_INLINE_MAX, FLAG_EAGER, Kind},
    rdma::AccessFlags,
};
use std::time::Instant;

mod recv;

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
                ps.windows[w_idx] = PipeSendWin {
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
}
