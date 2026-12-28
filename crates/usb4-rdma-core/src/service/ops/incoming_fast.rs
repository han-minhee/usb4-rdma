use super::super::*;
use crate::{
    Error, Result, protocol::FrameHeader, protocol::Kind, rdma::AccessFlags,
    reassembly::mark_window_bitmap,
};
use std::time::Instant;

impl ServiceState {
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
}
