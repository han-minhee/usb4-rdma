use crate::{
    Error, Result,
    protocol::{EAGER_INLINE_MAX, FrameHeader, Kind},
};
use std::collections::VecDeque;

use super::*;

mod advance;
mod incoming;
mod incoming_fast;
mod rdma;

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

    pub(in crate::service) fn control(&mut self, kind: Kind, d: Descriptor) -> Result<()> {
        let h = self.header(kind, d);
        Self::push(&mut self.outgoing, h)
    }

    pub(in crate::service) fn send_op_error(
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

    pub(in crate::service) fn push_rts(
        &mut self,
        header: FrameHeader,
        eager: Option<&[u8]>,
    ) -> Result<()> {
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

    pub(in crate::service) fn handle_connection_close(
        &mut self,
        peer: u32,
        connection: u64,
    ) -> Result<()> {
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

    pub(in crate::service) fn purge_connection(&mut self, peer: u32, connection: u64) {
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
