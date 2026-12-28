use super::super::*;
use crate::Fabric;
use crate::{Result, protocol::Kind};
use std::time::Instant;

impl ServiceState {
    pub(in crate::service) fn advance(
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
            OP_RDMA_WRITE => return self.advance_rdma_write(fabric, ci, si, j, now),
            OP_RDMA_READ => return self.advance_rdma_read(fabric, ci, si, j, now),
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
}
