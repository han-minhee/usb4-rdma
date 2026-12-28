use super::super::*;
use crate::{
    Error, Result,
    protocol::{EAGER_INLINE_MAX, FLAG_EAGER, FLAG_WITH_IMM, FrameHeader, Kind, TRANSPORT_FLAGS},
    reassembly::mark_window_bitmap,
};
use std::time::Instant;

impl ServiceState {
    pub(in crate::service) fn incoming_raw(
        &mut self,
        h: FrameHeader,
        data: &[u8],
        now: Instant,
    ) -> Result<()> {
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
}
