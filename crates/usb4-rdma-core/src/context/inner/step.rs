use super::*;

impl ContextInner {
    pub(super) fn step_op(
        &mut self,
        op: &mut PendingOp,
        now: Instant,
    ) -> Result<Option<WorkCompletion>> {
        match op.kind {
            OpKind::Send { tag, seq } => {
                if let Some(slot) = op.slot {
                    match self.client.state(slot)? {
                        COMPLETE | FAILED => {
                            let d = self.client.finish(slot)?;
                            op.slot = None;
                            if d.status != STATUS_OK {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::from_ipc_status(d.status),
                                    opcode: WcOpcode::Send,
                                    byte_len: 0,
                                    tag_or_imm: tag,
                                    has_imm: false,
                                    qp_id: op.qp_id,
                                }));
                            }
                            if matches!(op.target, LocalTarget::SharedMr { .. })
                                && d.length == 0
                                && d.offset == op.total_len as u64
                            {
                                op.cursor = op.total_len;
                            } else {
                                op.cursor += op.current_window;
                            }
                            op.started = now;
                            if op.cursor == op.total_len {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::Success,
                                    opcode: WcOpcode::Send,
                                    byte_len: op.total_len as u64,
                                    tag_or_imm: tag,
                                    has_imm: false,
                                    qp_id: op.qp_id,
                                }));
                            }
                        }
                        _ => return Ok(None),
                    }
                }
                let win = (op.total_len - op.cursor).min(WINDOW);
                let (local_mr_id, local_offset, inline): (u64, u64, &[u8]) = match op.target {
                    LocalTarget::SharedMr { mr_id, base_offset } => {
                        (mr_id, base_offset + op.cursor as u64, &[])
                    }
                    LocalTarget::RawPtr { addr } => {
                        let slice = if win == 0 {
                            &[]
                        } else {
                            // SAFETY: caller's `BorrowedMr` remains readable until send completion.
                            unsafe {
                                std::slice::from_raw_parts((addr as *const u8).add(op.cursor), win)
                            }
                        };
                        (0, 0, slice)
                    }
                };
                let d = Descriptor {
                    op: OP_SEND,
                    peer: op.peer,
                    connection: op.connection,
                    request: op.wire_request,
                    listener: if op.cursor == 0 { seq } else { 0 },
                    offset: op.cursor as u64,
                    total: op.total_len as u64,
                    tag_or_imm: tag,
                    local_mr_id,
                    local_offset,
                    length: win as u32,
                    flags: if local_mr_id != 0 && op.cursor == 0 && op.total_len > WINDOW {
                        FLAG_IPC_SEND_REGISTERED
                    } else {
                        0
                    },
                    ..Default::default()
                };
                if let Some(slot) = self.client.post(d, inline)? {
                    op.slot = Some(slot);
                    op.current_window = win;
                    op.started = now;
                }
                Ok(None)
            }
            OpKind::Recv {
                tag,
                standing,
                mr_id,
                mr_offset,
            } => {
                if let Some(slot) = op.slot {
                    match self.client.state(slot)? {
                        READY => {
                            let (payload, _) = self.client.ready_payload(slot)?;
                            let n = payload.len();
                            if op.cursor.checked_add(n).is_none_or(|e| e > op.total_len) {
                                return Err(Error::Protocol("recv overflow"));
                            }
                            if n > 0 {
                                match op.target {
                                    LocalTarget::RawPtr { addr } => {
                                        // SAFETY: the application-owned target is writable until
                                        // completion and disjoint from the private IPC arena.
                                        unsafe {
                                            std::ptr::copy_nonoverlapping(
                                                payload.as_ptr(),
                                                (addr as *mut u8).add(op.cursor),
                                                n,
                                            );
                                        }
                                    }
                                    LocalTarget::SharedMr { .. } => {
                                        unreachable!("recv target stores raw mapping address");
                                    }
                                }
                            }
                            op.cursor += n;
                            op.started = now;
                            self.client.consume(slot)?;
                            return Ok(None);
                        }
                        state @ (COMPLETE | FAILED) => {
                            let dst_addr = if mr_id == 0 {
                                match op.target {
                                    LocalTarget::RawPtr { addr } => Some(addr),
                                    LocalTarget::SharedMr { .. } => None,
                                }
                            } else {
                                None
                            };
                            let d = self.client.finish_with_inline(
                                slot,
                                state,
                                dst_addr,
                                None,
                                &mut op.cursor,
                                op.total_len,
                            )?;
                            op.slot = None;
                            if d.status != STATUS_OK {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::from_ipc_status(d.status),
                                    opcode: WcOpcode::Recv,
                                    byte_len: 0,
                                    tag_or_imm: tag,
                                    has_imm: false,
                                    qp_id: op.qp_id,
                                }));
                            }
                            if d.flags & FLAG_IPC_RECV_IMM != 0 {
                                return Ok(Some(WorkCompletion {
                                    wr_id: op.wr_id,
                                    status: WcStatus::Success,
                                    opcode: WcOpcode::RecvRdmaWithImm,
                                    byte_len: d.total,
                                    tag_or_imm: d.tag_or_imm,
                                    has_imm: true,
                                    qp_id: op.qp_id,
                                }));
                            }
                            return Ok(Some(WorkCompletion {
                                wr_id: op.wr_id,
                                status: WcStatus::Success,
                                opcode: WcOpcode::Recv,
                                byte_len: d.total,
                                tag_or_imm: d.tag_or_imm,
                                has_imm: false,
                                qp_id: op.qp_id,
                            }));
                        }
                        _ => return Ok(None),
                    }
                }
                let inline_flag = if mr_id == 0 && matches!(op.target, LocalTarget::RawPtr { .. }) {
                    FLAG_IPC_INLINE_READY
                } else {
                    0
                };
                let d = Descriptor {
                    op: OP_RECV,
                    peer: op.peer,
                    connection: op.connection,
                    request: op.id,
                    total: op.total_len as u64,
                    tag_or_imm: tag,
                    local_mr_id: mr_id,
                    local_offset: mr_offset,
                    flags: if standing { FLAG_IPC_RECV_STANDING } else { 0 } | inline_flag,
                    ..Default::default()
                };
                if let Some(slot) = self.client.post(d, &[])? {
                    op.slot = Some(slot);
                    op.started = now;
                }
                Ok(None)
            }
            OpKind::RdmaWrite {
                rkey,
                remote_offset,
                imm,
            } => {
                let mut i = 0;
                while i < op.in_flight.len() {
                    let (slot, _off, win) = op.in_flight.get(i);
                    if matches!(self.client.state(slot)?, COMPLETE | FAILED) {
                        let d = self.client.finish(slot)?;
                        op.in_flight.remove(i);
                        op.started = now;
                        if d.status != STATUS_OK {
                            op.err_status.get_or_insert(d.status);
                        } else {
                            op.completed += win;
                        }
                    } else {
                        i += 1;
                    }
                }
                if op.in_flight.is_empty() {
                    if let Some(status) = op.err_status {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::from_ipc_status(status),
                            opcode: WcOpcode::RdmaWrite,
                            byte_len: 0,
                            tag_or_imm: imm.unwrap_or(0),
                            has_imm: imm.is_some(),
                            qp_id: op.qp_id,
                        }));
                    }
                    if op.completed == op.total_len
                        && (op.total_len > 0 || op.posted_zero)
                        && (imm.is_none() || op.posted_zero)
                    {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::Success,
                            opcode: WcOpcode::RdmaWrite,
                            byte_len: op.total_len as u64,
                            tag_or_imm: imm.unwrap_or(0),
                            has_imm: imm.is_some(),
                            qp_id: op.qp_id,
                        }));
                    }
                }
                if op.err_status.is_some() {
                    return Ok(None);
                }
                let max_inflight = if op.total_len > WINDOW {
                    PIPELINE_WINDOWS
                } else {
                    1
                };
                while op.in_flight.len() < max_inflight {
                    let post_imm_fence = imm.is_some()
                        && op.total_len > WINDOW
                        && op.cursor == op.total_len
                        && op.in_flight.is_empty()
                        && !op.posted_zero;
                    let post_zero = op.total_len == 0 && !op.posted_zero;
                    if op.cursor >= op.total_len && !post_imm_fence && !post_zero {
                        break;
                    }
                    let win = if post_imm_fence || post_zero {
                        0
                    } else {
                        (op.total_len - op.cursor).min(WINDOW)
                    };
                    let attach_imm =
                        imm.is_some() && (post_imm_fence || post_zero || op.total_len <= WINDOW);
                    let wire_req = self.alloc_wire_request();
                    let (local_mr_id, local_offset, inline): (u64, u64, &[u8]) = if win == 0 {
                        match op.target {
                            LocalTarget::SharedMr { mr_id, .. } => (mr_id, 0, &[]),
                            LocalTarget::RawPtr { .. } => (0, 0, &[]),
                        }
                    } else {
                        match op.target {
                            LocalTarget::SharedMr { mr_id, base_offset } => {
                                (mr_id, base_offset + op.cursor as u64, &[])
                            }
                            LocalTarget::RawPtr { addr } => {
                                // SAFETY: caller's `BorrowedMr` remains valid and readable until completion.
                                let slice = unsafe {
                                    std::slice::from_raw_parts(
                                        (addr as *const u8).add(op.cursor),
                                        win,
                                    )
                                };
                                (0, 0, slice)
                            }
                        }
                    };
                    let rem_off = remote_offset
                        .checked_add(op.cursor as u64)
                        .ok_or(Error::InvalidArg("remote offset overflow"))?;
                    let d = Descriptor {
                        op: OP_RDMA_WRITE,
                        peer: op.peer,
                        connection: op.connection,
                        request: wire_req,
                        listener: op.total_len as u64,
                        offset: 0,
                        total: win as u64,
                        rkey,
                        remote_offset: rem_off,
                        local_mr_id,
                        local_offset,
                        length: win as u32,
                        tag_or_imm: if attach_imm { imm.unwrap_or(0) } else { 0 },
                        flags: if attach_imm { FLAG_IPC_WITH_IMM } else { 0 },
                        ..Default::default()
                    };
                    if let Some(slot) = self.client.post(d, inline)? {
                        op.in_flight.push((slot, op.cursor, win));
                        op.cursor += win;
                        if attach_imm || post_zero {
                            op.posted_zero = true;
                        }
                        op.started = now;
                    } else {
                        break;
                    }
                }
                Ok(None)
            }
            OpKind::RdmaRead {
                rkey,
                remote_offset,
            } => {
                let mut i = 0;
                while i < op.in_flight.len() {
                    let (slot, off, win) = op.in_flight.get(i);
                    match self.client.state(slot)? {
                        READY => {
                            let (payload, _) = self.client.ready_payload(slot)?;
                            if payload.len() != win {
                                return Err(Error::Protocol("RDMA read payload length mismatch"));
                            }
                            if win > 0
                                && let LocalTarget::RawPtr { addr } = op.target
                            {
                                // SAFETY: borrowed destination range stays valid and writable until completion.
                                unsafe {
                                    std::ptr::copy_nonoverlapping(
                                        payload.as_ptr(),
                                        (addr as *mut u8).add(off),
                                        win,
                                    );
                                }
                            }
                            op.started = now;
                            self.client.consume(slot)?;
                            i += 1;
                        }
                        state @ (COMPLETE | FAILED) => {
                            let dst_addr = match op.target {
                                LocalTarget::RawPtr { addr } => Some(addr),
                                LocalTarget::SharedMr { .. } => None,
                            };
                            let mut cur = off;
                            let d = match self.client.finish_with_inline(
                                slot,
                                state,
                                dst_addr,
                                Some(win),
                                &mut cur,
                                off + win,
                            ) {
                                Ok(d) => d,
                                Err(e) => {
                                    op.in_flight.remove(i);
                                    return Err(e);
                                }
                            };
                            op.in_flight.remove(i);
                            op.started = now;
                            if d.status != STATUS_OK {
                                op.err_status.get_or_insert(d.status);
                            } else {
                                op.completed += win;
                            }
                        }
                        _ => i += 1,
                    }
                }
                if op.in_flight.is_empty() {
                    if let Some(status) = op.err_status {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::from_ipc_status(status),
                            opcode: WcOpcode::RdmaRead,
                            byte_len: 0,
                            tag_or_imm: 0,
                            has_imm: false,
                            qp_id: op.qp_id,
                        }));
                    }
                    if op.completed == op.total_len && (op.total_len > 0 || op.posted_zero) {
                        return Ok(Some(WorkCompletion {
                            wr_id: op.wr_id,
                            status: WcStatus::Success,
                            opcode: WcOpcode::RdmaRead,
                            byte_len: op.total_len as u64,
                            tag_or_imm: 0,
                            has_imm: false,
                            qp_id: op.qp_id,
                        }));
                    }
                }
                if op.err_status.is_some() {
                    return Ok(None);
                }
                let max_inflight = if op.total_len > WINDOW {
                    PIPELINE_WINDOWS
                } else {
                    1
                };
                while op.in_flight.len() < max_inflight
                    && (op.cursor < op.total_len || (op.total_len == 0 && !op.posted_zero))
                {
                    let win = (op.total_len - op.cursor).min(WINDOW);
                    let wire_req = self.alloc_wire_request();
                    let (local_mr_id, local_offset) = match op.target {
                        LocalTarget::SharedMr { mr_id, base_offset } => {
                            (mr_id, base_offset + op.cursor as u64)
                        }
                        LocalTarget::RawPtr { .. } => (0, 0),
                    };
                    let rem_off = remote_offset
                        .checked_add(op.cursor as u64)
                        .ok_or(Error::InvalidArg("remote offset overflow"))?;
                    let d = Descriptor {
                        op: OP_RDMA_READ,
                        peer: op.peer,
                        connection: op.connection,
                        request: wire_req,
                        offset: 0,
                        total: win as u64,
                        rkey,
                        remote_offset: rem_off,
                        local_mr_id,
                        local_offset,
                        length: win as u32,
                        flags: if local_mr_id == 0 {
                            FLAG_IPC_INLINE_READY
                        } else {
                            0
                        },
                        ..Default::default()
                    };
                    if let Some(slot) = self.client.post(d, &[])? {
                        op.in_flight.push((slot, op.cursor, win));
                        op.cursor += win;
                        op.posted_zero = true;
                        op.started = now;
                    } else {
                        break;
                    }
                }
                Ok(None)
            }
        }
    }
}
