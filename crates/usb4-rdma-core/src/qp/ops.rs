use super::*;

impl QueuePair {
    pub fn id(&self) -> u64 {
        self.connection
    }

    pub fn peer_node(&self) -> NodeId {
        self.peer
    }

    fn check_mr_context<M: LocalMr>(&self, mr: &M) -> Result<()> {
        let key = mr.context_key();
        if key != 0 && key != Arc::as_ptr(&self.inner) as usize {
            return Err(Error::InvalidArg(
                "memory region belongs to another context",
            ));
        }
        Ok(())
    }

    fn validate_range<M: LocalMr>(mr: &M, range: &Range<usize>, need_write: bool) -> Result<usize> {
        if range.start > range.end || range.end > mr.len() {
            return Err(Error::InvalidArg("MR subrange out of bounds"));
        }
        if need_write && !mr.access().contains(AccessFlags::LOCAL_WRITE) {
            return Err(Error::AccessViolation);
        }
        if !need_write
            && !mr.access().contains(AccessFlags::LOCAL_READ)
            && !mr.access().contains(AccessFlags::LOCAL_WRITE)
        {
            return Err(Error::AccessViolation);
        }
        Ok(range.end - range.start)
    }

    /// Post a two-sided tagged `SEND` from `mr[range]`.
    pub fn post_send<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        tag: u64,
    ) -> Result<()> {
        self.check_mr_context(mr)?;
        let len = Self::validate_range(mr, &range, false)?;
        let target = if mr.daemon_mr_id() != 0 {
            LocalTarget::SharedMr {
                mr_id: mr.daemon_mr_id(),
                base_offset: range.start as u64,
            }
        } else {
            LocalTarget::RawPtr {
                addr: mr.raw_addr() + range.start,
            }
        };
        let mut st = self.inner.lock().map_err(|_| Error::Disconnected)?;
        st.can_enqueue()?;
        let id = st.next_op_id;
        st.next_op_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        let seq = {
            let e = st.qp_send_seq.entry(self.connection).or_insert(0);
            *e += 1;
            *e
        };
        let wire_request = st.alloc_wire_request();
        st.enqueue_op(PendingOp {
            id,
            wr_id,
            cq_id: self.send_cq,
            qp_id: self.connection,
            peer: self.peer,
            connection: self.connection,
            kind: OpKind::Send { tag, seq },
            target,
            total_len: len,
            cursor: 0,
            completed: 0,
            current_window: 0,
            wire_request,
            slot: None,
            in_flight: InFlightSlots::new(),
            posted_zero: false,
            err_status: None,
            started: Instant::now(),
        })
    }

    /// Post a two-sided tagged `RECV` into `mr[range]` (also receives `RDMA_WRITE_WITH_IMM`).
    pub fn post_recv<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        tag: u64,
    ) -> Result<()> {
        self.post_recv_inner(wr_id, mr, range, tag, false)
    }

    /// Post a receive that can wait indefinitely for a match. The transfer remains
    /// bounded after it begins, and a disconnect completes the receive with an error.
    pub fn post_standing_recv<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        tag: u64,
    ) -> Result<()> {
        self.post_recv_inner(wr_id, mr, range, tag, true)
    }

    fn post_recv_inner<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        tag: u64,
        standing: bool,
    ) -> Result<()> {
        self.check_mr_context(mr)?;
        let len = Self::validate_range(mr, &range, true)?;
        let target = LocalTarget::RawPtr {
            addr: mr.raw_addr() + range.start,
        };
        let mut st = self.inner.lock().map_err(|_| Error::Disconnected)?;
        st.can_enqueue()?;
        let id = st.next_op_id;
        st.next_op_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        st.enqueue_op(PendingOp {
            id,
            wr_id,
            cq_id: self.recv_cq,
            qp_id: self.connection,
            peer: self.peer,
            connection: self.connection,
            kind: OpKind::Recv {
                tag,
                standing,
                mr_id: mr.daemon_mr_id(),
                mr_offset: range.start as u64,
            },
            target,
            total_len: len,
            cursor: 0,
            completed: 0,
            current_window: 0,
            wire_request: 0,
            slot: None,
            in_flight: InFlightSlots::new(),
            posted_zero: false,
            err_status: None,
            started: Instant::now(),
        })
    }

    /// Advisory non-blocking readiness probe for a queued incoming `SEND` or `RDMA_WRITE_WITH_IMM`.
    pub fn peek_recv(&self, tag: u64) -> Result<bool> {
        let mut st = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let slot = st
            .client
            .post(
                Descriptor {
                    op: OP_PEEK,
                    peer: self.peer,
                    connection: self.connection,
                    tag_or_imm: tag,
                    ..Default::default()
                },
                &[],
            )?
            .ok_or(Error::Exhausted)?;
        let start = Instant::now();
        let mut last_alive = start;
        while !matches!(st.client.state(slot)?, COMPLETE | FAILED) {
            let now = Instant::now();
            if now.saturating_duration_since(start) > Duration::from_secs(3) {
                st.reap_slots.push(slot);
                return Err(Error::Timeout);
            }
            if now.saturating_duration_since(last_alive) >= Duration::from_millis(10) {
                st.client.alive()?;
                last_alive = now;
            }
            std::thread::yield_now();
        }
        let d = st.client.finish(slot)?;
        if d.status == STATUS_CONNECTION_CLOSED {
            return Err(Error::Disconnected);
        }
        if d.status != STATUS_OK {
            return Err(Error::RemoteError(d.status));
        }
        Ok(d.flags != 0)
    }

    /// Post a one-sided `RDMA_WRITE` from local `mr[range]` into remote `(rkey, remote_offset)`.
    /// Requires zero target-application involvement on the remote node.
    pub fn post_rdma_write<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        rkey: u64,
        remote_offset: u64,
    ) -> Result<()> {
        self.post_rdma_write_internal(wr_id, mr, range, rkey, remote_offset, None)
    }

    /// Post a one-sided `RDMA_WRITE_WITH_IMM` writing `mr[range]` to remote `(rkey, remote_offset)`
    /// and delivering `imm_data` to a posted `RECV` on the remote QP's receive CQ.
    pub fn post_rdma_write_imm<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        rkey: u64,
        remote_offset: u64,
        imm_data: u64,
    ) -> Result<()> {
        self.post_rdma_write_internal(wr_id, mr, range, rkey, remote_offset, Some(imm_data))
    }

    fn post_rdma_write_internal<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        rkey: u64,
        remote_offset: u64,
        imm: Option<u64>,
    ) -> Result<()> {
        self.check_mr_context(mr)?;
        let len = Self::validate_range(mr, &range, false)?;
        if remote_offset.checked_add(len as u64).is_none() {
            return Err(Error::InvalidArg("remote offset overflow"));
        }
        let target = if mr.daemon_mr_id() != 0 {
            LocalTarget::SharedMr {
                mr_id: mr.daemon_mr_id(),
                base_offset: range.start as u64,
            }
        } else {
            LocalTarget::RawPtr {
                addr: mr.raw_addr() + range.start,
            }
        };
        let mut st = self.inner.lock().map_err(|_| Error::Disconnected)?;
        st.can_enqueue()?;
        let id = st.next_op_id;
        st.next_op_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        st.enqueue_op(PendingOp {
            id,
            wr_id,
            cq_id: self.send_cq,
            qp_id: self.connection,
            peer: self.peer,
            connection: self.connection,
            kind: OpKind::RdmaWrite {
                rkey,
                remote_offset,
                imm,
            },
            target,
            total_len: len,
            cursor: 0,
            completed: 0,
            current_window: 0,
            wire_request: 0,
            slot: None,
            in_flight: InFlightSlots::new(),
            posted_zero: false,
            err_status: None,
            started: Instant::now(),
        })
    }

    /// Post a one-sided `RDMA_READ` pulling bytes from remote `(rkey, remote_offset)` into local `mr[range]`.
    /// Requires zero target-application involvement on the remote node.
    pub fn post_rdma_read<M: LocalMr>(
        &self,
        wr_id: u64,
        mr: &M,
        range: Range<usize>,
        rkey: u64,
        remote_offset: u64,
    ) -> Result<()> {
        self.check_mr_context(mr)?;
        let len = Self::validate_range(mr, &range, true)?;
        if remote_offset.checked_add(len as u64).is_none() {
            return Err(Error::InvalidArg("remote offset overflow"));
        }
        let target = if mr.daemon_mr_id() != 0 {
            LocalTarget::SharedMr {
                mr_id: mr.daemon_mr_id(),
                base_offset: range.start as u64,
            }
        } else {
            LocalTarget::RawPtr {
                addr: mr.raw_addr() + range.start,
            }
        };
        let mut st = self.inner.lock().map_err(|_| Error::Disconnected)?;
        st.can_enqueue()?;
        let id = st.next_op_id;
        st.next_op_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        st.enqueue_op(PendingOp {
            id,
            wr_id,
            cq_id: self.send_cq,
            qp_id: self.connection,
            peer: self.peer,
            connection: self.connection,
            kind: OpKind::RdmaRead {
                rkey,
                remote_offset,
            },
            target,
            total_len: len,
            cursor: 0,
            completed: 0,
            current_window: 0,
            wire_request: 0,
            slot: None,
            in_flight: InFlightSlots::new(),
            posted_zero: false,
            err_status: None,
            started: Instant::now(),
        })
    }

    /// Retire any pending operation on this QP matching `wr_id` and queue its IPC slots for reaping.
    #[doc(hidden)]
    pub fn cancel_pending_wr(&self, wr_id: u64) {
        let Ok(mut st) = self.inner.lock() else {
            return;
        };
        let mut i = 0usize;
        while i < st.ops.len() {
            if st.ops[i].qp_id == self.connection && st.ops[i].wr_id == wr_id {
                let mut op = st.ops.swap_remove(i);
                if let Some(slot) = op.slot.take() {
                    st.reap_slots.push(slot);
                }
                for &(slot, _, _) in op.in_flight.iter() {
                    st.reap_slots.push(slot);
                }
                if let Some(q) = st.qp_ordered_ops.get_mut(&self.connection) {
                    if let Some(pos) = q.iter().position(|&(qid, _)| qid == op.id) {
                        q.remove(pos);
                    }
                    if q.is_empty() {
                        st.qp_ordered_ops.remove(&self.connection);
                    }
                }
            } else {
                i += 1;
            }
        }
    }
}
