use super::*;

impl ContextInner {
    /// Drive all active operations across every QP/CQ so out-of-order polling never deadlocks.
    pub fn drive_all(&mut self) -> Result<()> {
        if self.failed {
            return Ok(());
        }
        if !self.reap_slots.is_empty() {
            self.reap_abandoned_slots();
        }
        let now = if (self.poll_count & 31) == 0 {
            let t = Instant::now();
            self.last_now = t;
            t
        } else {
            self.last_now
        };
        self.poll_count = self.poll_count.wrapping_add(1);
        if now.saturating_duration_since(self.last_alive) >= Duration::from_millis(20) {
            if self.client.alive().is_err() {
                self.fail_pending();
                return Ok(());
            }
            self.last_alive = now;
        }
        let mut ops = std::mem::take(&mut self.ops);
        let mut finished = std::mem::take(&mut self.finished_ops);
        let mut timed_out_mr_live = false;
        let single_op = ops.len() == 1;
        let result = (|| {
            for op in &mut ops {
                let id = op.id;
                let ordered_kind = if single_op {
                    None
                } else {
                    match op.kind {
                        OpKind::Send { .. } => Some(OrderedKind::Send),
                        OpKind::RdmaWrite { imm: None, .. } => Some(OrderedKind::Write),
                        OpKind::RdmaWrite { imm: Some(_), .. } => Some(OrderedKind::WriteImm),
                        _ => None,
                    }
                };
                if let Some(kind) = ordered_kind
                    && !self.can_step_ordered(op.qp_id, id, kind)
                {
                    continue;
                }
                // The daemon bounds the transfer once a standing receive has matched.
                let completion = if !matches!(op.kind, OpKind::Recv { standing: true, .. })
                    && now.saturating_duration_since(op.started) > self.op_timeout
                {
                    if let Some(slot) = op.slot.take() {
                        self.reap_slots.push(slot);
                        if matches!(op.kind, OpKind::Recv { mr_id, .. } if mr_id != 0) {
                            timed_out_mr_live = true;
                        }
                    }
                    for &(slot, _, _) in op.in_flight.iter() {
                        self.reap_slots.push(slot);
                        if matches!(op.kind, OpKind::RdmaRead { .. })
                            && matches!(op.target, LocalTarget::SharedMr { .. })
                        {
                            timed_out_mr_live = true;
                        }
                    }
                    op.in_flight = InFlightSlots::new();
                    Some(WorkCompletion {
                        wr_id: op.wr_id,
                        status: WcStatus::TransportErr,
                        opcode: op_to_wc_opcode(op.kind, false),
                        byte_len: 0,
                        tag_or_imm: 0,
                        has_imm: false,
                        qp_id: op.qp_id,
                    })
                } else {
                    self.step_op(op, now)?
                };
                if let Some(wc) = completion {
                    finished.push((id, wc));
                }
            }
            Ok(())
        })();

        if !finished.is_empty() {
            self.last_now = Instant::now();
        }
        for (id, wc) in finished.drain(..) {
            if let Some(pos) = ops.iter().position(|o| o.id == id) {
                let op = ops.swap_remove(pos);
                if matches!(op.kind, OpKind::Send { .. }) {
                    let mut remove_q = false;
                    if let Some(q) = self.qp_ordered_ops.get_mut(&op.qp_id) {
                        if q.front().is_some_and(|&(fid, _)| fid == id) {
                            q.pop_front();
                            if let Some(cq) = self.cqs.get_mut(&op.cq_id) {
                                cq.push_back(wc);
                            }
                            if !self.held_send_wcs.is_empty() {
                                while let Some(&(fid, _)) = q.front() {
                                    let Some((hcq, hwc)) = self.held_send_wcs.remove(&fid) else {
                                        break;
                                    };
                                    q.pop_front();
                                    if let Some(cq) = self.cqs.get_mut(&hcq) {
                                        cq.push_back(hwc);
                                    }
                                }
                            }
                            remove_q = q.is_empty();
                        } else {
                            self.held_send_wcs.insert(id, (op.cq_id, wc));
                        }
                    } else {
                        self.push_wc(op.cq_id, wc);
                    }
                    if remove_q {
                        self.qp_ordered_ops.remove(&op.qp_id);
                    }
                    continue;
                }
                if let OpKind::Recv { tag, standing, .. } = op.kind {
                    let key = (op.qp_id, tag, standing);
                    let mut remove_q = false;
                    if let Some(q) = self.recv_ordered_ops.get_mut(&key) {
                        if q.front() == Some(&id) {
                            q.pop_front();
                            if let Some(cq) = self.cqs.get_mut(&op.cq_id) {
                                cq.push_back(wc);
                            }
                            if !self.held_recv_wcs.is_empty() {
                                while let Some(&fid) = q.front() {
                                    let Some((hcq, hwc)) = self.held_recv_wcs.remove(&fid) else {
                                        break;
                                    };
                                    q.pop_front();
                                    if let Some(cq) = self.cqs.get_mut(&hcq) {
                                        cq.push_back(hwc);
                                    }
                                }
                            }
                            remove_q = q.is_empty();
                        } else {
                            self.held_recv_wcs.insert(id, (op.cq_id, wc));
                        }
                    } else {
                        self.push_wc(op.cq_id, wc);
                    }
                    if remove_q {
                        self.recv_ordered_ops.remove(&key);
                    }
                    continue;
                }
                self.push_wc(op.cq_id, wc);
                if let Some(q) = self.qp_ordered_ops.get_mut(&op.qp_id) {
                    if let Some(qpos) = q.iter().position(|&(qid, _)| qid == id) {
                        q.remove(qpos);
                    }
                    if matches!(op.kind, OpKind::RdmaWrite { .. }) && wc.status != WcStatus::Success
                    {
                        let mut canceled_sends = 0usize;
                        let mut i = 0usize;
                        while i < q.len() {
                            let queued_id = q[i].0;
                            if let Some(opos) = ops.iter().position(|o| {
                                o.id == queued_id && o.slot.is_none() && o.in_flight.is_empty()
                            }) {
                                q.remove(i);
                                let dependent = ops.swap_remove(opos);
                                canceled_sends +=
                                    usize::from(matches!(dependent.kind, OpKind::Send { .. }));
                                if let Some(cq) = self.cqs.get_mut(&dependent.cq_id) {
                                    cq.push_back(WorkCompletion {
                                        wr_id: dependent.wr_id,
                                        status: wc.status,
                                        opcode: op_to_wc_opcode(dependent.kind, false),
                                        byte_len: 0,
                                        tag_or_imm: 0,
                                        has_imm: false,
                                        qp_id: dependent.qp_id,
                                    });
                                }
                            } else {
                                i += 1;
                            }
                        }
                        if canceled_sends > 0
                            && let Some(seq) = self.qp_send_seq.get_mut(&op.qp_id)
                        {
                            *seq -= canceled_sends as u64;
                        }
                    }
                    if !self.held_send_wcs.is_empty() {
                        while let Some(&(fid, _)) = q.front() {
                            let Some((hcq, hwc)) = self.held_send_wcs.remove(&fid) else {
                                break;
                            };
                            q.pop_front();
                            if let Some(cq) = self.cqs.get_mut(&hcq) {
                                cq.push_back(hwc);
                            }
                        }
                    }
                    if q.is_empty() {
                        self.qp_ordered_ops.remove(&op.qp_id);
                    }
                }
            }
        }
        self.ops = ops;
        self.finished_ops = finished;
        if timed_out_mr_live
            || matches!(
                result,
                Err(Error::Io(_) | Error::Disconnected | Error::Protocol(_))
            )
        {
            self.fail_pending();
            if timed_out_mr_live || matches!(result, Err(Error::Io(_) | Error::Disconnected)) {
                return Ok(());
            }
        }
        result
    }
}
