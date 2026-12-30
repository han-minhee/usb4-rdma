use super::*;

impl Link {
    pub fn progress(&mut self) -> io::Result<()> {
        match &mut self.transport {
            Transport::Unix(socket) => {
                if self.tx_len != 0 {
                    self.tx_pos += try_io(socket.write(&self.tx[self.tx_pos..self.tx_len]))?;
                    if self.tx_pos == self.tx_len {
                        self.tx_len = 0;
                    }
                }
                if self.ready.is_none() {
                    while self.rx_len < self.rx_goal {
                        let read = try_io(socket.read(&mut self.rx[self.rx_len..self.rx_goal]))?;
                        if read == 0 {
                            break;
                        }
                        self.rx_len += read;
                        if self.rx_len == HEADER {
                            self.rx_goal = HEADER + Header::parse(&self.rx)?.body;
                            if self.rx_goal > UNIX_WINDOW {
                                return Err(invalid());
                            }
                        }
                    }
                    if self.rx_len == self.rx_goal {
                        self.ready = Some((Header::parse(&self.rx)?, 0, 0));
                    }
                }
            }
            Transport::Usb(usb) => {
                if !usb.rdma_ready {
                    if !usb.tx_in_flight.is_empty()
                        && let Some(wc) = usb.send.poll_one().map_err(sdk)?
                    {
                        if wc.status != WcStatus::Success {
                            return Err(invalid());
                        }
                        if let Some((buf_idx, _)) = usb.tx_in_flight.pop_front() {
                            usb.tx_buf_busy[buf_idx] = false;
                        }
                        self.tx_len = 0;
                    }
                    if !usb.hello_recv_pending && !usb.hello_received && self.ready.is_none() {
                        match usb
                            .pair
                            .post_recv(1, &usb.hello_rx, 0..HELLO_RX_CAP, HELLO_SDK_TAG)
                        {
                            Ok(()) => {
                                usb.hello_recv_pending = true;
                            }
                            Err(crate::Error::Exhausted) => {}
                            Err(error) => return Err(sdk(error)),
                        }
                    }
                    if usb.hello_recv_pending
                        && let Some(wc) = usb.recv.poll_one().map_err(sdk)?
                    {
                        if wc.status != WcStatus::Success
                            || wc.opcode != WcOpcode::Recv
                            || !(HEADER as u64..=HELLO_RX_CAP as u64).contains(&wc.byte_len)
                        {
                            return Err(invalid());
                        }
                        let len = wc.byte_len as usize;
                        let mut encoded = [0; HEADER];
                        usb.hello_rx.read_bytes(0, &mut encoded).map_err(sdk)?;
                        let header = Header::parse(&encoded)?;
                        if len != HEADER + header.body || header.kind != Kind::Hello {
                            return Err(invalid());
                        }
                        self.ready = Some((header, 0, 0));
                        usb.hello_recv_pending = false;
                        usb.hello_received = true;
                    }
                    if usb.tx_in_flight.is_empty() && self.tx_len != 0 {
                        match usb
                            .pair
                            .post_send(2, &usb.tx, 0..self.tx_len, HELLO_SDK_TAG)
                        {
                            Ok(()) => usb.tx_in_flight.push_back((0, None)),
                            Err(crate::Error::Exhausted) => {}
                            Err(error) => return Err(sdk(error)),
                        }
                    }
                } else {
                    let (send_wc, mut first_recv_wc) = if self.ready.is_none() {
                        usb.send.poll_pair(&usb.recv).map_err(sdk)?
                    } else if !usb.tx_in_flight.is_empty() {
                        (usb.send.poll_one().map_err(sdk)?, None)
                    } else {
                        (None, None)
                    };
                    if !usb.tx_in_flight.is_empty() {
                        let mut next_send_wc = send_wc;
                        while !usb.tx_in_flight.is_empty() {
                            let next = match next_send_wc.take() {
                                Some(wc) => wc,
                                None => match usb.send.poll_cached_one().map_err(sdk)? {
                                    Some(wc) => wc,
                                    None => break,
                                },
                            };
                            let wc = next;
                            if wc.status != WcStatus::Success {
                                return Err(invalid());
                            }
                            if let Some((buf_idx, maybe_tag)) = usb.tx_in_flight.pop_front() {
                                usb.tx_buf_busy[buf_idx] = false;
                                if let Some(tag) = maybe_tag {
                                    usb.completed_tx_tags.push_back(tag);
                                }
                            }
                            self.tx_len = 0;
                        }
                    }
                    while usb.posted_imm_recvs < STANDING_RECVS {
                        let wr = usb.next_imm_wr;
                        usb.next_imm_wr = wr.wrapping_add(1).max(100);
                        match usb.pair.post_standing_recv(wr, &usb.rx, 0..0, 0) {
                            Ok(()) => usb.posted_imm_recvs += 1,
                            Err(crate::Error::Exhausted) => break,
                            Err(error) => return Err(sdk(error)),
                        }
                    }
                    if !usb.ready_written && usb.tx_in_flight.is_empty() {
                        usb.tx
                            .write_bytes(0, &READY_MAGIC.to_le_bytes())
                            .map_err(sdk)?;
                        match usb.pair.post_rdma_write(
                            2,
                            &usb.tx,
                            0..8,
                            usb.peer_rkey,
                            READY_SLOT_OFFSET as u64,
                        ) {
                            Ok(()) => {
                                usb.tx_buf_busy[0] = true;
                                usb.tx_in_flight.push_back((0, None));
                                usb.ready_written = true;
                            }
                            Err(crate::Error::Exhausted) => {}
                            Err(error) => return Err(sdk(error)),
                        }
                    }
                    if !usb.peer_ready {
                        // SAFETY: READY_SLOT_OFFSET is 8-byte aligned within `usb.rx`.
                        let flag = unsafe {
                            let ptr = usb
                                .rx
                                .as_ptr()
                                .add(READY_SLOT_OFFSET)
                                .cast::<std::sync::atomic::AtomicU64>();
                            (*ptr).load(std::sync::atomic::Ordering::Acquire)
                        };
                        if flag == READY_MAGIC {
                            usb.peer_ready = true;
                        }
                    }
                    while self.ready.is_none() {
                        let next = match first_recv_wc.take() {
                            Some(wc) => wc,
                            None => match usb.recv.poll_cached_one().map_err(sdk)? {
                                Some(wc) => wc,
                                None => break,
                            },
                        };
                        let wc = next;
                        usb.posted_imm_recvs = usb.posted_imm_recvs.saturating_sub(1);
                        if wc.status != WcStatus::Success
                            || wc.opcode != WcOpcode::RecvRdmaWithImm
                            || !wc.has_imm
                        {
                            return Err(invalid());
                        }
                        let imm = wc.tag_or_imm;
                        if imm & CREDIT_IMM_FLAG != 0 {
                            let ack_eager = ((imm >> 16) & 0xFF) as u32;
                            let ack_small = ((imm >> 8) & 0xFF) as usize;
                            let ack_bulk = (imm & 0xFF) as usize;
                            usb.peer_eager_acks = usb.peer_eager_acks.saturating_add(ack_eager);
                            usb.small_credits =
                                (usb.small_credits + ack_small).min(USB_SMALL_SLOTS);
                            usb.bulk_credits = (usb.bulk_credits + ack_bulk).min(USB_BULK_SLOTS);
                            continue;
                        }
                        let slot = (imm >> 24) as usize;
                        let len = (imm & 0x00FF_FFFF) as usize;
                        let Some((slot_off, slot_cap)) = Usb::slot_bounds(slot) else {
                            return Err(invalid());
                        };
                        if len < HEADER || len > slot_cap {
                            return Err(invalid());
                        }
                        let mut encoded = [0; HEADER];
                        usb.rx.read_bytes(slot_off, &mut encoded).map_err(sdk)?;
                        let header = Header::parse(&encoded)?;
                        if len != HEADER + header.body {
                            return Err(invalid());
                        }
                        usb.peer_eager_acks = usb
                            .peer_eager_acks
                            .saturating_add(u32::from(header.ack_eager));
                        usb.small_credits =
                            (usb.small_credits + header.ack_small as usize).min(USB_SMALL_SLOTS);
                        usb.bulk_credits =
                            (usb.bulk_credits + header.ack_bulk as usize).min(USB_BULK_SLOTS);
                        if header.kind != Kind::Credit {
                            self.ready = Some((header, slot_off, slot));
                        }
                    }
                    if usb.tx_in_flight.len() < USB_BULK_SLOTS
                        && let Some(staged) = usb.staged
                    {
                        let base = staged.tx_buf_idx * BULK_STRIDE;
                        match usb.pair.post_rdma_write_imm(
                            2,
                            &usb.tx,
                            base..base + staged.len,
                            usb.peer_rkey,
                            staged.rx_offset as u64,
                            staged.imm,
                        ) {
                            Ok(()) => {
                                usb.tx_in_flight
                                    .push_back((staged.tx_buf_idx, staged.send_tag));
                                usb.staged = None;
                            }
                            Err(crate::Error::Exhausted) => {}
                            Err(error) => return Err(sdk(error)),
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
