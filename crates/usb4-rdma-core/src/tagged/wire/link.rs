use super::*;

pub struct Link {
    pub transport: Transport,
    pub(super) tx: Box<[u8]>,
    pub(super) rx: Box<[u8]>,
    pub(super) tx_len: usize,
    pub(super) tx_pos: usize,
    pub(super) rx_len: usize,
    pub(super) rx_goal: usize,
    pub(super) ready: Option<(Header, usize, usize)>, // (header, payload_offset_in_rx_mr, slot_idx)
}

impl Link {
    pub fn new(transport: Transport) -> Self {
        let local_window = if matches!(transport, Transport::Unix(_)) {
            UNIX_WINDOW
        } else {
            0
        };
        Self {
            transport,
            tx: vec![0; local_window].into_boxed_slice(),
            rx: vec![0; local_window].into_boxed_slice(),
            tx_len: 0,
            tx_pos: 0,
            rx_len: 0,
            rx_goal: HEADER,
            ready: None,
        }
    }

    pub fn usb_node(&self) -> Option<u32> {
        match &self.transport {
            Transport::Usb(usb) => Some(usb.pair.peer_node()),
            Transport::Unix(_) => None,
        }
    }

    pub fn local_rx_rkey(&self) -> u64 {
        match &self.transport {
            Transport::Usb(usb) => usb.rx.rkey(),
            Transport::Unix(_) => 0,
        }
    }

    pub fn set_peer_rkey(&mut self, rkey: u64) {
        if let Transport::Usb(usb) = &mut self.transport {
            usb.peer_rkey = rkey;
        }
    }

    pub fn is_rdma_ready(&self) -> bool {
        match &self.transport {
            Transport::Unix(_) => true,
            Transport::Usb(usb) => usb.rdma_ready,
        }
    }

    pub fn enable_rdma(&mut self) -> io::Result<()> {
        if let Transport::Usb(usb) = &mut self.transport {
            if usb.rdma_ready {
                return Ok(());
            }
            if usb.peer_rkey == 0 || !usb.tx_in_flight.is_empty() || usb.hello_recv_pending {
                return Err(invalid());
            }
            usb.rdma_ready = true;
        }
        Ok(())
    }

    pub fn payload_capacity(&self) -> usize {
        match self.transport {
            Transport::Unix(_) => UNIX_WINDOW - HEADER,
            Transport::Usb(_) => USB_BULK_CHUNK,
        }
    }

    pub fn idle(&self) -> bool {
        match &self.transport {
            Transport::Unix(_) => self.tx_len == 0,
            Transport::Usb(usb) => {
                usb.tx_in_flight.is_empty() && self.tx_len == 0 && usb.staged.is_none()
            }
        }
    }

    pub fn can_stage(&self) -> bool {
        match &self.transport {
            Transport::Unix(_) => self.tx_len == 0,
            Transport::Usb(usb) => {
                if !usb.rdma_ready {
                    usb.tx_in_flight.is_empty() && self.tx_len == 0
                } else {
                    usb.ready_written
                        && usb.peer_ready
                        && usb.staged.is_none()
                        && usb.tx_buf_busy.iter().any(|&busy| !busy)
                }
            }
        }
    }

    pub fn can_send_small(&self) -> bool {
        match &self.transport {
            Transport::Unix(_) => true,
            Transport::Usb(usb) => usb.small_credits > 0,
        }
    }

    pub fn can_send_bulk(&self) -> bool {
        match &self.transport {
            Transport::Unix(_) => true,
            Transport::Usb(usb) => usb.bulk_credits > 0,
        }
    }

    pub fn needs_credit_return(&self) -> bool {
        match &self.transport {
            Transport::Unix(_) => false,
            Transport::Usb(usb) => usb.unacked_bulk > 0 || usb.unacked_small >= 8,
        }
    }

    pub fn stage(&mut self, header: Header, bytes: &[u8]) -> io::Result<()> {
        self.stage_tagged(header, bytes, None)
    }

    pub fn stage_tagged(
        &mut self,
        header: Header,
        bytes: &[u8],
        send_tag: Option<u64>,
    ) -> io::Result<()> {
        self.stage_with(header, send_tag, |out| {
            out.copy_from_slice(bytes);
            Ok(())
        })
    }

    pub fn stage_with(
        &mut self,
        mut header: Header,
        send_tag: Option<u64>,
        fill: impl FnOnce(&mut [u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if !(self.can_stage() && header.body <= self.payload_capacity()) {
            return Err(invalid());
        }
        let len = HEADER + header.body;
        match &mut self.transport {
            Transport::Unix(_) => {
                header.encode(&mut self.tx);
                if header.body != 0 {
                    fill(&mut self.tx[HEADER..len])?;
                }
                self.tx_len = len;
                self.tx_pos = 0;
            }
            Transport::Usb(usb) => {
                if !usb.rdma_ready {
                    assert_eq!(header.kind, Kind::Hello);
                    let mut encoded = [0; HEADER];
                    header.encode(&mut encoded);
                    usb.tx.write_bytes(0, &encoded).map_err(sdk)?;
                    if header.body != 0 {
                        let tx_ptr = usb.tx.as_mut_ptr().ok_or_else(invalid)?;
                        if len > usb.tx.len() {
                            return Err(invalid());
                        }
                        // SAFETY: `tx_ptr` is `LOCAL_WRITE`, `len <= usb.tx.len()`, and `usb.tx` is
                        // idle because `usb.tx_in_flight.is_empty() && self.tx_len == 0`.
                        let dst = unsafe {
                            std::slice::from_raw_parts_mut(tx_ptr.add(HEADER), header.body)
                        };
                        fill(dst)?;
                    }
                    self.tx_len = len;
                    self.tx_pos = 0;
                } else {
                    header.ack_small = usb.unacked_small;
                    header.ack_bulk = usb.unacked_bulk;

                    let tx_buf_idx = usb
                        .tx_buf_busy
                        .iter()
                        .position(|&busy| !busy)
                        .ok_or_else(invalid)?;
                    let (staged_len, rx_offset, imm, is_bulk, is_credit) = if header.kind
                        == Kind::Credit
                    {
                        (
                            0,
                            CREDIT_SLOT_OFFSET,
                            CREDIT_IMM_FLAG
                                | (u64::from(header.ack_eager) << 16)
                                | (u64::from(header.ack_small) << 8)
                                | u64::from(header.ack_bulk),
                            false,
                            true,
                        )
                    } else {
                        let is_bulk = header.kind == Kind::Data
                            || (matches!(header.kind, Kind::RmaWrite | Kind::RmaResult)
                                && header.body > EAGER_LIMIT);
                        let (rx_slot, rx_offset) = if is_bulk {
                            if usb.bulk_credits == 0 {
                                return Err(invalid());
                            }
                            let idx = usb.next_bulk_slot;
                            (USB_SMALL_SLOTS + idx, BULK_BASE + idx * BULK_STRIDE)
                        } else {
                            if usb.small_credits == 0 {
                                return Err(invalid());
                            }
                            let idx = usb.next_small_slot;
                            (idx, idx * SMALL_STRIDE)
                        };
                        let base = tx_buf_idx * BULK_STRIDE;
                        let tx_ptr = usb.tx.as_mut_ptr().ok_or_else(invalid)?;
                        if base + len > usb.tx.len() {
                            return Err(invalid());
                        }
                        // SAFETY: `tx_buf_idx` is verified free in `usb.tx_buf_busy`,
                        // `usb.tx` is `LOCAL_WRITE`, and `base + len <= usb.tx.len()`.
                        unsafe {
                            let hdr_dst = std::slice::from_raw_parts_mut(tx_ptr.add(base), HEADER);
                            header.encode(hdr_dst);
                            if header.body != 0 {
                                let body_dst = std::slice::from_raw_parts_mut(
                                    tx_ptr.add(base + HEADER),
                                    header.body,
                                );
                                fill(body_dst)?;
                            }
                        }
                        (
                            len,
                            rx_offset,
                            ((rx_slot as u64) << 24) | (len as u64),
                            is_bulk,
                            false,
                        )
                    };
                    usb.unacked_small = 0;
                    usb.unacked_bulk = 0;
                    if !is_credit {
                        if is_bulk {
                            usb.bulk_credits -= 1;
                            usb.next_bulk_slot = (usb.next_bulk_slot + 1) % USB_BULK_SLOTS;
                        } else {
                            usb.small_credits -= 1;
                            usb.next_small_slot = (usb.next_small_slot + 1) % USB_SMALL_SLOTS;
                        }
                    }
                    usb.tx_buf_busy[tx_buf_idx] = true;
                    let staged = StagedTx {
                        tx_buf_idx,
                        len: staged_len,
                        rx_offset,
                        imm,
                        send_tag,
                    };
                    if usb.tx_in_flight.len() < USB_BULK_SLOTS {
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
                                return Ok(());
                            }
                            Err(crate::Error::Exhausted) => {}
                            Err(error) => return Err(sdk(error)),
                        }
                    }
                    usb.staged = Some(staged);
                }
            }
        }
        Ok(())
    }

    pub fn take_sent_tag(&mut self) -> Option<u64> {
        match &mut self.transport {
            Transport::Unix(_) => None,
            Transport::Usb(usb) => usb.completed_tx_tags.pop_front(),
        }
    }

    pub fn take_ack_eager(&mut self) -> u32 {
        match &mut self.transport {
            Transport::Unix(_) => self
                .ready
                .as_mut()
                .map(|(h, _, _)| {
                    let v = u32::from(h.ack_eager);
                    h.ack_eager = 0;
                    v
                })
                .unwrap_or(0),
            Transport::Usb(usb) => {
                let v = usb.peer_eager_acks;
                usb.peer_eager_acks = 0;
                v
            }
        }
    }

    pub fn incoming(&self) -> Option<(Header, &[u8])> {
        let (header, base, _) = self.ready?;
        let data = match &self.transport {
            Transport::Unix(_) => &self.rx[HEADER..HEADER + header.body],
            Transport::Usb(usb) => {
                let mr = if usb.rdma_ready {
                    &usb.rx
                } else {
                    &usb.hello_rx
                };
                // SAFETY: the SDK receive has completed. Progress does not overwrite
                // a live slot while `ready` is set or credit is withheld until `consume()`.
                unsafe { std::slice::from_raw_parts(mr.as_ptr().add(base + HEADER), header.body) }
            }
        };
        Some((header, data))
    }

    pub fn consume(&mut self) {
        if let Some((_, _, slot)) = self.ready.take()
            && let Transport::Usb(usb) = &mut self.transport
            && usb.rdma_ready
        {
            if slot < USB_SMALL_SLOTS {
                usb.unacked_small = usb.unacked_small.saturating_add(1);
            } else if slot < CREDIT_SLOT_IDX {
                usb.unacked_bulk = usb.unacked_bulk.saturating_add(1);
            }
        }
        self.rx_len = 0;
        self.rx_goal = HEADER;
    }
}
