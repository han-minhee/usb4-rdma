use crate::{
    AccessFlags, CompletionQueue, EndpointHandle, OwnedMr, ProtectionDomain, QueuePair, WcOpcode,
    WcStatus,
};
use std::{
    collections::VecDeque,
    io::{self, Read, Write},
    os::unix::net::UnixStream,
};

pub const ADDRESS_BYTES: usize = 40;
pub const HELLO_BYTES: usize = ADDRESS_BYTES + 8;
pub const MAX_MESSAGE: usize = 64 * 1024 * 1024;
pub const EAGER_LIMIT: usize = 64 * 1024;
const MAGIC: &[u8; 4] = b"U4F4";
const HEADER: usize = 32;
const UNIX_WINDOW: usize = 1024 * 1024;
pub const USB_BULK_CHUNK: usize = 4 * 1024 * 1024;
const USB_SMALL_SLOTS: usize = 64;
const USB_BULK_SLOTS: usize = 4;
const SMALL_STRIDE: usize = HEADER + EAGER_LIMIT + 32; // 65,600 B (64-byte aligned)
const BULK_STRIDE: usize = HEADER + USB_BULK_CHUNK + 32; // 4,194,368 B (64-byte aligned)
const BULK_BASE: usize = USB_SMALL_SLOTS * SMALL_STRIDE;
const CREDIT_SLOT_OFFSET: usize = BULK_BASE + USB_BULK_SLOTS * BULK_STRIDE;
const CREDIT_SLOT_IDX: usize = USB_SMALL_SLOTS + USB_BULK_SLOTS;
const RX_MR_BYTES: usize = CREDIT_SLOT_OFFSET + 64;
const READY_SLOT_OFFSET: usize = CREDIT_SLOT_OFFSET + 32;
const READY_MAGIC: u64 = 0x5534_4633_5244_5931;
const CREDIT_IMM_FLAG: u64 = 1 << 31;
const TX_MR_BYTES: usize = BULK_STRIDE * USB_BULK_SLOTS;
const STANDING_RECVS: usize = 8;
const HELLO_SDK_TAG: u64 = 0x4f46_4933;
const HELLO_RX_CAP: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Address(pub [u8; ADDRESS_BYTES]);

impl Address {
    pub fn new(handle: EndpointHandle) -> io::Result<Self> {
        let mut bytes = [0; ADDRESS_BYTES];
        bytes[..4].copy_from_slice(MAGIC);
        bytes[4..24].copy_from_slice(&handle.to_bytes());
        std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes[24..])?;
        Ok(Self(bytes))
    }

    pub fn parse(bytes: [u8; ADDRESS_BYTES]) -> io::Result<Self> {
        if &bytes[..4] != MAGIC {
            return Err(invalid());
        }
        let address = Self(bytes);
        address.handle()?;
        Ok(address)
    }

    pub fn handle(self) -> io::Result<EndpointHandle> {
        EndpointHandle::from_bytes(&self.0[4..24]).map_err(sdk)
    }

    pub fn abstract_name(self) -> String {
        use std::fmt::Write;
        let mut name = String::from("usb4-ofi-");
        for value in &self.0[24..] {
            write!(name, "{value:02x}").expect("writing to a String");
        }
        name
    }
}

#[track_caller]
pub fn invalid() -> io::Error {
    let loc = std::panic::Location::caller();
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid data at {}:{}", loc.file(), loc.line()),
    )
}

pub fn sdk(error: crate::Error) -> io::Error {
    io::Error::other(error)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Hello = 1,
    HelloAck = 2,
    Offer = 3,
    Grant = 4,
    Data = 5,
    Done = 6,
    Eager = 7,
    Credit = 8,
    RmaRead = 9,
    RmaWrite = 10,
    RmaResult = 11,
}

#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub kind: Kind,
    pub tagged: bool,
    pub ack_small: u8,
    pub ack_bulk: u8,
    pub ack_eager: u8,
    pub id: u64,
    pub value: u64,
    pub body: usize,
}

impl Header {
    pub fn control(kind: Kind, id: u64, value: u64) -> Self {
        Self {
            kind,
            tagged: false,
            ack_small: 0,
            ack_bulk: 0,
            ack_eager: 0,
            id,
            value,
            body: 0,
        }
    }

    fn encode(self, buffer: &mut [u8]) {
        let header = &mut buffer[..HEADER];
        header.fill(0);
        header[..4].copy_from_slice(MAGIC);
        header[4] = self.kind as u8;
        header[5] = u8::from(self.tagged);
        header[6] = self.ack_small;
        header[7] = self.ack_bulk;
        header[8..16].copy_from_slice(&self.id.to_le_bytes());
        header[16..24].copy_from_slice(&self.value.to_le_bytes());
        header[24..28].copy_from_slice(&(self.body as u32).to_le_bytes());
        header[28] = self.ack_eager;
    }

    fn parse(header: &[u8]) -> io::Result<Self> {
        if header.len() < HEADER
            || &header[..4] != MAGIC
            || header[5] > 1
            || header[29..32] != [0; 3]
        {
            return Err(invalid());
        }
        let kind = match header[4] {
            1 => Kind::Hello,
            2 => Kind::HelloAck,
            3 => Kind::Offer,
            4 => Kind::Grant,
            5 => Kind::Data,
            6 => Kind::Done,
            7 => Kind::Eager,
            8 => Kind::Credit,
            9 => Kind::RmaRead,
            10 => Kind::RmaWrite,
            11 => Kind::RmaResult,
            _ => return Err(invalid()),
        };
        let body = u32::from_le_bytes(header[24..28].try_into().expect("header")) as usize;
        match kind {
            Kind::Hello if body != HELLO_BYTES => return Err(invalid()),
            Kind::Offer if body != 8 => return Err(invalid()),
            Kind::RmaRead if body != 16 => return Err(invalid()),
            Kind::RmaWrite if !(8..=USB_BULK_CHUNK).contains(&body) => return Err(invalid()),
            Kind::Eager if body > EAGER_LIMIT => return Err(invalid()),
            Kind::RmaResult if body > USB_BULK_CHUNK => return Err(invalid()),
            Kind::Data if body == 0 || body > USB_BULK_CHUNK => return Err(invalid()),
            Kind::HelloAck | Kind::Grant | Kind::Done | Kind::Credit if body != 0 => {
                return Err(invalid());
            }
            _ => {}
        }
        Ok(Self {
            kind,
            tagged: header[5] == 1,
            ack_small: header[6],
            ack_bulk: header[7],
            ack_eager: header[28],
            id: u64::from_le_bytes(header[8..16].try_into().expect("header")),
            value: u64::from_le_bytes(header[16..24].try_into().expect("header")),
            body,
        })
    }
}

#[derive(Clone, Copy)]
struct StagedTx {
    tx_buf_idx: usize,
    len: usize,
    rx_offset: usize,
    imm: u64,
    send_tag: Option<u64>,
}

pub enum Transport {
    Unix(UnixStream),
    Usb(Box<Usb>),
}

pub struct Usb {
    pub pair: QueuePair,
    send: CompletionQueue,
    recv: CompletionQueue,
    tx: OwnedMr,
    rx: OwnedMr,
    hello_rx: OwnedMr,
    peer_rkey: u64,
    rdma_ready: bool,
    ready_written: bool,
    peer_ready: bool,
    tx_in_flight: VecDeque<(usize, Option<u64>)>,
    tx_buf_busy: [bool; USB_BULK_SLOTS],
    completed_tx_tags: VecDeque<u64>,
    staged: Option<StagedTx>,
    hello_recv_pending: bool,
    hello_received: bool,
    posted_imm_recvs: usize,
    next_imm_wr: u64,
    next_small_slot: usize,
    next_bulk_slot: usize,
    small_credits: usize,
    bulk_credits: usize,
    unacked_small: u8,
    unacked_bulk: u8,
    peer_eager_acks: u32,
}

impl Usb {
    pub fn new(
        pd: &ProtectionDomain,
        pair: QueuePair,
        send: CompletionQueue,
        recv: CompletionQueue,
    ) -> io::Result<Self> {
        let tx_access = AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE;
        let rx_access = AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE;
        Ok(Self {
            pair,
            send,
            recv,
            tx: pd.alloc_mr(TX_MR_BYTES, tx_access).map_err(sdk)?,
            rx: pd.alloc_mr(RX_MR_BYTES, rx_access).map_err(sdk)?,
            hello_rx: pd
                .alloc_mr(HELLO_RX_CAP, AccessFlags::LOCAL_WRITE)
                .map_err(sdk)?,
            peer_rkey: 0,
            rdma_ready: false,
            ready_written: false,
            peer_ready: false,
            tx_in_flight: VecDeque::with_capacity(USB_BULK_SLOTS),
            tx_buf_busy: [false; USB_BULK_SLOTS],
            completed_tx_tags: VecDeque::with_capacity(USB_BULK_SLOTS),
            staged: None,
            hello_recv_pending: false,
            hello_received: false,
            posted_imm_recvs: 0,
            next_imm_wr: 100,
            next_small_slot: 0,
            next_bulk_slot: 0,
            small_credits: USB_SMALL_SLOTS,
            bulk_credits: USB_BULK_SLOTS,
            unacked_small: 0,
            unacked_bulk: 0,
            peer_eager_acks: 0,
        })
    }

    fn slot_bounds(slot: usize) -> Option<(usize, usize)> {
        if slot < USB_SMALL_SLOTS {
            Some((slot * SMALL_STRIDE, SMALL_STRIDE))
        } else if slot < CREDIT_SLOT_IDX {
            let b = slot - USB_SMALL_SLOTS;
            Some((BULK_BASE + b * BULK_STRIDE, BULK_STRIDE))
        } else if slot == CREDIT_SLOT_IDX {
            Some((CREDIT_SLOT_OFFSET, HEADER))
        } else {
            None
        }
    }
}

pub struct Link {
    pub transport: Transport,
    tx: Box<[u8]>,
    rx: Box<[u8]>,
    tx_len: usize,
    tx_pos: usize,
    rx_len: usize,
    rx_goal: usize,
    ready: Option<(Header, usize, usize)>, // (header, payload_offset_in_rx_mr, slot_idx)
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

fn try_io(result: io::Result<usize>) -> io::Result<usize> {
    match result {
        Ok(0) => Err(io::ErrorKind::UnexpectedEof.into()),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(0)
        }
        result => result,
    }
}
