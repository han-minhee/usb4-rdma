use super::*;

#[derive(Clone, Copy)]
pub(super) struct StagedTx {
    pub(super) tx_buf_idx: usize,
    pub(super) len: usize,
    pub(super) rx_offset: usize,
    pub(super) imm: u64,
    pub(super) send_tag: Option<u64>,
}

pub enum Transport {
    Unix(UnixStream),
    Usb(Box<Usb>),
}

pub struct Usb {
    pub pair: QueuePair,
    pub(super) send: CompletionQueue,
    pub(super) recv: CompletionQueue,
    pub(super) tx: OwnedMr,
    pub(super) rx: OwnedMr,
    pub(super) hello_rx: OwnedMr,
    pub(super) peer_rkey: u64,
    pub(super) rdma_ready: bool,
    pub(super) ready_written: bool,
    pub(super) peer_ready: bool,
    pub(super) tx_in_flight: VecDeque<(usize, Option<u64>)>,
    pub(super) tx_buf_busy: [bool; USB_BULK_SLOTS],
    pub(super) completed_tx_tags: VecDeque<u64>,
    pub(super) staged: Option<StagedTx>,
    pub(super) hello_recv_pending: bool,
    pub(super) hello_received: bool,
    pub(super) posted_imm_recvs: usize,
    pub(super) next_imm_wr: u64,
    pub(super) next_small_slot: usize,
    pub(super) next_bulk_slot: usize,
    pub(super) small_credits: usize,
    pub(super) bulk_credits: usize,
    pub(super) unacked_small: u8,
    pub(super) unacked_bulk: u8,
    pub(super) peer_eager_acks: u32,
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

    pub(super) fn slot_bounds(slot: usize) -> Option<(usize, usize)> {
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
