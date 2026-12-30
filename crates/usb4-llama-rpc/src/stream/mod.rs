use std::{collections::VecDeque, time::Duration};
use usb4_rdma_core::{CompletionQueue, Error, OwnedMr, QueuePair, Result, WcOpcode, WcStatus};

mod completions;
mod io;

pub(crate) const SLOT_SIZE: usize = usb4_rdma_core::ipc::WINDOW;
pub(crate) const RING_SLOTS: usize = 32;
pub(crate) const DEFAULT_BULK_BATCH: usize = 4;
pub(crate) const PREPOST_RECVS: usize = 8;
pub(crate) const CREDIT_RETURN_THRESHOLD: u16 = (RING_SLOTS / 4) as u16;
pub(crate) const MAX_INFLIGHT_OPS: usize = 24;
pub(crate) const TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_IDLE_SPIN_US: u64 = 200;

const HANDSHAKE_BYTES: usize = 16;
const HANDSHAKE_MAGIC: [u8; 4] = *b"U4R3";
const HANDSHAKE_TAG: u64 = 0;
const IMM_TAG: u64 = 1;

const HANDSHAKE_SEND_WR: u64 = 100;
const HANDSHAKE_RECV_WR: u64 = 101;
const RECV_WR: u64 = 200;
const CREDIT_WR: u64 = 201;
pub(crate) const BATCH_WR_BASE: u64 = 1000;

const _: () = assert!(RING_SLOTS <= 32);
const _: () = assert!(DEFAULT_BULK_BATCH <= RING_SLOTS);
const _: () = assert!((HANDSHAKE_SEND_WR as usize) >= RING_SLOTS);

#[derive(Clone, Copy)]
pub(crate) struct RxSpan {
    start_slot: usize,
    len: usize,
    slots_used: usize,
}

pub(crate) struct Stream {
    pub(super) qp: QueuePair,
    pub(super) tx: CompletionQueue,
    pub(super) rx: CompletionQueue,
    pub(super) tx_mr: OwnedMr,
    pub(super) rx_mr: OwnedMr,
    pub(super) imm_mr: OwnedMr,
    pub(super) peer_rkey: u64,
    pub(super) bulk_batch: usize,
    pub(super) idle_spin: Duration,
    pub(super) tx_head: usize,
    pub(super) tx_slot_busy: [bool; RING_SLOTS],
    pub(super) tx_op_slots: VecDeque<(u64, usize, usize)>,
    pub(super) next_batch_wr: u64,
    pub(crate) tx_inflight_ops: usize,
    pub(super) peer_credits: usize,
    pub(crate) staged: usize,
    pub(super) posted_recvs: usize,
    pub(super) rx_expected_slot: usize,
    pub(super) rx_ready: VecDeque<RxSpan>,
    pub(super) rx_unread_slots: usize,
    pub(super) rx_cursor: usize,
    pub(super) credits_to_return: u16,
    pub(crate) failed: bool,
}

#[inline]
pub(crate) fn encode_imm(payload_bytes: u32, slots_used: u16, credits_returned: u16) -> u64 {
    (payload_bytes as u64) | ((slots_used as u64) << 32) | ((credits_returned as u64) << 48)
}

#[inline]
pub(crate) fn decode_imm(imm: u64) -> (usize, usize, u16) {
    let payload_bytes = (imm & 0xffff_ffff) as usize;
    let slots_used = ((imm >> 32) & 0xffff) as usize;
    let credits_returned = ((imm >> 48) & 0xffff) as u16;
    (payload_bytes, slots_used, credits_returned)
}

#[inline]
pub(crate) fn compute_batch_slots(
    remaining_bytes: usize,
    tx_head: usize,
    peer_credits: usize,
    bulk_batch: usize,
) -> usize {
    let avail_slots = remaining_bytes / SLOT_SIZE;
    let max_contiguous = RING_SLOTS - tx_head;
    avail_slots
        .min(bulk_batch)
        .min(max_contiguous)
        .min(peer_credits)
}

pub(crate) fn idle_spin_from_env() -> Duration {
    let micros = std::env::var("USB4_RPC_IDLE_SPIN_US")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_IDLE_SPIN_US);
    Duration::from_micros(micros)
}

pub(crate) fn exchange_ring_params(
    qp: &QueuePair,
    tx: &CompletionQueue,
    rx: &CompletionQueue,
    tx_mr: &OwnedMr,
    rx_mr: &OwnedMr,
    imm_mr: &OwnedMr,
) -> Result<u64> {
    let mut local_hs = [0u8; HANDSHAKE_BYTES];
    local_hs[0..4].copy_from_slice(&HANDSHAKE_MAGIC);
    local_hs[4..12].copy_from_slice(&rx_mr.rkey().to_le_bytes());
    local_hs[12..14].copy_from_slice(&(RING_SLOTS as u16).to_le_bytes());
    local_hs[14..16].copy_from_slice(&((SLOT_SIZE / 1024) as u16).to_le_bytes());

    tx_mr.write_bytes(0, &local_hs)?;
    qp.post_recv(HANDSHAKE_RECV_WR, rx_mr, 0..HANDSHAKE_BYTES, HANDSHAKE_TAG)?;
    qp.post_send(HANDSHAKE_SEND_WR, tx_mr, 0..HANDSHAKE_BYTES, HANDSHAKE_TAG)?;

    let tx_wc = tx.poll_blocking(TIMEOUT)?;
    if tx_wc.status != WcStatus::Success {
        return Err(Error::Disconnected);
    }
    if tx_wc.wr_id != HANDSHAKE_SEND_WR
        || tx_wc.opcode != WcOpcode::Send
        || tx_wc.qp_id != qp.id()
        || tx_wc.byte_len != HANDSHAKE_BYTES as u64
    {
        return Err(Error::Protocol("unexpected RPC handshake send completion"));
    }

    let rx_wc = rx.poll_blocking(TIMEOUT)?;
    if rx_wc.status != WcStatus::Success {
        return Err(Error::Disconnected);
    }
    if rx_wc.wr_id != HANDSHAKE_RECV_WR
        || rx_wc.opcode != WcOpcode::Recv
        || rx_wc.qp_id != qp.id()
        || rx_wc.tag_or_imm != HANDSHAKE_TAG
        || rx_wc.byte_len != HANDSHAKE_BYTES as u64
    {
        return Err(Error::Protocol("unexpected RPC handshake recv completion"));
    }

    let mut peer_hs = [0u8; HANDSHAKE_BYTES];
    rx_mr.read_bytes(0, &mut peer_hs)?;
    if peer_hs[0..4] != HANDSHAKE_MAGIC {
        return Err(Error::Protocol("RPC handshake magic mismatch"));
    }
    let peer_rkey = u64::from_le_bytes(peer_hs[4..12].try_into().unwrap());
    let peer_slots = u16::from_le_bytes(peer_hs[12..14].try_into().unwrap()) as usize;
    let peer_slot_kib = u16::from_le_bytes(peer_hs[14..16].try_into().unwrap()) as usize;
    if peer_rkey == 0 || peer_slots != RING_SLOTS || peer_slot_kib != SLOT_SIZE / 1024 {
        return Err(Error::Protocol("incompatible RPC ring parameters"));
    }

    for _ in 0..PREPOST_RECVS {
        qp.post_standing_recv(RECV_WR, imm_mr, 0..0, IMM_TAG)?;
    }
    Ok(peer_rkey)
}
