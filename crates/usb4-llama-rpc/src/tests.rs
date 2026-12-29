use super::*;
use crate::stream::{CREDIT_RETURN_THRESHOLD, compute_batch_slots, decode_imm, encode_imm};

#[test]
fn imm_encoding_round_trips() {
    let cases = [
        (0u32, 0u16, 16u16),
        (64, 1, 0),
        (SLOT_SIZE as u32, 1, 1),
        (
            (DEFAULT_BULK_BATCH * SLOT_SIZE) as u32,
            DEFAULT_BULK_BATCH as u16,
            8,
        ),
    ];
    for (bytes, slots, credits) in cases {
        let imm = encode_imm(bytes, slots, credits);
        assert_eq!(decode_imm(imm), (bytes as usize, slots as usize, credits));
    }
}

#[test]
fn batch_slots_respect_wrap_credits_and_limit() {
    assert_eq!(
        compute_batch_slots(32 * SLOT_SIZE, 0, RING_SLOTS, DEFAULT_BULK_BATCH),
        DEFAULT_BULK_BATCH
    );
    assert_eq!(
        compute_batch_slots(32 * SLOT_SIZE, 29, RING_SLOTS, DEFAULT_BULK_BATCH),
        3
    );
    assert_eq!(
        compute_batch_slots(32 * SLOT_SIZE, 0, 2, DEFAULT_BULK_BATCH),
        2
    );
    assert_eq!(compute_batch_slots(32 * SLOT_SIZE, 0, 5, 8), 5);
    assert_eq!(
        compute_batch_slots(3 * SLOT_SIZE + 512, 0, RING_SLOTS, DEFAULT_BULK_BATCH),
        3
    );
    assert_eq!(compute_batch_slots(32 * SLOT_SIZE, 0, RING_SLOTS, 1), 1);
}

#[test]
fn credit_ring_transfers_never_exceed_ring_bounds() {
    let mut tx_head = 0usize;
    let mut peer_credits = RING_SLOTS;
    let mut remaining = 64 * SLOT_SIZE;
    let mut batches = Vec::new();
    while remaining >= SLOT_SIZE {
        if peer_credits == 0 {
            // Simulate peer consuming half the ring and returning credits.
            peer_credits += CREDIT_RETURN_THRESHOLD as usize;
        }
        let batch = compute_batch_slots(remaining, tx_head, peer_credits, DEFAULT_BULK_BATCH);
        assert!(batch >= 1);
        assert!(tx_head + batch <= RING_SLOTS);
        batches.push((tx_head, batch));
        tx_head = (tx_head + batch) % RING_SLOTS;
        peer_credits -= batch;
        remaining -= batch * SLOT_SIZE;
    }
    assert_eq!(remaining, 0);
    assert_eq!(tx_head, 0);
    assert_eq!(batches.iter().map(|&(_, b)| b).sum::<usize>(), 64);
}

#[test]
fn open_context_empty_path_uses_default_socket() {
    let empty = std::ffi::CString::new("").unwrap();
    // SAFETY: empty NUL-terminated C string lives for this call.
    let res = unsafe { open_context(empty.as_ptr()) };
    // On a host without a running daemon, both empty and null follow the default path.
    assert!(res.is_err() == Context::open_default().is_err());
}
