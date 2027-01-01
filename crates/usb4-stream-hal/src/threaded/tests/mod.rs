use super::*;
use crate::TransportKind;
use std::os::{fd::OwnedFd, unix::net::UnixStream};
use std::time::{Duration, Instant};
use usb4_proto::{
    Error,
    protocol::{FrameHeader, Kind},
};

mod tcp;
#[cfg(all(target_os = "linux", feature = "uring"))]
mod uring;

fn test_caps(peer: u32) -> LinkCapabilities {
    LinkCapabilities {
        peer,
        speed_mbps: 40_000,
        rx_speed_mbps: 0,
        controller_group: 0,
        transport_kind: TransportKind::Emulated,
        kernel_copies: false,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    }
}

fn spawn_stream_pair(spin_us: u64) -> (ThreadedLink, ThreadedLink) {
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    b.set_nonblocking(true).unwrap();
    let link_a = ThreadedLink::spawn_stream(
        std::fs::File::from(OwnedFd::from(a)),
        test_caps(1),
        spin_us,
        true,
    )
    .unwrap();
    let link_b = ThreadedLink::spawn_stream(
        std::fs::File::from(OwnedFd::from(b)),
        test_caps(0),
        spin_us,
        true,
    )
    .unwrap();
    (link_a, link_b)
}

#[test]
fn idle_stream_worker_sleeps_without_spinning_and_wakes() {
    let (mut a, mut b) = spawn_stream_pair(50);
    // Let the initial spin budget elapse so both workers enter ppoll sleep.
    std::thread::sleep(Duration::from_millis(5));
    let RingKind::Direct(ra) = &a.mode else {
        unreachable!();
    };
    let RingKind::Direct(rb) = &b.mode else {
        unreachable!();
    };
    assert!(ra.worker_sleeping.load(Ordering::Acquire));
    assert!(rb.worker_sleeping.load(Ordering::Acquire));

    let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 7);
    hdr.total = 4;
    hdr.length = 4;
    assert!(
        a.try_submit_with(&hdr, &mut |out| {
            out.copy_from_slice(b"ping");
            Ok(())
        })
        .unwrap()
        .is_some()
    );
    a.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut received = None;
    while received.is_none() {
        assert!(Instant::now() < deadline, "idle worker wakeup timed out");
        let _ = b
            .poll_fast_batch(
                8,
                &mut |h, payload| {
                    received = Some((h.kind, payload.to_vec()));
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        std::thread::yield_now();
    }
    assert_eq!(received, Some((Kind::Data, b"ping".to_vec())));
}

#[test]
fn poll_fast_batch_drains_burst_and_releases_slabs_on_error() {
    let (mut a, mut b) = spawn_stream_pair(200);
    let payload = vec![0xA5u8; 1024];
    for seq in 0..16u64 {
        let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 9);
        hdr.request = seq;
        hdr.total = payload.len() as u64;
        hdr.length = payload.len() as u32;
        assert!(
            a.try_submit_with(&hdr, &mut |out| {
                out.copy_from_slice(&payload);
                Ok(())
            })
            .unwrap()
            .is_some()
        );
    }
    a.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got = Vec::new();
    while got.len() < 8 {
        assert!(Instant::now() < deadline, "burst delivery timed out");
        let err = b.poll_fast_batch(
            16,
            &mut |h, data| {
                assert_eq!(data, payload.as_slice());
                if got.len() == 4 {
                    return Err(Error::Disconnected);
                }
                got.push(h.request);
                Ok(true)
            },
            &mut |_| Ok(()),
        );
        if err.is_err() {
            break;
        }
        std::thread::yield_now();
    }
    // A callback error must leave the remaining frames readable.
    while got.len() < 16 {
        assert!(Instant::now() < deadline, "post-error drain timed out");
        let _ = b
            .poll_fast_batch(
                16,
                &mut |h, data| {
                    assert_eq!(data, payload.as_slice());
                    got.push(h.request);
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        std::thread::yield_now();
    }
    assert_eq!(got, (0..16).collect::<Vec<_>>());
    let RingKind::Direct(rb) = &b.mode else {
        unreachable!();
    };
    assert!(!b.has_pending_rx());
    assert!(
        rb.slab_live
            .iter()
            .all(|s| s.val.load(Ordering::Acquire) == 0)
    );
}

#[test]
fn coalesced_writev_round_trip() {
    let (mut a, mut b) = spawn_stream_pair(200);
    let mut data_hdr = FrameHeader::control(Kind::Data, 0, 1, 1);
    data_hdr.total = 4;
    data_hdr.length = 4;
    for _ in 0..16 {
        assert!(
            a.try_submit_with(&data_hdr, &mut |out| {
                out.copy_from_slice(b"abcd");
                Ok(())
            })
            .unwrap()
            .is_some()
        );
    }
    a.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut count = 0usize;
    while count < 16 {
        assert!(
            Instant::now() < deadline,
            "batched stream delivery timed out"
        );
        let _ = b
            .poll_fast_batch(
                16,
                &mut |_h, payload| {
                    assert_eq!(payload, b"abcd");
                    count += 1;
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        std::thread::yield_now();
    }
    assert_eq!(count, 16);
}

#[test]
fn zero_byte_frame_at_slab_end_and_zero_copy_tx() {
    use crate::memory::TxBufferRef;
    use std::sync::Arc;
    use usb4_proto::protocol::{FLAG_HEADER_CRC, MAX_FRAME};

    let (mut a, mut b) = spawn_stream_pair(200);

    // Zero-copy scatter-gather TX with FLAG_HEADER_CRC (before manual rx_tail injection,
    // since the worker thread caches its own rx_t cursor).
    let backing = Arc::new(vec![0x5Au8; 4096]);
    // SAFETY: `backing` Arc stays alive inside `TxBufferRef` until worker finishes writev.
    let zc =
        unsafe { TxBufferRef::from_raw_parts(backing.clone(), backing.as_ptr(), backing.len()) };
    let mut zc_hdr = FrameHeader::control(Kind::Data, 0, 1, 1);
    zc_hdr.flags = FLAG_HEADER_CRC;
    zc_hdr.total = backing.len() as u64;
    zc_hdr.length = backing.len() as u32;
    assert!(zc_hdr.length as usize <= MAX_FRAME);
    assert!(a.try_submit_zero_copy(&zc_hdr, zc).unwrap().is_some());
    a.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got_zc = false;
    while !got_zc {
        assert!(Instant::now() < deadline, "zero-copy tx timed out");
        let _ = b
            .poll_fast_batch(
                4,
                &mut |h, payload| {
                    assert_eq!(h.kind, Kind::Data);
                    assert_eq!(payload, backing.as_slice());
                    got_zc = true;
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        std::thread::yield_now();
    }

    // Construct a DirectRxSlot at exact offset RX_SLAB_BYTES with len == 0 (regression test).
    let RingKind::Direct(rb) = &b.mode else {
        unreachable!();
    };
    {
        let t = rb.rx_tail.val.load(Ordering::Acquire);
        let idx = t & (RING_CAP - 1);
        // SAFETY: test owns producer side after peer send has drained and no further sends occur.
        let slot = unsafe { &mut *rb.rx_slots[idx].get() };
        slot.kind = RxKind::Frame;
        slot.slab = 0;
        slot.start = RX_SLAB_BYTES;
        slot.len = 0;
        slot.header = FrameHeader::control(Kind::Ping, 0, 1, 1);
        rb.slab_live[0].val.fetch_add(1, Ordering::Relaxed);
        rb.rx_tail.val.store(t.wrapping_add(1), Ordering::Release);
    }
    let mut got_empty = false;
    b.poll_fast_batch(
        4,
        &mut |h, payload| {
            assert_eq!(h.kind, Kind::Ping);
            assert!(payload.is_empty());
            got_empty = true;
            Ok(true)
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(got_empty);
}

#[test]
fn express_control_preempts_queued_bulk_frames() {
    let (mut a, mut b) = spawn_stream_pair(200);
    let payload = vec![0x33u8; 4096];
    let mut bulk = FrameHeader::control(Kind::Data, 0, 1, 1);
    bulk.total = payload.len() as u64;
    bulk.length = payload.len() as u32;
    for seq in 0..4u64 {
        bulk.request = seq;
        assert!(
            a.try_submit_with(&bulk, &mut |out| {
                out.copy_from_slice(&payload);
                Ok(())
            })
            .unwrap()
            .is_some()
        );
    }
    let ctrl = FrameHeader::control(Kind::Ack, 0, 1, 1);
    assert!(a.can_submit_control());
    assert!(a.try_submit_with(&ctrl, &mut |_| Ok(())).unwrap().is_some());
    a.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut seen_data = 0usize;
    let mut seen_ctrl = false;
    while seen_data < 4 || !seen_ctrl {
        assert!(Instant::now() < deadline, "ctrl+bulk drain timed out");
        let _ = b
            .poll_fast_batch(
                16,
                &mut |h, data| {
                    if h.kind == Kind::Ack {
                        seen_ctrl = true;
                    } else {
                        assert_eq!(data, payload.as_slice());
                        seen_data += 1;
                    }
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        std::thread::yield_now();
    }
}

#[test]
fn worker_drains_published_batch_and_observes_doorbell_sequence() {
    // Keep the worker spinning so the batch stays staged until flush().
    let (mut a, mut b) = spawn_stream_pair(5_000_000);
    let payload = [0x6Bu8; 32];
    let frames = 8usize;
    for seq in 0..frames as u64 {
        let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 1);
        hdr.request = seq;
        hdr.total = payload.len() as u64;
        hdr.length = payload.len() as u32;
        assert!(
            a.try_submit_with(&hdr, &mut |out| {
                out.copy_from_slice(&payload);
                Ok(())
            })
            .unwrap()
            .is_some()
        );
    }
    a.flush().unwrap();
    let RingKind::Direct(ra) = &a.mode else {
        unreachable!();
    };
    let doorbell = ra.tx_tail.doorbell_seq.load(Ordering::Acquire);
    assert!(doorbell >= 1);
    assert!(
        doorbell <= frames as u64,
        "batch publication must coalesce frames, got {doorbell} doorbells for {frames} frames"
    );
    assert_eq!(ra.tx_tail.val.load(Ordering::Acquire), frames);
    assert_eq!(ra.tx_tail.doorbell_seq.load(Ordering::Acquire), doorbell);

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got = Vec::new();
    while got.len() < frames {
        assert!(Instant::now() < deadline, "batched worker drain timed out");
        let _ = b
            .poll_fast_batch(
                8,
                &mut |h, data| {
                    assert_eq!(data, &payload);
                    got.push(h.request);
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        std::thread::yield_now();
    }
    assert_eq!(got, (0..frames as u64).collect::<Vec<_>>());

    // Worker completion epochs flow through SlotEpochTracker with no heap allocation.
    while ra.tx_head.val.load(Ordering::Acquire) != frames {
        assert!(Instant::now() < deadline, "tx_head did not advance");
        std::thread::yield_now();
    }
    let mut completed = 0u64;
    while completed == 0 {
        completed += a.drain_completed_bytes();
        if completed == 0 {
            std::thread::yield_now();
        }
    }
    assert!(completed >= (frames * payload.len()) as u64);
    assert!(!a.tx_completions.has_pending());
}

#[test]
fn small_frames_publish_immediately_without_flush_and_preserve_order() {
    let (mut a, mut b) = spawn_stream_pair(5_000_000);
    let payloads = [
        vec![0x11u8; 64],
        vec![0x22u8; 4096],
        vec![0x33u8; 16 * 1024],
    ];
    let mut expected_wire_bytes = 0u64;
    for (seq, payload) in payloads.iter().enumerate() {
        let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 1);
        hdr.request = seq as u64;
        hdr.total = payload.len() as u64;
        hdr.length = payload.len() as u32;
        expected_wire_bytes += hdr.wire_len() as u64;
        assert!(
            a.try_submit_with(&hdr, &mut |out| {
                out.copy_from_slice(payload);
                Ok(())
            })
            .unwrap()
            .is_some()
        );
        let RingKind::Direct(ra) = &a.mode else {
            unreachable!();
        };
        // <= 16 KiB data-plane frames must publish their doorbell immediately even
        // without an explicit flush or a worker catch-up round trip.
        assert_eq!(ra.tx_tail.val.load(Ordering::Acquire), seq + 1);
        assert!(ra.tx_tail.doorbell_seq.load(Ordering::Acquire) > seq as u64);
    }

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got = 0usize;
    while got < payloads.len() {
        assert!(
            Instant::now() < deadline,
            "small immediate delivery timed out"
        );
        let _ = b
            .poll_fast_batch(
                payloads.len(),
                &mut |h, data| {
                    assert_eq!(h.request, got as u64);
                    assert_eq!(data, payloads[got].as_slice());
                    got += 1;
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        if got < payloads.len() {
            std::thread::yield_now();
        }
    }

    let RingKind::Direct(ra) = &a.mode else {
        unreachable!();
    };
    let ra = ra.clone();
    while ra.tx_head.val.load(Ordering::Acquire) != payloads.len() {
        assert!(Instant::now() < deadline, "tx_head did not advance");
        std::thread::yield_now();
    }
    let mut completed = 0u64;
    while completed < expected_wire_bytes {
        assert!(Instant::now() < deadline, "completion bytes timed out");
        let drained = a.drain_completed_bytes();
        completed += drained;
        if drained == 0 {
            std::thread::yield_now();
        }
    }
    assert_eq!(completed, expected_wire_bytes);
    assert!(!a.tx_completions.has_pending());
    assert!(!a.tx_completions.has_ready());
    let drained_epoch = a.tx_completions.expected_epoch();
    assert!(drained_epoch >= 1 && drained_epoch <= payloads.len() as u64);
    assert_eq!(a.drain_completed_bytes(), 0);
    assert_eq!(a.tx_completions.expected_epoch(), drained_epoch);
}

#[test]
fn drain_completed_bytes_skips_empty_tracker_and_counts_fallback_exactly() {
    let (mut a, _b) = spawn_stream_pair(50_000);
    let RingKind::Direct(ra) = &a.mode else {
        unreachable!();
    };
    let ra = ra.clone();
    assert_eq!(a.tx_completions.expected_epoch(), 0);
    for _ in 0..8 {
        assert_eq!(a.drain_completed_bytes(), 0);
    }
    assert_eq!(a.tx_completions.expected_epoch(), 0);
    assert_eq!(ra.tx_completed_bytes.load(Ordering::Acquire), 0);
    // Overflow fallback bytes are accounted once and independent of tracker slots.
    ra.tx_completed_bytes.fetch_add(1234, Ordering::Release);
    assert_eq!(a.drain_completed_bytes(), 1234);
    assert_eq!(a.drain_completed_bytes(), 0);
    assert_eq!(ra.tx_completed_bytes.load(Ordering::Acquire), 0);
}
