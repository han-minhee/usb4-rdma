use super::*;
use crate::TransportKind;
use std::os::{fd::OwnedFd, unix::net::UnixStream};
use std::time::{Duration, Instant};
use usb4_proto::{
    Error,
    protocol::{FrameHeader, Kind},
};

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

#[cfg(all(target_os = "linux", feature = "uring"))]
mod uring_worker_tests {
    use super::*;
    use crate::memory::TxBufferRef;
    use std::sync::Arc;
    use usb4_proto::protocol::{FLAG_HEADER_CRC, MAX_FRAME};

    fn is_uring_unavailable(err: &usb4_proto::Error) -> bool {
        match err {
            usb4_proto::Error::Io(io) => {
                matches!(
                    io.raw_os_error(),
                    Some(libc::ENOSYS | libc::EACCES | libc::EPERM)
                ) || matches!(
                    io.kind(),
                    std::io::ErrorKind::Unsupported | std::io::ErrorKind::PermissionDenied
                )
            }
            _ => false,
        }
    }

    fn spawn_uring_pair(spin_us: u64) -> Option<(ThreadedLink, ThreadedLink)> {
        let (a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        let link_a = match ThreadedLink::spawn_uring_pinned(
            std::fs::File::from(OwnedFd::from(a)),
            test_caps(1),
            spin_us,
            false,
            None,
        ) {
            Ok(link) => link,
            Err(err) if is_uring_unavailable(&err) => {
                eprintln!("skipping io_uring worker test: {err}");
                return None;
            }
            Err(err) => panic!("failed to spawn io_uring link: {err}"),
        };
        let link_b = match ThreadedLink::spawn_uring_pinned(
            std::fs::File::from(OwnedFd::from(b)),
            test_caps(0),
            spin_us,
            false,
            None,
        ) {
            Ok(link) => link,
            Err(err) if is_uring_unavailable(&err) => {
                eprintln!("skipping io_uring worker test: {err}");
                return None;
            }
            Err(err) => panic!("failed to spawn io_uring link: {err}"),
        };
        Some((link_a, link_b))
    }

    #[test]
    fn uring_direct_zero_copy_ctrl_preemption_and_idle_wake() {
        let Some((mut a, mut b)) = spawn_uring_pair(50) else {
            return;
        };
        std::thread::sleep(Duration::from_millis(5));
        let RingKind::Direct(ra) = &a.mode else {
            unreachable!();
        };
        let RingKind::Direct(rb) = &b.mode else {
            unreachable!();
        };
        assert!(ra.worker_sleeping.load(Ordering::Acquire));
        assert!(rb.worker_sleeping.load(Ordering::Acquire));
        let rb = rb.clone();

        let backing = Arc::new(vec![0x5Au8; 65_536]);
        for seq in 0..4u64 {
            // SAFETY: `backing` Arc stays alive inside `TxBufferRef` until write CQE retires.
            let zc = unsafe {
                TxBufferRef::from_raw_parts(backing.clone(), backing.as_ptr(), backing.len())
            };
            let mut h = FrameHeader::control(Kind::Data, 0, 1, 7);
            h.flags = FLAG_HEADER_CRC;
            h.request = seq;
            h.total = backing.len() as u64;
            h.length = backing.len() as u32;
            assert!(h.wire_len() <= MAX_FRAME);
            assert!(a.try_submit_zero_copy(&h, zc).unwrap().is_some());
        }
        let ctrl = FrameHeader::control(Kind::Ack, 0, 1, 7);
        assert!(a.try_submit_with(&ctrl, &mut |_| Ok(())).unwrap().is_some());
        a.flush().unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut seen_data = 0usize;
        let mut seen_ctrl = false;
        let mut first_was_ctrl = None;
        while seen_data < 4 || !seen_ctrl {
            assert!(Instant::now() < deadline, "uring direct drain timed out");
            let _ = b
                .poll_fast_batch(
                    16,
                    &mut |h, payload| {
                        if h.kind == Kind::Ack {
                            first_was_ctrl.get_or_insert(true);
                            seen_ctrl = true;
                        } else {
                            first_was_ctrl.get_or_insert(false);
                            assert_eq!(payload.len(), backing.len());
                            assert_eq!(payload, backing.as_slice());
                            seen_data += 1;
                        }
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        assert_eq!(first_was_ctrl, Some(true));
        let deadline_tx = Instant::now() + Duration::from_secs(2);
        let mut completed = 0u64;
        while completed < 4 * 65_536 {
            assert!(
                Instant::now() < deadline_tx,
                "uring direct tx bytes timed out"
            );
            completed += a.drain_completed_bytes();
            std::thread::yield_now();
        }
        assert!(
            rb.slab_live
                .iter()
                .all(|s| s.val.load(Ordering::Acquire) == 0)
        );
        a.shutdown().unwrap();
        b.shutdown().unwrap();
    }

    #[test]
    fn uring_direct_burst_rotates_slabs_cleanly() {
        let Some((mut a, mut b)) = spawn_uring_pair(200) else {
            return;
        };
        let payload = vec![0x3Cu8; 65_536];
        let total = 24usize;
        let mut sent = 0usize;
        let mut got = 0usize;
        let deadline = Instant::now() + Duration::from_secs(5);
        while got < total {
            assert!(Instant::now() < deadline, "uring burst rotation timed out");
            while sent < total {
                let mut h = FrameHeader::control(Kind::Data, 0, 1, 9);
                h.flags = FLAG_HEADER_CRC;
                h.request = sent as u64;
                h.total = payload.len() as u64;
                h.length = payload.len() as u32;
                let res = a
                    .try_submit_with(&h, &mut |out| {
                        out.copy_from_slice(&payload);
                        Ok(())
                    })
                    .unwrap();
                if res.is_none() {
                    break;
                }
                sent += 1;
            }
            a.flush().unwrap();
            let _ = b
                .poll_fast_batch(
                    16,
                    &mut |h, data| {
                        assert_eq!(h.request, got as u64);
                        assert_eq!(data, payload.as_slice());
                        got += 1;
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        a.shutdown().unwrap();
        b.shutdown().unwrap();
    }
}

mod tcp_worker_tests {
    use super::*;
    use crate::Event;
    use crate::memory::TxBufferRef;
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use usb4_proto::protocol::{FLAG_HEADER_CRC, MAX_FRAME};

    fn run_tcp_pair_round_trip(use_uring: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_t = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            crate::usb4_ip::configure_tcp_socket(&s).unwrap();
            s
        });
        let cli = TcpStream::connect(addr).unwrap();
        crate::usb4_ip::configure_tcp_socket(&cli).unwrap();
        let srv = srv_t.join().unwrap();

        let mut a =
            ThreadedLink::spawn_tcp_pinned(cli, test_caps(1), 100, use_uring, false, None).unwrap();
        let mut b =
            ThreadedLink::spawn_tcp_pinned(srv, test_caps(0), 100, use_uring, false, None).unwrap();

        let backing = Arc::new(vec![0x7Du8; 65_536]);
        for seq in 0..4u64 {
            // SAFETY: `backing` Arc stays live inside `TxBufferRef` until TX completes.
            let zc = unsafe {
                TxBufferRef::from_raw_parts(backing.clone(), backing.as_ptr(), backing.len())
            };
            let mut h = FrameHeader::control(Kind::Data, 0, 1, 7);
            h.flags = FLAG_HEADER_CRC;
            h.request = seq;
            h.total = backing.len() as u64;
            h.length = backing.len() as u32;
            assert!(h.wire_len() <= MAX_FRAME);
            assert!(a.try_submit_zero_copy(&h, zc).unwrap().is_some());
        }
        let ctrl = FrameHeader::control(Kind::Ack, 0, 1, 7);
        assert!(a.try_submit_with(&ctrl, &mut |_| Ok(())).unwrap().is_some());
        a.flush().unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut seen_data = 0usize;
        let mut seen_ctrl = false;
        while seen_data < 4 || !seen_ctrl {
            assert!(Instant::now() < deadline, "tcp worker round trip timed out");
            let _ = b
                .poll_fast_batch(
                    16,
                    &mut |h, payload| {
                        if h.kind == Kind::Ack {
                            seen_ctrl = true;
                        } else {
                            assert_eq!(payload, backing.as_slice());
                            seen_data += 1;
                        }
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        a.shutdown().unwrap();
        b.shutdown().unwrap();
    }

    #[test]
    fn tcp_dual_socket_round_trip() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_t = std::thread::spawn(move || {
            let (bulk, _) = listener.accept().unwrap();
            let (ctrl, _) = listener.accept().unwrap();
            crate::usb4_ip::configure_tcp_socket(&bulk).unwrap();
            crate::usb4_ip::configure_tcp_express_socket(&ctrl).unwrap();
            (bulk, ctrl)
        });
        let cli_bulk = TcpStream::connect(addr).unwrap();
        let cli_ctrl = TcpStream::connect(addr).unwrap();
        crate::usb4_ip::configure_tcp_socket(&cli_bulk).unwrap();
        crate::usb4_ip::configure_tcp_express_socket(&cli_ctrl).unwrap();
        let (srv_bulk, srv_ctrl) = srv_t.join().unwrap();

        let mut a = ThreadedLink::spawn_tcp_dual_pinned(
            cli_bulk,
            Some(cli_ctrl),
            test_caps(1),
            100,
            false,
            false,
            None,
        )
        .unwrap();
        let mut b = ThreadedLink::spawn_tcp_dual_pinned(
            srv_bulk,
            Some(srv_ctrl),
            test_caps(0),
            100,
            false,
            false,
            None,
        )
        .unwrap();

        let backing = Arc::new(vec![0x5Au8; 65_536]);
        for seq in 0..8u64 {
            // SAFETY: `backing` Arc stays live inside `TxBufferRef` until TX completes.
            let zc = unsafe {
                TxBufferRef::from_raw_parts(backing.clone(), backing.as_ptr(), backing.len())
            };
            let mut h = FrameHeader::control(Kind::Data, 0, 1, 9);
            h.flags = FLAG_HEADER_CRC;
            h.request = seq;
            h.total = backing.len() as u64;
            h.length = backing.len() as u32;
            assert!(a.try_submit_zero_copy(&h, zc).unwrap().is_some());
        }
        let ctrl = FrameHeader::control(Kind::Ack, 0, 1, 9);
        assert!(a.try_submit_with(&ctrl, &mut |_| Ok(())).unwrap().is_some());
        a.flush().unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut seen_data = 0usize;
        let mut seen_ctrl = false;
        while seen_data < 8 || !seen_ctrl {
            assert!(Instant::now() < deadline, "dual tcp round trip timed out");
            let _ = b
                .poll_fast_batch(
                    32,
                    &mut |h, payload| {
                        if h.kind == Kind::Ack {
                            seen_ctrl = true;
                        } else {
                            assert_eq!(payload, backing.as_slice());
                            seen_data += 1;
                        }
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        a.shutdown().unwrap();
        b.shutdown().unwrap();
    }

    #[test]
    fn tcp_dual_socket_express_bypasses_saturated_bulk_and_detects_close() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_t = std::thread::spawn(move || {
            let (bulk, _) = listener.accept().unwrap();
            let (ctrl, _) = listener.accept().unwrap();
            crate::usb4_ip::configure_tcp_socket(&bulk).unwrap();
            crate::usb4_ip::configure_tcp_express_socket(&ctrl).unwrap();
            (bulk, ctrl)
        });
        let cli_bulk = TcpStream::connect(addr).unwrap();
        let cli_ctrl = TcpStream::connect(addr).unwrap();
        crate::usb4_ip::configure_tcp_socket(&cli_bulk).unwrap();
        crate::usb4_ip::configure_tcp_express_socket(&cli_ctrl).unwrap();
        let (srv_bulk, srv_ctrl) = srv_t.join().unwrap();

        let mut a = ThreadedLink::spawn_tcp_dual_pinned(
            cli_bulk,
            Some(cli_ctrl),
            test_caps(1),
            100,
            false,
            false,
            None,
        )
        .unwrap();
        let mut b = ThreadedLink::spawn_tcp_dual_pinned(
            srv_bulk,
            Some(srv_ctrl),
            test_caps(0),
            100,
            false,
            false,
            None,
        )
        .unwrap();

        // Fill bulk TX ring without polling `b` for data first, then send an express Ack.
        let backing = Arc::new(vec![0x33u8; 65_536]);
        let mut sent_bulk = 0usize;
        for seq in 0..16u64 {
            // SAFETY: `backing` Arc stays live inside `TxBufferRef` until TX completes.
            let zc = unsafe {
                TxBufferRef::from_raw_parts(backing.clone(), backing.as_ptr(), backing.len())
            };
            let mut h = FrameHeader::control(Kind::Data, 0, 1, 10);
            h.flags = FLAG_HEADER_CRC;
            h.request = seq;
            h.total = backing.len() as u64;
            h.length = backing.len() as u32;
            if a.try_submit_zero_copy(&h, zc).unwrap().is_some() {
                sent_bulk += 1;
            }
        }
        assert!(sent_bulk > 0);
        // Let bulk frames queue inside `b`'s bulk rx_slots before sending express Ack.
        std::thread::sleep(Duration::from_millis(15));
        let ctrl = FrameHeader::control(Kind::Ack, 0, 1, 10);
        assert!(a.try_submit_with(&ctrl, &mut |_| Ok(())).unwrap().is_some());
        std::thread::sleep(Duration::from_millis(10));

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut first_kind = None;
        let mut seen_ctrl = false;
        while !seen_ctrl {
            assert!(Instant::now() < deadline, "express frame timed out");
            let _ = b
                .poll_fast_batch(
                    16,
                    &mut |h, _| {
                        first_kind.get_or_insert(h.kind);
                        if h.kind == Kind::Ack {
                            seen_ctrl = true;
                        }
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        assert_eq!(first_kind, Some(Kind::Ack));
        // Closing `a` must propagate fail-stop closure to `b`.
        a.shutdown().unwrap();
        let close_deadline = Instant::now() + Duration::from_secs(3);
        let mut closed = false;
        while !closed && Instant::now() < close_deadline {
            match b.poll_fast_batch(16, &mut |_, _| Ok(true), &mut |ev| {
                if matches!(ev, Event::Closed) {
                    closed = true;
                }
                Ok(())
            }) {
                Ok(_) => std::thread::yield_now(),
                Err(_) => closed = true,
            }
        }
        assert!(closed, "closing dual tcp peer must close receiver");
        let _ = b.shutdown();
    }

    #[test]
    fn tcp_direct_socket_worker_round_trip() {
        run_tcp_pair_round_trip(false);
    }

    #[cfg(all(target_os = "linux", feature = "uring"))]
    #[test]
    fn tcp_direct_uring_worker_round_trip() {
        run_tcp_pair_round_trip(true);
    }
}
