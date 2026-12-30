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
