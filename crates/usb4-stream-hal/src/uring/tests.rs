use super::*;
use crate::TransportKind;
use crate::{Event, StreamTransport};
use std::os::{fd::OwnedFd, unix::net::UnixStream};
use std::time::{Duration, Instant};
use usb4_proto::protocol::Kind;
use usb4_proto::protocol::{FrameHeader, Packet};

fn is_uring_unavailable(err: &Error) -> bool {
    match err {
        Error::Io(io) => {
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

fn pair() -> Option<(UringLink, UringLink)> {
    let (a, b) = UnixStream::pair().unwrap();
    let caps = LinkCapabilities {
        peer: 1,
        speed_mbps: 40_000,
        rx_speed_mbps: 0,
        controller_group: 0,
        transport_kind: TransportKind::Emulated,
        kernel_copies: false,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    };
    let open = |socket| match UringLink::from_file(File::from(OwnedFd::from(socket)), caps, false) {
        Ok(link) => Some(link),
        Err(err) if is_uring_unavailable(&err) => {
            eprintln!("skipping io_uring test: {err}");
            None
        }
        Err(err) => panic!("failed to initialize io_uring link: {err}"),
    };
    Some((open(a)?, open(b)?))
}

#[test]
fn fixed_buffer_completion_and_cancel() {
    let Some((mut tx, mut rx)) = pair() else {
        return;
    };
    let mut header = FrameHeader::control(Kind::Data, 0, 1, 1);
    header.total = 8192;
    let packet = Packet::new(header, &[17; 8192]).unwrap();
    assert_eq!(tx.try_submit(&packet).unwrap(), Some(1));
    tx.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let (mut sent, mut received) = (false, false);
    while !sent || !received {
        assert!(Instant::now() < deadline, "io_uring completion deadline");
        if let Some(Event::Sent(id, bytes)) = tx.poll().unwrap() {
            assert_eq!((id, bytes), (1, packet.header.wire_len()));
            sent = true;
        }
        if let Some(Event::Received(packet)) = rx.poll().unwrap() {
            assert_eq!(packet.data(), &[17; 8192]);
            received = true;
        }
        std::thread::yield_now();
    }
    assert!(rx.poll().unwrap().is_none());
    assert!(rx.active[0] || rx.active[2]);
    rx.shutdown().unwrap();
    assert!(rx.ring.is_none() && rx.leases.iter().all(Option::is_none));
}

#[test]
fn peer_loss_reports_poll_error() {
    let Some((mut left, right)) = pair() else {
        return;
    };
    left.wait[0] = true;
    assert!(left.poll().unwrap().is_none());
    assert!(left.active[2]);
    drop(right);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        assert!(Instant::now() < deadline, "io_uring poll-error deadline");
        match left.poll() {
            Err(Error::Io(error)) if error.raw_os_error() == Some(libc::EPIPE) => break,
            Ok(None) => std::thread::yield_now(),
            _ => panic!("expected error readiness on the retired peer"),
        }
    }
    left.shutdown().unwrap();
}

#[test]
fn ping_pong_tx_and_ring_fd_wakeup() {
    let Some((mut tx, mut rx)) = pair() else {
        return;
    };
    assert_ne!(rx.raw_fd(), Some(rx.file.as_raw_fd()));
    assert!(!rx.has_pending_tx());
    // Arm RX ReadFixed so ring_fd wakes when data arrives.
    assert!(rx.poll().unwrap().is_none());
    let mut h = FrameHeader::control(Kind::Data, 0, 1, 1);
    h.total = 4096;
    let p = Packet::new(h, &[0x42; 4096]).unwrap();
    assert_eq!(tx.try_submit(&p).unwrap(), Some(1));
    tx.flush().unwrap();
    // Second packet must encode into the alternate ping-pong TX half while first may be in flight.
    assert_eq!(tx.try_submit(&p).unwrap(), Some(2));
    let mut pfd = libc::pollfd {
        fd: rx.raw_fd().unwrap(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: valid single initialized pollfd.
    let ready = unsafe { libc::poll(&mut pfd, 1, 1000) };
    assert!(ready > 0 && (pfd.revents & libc::POLLIN) != 0);
    let mut got = 0usize;
    let deadline = Instant::now() + Duration::from_secs(2);
    while got < 2 {
        assert!(Instant::now() < deadline, "ping-pong batch deadline");
        let _ = rx
            .poll_fast_batch(
                8,
                &mut |_h, payload| {
                    assert_eq!(payload, &[0x42; 4096]);
                    got += 1;
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        let _ = tx.poll().unwrap();
        tx.flush().unwrap();
    }
    tx.shutdown().unwrap();
    rx.shutdown().unwrap();
}

#[test]
fn linked_poll_then_read_delivers_data() {
    let Some((mut tx, mut rx)) = pair() else {
        return;
    };
    rx.wait[0] = true;
    assert!(rx.poll().unwrap().is_none());
    assert!(rx.active[2] && rx.active[0]);
    let mut h = FrameHeader::control(Kind::Data, 0, 1, 1);
    h.total = 64;
    let p = Packet::new(h, &[0x7E; 64]).unwrap();
    assert!(tx.try_submit(&p).unwrap().is_some());
    tx.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got = false;
    while !got {
        assert!(Instant::now() < deadline, "linked poll+read deadline");
        let _ = rx
            .poll_fast_batch(
                4,
                &mut |_h, data| {
                    assert_eq!(data, &[0x7E; 64]);
                    got = true;
                    Ok(true)
                },
                &mut |_| Ok(()),
            )
            .unwrap();
        std::thread::yield_now();
    }
    tx.shutdown().unwrap();
    rx.shutdown().unwrap();
}

#[test]
fn multi_frame_read_drains_via_poll_fast_without_stall() {
    let Some((mut tx, mut rx)) = pair() else {
        return;
    };
    for seq in 0..2u64 {
        let mut h = FrameHeader::control(Kind::Data, 0, 1, 1);
        h.request = seq;
        h.total = 128;
        let p = Packet::new(h, &[seq as u8 + 1; 128]).unwrap();
        assert!(tx.try_submit(&p).unwrap().is_some());
    }
    tx.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got = Vec::new();
    while got.len() < 2 {
        assert!(Instant::now() < deadline, "multi-frame poll_fast stalled");
        let _ = rx
            .poll_fast(&mut |h, data| {
                assert_eq!(data, &[h.request as u8 + 1; 128]);
                got.push(h.request);
                Ok(true)
            })
            .unwrap();
        std::thread::yield_now();
    }
    assert_eq!(got, vec![0, 1]);
    tx.shutdown().unwrap();
    rx.shutdown().unwrap();
}
