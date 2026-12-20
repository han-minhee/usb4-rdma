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
