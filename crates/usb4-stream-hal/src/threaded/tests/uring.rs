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
