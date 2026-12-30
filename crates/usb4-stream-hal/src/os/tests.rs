use super::*;
use std::os::unix::net::UnixStream;

#[test]
fn wake_channel_wait_and_drain() {
    let ch = WakeChannel::new().unwrap();
    let mut pfd = [libc::pollfd {
        fd: ch.read_fd(),
        events: libc::POLLIN,
        revents: 0,
    }];
    assert_eq!(wait_fds(&mut pfd, Duration::from_micros(200)).unwrap(), 0);
    ch.wake();
    assert_eq!(wait_fds(&mut pfd, Duration::from_millis(50)).unwrap(), 1);
    assert_ne!(pfd[0].revents & libc::POLLIN, 0);
    ch.drain();
    assert_eq!(wait_fds(&mut pfd, Duration::from_micros(200)).unwrap(), 0);
}

#[test]
fn shared_mem_fd_allocates_and_maps() {
    let fd = create_shared_mem_fd(c"u4rd-os-test", 4096).unwrap();
    // SAFETY: `fd` is a valid shared memory descriptor of 4096 bytes.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            4096,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd.as_raw_fd(),
            0,
        )
    };
    assert_ne!(ptr, libc::MAP_FAILED);
    // SAFETY: `ptr` is valid for 4096 bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(b"u4rd".as_ptr(), ptr.cast::<u8>(), 4);
        let mut out = [0u8; 4];
        std::ptr::copy_nonoverlapping(ptr.cast::<u8>(), out.as_mut_ptr(), 4);
        assert_eq!(&out, b"u4rd");
        libc::munmap(ptr, 4096);
    }
}

#[test]
fn unix_peer_uid_matches_current_euid() {
    let (a, _b) = UnixStream::pair().unwrap();
    let uid = peer_uid(a.as_raw_fd()).unwrap();
    // SAFETY: `geteuid` has no preconditions.
    let euid = unsafe { libc::geteuid() };
    assert_eq!(uid, euid);
}
