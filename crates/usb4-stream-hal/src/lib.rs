pub mod configfs;
#[cfg(target_os = "macos")]
pub mod macos_doctor;
pub mod memory;
#[cfg(windows)]
pub mod ndv2;
pub mod stream;
#[cfg(target_os = "macos")]
pub mod tb_rdma;
pub mod tb_rdma_proto;
#[cfg(target_os = "linux")]
pub mod threaded;
#[cfg(all(feature = "uring", target_os = "linux"))]
pub mod uring;
#[cfg(windows)]
pub mod windows_doctor;

use usb4_proto::{
    NodeId, Result,
    protocol::{FrameHeader, Packet},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportKind {
    Usb4Stream,
    WindowsNdUsb4,
    MacOsTbRdma,
    Emulated,
}

#[derive(Clone, Copy, Debug)]
pub struct LinkCapabilities {
    pub peer: NodeId,
    pub speed_mbps: u32,
    pub controller_group: u64,
    pub transport_kind: TransportKind,
    /// True when the kernel stages payload through its own DMA buffers (e.g. USB4STREAM).
    pub kernel_copies: bool,
    pub fixed_buffers: bool,
    pub sqpoll: bool,
    /// True only for future kernel/hardware zero-copy DMA engines.
    pub zero_copy_dma: bool,
}

pub enum Event {
    /// Submission ID and number of wire bytes whose transport write completed.
    Sent(u64, usize),
    Received(Packet),
    Closed,
}

pub enum FastPoll {
    Event(Event),
    /// An incoming frame was consumed zero-copy directly from the transport buffer.
    Delivered,
    None,
}

/// Pluggable point-to-point reliable ordered link transport backend.
///
/// Linux `USB4STREAM` implements this via `StreamLink` (readiness) and `UringLink`
/// (`io_uring` fixed buffers). A future kernel zero-copy DMA backend can implement
/// this trait without altering router or IPC layers.
pub trait StreamTransport: Send {
    fn capabilities(&self) -> LinkCapabilities;
    fn try_submit(&mut self, packet: &Packet) -> Result<Option<u64>>;
    fn poll(&mut self) -> Result<Option<Event>>;
    /// Push staged outgoing wire bytes to the underlying transport without waiting for the next poll.
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    fn shutdown(&mut self) -> Result<()>;

    #[cfg(unix)]
    fn raw_fd(&self) -> Option<std::os::fd::RawFd> {
        None
    }

    fn can_submit_direct(&self) -> bool {
        false
    }

    fn can_submit_data(&self) -> bool {
        self.can_submit_direct()
    }

    fn try_submit_with(
        &mut self,
        _header: &FrameHeader,
        _fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        Ok(None)
    }

    fn poll_fast(
        &mut self,
        _on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        Ok(match self.poll()? {
            Some(e) => FastPoll::Event(e),
            None => FastPoll::None,
        })
    }

    /// Drain completed TX frame bytes tracked atomically outside `Event::Sent`.
    fn drain_completed_bytes(&mut self) -> u64 {
        0
    }

    fn set_consumer_sleeping(&self, _sleeping: bool) {}
}

/// Cooperative exclusive ownership follows the opened device inode, including
/// across bind mounts. The kernel releases it when this descriptor closes.
#[cfg(unix)]
pub fn claim_device(file: &std::fs::File) -> Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: flock operates only on the live owned FD and retains no pointers.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

/// Cooperative exclusive ownership on Windows via non-blocking byte-range lock.
#[cfg(windows)]
pub fn claim_device(file: &std::fs::File) -> Result<()> {
    use std::os::windows::io::AsRawHandle;

    const LOCKFILE_FAIL_IMMEDIATELY: u32 = 1;
    const LOCKFILE_EXCLUSIVE_LOCK: u32 = 2;

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        offset: u32,
        offset_high: u32,
        event: *mut std::ffi::c_void,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn LockFileEx(
            h_file: *mut std::ffi::c_void,
            dw_flags: u32,
            dw_reserved: u32,
            n_number_of_bytes_to_lock_low: u32,
            n_number_of_bytes_to_lock_high: u32,
            lp_overlapped: *mut Overlapped,
        ) -> i32;
    }

    let mut ov = Overlapped {
        internal: 0,
        internal_high: 0,
        offset: 0,
        offset_high: 0,
        event: std::ptr::null_mut(),
    };
    // SAFETY: `file.as_raw_handle()` is a live OS handle and `ov` is a valid stack OVERLAPPED.
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle().cast(),
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut ov,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod device_lock_tests {
    #[test]
    fn exclusive_descriptor_and_release() {
        let path = std::env::temp_dir().join(format!("u4rd-device-lock-{}", std::process::id()));
        let first = std::fs::File::create_new(&path).unwrap();
        let second = std::fs::File::open(&path).unwrap();
        super::claim_device(&first).unwrap();
        assert!(super::claim_device(&second).is_err());
        drop(first);
        super::claim_device(&second).unwrap();
        drop(second);
        std::fs::remove_file(path).unwrap();
    }
}
