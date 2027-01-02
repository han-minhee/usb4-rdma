pub mod affinity;
pub mod auto;
pub mod configfs;
pub mod memory;
pub mod nd2;
pub mod os;
pub mod power;
pub mod rdma_verbs;
pub mod stream;
pub mod threaded;
pub mod transport;
#[cfg(all(target_os = "linux", feature = "uring"))]
pub mod uring;
pub mod usb4_ip;

use usb4_proto::{
    NodeId, Result,
    protocol::{FrameHeader, Packet},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransportKind {
    Usb4Stream,
    ThunderboltRdma,
    WindowsNd2,
    Usb4Ip,
    Emulated,
}

impl TransportKind {
    /// Preference rank used by automatic path selection (higher is lower latency / preferred).
    pub const fn priority(self) -> u8 {
        match self {
            Self::ThunderboltRdma | Self::WindowsNd2 => 4,
            Self::Usb4Stream => 3,
            Self::Usb4Ip => 2,
            Self::Emulated => 1,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Usb4Stream => "usb4-stream",
            Self::ThunderboltRdma => "thunderbolt-rdma",
            Self::WindowsNd2 => "windows-nd2",
            Self::Usb4Ip => "usb4-ip",
            Self::Emulated => "emulated",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct LinkCapabilities {
    pub peer: NodeId,
    pub speed_mbps: u32,
    /// Optional receive-direction speed in Mbit/s (`0` means symmetric with `speed_mbps`).
    pub rx_speed_mbps: u32,
    pub controller_group: u64,
    pub transport_kind: TransportKind,
    /// True when the kernel stages payload through its own DMA buffers (e.g. USB4STREAM).
    pub kernel_copies: bool,
    pub fixed_buffers: bool,
    pub sqpoll: bool,
    /// True only for future kernel/hardware zero-copy DMA engines.
    pub zero_copy_dma: bool,
}

impl LinkCapabilities {
    #[inline]
    pub const fn tx_speed_mbps(&self) -> u32 {
        self.speed_mbps
    }

    #[inline]
    pub const fn effective_rx_speed_mbps(&self) -> u32 {
        if self.rx_speed_mbps > 0 {
            self.rx_speed_mbps
        } else {
            self.speed_mbps
        }
    }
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

    fn raw_fd(&self) -> Option<std::os::fd::RawFd> {
        None
    }

    /// True when the transport has buffered outgoing bytes waiting for `raw_fd` writability (`POLLOUT`).
    fn has_pending_tx(&self) -> bool {
        false
    }

    fn can_submit_direct(&self) -> bool {
        false
    }

    fn can_submit_data(&self) -> bool {
        self.can_submit_direct()
    }

    fn can_submit_control(&self) -> bool {
        self.can_submit_direct()
    }

    fn try_submit_with(
        &mut self,
        _header: &FrameHeader,
        _fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        Ok(None)
    }

    fn try_submit_zero_copy(
        &mut self,
        _header: &FrameHeader,
        _buf: crate::memory::TxBufferRef,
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

    /// Drain completed TX frame bytes without consuming RX frames (used during startup handshakes).
    fn drain_tx_completions(&mut self) -> u64 {
        self.drain_completed_bytes()
    }

    fn set_consumer_sleeping(&self, _sleeping: bool) {}

    fn has_pending_rx(&self) -> bool {
        false
    }

    fn drain_wake_fd(&self) {}

    /// True when polling inspects userspace rings (e.g. `io_uring` CQs) without
    /// calling a blocking or contended kernel syscall.
    fn spins_in_userspace(&self) -> bool {
        false
    }

    fn poll_fast_batch(
        &mut self,
        max: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
        on_event: &mut dyn FnMut(Event) -> Result<()>,
    ) -> Result<usize> {
        let mut count = 0;
        while count < max {
            match self.poll_fast(on_rx)? {
                FastPoll::Delivered => count += 1,
                FastPoll::Event(event) => {
                    on_event(event)?;
                    count += 1;
                }
                FastPoll::None => break,
            }
        }
        Ok(count)
    }
}

/// Cooperative exclusive ownership follows the opened device inode, including
/// across bind mounts. The kernel releases it when this descriptor closes.
pub fn claim_device(file: &std::fs::File) -> Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: flock operates only on the live owned FD and retains no pointers.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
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
