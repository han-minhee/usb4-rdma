//! USB4-IP (`thunderbolt-net` / macOS Thunderbolt Bridge) transport and peer discovery.
//!
//! Frames `U4RD` wire packets over tuned `TCP_NODELAY` sockets on USB4 / Thunderbolt IP
//! interfaces, supporting IPv4, IPv6, and scoped link-local IPv6 (`fe80::...%ifname`),
//! plus lightweight UDP beacon discovery for zero-config two-node setups.

use crate::{LinkCapabilities, TransportKind, stream::StreamLink};
use std::{
    io::{self, Read, Write},
    net::TcpStream,
    os::fd::{AsRawFd, RawFd},
};
use usb4_proto::Result;

mod addr;
mod beacon;
mod discovery;
mod lanes;
mod tuning;

#[cfg(test)]
mod tests;

pub use addr::{
    accept_one, bind_listener_for_peer, bind_listener_for_peer_on_iface, bind_socket_to_iface,
    connect_tcp_peer, connect_tcp_peer_on_iface, connect_tcp_with_addr,
    connect_tcp_with_addr_on_iface, resolve_socket_addrs, split_host_port,
};
pub use beacon::{accept_one_or_beacon, discover_peer_beacon};
pub use discovery::{
    Usb4IpInterface, discover_interfaces, parse_macos_hardware_ports, parse_macos_ifconfig_active,
    parse_macos_ifconfig_info, parse_macos_thunderbolt_speeds,
};
pub use lanes::{
    TcpLaneSet, accept_tcp_lanes, accept_tcp_sub_lanes, connect_tcp_lanes,
    connect_tcp_lanes_on_iface, connect_tcp_sub_lanes,
};
pub use tuning::{
    TcpTuning, configure_tcp_express_socket, configure_tcp_socket, configure_tcp_socket_tuned,
    inspect_usb4_ip_tuning, quickack_enabled, rearm_quickack,
};

pub const DEFAULT_TCP_PORT: u16 = 19400;
pub const DEFAULT_DISCOVERY_PORT: u16 = 19399;

/// Non-blocking `TcpStream` wrapper implementing `StreamIo`.
pub struct TcpStreamIo {
    stream: TcpStream,
}

impl TcpStreamIo {
    pub fn new(stream: TcpStream) -> Result<Self> {
        configure_tcp_socket(&stream)?;
        Ok(Self { stream })
    }

    pub fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

impl Read for TcpStreamIo {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buf)
    }
}

impl Write for TcpStreamIo {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Wrap an established `TcpStream` as a `StreamLink` carrying `U4RD` frames over USB4-IP.
pub fn open_link(
    stream: TcpStream,
    mut caps: LinkCapabilities,
    rx_cap: usize,
) -> Result<StreamLink> {
    caps.transport_kind = TransportKind::Usb4Ip;
    caps.kernel_copies = true;
    caps.fixed_buffers = false;
    caps.sqpoll = false;
    caps.zero_copy_dma = false;
    let io = TcpStreamIo::new(stream)?;
    let fd = io.as_raw_fd();
    Ok(StreamLink::with_capacities(Box::new(io), caps, 64, rx_cap).with_raw_fd(fd))
}
