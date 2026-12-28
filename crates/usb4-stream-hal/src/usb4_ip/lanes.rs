use super::{
    addr::{accept_one, connect_with_optional_bind_on_iface},
    tuning::{configure_tcp_express_socket, configure_tcp_socket},
};
use std::{
    io::{Read, Write},
    net::{IpAddr, SocketAddr, TcpListener, TcpStream},
    time::{Duration, Instant},
};
use usb4_proto::{Error, Result};

const LANE_MAGIC: [u8; 4] = *b"U4LN";
const LANE_VERSION: u16 = 1;
const LANE_BYTES: usize = 16;
pub(super) const LANE_FLAG_EXPRESS: u8 = 0x80;

pub(super) fn encode_lane_header(epoch: u64, lane_idx: u8, total_lanes: u8) -> [u8; LANE_BYTES] {
    let mut b = [0u8; LANE_BYTES];
    b[0..4].copy_from_slice(&LANE_MAGIC);
    b[4..6].copy_from_slice(&LANE_VERSION.to_le_bytes());
    b[6] = lane_idx;
    b[7] = total_lanes;
    b[8..16].copy_from_slice(&epoch.to_le_bytes());
    b
}

fn decode_lane_header(b: &[u8; LANE_BYTES]) -> Result<(u64, u8, u8)> {
    if b[0..4] != LANE_MAGIC {
        return Err(Error::Protocol("invalid USB4-IP sub-lane magic"));
    }
    let version = u16::from_le_bytes([b[4], b[5]]);
    if version != LANE_VERSION {
        return Err(Error::Protocol("unsupported USB4-IP sub-lane version"));
    }
    let lane_idx = b[6];
    let total_lanes = b[7];
    let epoch = u64::from_le_bytes(b[8..16].try_into().unwrap());
    Ok((epoch, lane_idx, total_lanes))
}

/// Extra bulk sub-lanes (`1..total_lanes`) and optional paired express sockets (`0..total_lanes`).
pub struct TcpLaneSet {
    pub extra_bulk: Vec<TcpStream>,
    pub express: Vec<Option<TcpStream>>,
}

/// Accept bulk sub-lanes `1..total_lanes` and optional express control sockets `0..total_lanes`
/// (`lane_idx | 0x80`) on the same listener, tolerating arbitrary arrival order.
pub fn accept_tcp_lanes(
    listener: &TcpListener,
    expected_peer_ip: Option<IpAddr>,
    epoch: u64,
    total_lanes: usize,
    want_express: bool,
    timeout: Duration,
) -> Result<TcpLaneSet> {
    let expected_bulk = total_lanes.saturating_sub(1);
    let expected_express = if want_express { total_lanes } else { 0 };
    let expected_total = expected_bulk + expected_express;
    if expected_total == 0 {
        return Ok(TcpLaneSet {
            extra_bulk: Vec::new(),
            express: (0..total_lanes).map(|_| None).collect(),
        });
    }
    let mut bulk_slots: Vec<Option<TcpStream>> = (0..expected_bulk).map(|_| None).collect();
    let mut express_slots: Vec<Option<TcpStream>> = (0..total_lanes).map(|_| None).collect();
    let deadline = Instant::now() + timeout;
    let mut filled = 0usize;
    while filled < expected_total {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        let mut stream = accept_one(listener, rem)?;
        if let Some(exp_ip) = expected_peer_ip
            && let Ok(peer) = stream.peer_addr()
            && peer.ip() != exp_ip
        {
            continue;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(rem))?;
        let mut hdr = [0u8; LANE_BYTES];
        stream.read_exact(&mut hdr)?;
        stream.set_read_timeout(None)?;
        let (pe, raw_lane, ptotal) = decode_lane_header(&hdr)?;
        let is_express = (raw_lane & LANE_FLAG_EXPRESS) != 0;
        let lane_idx = (raw_lane & !LANE_FLAG_EXPRESS) as usize;
        if pe != epoch || ptotal as usize != total_lanes || lane_idx >= total_lanes {
            return Err(Error::Protocol("USB4-IP sub-lane header mismatch"));
        }
        if is_express {
            if !want_express {
                return Err(Error::Protocol("unexpected USB4-IP express sub-lane"));
            }
            if express_slots[lane_idx].is_some() {
                return Err(Error::Protocol("duplicate USB4-IP express lane index"));
            }
            configure_tcp_express_socket(&stream)?;
            express_slots[lane_idx] = Some(stream);
        } else {
            if lane_idx == 0 {
                return Err(Error::Protocol("USB4-IP bulk lane 0 already established"));
            }
            let slot = lane_idx - 1;
            if bulk_slots[slot].is_some() {
                return Err(Error::Protocol("duplicate USB4-IP sub-lane index"));
            }
            configure_tcp_socket(&stream)?;
            bulk_slots[slot] = Some(stream);
        }
        filled += 1;
    }
    Ok(TcpLaneSet {
        extra_bulk: bulk_slots.into_iter().map(Option::unwrap).collect(),
        express: express_slots,
    })
}

/// Accept sub-lanes `1..total_lanes` on the same listener, ordered strictly by `lane_idx`.
pub fn accept_tcp_sub_lanes(
    listener: &TcpListener,
    expected_peer_ip: Option<IpAddr>,
    epoch: u64,
    total_lanes: usize,
    timeout: Duration,
) -> Result<Vec<TcpStream>> {
    Ok(accept_tcp_lanes(
        listener,
        expected_peer_ip,
        epoch,
        total_lanes,
        false,
        timeout,
    )?
    .extra_bulk)
}

/// Connect bulk sub-lanes `1..total_lanes` and optional express sockets `0..total_lanes`
/// (`lane_idx | 0x80`) to the same remote `SocketAddr`.
pub fn connect_tcp_lanes(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    epoch: u64,
    total_lanes: usize,
    want_express: bool,
    timeout: Duration,
) -> Result<TcpLaneSet> {
    connect_tcp_lanes_on_iface(
        remote,
        local_addr,
        None,
        epoch,
        total_lanes,
        want_express,
        timeout,
    )
}

/// Like [`connect_tcp_lanes`], optionally binding every sub-lane socket to `iface`.
pub fn connect_tcp_lanes_on_iface(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    iface: Option<&str>,
    epoch: u64,
    total_lanes: usize,
    want_express: bool,
    timeout: Duration,
) -> Result<TcpLaneSet> {
    let deadline = Instant::now() + timeout;
    let mut extra_bulk = Vec::with_capacity(total_lanes.saturating_sub(1));
    let mut express = Vec::with_capacity(total_lanes);
    for lane_idx in 1..total_lanes {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        let mut stream = connect_with_optional_bind_on_iface(remote, local_addr, iface, rem)?;
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(rem))?;
        let hdr = encode_lane_header(epoch, lane_idx as u8, total_lanes as u8);
        stream.write_all(&hdr)?;
        stream.flush()?;
        stream.set_write_timeout(None)?;
        configure_tcp_socket(&stream)?;
        extra_bulk.push(stream);
    }
    for lane_idx in 0..total_lanes {
        if !want_express {
            express.push(None);
            continue;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        let mut stream = connect_with_optional_bind_on_iface(remote, local_addr, iface, rem)?;
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(rem))?;
        let hdr = encode_lane_header(epoch, LANE_FLAG_EXPRESS | lane_idx as u8, total_lanes as u8);
        stream.write_all(&hdr)?;
        stream.flush()?;
        stream.set_write_timeout(None)?;
        configure_tcp_express_socket(&stream)?;
        express.push(Some(stream));
    }
    Ok(TcpLaneSet {
        extra_bulk,
        express,
    })
}

/// Connect sub-lanes `1..total_lanes` to the same remote `SocketAddr` and announce `U4LN`.
pub fn connect_tcp_sub_lanes(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    epoch: u64,
    total_lanes: usize,
    timeout: Duration,
) -> Result<Vec<TcpStream>> {
    Ok(connect_tcp_lanes(remote, local_addr, epoch, total_lanes, false, timeout)?.extra_bulk)
}
