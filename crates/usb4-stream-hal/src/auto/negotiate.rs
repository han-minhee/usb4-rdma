use super::*;

/// Outcome of `U4NK` negotiation over the bootstrap TCP connection.
pub enum NegotiatedTransport {
    Rdma(Box<crate::rdma_verbs::RdmaVerbsLink>),
    Usb4Ip {
        stream: TcpStream,
        caps: LinkCapabilities,
        agreed_lanes: usize,
        express: bool,
    },
}

/// Negotiate RDMA Verbs vs USB4-IP, multi-lane TCP count (`1..=8`), and optional express sockets.
#[allow(clippy::too_many_arguments)]
pub fn negotiate_over_tcp_ex(
    mut stream: TcpStream,
    mode: NegotiateMode,
    rdma_dev: Option<&str>,
    desired_lanes: usize,
    allow_express: bool,
    mut caps: LinkCapabilities,
    rx_cap: usize,
    timeout: Duration,
) -> Result<NegotiatedTransport> {
    let clamped_lanes = desired_lanes.clamp(1, 8) as u8;
    let express_flag = if allow_express {
        CAP_USB4_IP_EXPRESS
    } else {
        0
    };
    let local_ip = stream.local_addr().ok().map(|a| a.ip());
    let nd2_local = matches!(mode, NegotiateMode::Auto | NegotiateMode::Nd2Only)
        && cfg!(target_os = "windows")
        && crate::nd2::probe_nd2().available;
    let nd2_flag = if nd2_local { CAP_WINDOWS_ND2 } else { 0 };
    let pending = match mode {
        NegotiateMode::Usb4IpOnly | NegotiateMode::Nd2Only => None,
        NegotiateMode::RdmaOnly => Some(RdmaPendingEndpoint::prepare_for_local_ip(
            rdma_dev, local_ip, true,
        )?),
        NegotiateMode::Auto => {
            RdmaPendingEndpoint::prepare_for_local_ip(rdma_dev, local_ip, true).ok()
        }
    };

    let local_neg = match &pending {
        Some(p) => {
            let m = p.local_metadata();
            LinkNegotiation {
                mode,
                flags: if m.is_thunderbolt {
                    CAP_TB_RDMA
                } else {
                    CAP_IB_RDMA
                } | express_flag
                    | nd2_flag,
                qpn: m.qpn,
                psn: m.psn,
                lid: m.lid,
                mtu: m.mtu,
                gid_index: m.gid_index,
                gid: m.gid,
                device_guid: m.guid,
                speed_mbps: m.speed_mbps,
                desired_lanes: clamped_lanes,
                rx_speed_mbps: m.speed_mbps,
            }
        }
        None => LinkNegotiation {
            mode,
            flags: express_flag | nd2_flag,
            qpn: 0,
            psn: 0,
            lid: 0,
            mtu: 0,
            gid_index: 0,
            gid: [0; 16],
            device_guid: 0,
            speed_mbps: caps.tx_speed_mbps(),
            desired_lanes: clamped_lanes,
            rx_speed_mbps: caps.effective_rx_speed_mbps(),
        },
    };

    let deadline = std::time::Instant::now() + timeout;
    let remaining = || -> Result<Duration> {
        let rem = deadline.saturating_duration_since(std::time::Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        Ok(rem)
    };

    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(remaining()?))?;
    stream.set_write_timeout(Some(remaining()?))?;
    stream.set_nodelay(true)?;

    let out_bytes = local_neg.encode();
    stream.write_all(&out_bytes)?;
    stream.flush()?;

    let mut in_bytes = [0u8; NEG_BYTES];
    stream.set_read_timeout(Some(remaining()?))?;
    stream.read_exact(&mut in_bytes)?;
    let peer_neg = LinkNegotiation::decode(&in_bytes)?;

    let both_nd2 = (local_neg.flags & peer_neg.flags & CAP_WINDOWS_ND2) != 0;
    if mode == NegotiateMode::Nd2Only && !both_nd2 {
        return Err(Error::Config(
            "Windows NDv2 (windows-usb4-rdma) is not available on both peers".into(),
        ));
    }

    let same_rdma = (local_neg.flags & peer_neg.flags & (CAP_TB_RDMA | CAP_IB_RDMA)) != 0;
    let explicit_cross_rdma = (rdma_dev.is_some()
        || mode == NegotiateMode::RdmaOnly
        || peer_neg.mode == NegotiateMode::RdmaOnly)
        && (local_neg.flags & (CAP_TB_RDMA | CAP_IB_RDMA)) != 0
        && (peer_neg.flags & (CAP_TB_RDMA | CAP_IB_RDMA)) != 0;
    let compatible_rdma = (same_rdma || explicit_cross_rdma)
        && !matches!(mode, NegotiateMode::Usb4IpOnly | NegotiateMode::Nd2Only)
        && !matches!(
            peer_neg.mode,
            NegotiateMode::Usb4IpOnly | NegotiateMode::Nd2Only
        );

    if compatible_rdma && let Some(p) = pending {
        let local_rdma = p.connect(&peer_neg.to_metadata(), caps, rx_cap);
        let commit_out = if local_rdma.is_ok() {
            COMMIT_OK
        } else {
            COMMIT_FB
        };
        stream.set_write_timeout(Some(remaining()?))?;
        stream.write_all(&commit_out)?;
        stream.flush()?;
        let mut commit_in = [0u8; 4];
        stream.set_read_timeout(Some(remaining()?))?;
        stream.read_exact(&mut commit_in)?;
        if commit_in != COMMIT_OK && commit_in != COMMIT_FB {
            return Err(Error::Protocol("invalid RDMA negotiation commit token"));
        }
        if let Ok(link) = local_rdma
            && commit_in == COMMIT_OK
        {
            drop(stream);
            return Ok(NegotiatedTransport::Rdma(Box::new(link)));
        }
        if mode == NegotiateMode::RdmaOnly {
            return Err(Error::Config(
                "RDMA QP transition failed on local or remote peer".into(),
            ));
        }
    } else {
        drop(pending);
        if mode == NegotiateMode::RdmaOnly {
            return Err(Error::Config(
                "peer does not support compatible RDMA verbs transport".into(),
            ));
        }
    }

    let _ = stream.set_read_timeout(None);
    let _ = stream.set_write_timeout(None);
    usb4_ip::configure_tcp_socket(&stream)?;
    let peer_lanes = if peer_neg.desired_lanes == 0 {
        1
    } else {
        peer_neg.desired_lanes.clamp(1, 8)
    };
    let agreed_lanes = usize::from(clamped_lanes.min(peer_lanes)).max(1);
    let express = allow_express && (local_neg.flags & peer_neg.flags & CAP_USB4_IP_EXPRESS) != 0;
    caps.transport_kind = crate::TransportKind::Usb4Ip;
    caps.kernel_copies = true;
    caps.fixed_buffers = false;
    caps.sqpoll = false;
    caps.zero_copy_dma = false;
    let min_nonzero = |a: u32, b: u32| match (a, b) {
        (0, x) | (x, 0) => x,
        (x, y) => x.min(y),
    };
    let peer_tx = peer_neg.speed_mbps;
    let peer_rx = if peer_neg.rx_speed_mbps > 0 {
        peer_neg.rx_speed_mbps
    } else {
        peer_neg.speed_mbps
    };
    caps.speed_mbps = min_nonzero(caps.tx_speed_mbps(), peer_rx);
    caps.rx_speed_mbps = min_nonzero(caps.effective_rx_speed_mbps(), peer_tx);
    Ok(NegotiatedTransport::Usb4Ip {
        stream,
        caps,
        agreed_lanes,
        express,
    })
}

/// Exchange `U4NK` capabilities over `stream` and return the highest-priority compatible transport.
pub fn negotiate_over_tcp(
    stream: TcpStream,
    mode: NegotiateMode,
    rdma_dev: Option<&str>,
    caps: LinkCapabilities,
    rx_cap: usize,
    timeout: Duration,
) -> Result<Box<dyn StreamTransport>> {
    match negotiate_over_tcp_ex(stream, mode, rdma_dev, 1, false, caps, rx_cap, timeout)? {
        NegotiatedTransport::Rdma(link) => Ok(link),
        NegotiatedTransport::Usb4Ip { stream, caps, .. } => {
            Ok(Box::new(usb4_ip::open_link(stream, caps, rx_cap)?))
        }
    }
}
