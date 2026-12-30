use anyhow::{Result, ensure};
use proto::{ControlReq, ControlResp, recv_json, send_json};
use std::{
    io::BufReader,
    net::{IpAddr, TcpListener, TcpStream},
    path::PathBuf,
    time::Duration,
};

use super::*;

mod rdma;
mod tcp;

pub(super) fn run_server(
    bind: &str,
    rdma_socket: Option<&PathBuf>,
    mr_bytes: usize,
    once: bool,
) -> Result<()> {
    let listener = TcpListener::bind(bind).with_context(|| format!("bind control {bind}"))?;
    let local_ip = listener.local_addr()?.ip();
    eprintln!(
        "usb4-rdma-ctl bench server listening on {}",
        listener.local_addr()?
    );

    loop {
        let (ctrl, peer_addr) = listener.accept()?;
        eprintln!("client connected from {peer_addr}");
        if let Err(e) = handle_client(ctrl, local_ip, peer_addr.ip(), rdma_socket, mr_bytes) {
            eprintln!("client session ended with error: {e:#}");
            if once {
                return Err(e);
            }
        }
        if once {
            break;
        }
    }
    Ok(())
}

pub(super) fn handle_client(
    ctrl: TcpStream,
    local_ip: IpAddr,
    peer_ip: IpAddr,
    rdma_socket: Option<&PathBuf>,
    mr_bytes: usize,
) -> Result<()> {
    setup_tcp_stream(&ctrl)?;
    let mut writer = ctrl.try_clone()?;
    let mut reader = BufReader::new(ctrl);

    let data_listener = TcpListener::bind((local_ip, 0))?;
    let data_port = data_listener.local_addr()?.port();

    let hello: ControlReq = recv_json(&mut reader)?;
    let (want_rdma, client_rkey, client_mr_len) = match hello {
        ControlReq::Hello {
            want_rdma,
            client_rkey,
            client_mr_len,
            ..
        } => (
            want_rdma,
            client_rkey.unwrap_or(0),
            client_mr_len.unwrap_or(mr_bytes),
        ),
        other => anyhow::bail!("expected Hello, got {other:?}"),
    };

    let mut rdma_state: Option<RdmaPeer> = None;
    let mut scratch = vec![0u8; 16 * 1024 * 1024];

    if want_rdma && let Some(sock) = rdma_socket {
        let (ctx, pd, cq, mr, dummy_mr) = alloc_rdma_base(sock, mr_bytes)?;
        let r_listener = pd.listen()?;
        let handle = r_listener.handle().to_bytes();
        let server_rkey = mr.rkey();

        send_json(
            &mut writer,
            &ControlResp::HelloAck {
                rdma_available: true,
                server_handle: Some(handle),
                server_rkey: Some(server_rkey),
                server_mr_len: Some(mr_bytes),
                data_port,
            },
        )?;

        let qp = r_listener.accept(&cq, &cq, Duration::from_secs(15))?;
        rdma_state = Some(RdmaPeer {
            ctx,
            pd,
            cq,
            qp,
            mr,
            dummy_mr,
            remote_rkey: client_rkey,
            remote_mr_len: client_mr_len,
            listener: Some(r_listener),
            server_handle: None,
        });
    } else {
        send_json(
            &mut writer,
            &ControlResp::HelloAck {
                rdma_available: false,
                server_handle: None,
                server_rkey: None,
                server_mr_len: None,
                data_port,
            },
        )?;
    }

    loop {
        let req: ControlReq = recv_json(&mut reader)?;
        match req {
            ControlReq::Quit => {
                send_done(&mut writer, 0, 0)?;
                break;
            }
            ControlReq::TcpPingPong {
                size,
                warmup,
                iters,
            } => {
                tcp::handle_tcp_ping_pong(
                    &mut writer,
                    &data_listener,
                    peer_ip,
                    &mut scratch,
                    size,
                    warmup,
                    iters,
                )?;
            }
            ControlReq::TcpUniRecv { size, iters } => {
                tcp::handle_tcp_uni_recv(
                    &mut writer,
                    &data_listener,
                    peer_ip,
                    &mut scratch,
                    size,
                    iters,
                )?;
            }
            ControlReq::TcpDuplex { size, iters } => {
                tcp::handle_tcp_duplex(
                    &mut writer,
                    &data_listener,
                    peer_ip,
                    &mut scratch,
                    size,
                    iters,
                )?;
            }
            ControlReq::AllReduceTcp {
                elems,
                warmup,
                iters,
            } => {
                tcp::handle_allreduce_tcp(
                    &mut writer,
                    &data_listener,
                    peer_ip,
                    elems,
                    warmup,
                    iters,
                )?;
            }
            ControlReq::RdmaPreparePattern { size, seed } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                ensure!(size <= r.mr.len(), "size exceeds server MR");
                let crc = write_pattern_mr(&r.mr, 0, size, seed)?;
                send_done(&mut writer, crc, size as u64)?;
            }
            ControlReq::RdmaVerifyCrc { offset, size } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                let crc = read_crc_mr(&r.mr, offset, size)?;
                send_done(&mut writer, crc, size as u64)?;
            }
            ControlReq::RdmaSendPingPong {
                size,
                warmup,
                iters,
            } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                rdma::handle_rdma_send_ping_pong(&mut writer, r, size, warmup, iters)?;
            }
            ControlReq::RdmaDuplexWrite {
                size,
                iters,
                peer_rkey,
                inflight,
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                rdma::handle_rdma_duplex_write(
                    &mut reader,
                    &mut writer,
                    r,
                    size,
                    iters,
                    peer_rkey,
                    inflight,
                )?;
            }
            ControlReq::AllReduceRdma {
                elems,
                warmup,
                iters,
                peer_rkey,
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                rdma::handle_allreduce_rdma(&mut writer, r, elems, warmup, iters, peer_rkey)?;
            }
            ControlReq::RdmaSendUni {
                size,
                iters,
                verify,
            } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                rdma::handle_rdma_send_uni(&mut writer, r, size, iters, verify)?;
            }
            ControlReq::RdmaMixed {
                bulk_size,
                lat_size,
                lat_iters,
                peer_rkey,
                ..
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                rdma::handle_rdma_mixed(&mut writer, r, bulk_size, lat_size, lat_iters, peer_rkey)?;
            }
            ControlReq::RdmaIdleWake { size, iters, .. } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                rdma::handle_rdma_idle_wake(&mut writer, r, size, iters)?;
            }
            ControlReq::RdmaVerify {
                max_size,
                peer_rkey,
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                rdma::handle_rdma_verify(&mut writer, r, max_size, peer_rkey)?;
            }
            ControlReq::Hello { .. } => {
                send_json(
                    &mut writer,
                    &ControlResp::Error {
                        message: "duplicate Hello".into(),
                    },
                )?;
            }
            ControlReq::RdmaDuplexStart | ControlReq::RdmaDuplexFinish => {
                anyhow::bail!("unexpected RDMA duplex barrier");
            }
        }
    }
    Ok(())
}
