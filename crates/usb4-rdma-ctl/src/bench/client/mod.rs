use anyhow::{Result, ensure};
use proto::{ControlReq, ControlResp, recv_json, send_json};
use stats::{BenchReport, print_report};
use std::{
    io::BufReader,
    net::{SocketAddr, TcpStream},
    path::PathBuf,
    time::Duration,
};
use usb4_rdma_core::EndpointHandle;

use super::helpers::*;
use super::*;

mod bandwidth;
mod latency_allreduce;
mod rdma_suites;
mod verify;

pub(super) struct ClientOpts<'a> {
    pub(super) peer: &'a str,
    pub(super) rdma_socket: Option<&'a PathBuf>,
    pub(super) suite: Suite,
    pub(super) only: TransportSelect,
    pub(super) lat_sizes: &'a [usize],
    pub(super) bw_sizes: &'a [usize],
    pub(super) allreduce_elems: &'a [usize],
    pub(super) lat_iters: usize,
    pub(super) warmup: usize,
    pub(super) bw_total_bytes: u64,
    pub(super) mr_bytes: usize,
    pub(super) inflight: usize,
    pub(super) mixed_bulk_size: usize,
    pub(super) mixed_lat_sizes: &'a [usize],
    pub(super) idle_ms: u64,
    pub(super) json_out: Option<&'a PathBuf>,
}

pub(super) struct ClientSession<'a> {
    pub(super) writer: TcpStream,
    pub(super) reader: BufReader<TcpStream>,
    pub(super) data_addr: SocketAddr,
    pub(super) rdma: Option<RdmaPeer>,
    pub(super) want_tcp: bool,
    pub(super) report: BenchReport,
    pub(super) opts: &'a ClientOpts<'a>,
}

impl ClientSession<'_> {
    pub(super) fn req_ready(&mut self, req: &ControlReq) -> Result<()> {
        send_json(&mut self.writer, req)?;
        ensure!(matches!(recv_json(&mut self.reader)?, ControlResp::Ready));
        Ok(())
    }

    pub(super) fn recv_done(&mut self) -> Result<(u32, u64)> {
        match recv_json(&mut self.reader)? {
            ControlResp::Done { crc32, bytes } => Ok((crc32, bytes)),
            other => anyhow::bail!("expected Done, got {other:?}"),
        }
    }

    pub(super) fn req_done(&mut self, req: &ControlReq) -> Result<(u32, u64)> {
        send_json(&mut self.writer, req)?;
        self.recv_done()
    }

    pub(super) fn connect_data(&self) -> Result<TcpStream> {
        let stream = TcpStream::connect(self.data_addr)?;
        setup_tcp_stream(&stream)?;
        Ok(stream)
    }

    pub(super) fn rdma(&self) -> Result<&RdmaPeer> {
        self.rdma
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))
    }
}

pub(super) fn run_client(opts: ClientOpts<'_>) -> Result<()> {
    let want_rdma = !matches!(opts.only, TransportSelect::Tcp) && opts.rdma_socket.is_some();
    let want_tcp = !matches!(opts.only, TransportSelect::Rdma);

    if matches!(
        opts.suite,
        Suite::SendBw | Suite::Mixed | Suite::IdleWake | Suite::Verify
    ) && matches!(opts.only, TransportSelect::Tcp)
    {
        anyhow::bail!("selected suite requires --only rdma or both with an RDMA socket");
    }

    if (matches!(opts.only, TransportSelect::Rdma)
        || matches!(
            opts.suite,
            Suite::SendBw | Suite::Mixed | Suite::IdleWake | Suite::Verify
        ))
        && opts.rdma_socket.is_none()
    {
        anyhow::bail!("--socket (or USB4_RDMA_SOCKET) is required for this suite/--only rdma");
    }

    let ctrl =
        TcpStream::connect(opts.peer).with_context(|| format!("connect control {}", opts.peer))?;
    setup_tcp_stream(&ctrl)?;
    let peer_ip = ctrl.peer_addr()?.ip();
    let mut writer = ctrl.try_clone()?;
    let mut reader = BufReader::new(ctrl);

    let mut local_ctx_mr = if want_rdma {
        let (ctx, pd, cq, mr, dummy_mr) =
            alloc_rdma_base(opts.rdma_socket.unwrap(), opts.mr_bytes)?;
        Some((ctx, cq, pd, mr, dummy_mr))
    } else {
        None
    };

    let client_rkey = local_ctx_mr.as_ref().map(|(_, _, _, mr, _)| mr.rkey());
    send_json(
        &mut writer,
        &ControlReq::Hello {
            want_rdma,
            client_handle: None,
            client_rkey,
            client_mr_len: client_rkey.map(|_| opts.mr_bytes),
        },
    )?;

    let (rdma_avail, server_handle, server_rkey, server_mr_len, data_port) =
        match recv_json(&mut reader)? {
            ControlResp::HelloAck {
                rdma_available,
                server_handle,
                server_rkey,
                server_mr_len,
                data_port,
            } => (
                rdma_available,
                server_handle,
                server_rkey,
                server_mr_len,
                data_port,
            ),
            other => anyhow::bail!("expected HelloAck, got {other:?}"),
        };

    let rdma = if want_rdma {
        ensure!(rdma_avail, "server does not have RDMA enabled");
        let (ctx, cq, pd, mr, dummy_mr) = local_ctx_mr.take().unwrap();
        let handle = EndpointHandle::from_bytes(
            &server_handle.context("missing server handle in HelloAck")?,
        )?;
        let qp = pd.connect(&handle, &cq, &cq)?;
        Some(RdmaPeer {
            ctx,
            pd,
            cq,
            qp,
            mr,
            dummy_mr,
            remote_rkey: server_rkey.context("missing server rkey in HelloAck")?,
            remote_mr_len: server_mr_len.unwrap_or(opts.mr_bytes),
            listener: None,
            server_handle: Some(handle),
        })
    } else {
        None
    };

    let mut session = ClientSession {
        writer,
        reader,
        data_addr: SocketAddr::new(peer_ip, data_port),
        rdma,
        want_tcp,
        report: BenchReport {
            peer: opts.peer.to_string(),
            rdma_socket: opts.rdma_socket.map(|p| p.display().to_string()),
            latency: Vec::new(),
            bandwidth: Vec::new(),
            allreduce: Vec::new(),
            mixed: Vec::new(),
            idle_wake: Vec::new(),
            verify: Vec::new(),
        },
        opts: &opts,
    };

    match opts.suite {
        Suite::All => {
            session.run_latency_suite()?;
            session.run_bandwidth_suite()?;
            session.run_allreduce_suite()?;
        }
        Suite::Latency => session.run_latency_suite()?,
        Suite::Bandwidth => session.run_bandwidth_suite()?,
        Suite::Allreduce => session.run_allreduce_suite()?,
        Suite::SendBw => session.run_send_bw_suite()?,
        Suite::Mixed => session.run_mixed_suite()?,
        Suite::IdleWake => session.run_idle_wake_suite()?,
        Suite::Verify => session.run_verify_suite()?,
    }

    let _ = session.req_done(&ControlReq::Quit)?;

    print_report(&session.report);
    if let Some(path) = opts.json_out {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, serde_json::to_string_pretty(&session.report)?)?;
        eprintln!("wrote JSON report to {}", path.display());
    }
    Ok(())
}

pub(crate) fn run(command: Command) -> Result<()> {
    match command {
        Command::Raw {
            endpoint,
            bytes,
            receive,
            busy_poll,
            timeout_secs,
        } => crate::raw::run(
            &endpoint,
            bytes,
            receive,
            busy_poll,
            Duration::from_secs(timeout_secs),
        ),
        Command::Server {
            bind,
            socket,
            mr_bytes,
            once,
        } => {
            let rdma_socket = crate::resolve_optional_socket(socket);
            run_server(&bind, rdma_socket.as_ref(), mr_bytes, once)
        }
        Command::Client {
            peer,
            socket,
            suite,
            only,
            lat_sizes,
            bw_sizes,
            allreduce_elems,
            lat_iters,
            warmup,
            bw_total_bytes,
            mr_bytes,
            inflight,
            mixed_bulk_size,
            mixed_lat_sizes,
            idle_ms,
            output,
        } => {
            ensure!(lat_iters > 0, "latency iteration count must be positive");
            ensure!(
                (1..=32).contains(&inflight),
                "--inflight must be between 1 and 32"
            );
            ensure!(
                warmup.checked_add(lat_iters).is_some(),
                "iteration count overflow"
            );
            let peer = normalize_peer(&peer);
            let rdma_socket = match only {
                TransportSelect::Rdma => Some(crate::resolve_socket(socket)),
                TransportSelect::Both | TransportSelect::Tcp => {
                    crate::resolve_optional_socket(socket)
                }
            };
            let lat_sizes = parse_sizes(&lat_sizes)?;
            let bw_sizes = parse_sizes(&bw_sizes)?;
            let allreduce_elems = parse_positive_counts(&allreduce_elems)?;
            let mixed_lat_sizes = parse_sizes(&mixed_lat_sizes)?;
            run_client(ClientOpts {
                peer: &peer,
                rdma_socket: rdma_socket.as_ref(),
                suite,
                only,
                lat_sizes: &lat_sizes,
                bw_sizes: &bw_sizes,
                allreduce_elems: &allreduce_elems,
                lat_iters,
                warmup,
                bw_total_bytes,
                mr_bytes,
                inflight,
                mixed_bulk_size,
                mixed_lat_sizes: &mixed_lat_sizes,
                idle_ms,
                json_out: output.as_ref(),
            })
        }
    }
}
