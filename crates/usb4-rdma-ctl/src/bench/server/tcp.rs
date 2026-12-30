use anyhow::{Result, ensure};
use std::{
    io::{Read, Write},
    net::{IpAddr, TcpListener, TcpStream},
};

use super::super::proto::{ControlResp, send_json};
use super::super::{MAX_BENCH_BYTES, accept_data, fill_pattern, send_done, tcp_allreduce_round};

pub(super) fn handle_tcp_ping_pong(
    writer: &mut TcpStream,
    data_listener: &TcpListener,
    peer_ip: IpAddr,
    scratch: &mut Vec<u8>,
    size: usize,
    warmup: usize,
    iters: usize,
) -> Result<()> {
    ensure!(size <= MAX_BENCH_BYTES, "TCP ping-pong size exceeds limit");
    ensure!(
        warmup.checked_add(iters).is_some(),
        "TCP ping-pong iteration overflow"
    );
    if scratch.len() < size {
        scratch.resize(size, 0);
    }
    send_json(writer, &ControlResp::Ready)?;
    let mut data = accept_data(data_listener, peer_ip)?;
    let buf = &mut scratch[..size];
    for _ in 0..(warmup + iters) {
        data.read_exact(buf)?;
        data.write_all(buf)?;
    }
    send_done(
        writer,
        crc32fast::hash(buf),
        (size as u64).saturating_mul((warmup + iters) as u64),
    )
}

pub(super) fn handle_tcp_uni_recv(
    writer: &mut TcpStream,
    data_listener: &TcpListener,
    peer_ip: IpAddr,
    scratch: &mut Vec<u8>,
    size: usize,
    iters: usize,
) -> Result<()> {
    ensure!(size <= MAX_BENCH_BYTES, "TCP uni size exceeds limit");
    if scratch.len() < size {
        scratch.resize(size, 0);
    }
    send_json(writer, &ControlResp::Ready)?;
    let mut data = accept_data(data_listener, peer_ip)?;
    let buf = &mut scratch[..size];
    let mut last_crc = 0u32;
    for _ in 0..iters {
        data.read_exact(buf)?;
        last_crc = crc32fast::hash(buf);
    }
    data.write_all(&[1u8])?;
    send_done(writer, last_crc, (size as u64).saturating_mul(iters as u64))
}

pub(super) fn handle_tcp_duplex(
    writer: &mut TcpStream,
    data_listener: &TcpListener,
    peer_ip: IpAddr,
    scratch: &mut Vec<u8>,
    size: usize,
    iters: usize,
) -> Result<()> {
    ensure!(size <= MAX_BENCH_BYTES, "TCP duplex size exceeds limit");
    if scratch.len() < size {
        scratch.resize(size, 0);
    }
    fill_pattern(&mut scratch[..size], 0x5A);
    send_json(writer, &ControlResp::Ready)?;
    let mut rx = accept_data(data_listener, peer_ip)?;
    let mut tx = rx.try_clone()?;
    let send_buf = scratch[..size].to_vec();
    let mut recv_buf = vec![0u8; size];
    let (crc, total) = std::thread::scope(|s| -> Result<(u32, u64)> {
        let sender = s.spawn(move || -> Result<()> {
            for _ in 0..iters {
                tx.write_all(&send_buf)?;
            }
            Ok(())
        });
        for _ in 0..iters {
            rx.read_exact(&mut recv_buf)?;
        }
        sender.join().expect("tcp duplex sender thread")?;
        Ok((
            crc32fast::hash(&recv_buf),
            (size as u64).saturating_mul(iters as u64),
        ))
    })?;
    send_done(writer, crc, total)
}

pub(super) fn handle_allreduce_tcp(
    writer: &mut TcpStream,
    data_listener: &TcpListener,
    peer_ip: IpAddr,
    elems: usize,
    warmup: usize,
    iters: usize,
) -> Result<()> {
    let bytes = elems
        .checked_mul(4)
        .ok_or_else(|| anyhow::anyhow!("AllReduce size overflow"))?;
    ensure!(bytes <= MAX_BENCH_BYTES, "AllReduce size exceeds limit");
    ensure!(
        warmup.checked_add(iters).is_some(),
        "AllReduce iteration overflow"
    );
    let local_vals = vec![2.0f32; elems];
    let send_bytes: Vec<u8> = local_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
    let mut recv_bytes = vec![0u8; bytes];
    let mut out_vals = vec![0.0f32; elems];
    send_json(writer, &ControlResp::Ready)?;
    let mut data = accept_data(data_listener, peer_ip)?;
    for _ in 0..(warmup + iters) {
        tcp_allreduce_round(
            &mut data,
            &send_bytes,
            &mut recv_bytes,
            &local_vals,
            &mut out_vals,
        )?;
    }
    ensure!(
        out_vals.iter().all(|&v| (v - 3.0).abs() < 1e-6),
        "TCP AllReduce numerical mismatch"
    );
    send_done(writer, 0, bytes as u64)
}
