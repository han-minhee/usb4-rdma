use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ControlReq {
    Hello {
        want_rdma: bool,
        client_handle: Option<[u8; 20]>,
        client_rkey: Option<u64>,
        client_mr_len: Option<usize>,
    },
    TcpPingPong {
        size: usize,
        warmup: usize,
        iters: usize,
    },
    TcpUniRecv {
        size: usize,
        iters: usize,
    },
    TcpDuplex {
        size: usize,
        iters: usize,
    },
    RdmaSendPingPong {
        size: usize,
        warmup: usize,
        iters: usize,
    },
    RdmaPreparePattern {
        size: usize,
        seed: u8,
    },
    RdmaVerifyCrc {
        offset: usize,
        size: usize,
    },
    RdmaDuplexWrite {
        size: usize,
        iters: usize,
        peer_rkey: u64,
        #[serde(default)]
        report_transfer_completion: bool,
        #[serde(default)]
        inflight: usize,
    },
    RdmaDuplexStart,
    RdmaDuplexFinish,
    AllReduceTcp {
        elems: usize,
        warmup: usize,
        iters: usize,
    },
    AllReduceRdma {
        elems: usize,
        warmup: usize,
        iters: usize,
        peer_rkey: u64,
    },
    RdmaSendUni {
        size: usize,
        iters: usize,
        #[serde(default)]
        verify: bool,
    },
    RdmaMixed {
        bulk_size: usize,
        bulk_iters: usize,
        lat_size: usize,
        lat_iters: usize,
        peer_rkey: u64,
    },
    RdmaIdleWake {
        size: usize,
        idle_ms: u64,
        iters: usize,
    },
    RdmaVerify {
        max_size: usize,
        peer_rkey: u64,
    },
    Quit,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ControlResp {
    HelloAck {
        rdma_available: bool,
        server_handle: Option<[u8; 20]>,
        server_rkey: Option<u64>,
        server_mr_len: Option<usize>,
        data_port: u16,
    },
    Ready,
    RdmaDuplexTransferred {
        bytes: u64,
    },
    Done {
        crc32: u32,
        bytes: u64,
    },
    Error {
        message: String,
    },
}

pub fn send_json<T: Serialize>(stream: &mut TcpStream, msg: &T) -> anyhow::Result<()> {
    let mut line = serde_json::to_string(msg)?;
    line.push('\n');
    stream.write_all(line.as_bytes())?;
    stream.flush()?;
    Ok(())
}

const MAX_CONTROL_LINE_BYTES: usize = 64 * 1024;

pub fn recv_json<T: for<'de> Deserialize<'de>>(
    reader: &mut BufReader<TcpStream>,
) -> anyhow::Result<T> {
    use std::io::Read;
    let mut line = String::new();
    let n = reader
        .by_ref()
        .take((MAX_CONTROL_LINE_BYTES + 1) as u64)
        .read_line(&mut line)?;
    anyhow::ensure!(n > 0, "control connection closed");
    anyhow::ensure!(
        n <= MAX_CONTROL_LINE_BYTES && line.ends_with('\n'),
        "control message exceeds {MAX_CONTROL_LINE_BYTES} bytes or is truncated"
    );
    Ok(serde_json::from_str(&line)?)
}

#[cfg(test)]
mod tests {
    use super::ControlReq;

    #[test]
    fn legacy_duplex_request_keeps_the_combined_reply() {
        let request: ControlReq = serde_json::from_str(
            r#"{"type":"RdmaDuplexWrite","size":4096,"iters":8,"peer_rkey":42}"#,
        )
        .unwrap();
        assert!(matches!(
            request,
            ControlReq::RdmaDuplexWrite {
                report_transfer_completion: false,
                ..
            }
        ));
    }

    #[test]
    fn recv_json_rejects_oversized_control_line() {
        use std::{
            io::{BufReader, Write},
            net::{TcpListener, TcpStream},
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = std::thread::spawn(move || {
            let mut s = TcpStream::connect(addr).unwrap();
            let payload = format!("\"{}\"\n", "a".repeat(super::MAX_CONTROL_LINE_BYTES + 16));
            let _ = s.write_all(payload.as_bytes());
        });
        let (server, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(server);
        assert!(super::recv_json::<String>(&mut reader).is_err());
        t.join().unwrap();
    }
}
