use anyhow::{Context as _, Result, ensure};
use clap::{Subcommand, ValueEnum};
use proto::{ControlReq, ControlResp, recv_json, send_json};
use stats::{
    AllReduceResult, BandwidthResult, BenchReport, DuplexTiming, IdleWakeResult, LatencyResult,
    MixedResult, VerifyResult, print_report, summarize_latency,
};
use std::{
    io::{BufReader, Read, Write},
    net::{IpAddr, SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use usb4_rdma_core::{
    AccessFlags, CompletionQueue, Context, EndpointHandle, Listener, OwnedMr, ProtectionDomain,
    QueuePair, WcOpcode, WcStatus,
};

mod helpers;
mod proto;
mod stats;
#[allow(unused_imports)]
use helpers::*;
mod server;
#[allow(unused_imports)]
use server::*;
mod client;
#[allow(unused_imports)]
use client::*;
#[cfg(test)]
mod tests;

pub(crate) use client::run;
pub(crate) use helpers::Command;
pub(crate) use helpers::Suite;
pub(crate) use helpers::TransportSelect;
