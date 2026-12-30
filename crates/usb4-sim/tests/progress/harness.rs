use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use usb4_proto::protocol::{FrameHeader, Kind, Packet};
use usb4_rdma_core::{
    AccessFlags, CompletionQueue, Context, Fabric, OwnedMr, QueuePair, Service,
    config::{Cluster, Link, Node},
    ipc::{Server, Welcome},
};
use usb4_sim::{Cable, CableConfig};
use usb4_stream_hal::{Event, FastPoll, LinkCapabilities, StreamTransport, stream::StreamLink};

static NEXT_ID: AtomicUsize = AtomicUsize::new(1);
pub(super) const LIMIT: Duration = Duration::from_secs(25);
const RW: [AccessFlags; 2] = [AccessFlags::LOCAL_READ, AccessFlags::LOCAL_WRITE];

#[derive(Default)]
pub(super) struct TailGate {
    pub(super) hold: AtomicBool,
    pub(super) observed: AtomicBool,
}

pub(super) struct DelayedTail {
    inner: StreamLink,
    gate: Arc<TailGate>,
    written: Arc<AtomicUsize>,
}

impl DelayedTail {
    fn blocked(&self, header: FrameHeader) -> bool {
        if self.gate.hold.load(Ordering::Acquire)
            && header.kind == Kind::RdmaWrite
            && header.offset + u64::from(header.length) == header.total
        {
            self.gate.observed.store(true, Ordering::Release);
            true
        } else {
            false
        }
    }

    fn record(&self, header: &FrameHeader, submission: Option<u64>) {
        if submission.is_some() && header.kind == Kind::RdmaWrite {
            self.written
                .fetch_add(header.length as usize, Ordering::Relaxed);
        }
    }
}

impl StreamTransport for DelayedTail {
    fn capabilities(&self) -> LinkCapabilities {
        self.inner.capabilities()
    }
    fn raw_fd(&self) -> Option<std::os::unix::io::RawFd> {
        self.inner.raw_fd()
    }
    fn has_pending_tx(&self) -> bool {
        self.inner.has_pending_tx()
    }
    fn try_submit(&mut self, packet: &Packet) -> usb4_proto::Result<Option<u64>> {
        if self.blocked(packet.header) {
            Ok(None)
        } else {
            let submission = self.inner.try_submit(packet)?;
            self.record(&packet.header, submission);
            Ok(submission)
        }
    }
    fn try_submit_with(
        &mut self,
        header: &FrameHeader,
        fill: &mut dyn FnMut(&mut [u8]) -> usb4_proto::Result<()>,
    ) -> usb4_proto::Result<Option<u64>> {
        if self.blocked(*header) {
            Ok(None)
        } else {
            let submission = self.inner.try_submit_with(header, fill)?;
            self.record(header, submission);
            Ok(submission)
        }
    }
    fn can_submit_data(&self) -> bool {
        self.inner.can_submit_data()
    }
    fn can_submit_direct(&self) -> bool {
        self.inner.can_submit_direct()
    }
    fn poll(&mut self) -> usb4_proto::Result<Option<Event>> {
        self.inner.poll()
    }
    fn poll_fast(
        &mut self,
        callback: &mut dyn FnMut(FrameHeader, &[u8]) -> usb4_proto::Result<bool>,
    ) -> usb4_proto::Result<FastPoll> {
        self.inner.poll_fast(callback)
    }
    fn flush(&mut self) -> usb4_proto::Result<()> {
        self.inner.flush()
    }
    fn shutdown(&mut self) -> usb4_proto::Result<()> {
        self.inner.shutdown()
    }
}

pub(super) struct Pair {
    pub(super) nodes: [Context; 2],
    pub(super) rails: Vec<Cable>,
    pub(super) rail_write_bytes: Vec<Arc<AtomicUsize>>,
    pub(super) gate: Arc<TailGate>,
    stopped: Arc<AtomicBool>,
    workers: Vec<JoinHandle<usb4_proto::Result<()>>>,
    dir: PathBuf,
}

impl Pair {
    pub(super) fn new(count: usize) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("usb4-sim-{}-{id}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let nodes = [0, 1]
            .map(|i| Node {
                id: i,
                name: format!("node-{i}"),
            })
            .into();
        let mut cfg = Cluster {
            epoch: 300 + id as u64,
            nodes,
            links: Vec::new(),
            queue_depth: 16,
            timeout_ms: 20_000,
            routing: usb4_rdma_core::RoutingPolicy::Ecmp,
        };
        let mut transports: [Vec<Box<dyn StreamTransport>>; 2] = [Vec::new(), Vec::new()];
        let mut rails = Vec::new();
        let mut rail_write_bytes = Vec::new();
        let gate = Arc::new(TailGate::default());
        for n in 0..count {
            let (rail, [left, right]) = Cable::pair(CableConfig::default());
            rails.push(rail);
            let written = Arc::new(AtomicUsize::new(0));
            rail_write_bytes.push(written.clone());
            transports[0].push(Box::new(DelayedTail {
                inner: left.into_link(1, 40_000),
                gate: gate.clone(),
                written,
            }));
            transports[1].push(Box::new(right.into_link(0, 40_000)));
            cfg.links.push(Link {
                id: format!("rail-{n}"),
                a: 0,
                b: 1,
                endpoint_a: format!("a{n}"),
                endpoint_b: format!("b{n}"),
                controller_a: format!("controller-{n}"),
                controller_b: format!("controller-{n}"),
                speed_mbps: 40_000,
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            });
        }
        let stopped = Arc::new(AtomicBool::new(false));
        let workers = transports
            .into_iter()
            .enumerate()
            .map(|(i, rails)| {
                let node = i as u32;
                let fabric = Fabric::new(&cfg, node, rails).unwrap();
                let server = Server::bind(
                    &dir.join(i.to_string()),
                    Welcome {
                        node,
                        epoch: cfg.epoch,
                        digest: cfg.digest(),
                        client: 0,
                    },
                )
                .unwrap();
                let service =
                    Service::with_max_mr_bytes(fabric, server, cfg.timeout_ms, 128 * 1024 * 1024);
                let closing = stopped.clone();
                thread::spawn(move || service.run(0, || closing.load(Ordering::Acquire)))
            })
            .collect();
        let nodes = [0, 1].map(|i| Context::open(dir.join(i.to_string())).unwrap());
        let deadline = Instant::now() + LIMIT;
        for ctx in &nodes {
            while !ctx.stats().unwrap().ready {
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
        }
        Self {
            nodes,
            rails,
            rail_write_bytes,
            gate,
            stopped,
            workers,
            dir,
        }
    }

    pub(super) fn qps(&self) -> [(QueuePair, CompletionQueue, CompletionQueue); 2] {
        let [a, b] = &self.nodes;
        let listener = b.alloc_pd().listen().unwrap();
        let [a_tx, a_rx, b_tx, b_rx] = [a, a, b, b].map(|ctx| ctx.create_cq().unwrap());
        let mut accept = listener.begin_accept(&b_tx, &b_rx).unwrap();
        let a_qp = a
            .alloc_pd()
            .connect(&listener.handle(), &a_tx, &a_rx)
            .unwrap();
        let b_qp = accept.poll().unwrap().unwrap();
        [(a_qp, a_tx, a_rx), (b_qp, b_tx, b_rx)]
    }

    pub(super) fn memory(&self, len: usize, remote_write: bool) -> [OwnedMr; 2] {
        let flags = RW[0]
            | RW[1]
            | if remote_write {
                AccessFlags::REMOTE_WRITE
            } else {
                AccessFlags::NONE
            };
        self.nodes
            .each_ref()
            .map(|ctx| ctx.alloc_pd().alloc_mr(len, flags).unwrap())
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
        fs::remove_dir_all(&self.dir).unwrap();
    }
}
