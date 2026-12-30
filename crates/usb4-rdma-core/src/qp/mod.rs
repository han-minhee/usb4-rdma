//! Listener and full-duplex Reliable Connected QueuePair (`SEND`, `RECV`, `RDMA_WRITE`, `RDMA_READ`).

use crate::ipc::*;
use crate::{
    Error, NodeId, Result,
    rdma::{AccessFlags, EndpointHandle},
};
use crate::{
    context::{CompletionQueue, ContextInner, InFlightSlots, LocalTarget, OpKind, PendingOp},
    mr::{BorrowedMr, MrRef, OwnedMr},
};
use std::{
    ops::Range,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

mod listener;
mod ops;

pub use listener::{ConnectionRequest, Listener};

/// Full-duplex Reliable Connected Queue Pair supporting both two-sided and one-sided RDMA.
pub struct QueuePair {
    pub(super) inner: Arc<Mutex<ContextInner>>,
    pub(super) peer: NodeId,
    pub(super) connection: u64,
    pub(super) send_cq: u64,
    pub(super) recv_cq: u64,
    pub(super) closed: bool,
}

/// Internal trait unifying address/MR-id resolution for `OwnedMr` and `BorrowedMr`.
pub trait LocalMr: MrRef {
    fn raw_addr(&self) -> usize;
    fn context_key(&self) -> usize {
        0
    }
}

impl LocalMr for OwnedMr {
    fn raw_addr(&self) -> usize {
        self.as_ptr() as usize
    }

    fn context_key(&self) -> usize {
        Arc::as_ptr(&self.ctx) as usize
    }
}

impl LocalMr for BorrowedMr {
    fn raw_addr(&self) -> usize {
        self.as_ptr() as usize
    }
}

impl Drop for QueuePair {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Ok(mut st) = self.inner.lock() {
            st.qp_send_seq.remove(&self.connection);
            if st.client.alive().is_ok()
                && let Ok(Some(slot)) = st.client.post(
                    Descriptor {
                        op: OP_CLOSE,
                        peer: self.peer,
                        connection: self.connection,
                        ..Default::default()
                    },
                    &[],
                )
            {
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(1) {
                    if matches!(st.client.state(slot), Ok(COMPLETE | FAILED)) {
                        let _ = st.client.finish(slot);
                        break;
                    }
                    if st.client.alive().is_err() {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }
    }
}
