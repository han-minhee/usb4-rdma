use super::*;

/// Passive endpoint accepting incoming `QueuePair` connections.
pub struct Listener {
    inner: Arc<Mutex<ContextInner>>,
    listener_id: u64,
    handle: EndpointHandle,
    closed: bool,
}

impl Listener {
    pub(crate) fn new(inner: Arc<Mutex<ContextInner>>) -> Result<Self> {
        let (listener_id, handle) = {
            let mut st = inner.lock().map_err(|_| Error::Disconnected)?;
            let low = st.next_listener_low;
            st.next_listener_low = low.checked_add(1).ok_or(Error::Exhausted)?;
            let listener_id = (st.client.welcome.client << 32) | (low as u64);
            let slot = st
                .client
                .post(
                    Descriptor {
                        op: OP_LISTEN,
                        listener: listener_id,
                        ..Default::default()
                    },
                    &[],
                )?
                .ok_or(Error::Exhausted)?;
            let start = Instant::now();
            let mut last_alive = start;
            while !matches!(st.client.state(slot)?, COMPLETE | FAILED) {
                let now = Instant::now();
                if now.saturating_duration_since(start) > Duration::from_secs(5) {
                    st.reap_slots.push(slot);
                    return Err(Error::Timeout);
                }
                if now.saturating_duration_since(last_alive) >= Duration::from_millis(10) {
                    st.client.alive()?;
                    last_alive = now;
                }
                std::thread::yield_now();
            }
            let d = st.client.finish(slot)?;
            if d.status != STATUS_OK {
                return Err(Error::RemoteError(d.status));
            }
            let w = st.client.welcome;
            (
                listener_id,
                EndpointHandle {
                    node_id: w.node,
                    listener_id,
                    epoch: w.epoch,
                },
            )
        };
        Ok(Self {
            inner,
            listener_id,
            handle,
            closed: false,
        })
    }

    pub fn handle(&self) -> EndpointHandle {
        self.handle
    }

    /// Post an accept without waiting for the peer.
    pub fn begin_accept(
        &self,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
    ) -> Result<ConnectionRequest> {
        ConnectionRequest::post(
            self.inner.clone(),
            Descriptor {
                op: OP_ACCEPT,
                listener: self.listener_id,
                ..Default::default()
            },
            send_cq,
            recv_cq,
        )
    }

    /// Accept one incoming connection within the specified deadline.
    pub fn accept(
        &self,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
        timeout: Duration,
    ) -> Result<QueuePair> {
        self.begin_accept(send_cq, recv_cq)?.wait(timeout)
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Ok(mut st) = self.inner.lock()
            && st.client.alive().is_ok()
            && let Ok(Some(slot)) = st.client.post(
                Descriptor {
                    op: OP_CLOSE,
                    listener: self.listener_id,
                    flags: 2,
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

/// An asynchronous connection or accept operation.
///
/// Poll this request to completion. If it cannot be completed, close the
/// owning context to retire its daemon-side control slot.
pub struct ConnectionRequest {
    inner: Arc<Mutex<ContextInner>>,
    slot: Option<usize>,
    send_cq: u64,
    recv_cq: u64,
}

impl ConnectionRequest {
    pub(crate) fn post(
        inner: Arc<Mutex<ContextInner>>,
        descriptor: Descriptor,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
    ) -> Result<Self> {
        if !Arc::ptr_eq(&inner, &send_cq.inner) || !Arc::ptr_eq(&inner, &recv_cq.inner) {
            return Err(Error::InvalidArg(
                "connection completion queues belong to another context",
            ));
        }
        let slot = {
            let mut state = inner.lock().map_err(|_| Error::Disconnected)?;
            state.client.alive()?;
            state
                .client
                .post(descriptor, &[])?
                .ok_or(Error::Exhausted)?
        };
        Ok(Self {
            inner,
            slot: Some(slot),
            send_cq: send_cq.id,
            recv_cq: recv_cq.id,
        })
    }

    pub fn poll(&mut self) -> Result<Option<QueuePair>> {
        let slot = self.slot.ok_or(Error::Stale)?;
        let mut state = self.inner.lock().map_err(|_| Error::Disconnected)?;
        state.client.alive()?;
        if !matches!(state.client.state(slot)?, COMPLETE | FAILED) {
            return Ok(None);
        }
        let result = state.client.finish(slot)?;
        self.slot = None;
        if result.status != STATUS_OK {
            return Err(Error::RemoteError(result.status));
        }
        Ok(Some(QueuePair {
            inner: self.inner.clone(),
            peer: result.peer,
            connection: result.connection,
            send_cq: self.send_cq,
            recv_cq: self.recv_cq,
            closed: false,
        }))
    }

    pub(crate) fn wait(mut self, timeout: Duration) -> Result<QueuePair> {
        let start = Instant::now();
        loop {
            if let Some(pair) = self.poll()? {
                return Ok(pair);
            }
            if start.elapsed() >= timeout {
                return Err(Error::Timeout);
            }
            std::thread::sleep(Duration::from_micros(100));
        }
    }
}

impl Drop for ConnectionRequest {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take()
            && let Ok(mut st) = self.inner.lock()
        {
            match st.client.state(slot) {
                Ok(COMPLETE | FAILED) => {
                    if let Ok(d) = st.client.finish(slot)
                        && d.status == STATUS_OK
                        && d.connection != 0
                        && st.client.alive().is_ok()
                        && let Ok(Some(close_slot)) = st.client.post(
                            Descriptor {
                                op: OP_CLOSE,
                                peer: d.peer,
                                connection: d.connection,
                                ..Default::default()
                            },
                            &[],
                        )
                    {
                        st.reap_slots.push(close_slot);
                    }
                }
                Ok(_) => st.reap_slots.push(slot),
                Err(_) => {}
            }
        }
    }
}
