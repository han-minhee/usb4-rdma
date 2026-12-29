use super::super::wire::{Address, MAX_MESSAGE, sdk};
use super::rma::{Job as RmaJob, Request as RmaRequest};
use crate::{AccessFlags, Context, host_memory::HostMemory};
#[cfg(target_os = "linux")]
use std::os::{linux::net::SocketAddrExt, unix::net::SocketAddr};
use std::{
    collections::VecDeque,
    io,
    os::unix::net::UnixListener,
    path::Path,
    time::{Duration, Instant},
};

use super::*;

mod connect;
mod protocol;

impl Endpoint {
    pub fn new(socket: &Path) -> io::Result<Self> {
        let context = Context::open(socket).map_err(sdk)?;
        let pd = context.alloc_pd();
        let sdk_listener = pd.listen().map_err(sdk)?;
        let address = Address::new(sdk_listener.handle())?;
        let mine_node_id = address.handle()?.node_id;
        #[cfg(target_os = "linux")]
        let local_listener = {
            let socket = SocketAddr::from_abstract_name(address.abstract_name())?;
            UnixListener::bind_addr(&socket)?
        };
        #[cfg(not(target_os = "linux"))]
        let local_listener = {
            use std::os::unix::fs::PermissionsExt;
            let path = local_socket_path(address);
            let _ = std::fs::remove_file(&path);
            let l = UnixListener::bind(&path)?;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
            l
        };
        local_listener.set_nonblocking(true)?;
        let last_local_accept = Instant::now()
            .checked_sub(Duration::from_millis(1))
            .unwrap_or_else(Instant::now);
        Ok(Self {
            address,
            mine_node_id,
            last_local_accept,
            pd,
            sdk_listener,
            local_listener,
            context,
            peers: Vec::with_capacity(PEERS),
            sessions: Vec::with_capacity(PEERS),
            connecting: Vec::with_capacity(PEERS),
            next_send: 1,
            sends: VecDeque::with_capacity(REQUESTS),
            memory: HostMemory::new(256).map_err(sdk)?,
            rma: VecDeque::with_capacity(REQUESTS),
            rma_scratch: Vec::new(),
            posted: VecDeque::with_capacity(REQUESTS),
            offers: VecDeque::with_capacity(PEERS * CREDITS),
            eager_bytes: vec![0; PEERS * CREDITS * EAGER_LIMIT].into_boxed_slice(),
            free_eager_slots: (0..PEERS * CREDITS).rev().collect(),
            incoming: Vec::with_capacity(REQUESTS),
            completions: VecDeque::with_capacity(REQUESTS),
            failed: false,
            enabled: false,
        })
    }

    pub fn insert(&mut self, address: Address) -> Result<u64, i32> {
        if address.handle().map_err(|_| BAD)?.epoch != self.address.handle().map_err(|_| BAD)?.epoch
        {
            return Err(BAD);
        }
        if let Some(index) = self.peers.iter().position(|p| p.address == address) {
            self.peers[index].removed = false;
            return Ok(index as u64);
        }
        if self.peers.len() == PEERS {
            return Err(AGAIN);
        }
        self.peers.push(Peer {
            address,
            started: None,
            connected: address == self.address,
            removed: false,
            last_offer: 0,
            pending_eager_acks: 0,
            control: VecDeque::with_capacity(CREDITS * 2),
            rma_reply: VecDeque::with_capacity(8),
            reply_bytes: Vec::new(),
        });
        Ok((self.peers.len() - 1) as u64)
    }

    pub fn lookup(&self, address: u64) -> Option<Address> {
        self.peers
            .get(usize::try_from(address).ok()?)
            .filter(|p| !p.removed)
            .map(|p| p.address)
    }

    pub fn remove(&mut self, address: u64) -> Result<(), i32> {
        self.lookup(address).ok_or(BAD)?;
        self.peers[address as usize].removed = true;
        Ok(())
    }

    pub(super) fn reserve(&self) -> Result<(), i32> {
        if self.failed {
            return Err(IO);
        }
        if !self.enabled {
            return Err(BAD);
        }
        if self.sends.len()
            + self.posted.len()
            + self.incoming.len()
            + self.completions.len()
            + self.rma.len()
            >= REQUESTS
        {
            return Err(AGAIN);
        }
        Ok(())
    }

    pub fn send(&mut self, dst: u64, operation: Recv, inject: bool) -> Result<(), i32> {
        self.reserve()?;
        self.lookup(dst).ok_or(BAD)?;
        let len = operation.buffer.len;
        if len > MAX_MESSAGE || inject && len > INJECT {
            return Err(BAD);
        }
        let bytes = inject.then(|| {
            let mut data = [0; INJECT];
            data[..len].copy_from_slice(operation.buffer.read(0, len));
            data
        });
        let id = self.next_send;
        self.next_send = id.checked_add(1).ok_or(IO)?;
        self.sends.push_back(Send {
            id,
            peer: dst as usize,
            buffer: operation.buffer,
            tag: operation.tag,
            tagged: operation.tagged,
            context: operation.context,
            notify: operation.notify,
            inject: bytes,
            offered: false,
            transmitted: false,
            granted: false,
            cursor: 0,
        });
        Ok(())
    }

    /// Register a writable or readable host mapping.
    ///
    /// # Safety
    /// The caller owns and retains the CPU allocation until deregistration.
    pub unsafe fn register(
        &mut self,
        address: *mut u8,
        len: usize,
        rights: u32,
    ) -> Result<u64, i32> {
        let address = std::ptr::NonNull::new(address).ok_or(BAD)?;
        let access = AccessFlags::from_bits(rights).map_err(|_| BAD)?;
        // SAFETY: the libfabric registration contract retains this host range through deregistration.
        unsafe { self.memory.register(address, len, access) }.map_err(|error| match error {
            crate::Error::Exhausted => AGAIN,
            crate::Error::InvalidArg(_) => BAD,
            _ => IO,
        })
    }

    pub fn deregister(&mut self, key: u64) -> Result<(), i32> {
        self.memory.deregister(key).map_err(|_| BAD)
    }

    pub fn post_rma(&mut self, peer: u64, request: RmaRequest) -> Result<(), i32> {
        self.reserve()?;
        self.lookup(peer).ok_or(BAD)?;
        if request.buffer.len > MAX_MESSAGE
            || request
                .offset
                .checked_add(request.buffer.len as u64)
                .is_none()
        {
            return Err(BAD);
        }
        let id = self.next_send;
        self.next_send = id.checked_add(1).ok_or(IO)?;
        self.rma.push_back(RmaJob::new(id, peer as usize, request));
        Ok(())
    }

    pub(super) fn finish_rma(&mut self, index: usize, status: i32) {
        if let Some(completion) = self
            .rma
            .remove(index)
            .and_then(|job| job.completion(status))
        {
            self.completions.push_back(completion);
        }
    }

    pub fn recv(&mut self, recv: Recv, peek: bool, claim: bool, discard: bool) -> Result<(), i32> {
        self.reserve()?;
        if recv.source != ANY {
            self.lookup(recv.source).ok_or(BAD)?;
        }
        if recv.buffer.len > MAX_MESSAGE
            || discard && !(peek || claim)
            || claim && recv.context == 0
        {
            return Err(BAD);
        }
        if peek {
            if claim && self.offers.iter().any(|o| o.claim == Some(recv.context)) {
                return Err(BAD);
            }
            if let Some(index) = self.offers.iter().position(|o| o.matches(recv)) {
                let offer = self.offers[index];
                if discard {
                    self.offers.remove(index);
                    self.done(offer).map_err(|_| IO)?;
                } else if claim {
                    self.offers[index].claim = Some(recv.context);
                }
                self.completions
                    .push_back(recv_completion(recv, offer, 0, true));
            } else {
                self.completions.push_back(Completion {
                    context: recv.context,
                    kind: recv_kind(recv.tagged),
                    status: NO_MESSAGE,
                    ..Default::default()
                });
            }
        } else if claim {
            let index = self
                .offers
                .iter()
                .position(|o| o.claim == Some(recv.context))
                .ok_or(BAD)?;
            let offer = self.offers.remove(index).expect("offer exists");
            if discard {
                self.done(offer).map_err(|_| IO)?;
                self.completions
                    .push_back(recv_completion(recv, offer, 0, true));
            } else {
                self.start_receive(offer, recv).map_err(|_| IO)?;
            }
        } else {
            self.posted.push_back(recv);
        }
        Ok(())
    }

    pub fn cancel(&mut self, context: usize) -> Result<(), i32> {
        let index = self
            .posted
            .iter()
            .position(|r| r.context == context)
            .ok_or(NO_MESSAGE)?;
        let recv = self.posted.remove(index).expect("posted receive exists");
        self.completions.push_back(Completion {
            context,
            status: CANCELED,
            kind: recv_kind(recv.tagged),
            ..Default::default()
        });
        Ok(())
    }

    pub fn progress(&mut self) {
        if !self.enabled || self.failed {
            return;
        }
        if let Err(error) = self.drive() {
            eprintln!("usb4 OFI progress: {error}");
            self.failed = true;
            self.completions
                .extend(self.rma.drain(..).filter_map(|job| job.completion(IO)));
            for send in self.sends.drain(..).filter(|send| !send.transmitted) {
                self.completions.push_back(send_completion(&send, IO));
            }
            for recv in self
                .posted
                .drain(..)
                .chain(self.incoming.drain(..).map(|i| i.recv))
            {
                self.completions.push_back(Completion {
                    context: recv.context,
                    kind: recv_kind(recv.tagged),
                    status: IO,
                    ..Default::default()
                });
            }
        }
    }
}
