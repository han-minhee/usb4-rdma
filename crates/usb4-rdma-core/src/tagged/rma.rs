use super::{
    endpoint::{ACCESS, Buffer, Completion},
    wire::{EAGER_LIMIT, Header, Kind, USB_BULK_CHUNK, invalid},
};
use crate::host_memory::HostMemory;
use std::io;

pub const RMA_MAX_CHUNK: usize = USB_BULK_CHUNK; // up to 8 MiB per RMA frame over bulk slots

#[derive(Clone, Copy)]
pub struct Request {
    pub buffer: Buffer,
    pub offset: u64,
    pub key: u64,
    pub context: usize,
    pub write: bool,
    pub notify: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct PendingRmaReply {
    pub id: u64,
    pub key: u64,
    pub offset: u64,
    pub len: usize,
    pub status: i32,
}

impl PendingRmaReply {
    pub fn header(self) -> Header {
        if self.status == 0 {
            Header {
                body: self.len,
                ..Header::control(Kind::RmaResult, self.id, 0)
            }
        } else {
            Header::control(Kind::RmaResult, self.id, self.status as u64)
        }
    }

    pub fn write_body(self, memory: &HostMemory, dst: &mut [u8]) -> io::Result<()> {
        if self.status == 0 && self.len != 0 {
            memory
                .read(self.key, self.offset, dst)
                .map_err(|_| invalid())?;
        }
        Ok(())
    }
}

pub(crate) struct Job {
    pub id: u64,
    pub peer: usize,
    request: Request,
    cursor: usize,
    active_len: usize,
    in_flight: bool,
}

impl Job {
    pub fn new(id: u64, peer: usize, request: Request) -> Self {
        Self {
            id,
            peer,
            request,
            cursor: 0,
            active_len: 0,
            in_flight: false,
        }
    }

    pub fn next_is_bulk(&self, max_chunk: usize) -> bool {
        self.request.write
            && 8 + (self.request.buffer.len - self.cursor).min(max_chunk) > EAGER_LIMIT
    }

    pub fn prepare_header(&mut self, max_chunk: usize) -> Option<(Header, u64, usize)> {
        if self.in_flight {
            return None;
        }
        let limit = max_chunk.clamp(1, RMA_MAX_CHUNK - 8);
        let len = (self.request.buffer.len - self.cursor).min(limit);
        self.in_flight = true;
        self.active_len = len;
        let offset = self.request.offset + self.cursor as u64;
        let (kind, body) = if self.request.write {
            (Kind::RmaWrite, 8 + len)
        } else {
            (Kind::RmaRead, 16)
        };
        Some((
            Header {
                body,
                ..Header::control(kind, self.id, self.request.key)
            },
            offset,
            len,
        ))
    }

    pub fn encode_body(&self, offset: u64, len: usize, dst: &mut [u8]) {
        dst[..8].copy_from_slice(&offset.to_le_bytes());
        if self.request.write {
            dst[8..8 + len].copy_from_slice(self.request.buffer.read(self.cursor, len));
        } else {
            dst[8..16].copy_from_slice(&(len as u64).to_le_bytes());
        }
    }

    pub fn prepare(&mut self, slab: &mut Vec<u8>, max_chunk: usize) -> Option<Header> {
        let (header, offset, len) = self.prepare_header(max_chunk)?;
        let need = header.body;
        if slab.len() < need {
            slab.resize(need, 0);
        }
        self.encode_body(offset, len, &mut slab[..need]);
        Some(header)
    }

    pub fn complete_chunk(&mut self, header: Header, body: &[u8]) -> io::Result<bool> {
        if !self.in_flight
            || header.id != self.id
            || header.value != 0 && header.value != ACCESS as u64
        {
            return Err(invalid());
        }
        self.in_flight = false;
        let len = self.active_len;
        if header.value != 0 {
            if !body.is_empty() {
                return Err(invalid());
            }
            return Ok(true);
        }
        if self.request.write {
            if !body.is_empty() {
                return Err(invalid());
            }
        } else {
            if body.len() != len {
                return Err(invalid());
            }
            self.request.buffer.copy_from(self.cursor, body);
        }
        self.cursor += len;
        Ok(self.cursor == self.request.buffer.len)
    }

    pub fn completion(&self, status: i32) -> Option<Completion> {
        (self.request.notify || status != 0).then_some(Completion {
            context: self.request.context,
            address: self.peer as u64,
            len: self.cursor,
            kind: if self.request.write { 6 } else { 5 },
            status,
            ..Completion::default()
        })
    }
}

pub(crate) fn parse_target(
    memory: &mut HostMemory,
    header: Header,
    body: &[u8],
    max_chunk: usize,
) -> io::Result<PendingRmaReply> {
    let offset = u64::from_le_bytes(
        body.get(..8)
            .ok_or_else(invalid)?
            .try_into()
            .map_err(|_| invalid())?,
    );
    let (result, len) = match header.kind {
        Kind::RmaRead => {
            if body.len() != 16 {
                return Err(invalid());
            }
            let len = u64::from_le_bytes(body[8..].try_into().map_err(|_| invalid())?);
            if len > max_chunk as u64 {
                return Err(invalid());
            }
            let len = len as usize;
            (memory.can_read(header.value, offset, len), len)
        }
        Kind::RmaWrite => (memory.write(header.value, offset, &body[8..]), 0),
        _ => return Err(invalid()),
    };
    Ok(if result.is_ok() {
        PendingRmaReply {
            id: header.id,
            key: header.value,
            offset,
            len,
            status: 0,
        }
    } else {
        PendingRmaReply {
            id: header.id,
            key: header.value,
            offset,
            len: 0,
            status: ACCESS,
        }
    })
}

pub(crate) fn target(
    memory: &mut HostMemory,
    header: Header,
    body: &[u8],
    slab: &mut Vec<u8>,
    max_chunk: usize,
) -> io::Result<Header> {
    let reply = parse_target(memory, header, body, max_chunk)?;
    if reply.status == 0 && reply.len != 0 {
        if slab.len() < reply.len {
            slab.resize(reply.len, 0);
        }
        reply.write_body(memory, &mut slab[..reply.len])?;
    }
    Ok(reply.header())
}
