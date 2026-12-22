use super::{
    endpoint::{ACCESS, Buffer, Completion},
    wire::{EAGER_LIMIT, Header, Kind, USB_BULK_CHUNK, invalid},
};
use crate::host_memory::HostMemory;
use std::io;

pub const RMA_MAX_CHUNK: usize = USB_BULK_CHUNK; // up to 4 MiB per RMA frame over bulk slots
const MAX_RMA_INFLIGHT: usize = 4;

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
    issue_cursor: usize,
    done_cursor: usize,
    in_flight: [(usize, usize); MAX_RMA_INFLIGHT],
    in_flight_head: usize,
    in_flight_count: usize,
    error: i32,
}

impl Job {
    pub fn new(id: u64, peer: usize, request: Request) -> Self {
        Self {
            id,
            peer,
            request,
            issue_cursor: 0,
            done_cursor: 0,
            in_flight: [(0, 0); MAX_RMA_INFLIGHT],
            in_flight_head: 0,
            in_flight_count: 0,
            error: 0,
        }
    }

    pub fn next_is_bulk(&self, max_chunk: usize) -> bool {
        self.request.write
            && 8 + (self.request.buffer.len - self.issue_cursor).min(max_chunk) > EAGER_LIMIT
    }

    pub fn prepare_header(&mut self, max_chunk: usize) -> Option<(Header, u64, usize)> {
        if self.error != 0
            || self.in_flight_count >= MAX_RMA_INFLIGHT
            || (self.issue_cursor == self.request.buffer.len && self.in_flight_count > 0)
            || (self.issue_cursor == self.request.buffer.len
                && self.done_cursor == self.request.buffer.len
                && self.request.buffer.len > 0)
        {
            return None;
        }
        let limit = max_chunk.clamp(1, RMA_MAX_CHUNK - 8);
        let buf_off = self.issue_cursor;
        let len = (self.request.buffer.len - buf_off).min(limit);
        let tail = (self.in_flight_head + self.in_flight_count) % MAX_RMA_INFLIGHT;
        self.in_flight[tail] = (buf_off, len);
        self.in_flight_count += 1;
        self.issue_cursor += len;
        let offset = self.request.offset + buf_off as u64;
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
            let buf_off = (offset - self.request.offset) as usize;
            dst[8..8 + len].copy_from_slice(self.request.buffer.read(buf_off, len));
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
        if self.in_flight_count == 0
            || header.id != self.id
            || header.value != 0 && header.value != ACCESS as u64
        {
            return Err(invalid());
        }
        let (buf_off, len) = self.in_flight[self.in_flight_head];
        self.in_flight_head = (self.in_flight_head + 1) % MAX_RMA_INFLIGHT;
        self.in_flight_count -= 1;
        if header.value != 0 {
            if !body.is_empty() {
                return Err(invalid());
            }
            if self.error == 0 {
                self.error = header.value as i32;
            }
            return Ok(self.in_flight_count == 0);
        }
        if self.error != 0 {
            return Ok(self.in_flight_count == 0);
        }
        if self.request.write {
            if !body.is_empty() {
                return Err(invalid());
            }
        } else {
            if body.len() != len {
                return Err(invalid());
            }
            self.request.buffer.copy_from(buf_off, body);
        }
        self.done_cursor += len;
        Ok(self.done_cursor == self.request.buffer.len && self.in_flight_count == 0)
    }

    pub fn completion(&self, status: i32) -> Option<Completion> {
        let final_status = if self.error != 0 { self.error } else { status };
        (self.request.notify || final_status != 0).then_some(Completion {
            context: self.request.context,
            address: self.peer as u64,
            len: self.done_cursor,
            kind: if self.request.write { 6 } else { 5 },
            status: final_status,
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
