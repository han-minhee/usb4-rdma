use crate::{Error, Result};
use std::sync::Arc;

use super::{
    CHUNK, FLAG_HEADER_CRC, FrameHeader, classify_wire_format, decode_header_with_len, put32,
    verify_crc_with, write_header_with_format,
};

/// Small control frames are inline; data handles share immutable pooled storage.
#[derive(Clone)]
enum Payload {
    Inline([u8; 32], usize),
    Pooled(Arc<[u8; CHUNK]>, usize),
    Owned(Arc<[u8]>),
}

#[derive(Clone)]
pub struct Packet {
    pub header: FrameHeader,
    payload: Payload,
}

/// Setup-time storage. `Arc::get_mut` guarantees exclusive reuse after the last
/// packet clone retires, including clones moved to another thread.
pub struct PacketPool {
    pages: Vec<Arc<[u8; CHUNK]>>,
    cursor: usize,
}

impl PacketPool {
    pub fn new(capacity: usize) -> Self {
        Self {
            pages: (0..capacity)
                .map(|_| {
                    let boxed: Box<[u8; CHUNK]> = vec![0u8; CHUNK]
                        .into_boxed_slice()
                        .try_into()
                        .expect("CHUNK-sized slice");
                    Arc::from(boxed)
                })
                .collect(),
            cursor: 0,
        }
    }

    pub fn packet(&mut self, h: FrameHeader, data: &[u8]) -> Result<Packet> {
        self.packet_with(h, data.len(), |out| {
            out.copy_from_slice(data);
            Ok(())
        })
    }

    pub fn packet_with(
        &mut self,
        mut header: FrameHeader,
        length: usize,
        fill: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<Packet> {
        if length > CHUNK {
            return Err(Error::Protocol("payload too large"));
        }
        header.length = length as u32;
        header.validate()?;
        if length <= 32 {
            let mut data = [0; 32];
            fill(&mut data[..length])?;
            return Ok(Packet {
                header,
                payload: Payload::Inline(data, length),
            });
        }
        for _ in 0..self.pages.len() {
            let index = self.cursor;
            self.cursor = (index + 1) % self.pages.len();
            if let Some(data) = Arc::get_mut(&mut self.pages[index]) {
                fill(&mut data[..length])?;
                return Ok(Packet {
                    header,
                    payload: Payload::Pooled(self.pages[index].clone(), length),
                });
            }
        }
        Err(Error::Exhausted)
    }

    pub fn decode(&mut self, bytes: &[u8]) -> Result<Packet> {
        let (h, hdr_len) = Packet::checked_header(bytes)?;
        self.packet(h, &bytes[hdr_len..])
    }
}

impl Packet {
    /// Convenience allocator for fixtures/tools. Live transports use `PacketPool`.
    pub fn new(mut header: FrameHeader, data: &[u8]) -> Result<Self> {
        if data.len() > CHUNK {
            return Err(Error::Protocol("payload too large"));
        }
        header.length = data.len() as u32;
        header.validate()?;
        let payload = if data.len() <= 32 {
            let mut bytes = [0; 32];
            bytes[..data.len()].copy_from_slice(data);
            Payload::Inline(bytes, data.len())
        } else {
            Payload::Owned(Arc::from(data))
        };
        Ok(Self { header, payload })
    }

    pub fn data(&self) -> &[u8] {
        match &self.payload {
            Payload::Inline(data, n) => &data[..*n],
            Payload::Pooled(data, n) => &data[..*n],
            Payload::Owned(data) => data,
        }
    }

    pub fn encode(&self, out: &mut [u8]) -> Result<usize> {
        self.header.validate()?;
        if self.header.length as usize != self.data().len() {
            return Err(Error::Protocol("payload length changed"));
        }
        Self::encode_with(&self.header, out, |payload| {
            payload.copy_from_slice(self.data());
            Ok(())
        })
    }

    /// Encode header and fill payload directly into `out`, writing CRC32 in place.
    pub fn encode_with(
        header: &FrameHeader,
        out: &mut [u8],
        fill: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<usize> {
        header.validate()?;
        let fmt = classify_wire_format(header);
        let hdr_len = fmt.header_len();
        let n = hdr_len + header.length as usize;
        if out.len() < n {
            return Err(Error::Protocol("output capacity"));
        }
        let crc_offset = write_header_with_format(header, fmt, out);
        fill(&mut out[hdr_len..n])?;
        let crc_len = if (header.flags & FLAG_HEADER_CRC) != 0 {
            hdr_len
        } else {
            n
        };
        let crc = crc32fast::hash(&out[..crc_len]);
        put32(out, crc_offset, crc);
        Ok(n)
    }

    /// Encode header and write CRC32 in place over a caller-filled frame `frame[..hdr_len + header.length]`.
    pub fn encode_header_and_crc(frame: &mut [u8], header: &FrameHeader) -> Result<usize> {
        header.validate()?;
        let fmt = classify_wire_format(header);
        let hdr_len = fmt.header_len();
        let n = hdr_len + header.length as usize;
        if frame.len() < n {
            return Err(Error::Protocol("output capacity"));
        }
        let crc_offset = write_header_with_format(header, fmt, frame);
        let crc_len = if (header.flags & FLAG_HEADER_CRC) != 0 {
            hdr_len
        } else {
            n
        };
        let crc = crc32fast::hash(&frame[..crc_len]);
        put32(frame, crc_offset, crc);
        Ok(n)
    }

    /// Zero-shift encode when payload already resides at `frame[payload_offset..payload_offset + header.length]`.
    /// Returns `(start_offset, total_wire_len)`.
    pub fn encode_header_and_crc_at(
        frame: &mut [u8],
        payload_offset: usize,
        header: &FrameHeader,
    ) -> Result<(usize, usize)> {
        header.validate()?;
        let fmt = classify_wire_format(header);
        let hdr_len = fmt.header_len();
        let payload_len = header.length as usize;
        let end = payload_offset
            .checked_add(payload_len)
            .ok_or(Error::Protocol("output capacity"))?;
        if payload_offset < hdr_len || frame.len() < end {
            return Err(Error::Protocol("output capacity"));
        }
        let start = payload_offset - hdr_len;
        let crc_offset = write_header_with_format(header, fmt, &mut frame[start..payload_offset]);
        let wire_len = hdr_len + payload_len;
        let crc_len = if (header.flags & FLAG_HEADER_CRC) != 0 {
            hdr_len
        } else {
            wire_len
        };
        let crc = crc32fast::hash(&frame[start..start + crc_len]);
        put32(frame, start + crc_offset, crc);
        Ok((start, wire_len))
    }

    /// Encode header and header-only CRC32 directly before an externally stored payload
    /// (`FLAG_HEADER_CRC` required). Returns `(start_offset, header_len)`.
    pub fn encode_header_only_at(
        frame: &mut [u8],
        payload_offset: usize,
        header: &FrameHeader,
    ) -> Result<(usize, usize)> {
        if (header.flags & FLAG_HEADER_CRC) == 0 {
            return Err(Error::Protocol(
                "header-only encode requires FLAG_HEADER_CRC",
            ));
        }
        header.validate()?;
        let fmt = classify_wire_format(header);
        let hdr_len = fmt.header_len();
        if payload_offset < hdr_len || frame.len() < payload_offset {
            return Err(Error::Protocol("output capacity"));
        }
        let start = payload_offset - hdr_len;
        let crc_offset = write_header_with_format(header, fmt, &mut frame[start..payload_offset]);
        let crc = crc32fast::hash(&frame[start..payload_offset]);
        put32(frame, start + crc_offset, crc);
        Ok((start, hdr_len))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (h, hdr_len) = Self::checked_header(bytes)?;
        Self::new(h, &bytes[hdr_len..])
    }

    /// Verify framing and CRC32 in place, returning the header and borrowed payload slice.
    pub fn decode_raw(bytes: &[u8]) -> Result<(FrameHeader, &[u8])> {
        let (h, hdr_len) = Self::checked_header(bytes)?;
        Ok((h, &bytes[hdr_len..]))
    }

    fn checked_header(bytes: &[u8]) -> Result<(FrameHeader, usize)> {
        let (h, hdr_len, crc_offset) = decode_header_with_len(bytes)?;
        let n = hdr_len + h.length as usize;
        if bytes.len() != n {
            return Err(Error::Protocol("frame length"));
        }
        verify_crc_with(bytes, hdr_len, crc_offset, (h.flags & FLAG_HEADER_CRC) != 0)?;
        Ok((h, hdr_len))
    }
}
