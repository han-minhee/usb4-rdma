//! Cursor state for a caller-owned receive buffer, including registered I/O buffers.

use crate::{
    Error, Result,
    protocol::{
        FLAG_HEADER_CRC, FrameHeader, decode_header_with_len, header_len_from_prefix,
        verify_crc_with,
    },
};

#[derive(Default)]
pub struct Framer {
    start: usize,
    end: usize,
    header: Option<(FrameHeader, usize, usize)>,
    crc_verified: bool,
}

impl Framer {
    pub fn end(&self) -> usize {
        self.end
    }

    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }

    pub fn filled(&mut self, count: usize, capacity: usize) -> Result<()> {
        self.end = self
            .end
            .checked_add(count)
            .filter(|&end| end <= capacity)
            .ok_or(Error::Protocol("receive buffer overrun"))?;
        Ok(())
    }

    /// Borrow the next validated frame. Keep it pending until the consumer accepts it.
    pub fn frame<'a>(&mut self, buffer: &'a [u8]) -> Result<Option<(FrameHeader, &'a [u8])>> {
        let bytes = buffer
            .get(self.start..self.end)
            .ok_or(Error::Protocol("receive buffer range"))?;
        if self.header.is_none() && bytes.len() >= 4 {
            let needed_hdr = header_len_from_prefix(bytes)?;
            if bytes.len() >= needed_hdr {
                self.header = Some(decode_header_with_len(bytes)?);
                self.crc_verified = false;
            }
        }
        let Some((header, hdr_len, crc_offset)) = self.header else {
            return Ok(None);
        };
        let Some(frame) = bytes.get(..hdr_len + header.length as usize) else {
            return Ok(None);
        };
        if !self.crc_verified {
            verify_crc_with(
                frame,
                hdr_len,
                crc_offset,
                (header.flags & FLAG_HEADER_CRC) != 0,
            )?;
            self.crc_verified = true;
        }
        Ok(Some((header, &frame[hdr_len..])))
    }

    pub fn consume(&mut self) {
        let (header, hdr_len, _) = self.header.take().expect("consume an accepted frame");
        self.crc_verified = false;
        self.start += hdr_len + header.length as usize;
    }

    /// Make room for the next read after parsing all complete buffered frames.
    pub fn compact(&mut self, buffer: &mut [u8]) {
        if self.start != 0 {
            buffer.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
            self.crc_verified = false;
        }
    }

    /// Copy any incomplete tail from `from` into the start of `to` and reset cursors.
    pub fn move_tail_to(&mut self, from: &[u8], to: &mut [u8]) -> Result<()> {
        let tail = self.end.saturating_sub(self.start);
        if to.len() < tail || from.len() < self.end {
            return Err(Error::Protocol("receive buffer range"));
        }
        if tail > 0 {
            to[..tail].copy_from_slice(&from[self.start..self.end]);
        }
        self.start = 0;
        self.end = tail;
        self.crc_verified = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Kind, MAX_FRAME, Packet};

    #[test]
    fn cached_crc_allows_repeated_peek_and_resets_on_consume() {
        let mut h1 = FrameHeader::control(Kind::Data, 0, 1, 7);
        h1.total = 4;
        let p1 = Packet::new(h1, b"abcd").unwrap();
        let mut h2 = FrameHeader::control(Kind::Data, 0, 1, 7);
        h2.request = 2;
        h2.total = 4;
        let p2 = Packet::new(h2, b"wxyz").unwrap();

        let mut buf = vec![0u8; MAX_FRAME * 2];
        let n1 = p1.encode(&mut buf).unwrap();
        let n2 = p2.encode(&mut buf[n1..]).unwrap();

        let mut framer = Framer::default();
        framer.filled(n1 + n2, buf.len()).unwrap();
        assert_eq!(framer.frame(&buf).unwrap().unwrap().1, b"abcd");
        // Cache verification until consume(), then check the next frame independently.
        buf[p1.header.wire_header_len() - 4] ^= 0xff;
        assert_eq!(framer.frame(&buf).unwrap().unwrap().1, b"abcd");
        framer.consume();
        assert_eq!(framer.frame(&buf).unwrap().unwrap().1, b"wxyz");
        framer.consume();
        assert!(framer.is_empty());

        let n3 = p2.encode(&mut buf).unwrap();
        buf[n3 - 1] ^= 1;
        let mut framer2 = Framer::default();
        framer2.filled(n3, buf.len()).unwrap();
        assert!(framer2.frame(&buf).is_err());
    }
}
