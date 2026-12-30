use crate::{
    AccessFlags, CompletionQueue, EndpointHandle, OwnedMr, ProtectionDomain, QueuePair, WcOpcode,
    WcStatus,
};
use std::{
    collections::VecDeque,
    io::{self, Read, Write},
    os::unix::net::UnixStream,
};

pub const ADDRESS_BYTES: usize = 40;
pub const HELLO_BYTES: usize = ADDRESS_BYTES + 8;
pub const MAX_MESSAGE: usize = 64 * 1024 * 1024;
pub const EAGER_LIMIT: usize = 64 * 1024;

mod link;
mod progress;
mod usb;

pub use link::Link;
use usb::StagedTx;
pub use usb::{Transport, Usb};

pub(super) const MAGIC: &[u8; 4] = b"U4F4";
pub(super) const HEADER: usize = 32;
pub(super) const UNIX_WINDOW: usize = 1024 * 1024;
pub const USB_BULK_CHUNK: usize = 4 * 1024 * 1024;
pub(super) const USB_SMALL_SLOTS: usize = 64;
pub(super) const USB_BULK_SLOTS: usize = 4;
pub(super) const SMALL_STRIDE: usize = HEADER + EAGER_LIMIT + 32; // 65,600 B (64-byte aligned)
pub(super) const BULK_STRIDE: usize = HEADER + USB_BULK_CHUNK + 32; // 4,194,368 B (64-byte aligned)
pub(super) const BULK_BASE: usize = USB_SMALL_SLOTS * SMALL_STRIDE;
pub(super) const CREDIT_SLOT_OFFSET: usize = BULK_BASE + USB_BULK_SLOTS * BULK_STRIDE;
pub(super) const CREDIT_SLOT_IDX: usize = USB_SMALL_SLOTS + USB_BULK_SLOTS;
pub(super) const RX_MR_BYTES: usize = CREDIT_SLOT_OFFSET + 64;
pub(super) const READY_SLOT_OFFSET: usize = CREDIT_SLOT_OFFSET + 32;
pub(super) const READY_MAGIC: u64 = 0x5534_4633_5244_5931;
pub(super) const CREDIT_IMM_FLAG: u64 = 1 << 31;
pub(super) const TX_MR_BYTES: usize = BULK_STRIDE * USB_BULK_SLOTS;
pub(super) const STANDING_RECVS: usize = 8;
pub(super) const HELLO_SDK_TAG: u64 = 0x4f46_4933;
pub(super) const HELLO_RX_CAP: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Address(pub [u8; ADDRESS_BYTES]);

impl Address {
    pub fn new(handle: EndpointHandle) -> io::Result<Self> {
        let mut bytes = [0; ADDRESS_BYTES];
        bytes[..4].copy_from_slice(MAGIC);
        bytes[4..24].copy_from_slice(&handle.to_bytes());
        std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes[24..])?;
        Ok(Self(bytes))
    }

    pub fn parse(bytes: [u8; ADDRESS_BYTES]) -> io::Result<Self> {
        if &bytes[..4] != MAGIC {
            return Err(invalid());
        }
        let address = Self(bytes);
        address.handle()?;
        Ok(address)
    }

    pub fn handle(self) -> io::Result<EndpointHandle> {
        EndpointHandle::from_bytes(&self.0[4..24]).map_err(sdk)
    }

    pub fn abstract_name(self) -> String {
        use std::fmt::Write;
        let mut name = String::from("usb4-ofi-");
        for value in &self.0[24..] {
            write!(name, "{value:02x}").expect("writing to a String");
        }
        name
    }
}

#[track_caller]
pub fn invalid() -> io::Error {
    let loc = std::panic::Location::caller();
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid data at {}:{}", loc.file(), loc.line()),
    )
}

pub fn sdk(error: crate::Error) -> io::Error {
    io::Error::other(error)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Hello = 1,
    HelloAck = 2,
    Offer = 3,
    Grant = 4,
    Data = 5,
    Done = 6,
    Eager = 7,
    Credit = 8,
    RmaRead = 9,
    RmaWrite = 10,
    RmaResult = 11,
}

#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub kind: Kind,
    pub tagged: bool,
    pub ack_small: u8,
    pub ack_bulk: u8,
    pub ack_eager: u8,
    pub id: u64,
    pub value: u64,
    pub body: usize,
}

impl Header {
    pub fn control(kind: Kind, id: u64, value: u64) -> Self {
        Self {
            kind,
            tagged: false,
            ack_small: 0,
            ack_bulk: 0,
            ack_eager: 0,
            id,
            value,
            body: 0,
        }
    }

    pub(super) fn encode(self, buffer: &mut [u8]) {
        let header = &mut buffer[..HEADER];
        header.fill(0);
        header[..4].copy_from_slice(MAGIC);
        header[4] = self.kind as u8;
        header[5] = u8::from(self.tagged);
        header[6] = self.ack_small;
        header[7] = self.ack_bulk;
        header[8..16].copy_from_slice(&self.id.to_le_bytes());
        header[16..24].copy_from_slice(&self.value.to_le_bytes());
        header[24..28].copy_from_slice(&(self.body as u32).to_le_bytes());
        header[28] = self.ack_eager;
    }

    pub(super) fn parse(header: &[u8]) -> io::Result<Self> {
        if header.len() < HEADER
            || &header[..4] != MAGIC
            || header[5] > 1
            || header[29..32] != [0; 3]
        {
            return Err(invalid());
        }
        let kind = match header[4] {
            1 => Kind::Hello,
            2 => Kind::HelloAck,
            3 => Kind::Offer,
            4 => Kind::Grant,
            5 => Kind::Data,
            6 => Kind::Done,
            7 => Kind::Eager,
            8 => Kind::Credit,
            9 => Kind::RmaRead,
            10 => Kind::RmaWrite,
            11 => Kind::RmaResult,
            _ => return Err(invalid()),
        };
        let body = u32::from_le_bytes(header[24..28].try_into().expect("header")) as usize;
        match kind {
            Kind::Hello if body != HELLO_BYTES => return Err(invalid()),
            Kind::Offer if body != 8 => return Err(invalid()),
            Kind::RmaRead if body != 16 => return Err(invalid()),
            Kind::RmaWrite if !(8..=USB_BULK_CHUNK).contains(&body) => return Err(invalid()),
            Kind::Eager if body > EAGER_LIMIT => return Err(invalid()),
            Kind::RmaResult if body > USB_BULK_CHUNK => return Err(invalid()),
            Kind::Data if body == 0 || body > USB_BULK_CHUNK => return Err(invalid()),
            Kind::HelloAck | Kind::Grant | Kind::Done | Kind::Credit if body != 0 => {
                return Err(invalid());
            }
            _ => {}
        }
        Ok(Self {
            kind,
            tagged: header[5] == 1,
            ack_small: header[6],
            ack_bulk: header[7],
            ack_eager: header[28],
            id: u64::from_le_bytes(header[8..16].try_into().expect("header")),
            value: u64::from_le_bytes(header[16..24].try_into().expect("header")),
            body,
        })
    }
}

pub(super) fn try_io(result: io::Result<usize>) -> io::Result<usize> {
    match result {
        Ok(0) => Err(io::ErrorKind::UnexpectedEof.into()),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(0)
        }
        result => result,
    }
}
