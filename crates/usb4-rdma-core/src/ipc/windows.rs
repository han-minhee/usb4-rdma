use super::*;
use crate::rdma::AccessFlags;
use libc::c_void;
use sha2::{Digest, Sha256};
use std::{
    cell::{Cell, UnsafeCell},
    fs::File,
    io::{Read, Write},
    marker::PhantomData,
    mem::size_of,
    os::windows::io::AsRawHandle,
    path::{Path, PathBuf},
    ptr::NonNull,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

const IPC_MAGIC: [u8; 4] = *b"U4IP";
const IPC_VERSION: u32 = 2;
const MARKER_MAGIC: [u8; 4] = *b"U4WP";
const MARKER_LEN: usize = 68; // 4-byte magic + 64-byte pipe name

const CTRL_REG_MR: u32 = 1;
const CTRL_DEREG_MR: u32 = 2;
const CTRL_MSG_BYTES: usize = 24;
const CTRL_REG_BYTES: usize = CTRL_MSG_BYTES + 64;
const HANDSHAKE_BYTES: usize = 64 + 64 + 64; // Welcome(64) + arena_name(64) + wake_name(64)

const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;
const PIPE_ACCESS_DUPLEX: u32 = 0x0000_0003;
const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
const FILE_FLAG_FIRST_PIPE_INSTANCE: u32 = 0x0008_0000;
const PIPE_TYPE_BYTE: u32 = 0x0000_0000;
const PIPE_READMODE_BYTE: u32 = 0x0000_0000;
const PIPE_WAIT: u32 = 0x0000_0000;
const PIPE_REJECT_REMOTE_CLIENTS: u32 = 0x0000_0008;
const GENERIC_READ: u32 = 0x8000_0000;
const GENERIC_WRITE: u32 = 0x4000_0000;
const OPEN_EXISTING: u32 = 3;
const PAGE_READWRITE: u32 = 0x04;
const FILE_MAP_ALL_ACCESS: u32 = 0x000F_001F;
const EVENT_MODIFY_STATE: u32 = 0x0002;
const SYNCHRONIZE: u32 = 0x0010_0000;
const LOCKFILE_FAIL_IMMEDIATELY: u32 = 1;
const LOCKFILE_EXCLUSIVE_LOCK: u32 = 2;
const WAIT_OBJECT_0: u32 = 0;
const ERROR_IO_PENDING: u32 = 997;
const ERROR_PIPE_CONNECTED: u32 = 535;
const ERROR_PIPE_BUSY: u32 = 231;
const ERROR_BROKEN_PIPE: u32 = 109;
const ERROR_NO_DATA: u32 = 232;
const ERROR_ALREADY_EXISTS: u32 = 183;

#[repr(C)]
#[derive(Clone, Copy)]
struct Overlapped {
    internal: usize,
    internal_high: usize,
    offset: u32,
    offset_high: u32,
    h_event: *mut c_void,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateNamedPipeW(
        lp_name: *const u16,
        dw_open_mode: u32,
        dw_pipe_mode: u32,
        n_max_instances: u32,
        n_out_buffer_size: u32,
        n_in_buffer_size: u32,
        n_default_time_out: u32,
        lp_security_attributes: *mut c_void,
    ) -> *mut c_void;
    fn ConnectNamedPipe(h_named_pipe: *mut c_void, lp_overlapped: *mut Overlapped) -> i32;
    fn DisconnectNamedPipe(h_named_pipe: *mut c_void) -> i32;
    fn WaitNamedPipeW(lp_named_pipe_name: *const u16, n_time_out: u32) -> i32;
    fn PeekNamedPipe(
        h_named_pipe: *mut c_void,
        lp_buffer: *mut c_void,
        n_buffer_size: u32,
        lp_bytes_read: *mut u32,
        lp_total_bytes_avail: *mut u32,
        lp_bytes_left_this_message: *mut u32,
    ) -> i32;
    fn CreateFileW(
        lp_file_name: *const u16,
        dw_desired_access: u32,
        dw_share_mode: u32,
        lp_security_attributes: *mut c_void,
        dw_creation_disposition: u32,
        dw_flags_and_attributes: u32,
        h_template_file: *mut c_void,
    ) -> *mut c_void;
    fn ReadFile(
        h_file: *mut c_void,
        lp_buffer: *mut c_void,
        n_number_of_bytes_to_read: u32,
        lp_number_of_bytes_read: *mut u32,
        lp_overlapped: *mut Overlapped,
    ) -> i32;
    fn WriteFile(
        h_file: *mut c_void,
        lp_buffer: *const c_void,
        n_number_of_bytes_to_write: u32,
        lp_number_of_bytes_written: *mut u32,
        lp_overlapped: *mut Overlapped,
    ) -> i32;
    fn GetOverlappedResult(
        h_file: *mut c_void,
        lp_overlapped: *mut Overlapped,
        lp_number_of_bytes_transferred: *mut u32,
        b_wait: i32,
    ) -> i32;
    fn CancelIoEx(h_file: *mut c_void, lp_overlapped: *mut Overlapped) -> i32;
    fn CreateFileMappingW(
        h_file: *mut c_void,
        lp_file_mapping_attributes: *mut c_void,
        fl_protect: u32,
        dw_maximum_size_high: u32,
        dw_maximum_size_low: u32,
        lp_name: *const u16,
    ) -> *mut c_void;
    fn OpenFileMappingW(
        dw_desired_access: u32,
        b_inherit_handle: i32,
        lp_name: *const u16,
    ) -> *mut c_void;
    fn MapViewOfFile(
        h_file_mapping_object: *mut c_void,
        dw_desired_access: u32,
        dw_file_offset_high: u32,
        dw_file_offset_low: u32,
        dw_number_of_bytes_to_map: usize,
    ) -> *mut c_void;
    fn UnmapViewOfFile(lp_base_address: *const c_void) -> i32;
    fn CreateEventW(
        lp_event_attributes: *mut c_void,
        b_manual_reset: i32,
        b_initial_state: i32,
        lp_name: *const u16,
    ) -> *mut c_void;
    fn OpenEventW(
        dw_desired_access: u32,
        b_inherit_handle: i32,
        lp_name: *const u16,
    ) -> *mut c_void;
    fn SetEvent(h_event: *mut c_void) -> i32;
    fn ResetEvent(h_event: *mut c_void) -> i32;
    fn WaitForSingleObject(h_handle: *mut c_void, dw_milliseconds: u32) -> u32;
    fn LockFileEx(
        h_file: *mut c_void,
        dw_flags: u32,
        dw_reserved: u32,
        n_number_of_bytes_to_lock_low: u32,
        n_number_of_bytes_to_lock_high: u32,
        lp_overlapped: *mut Overlapped,
    ) -> i32;
    fn GetLastError() -> u32;
    fn CloseHandle(h_object: *mut c_void) -> i32;
}

static NEXT_IPC_SEQ: AtomicU64 = AtomicU64::new(1);

fn to_wide_nul(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}

fn name_bytes_to_wide(name: &[u8; 64]) -> Result<Vec<u16>> {
    let end = name.iter().position(|&b| b == 0).unwrap_or(name.len());
    let s = std::str::from_utf8(&name[..end])
        .map_err(|_| Error::Protocol("invalid IPC object name"))?;
    if s.is_empty() {
        return Err(Error::Protocol("empty IPC object name"));
    }
    Ok(to_wide_nul(s))
}

fn encode_fixed_name(s: &str) -> Result<[u8; 64]> {
    let mut out = [0u8; 64];
    if s.is_empty() || s.len() >= out.len() {
        return Err(Error::Exhausted);
    }
    out[..s.len()].copy_from_slice(s.as_bytes());
    Ok(out)
}

#[derive(Debug)]
struct OwnedHandle(NonNull<c_void>);

// SAFETY: Win32 kernel handles (`HANDLE`) are thread-safe to move across threads and close once.
unsafe impl Send for OwnedHandle {}

impl OwnedHandle {
    fn from_raw(raw: *mut c_void) -> Result<Self> {
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self(NonNull::new(raw).expect("non-null handle")))
    }

    fn as_raw(&self) -> *mut c_void {
        self.0.as_ptr()
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an owned Win32 handle not closed elsewhere.
        unsafe {
            CloseHandle(self.0.as_ptr());
        }
    }
}

#[repr(C, align(64))]
struct ArenaHeader {
    doorbell: AtomicU64,
    daemon_sleeping: AtomicBool,
    _pad: [u8; 55],
}

#[repr(C, align(64))]
struct Slot {
    state: AtomicU32,
    padding: [u8; 60],
    desc: UnsafeCell<Descriptor>,
    desc_pad: [u8; 24],
    data: UnsafeCell<[u8; WINDOW]>,
}

#[repr(C)]
struct Arena {
    header: ArenaHeader,
    slots: [Slot; SLOTS],
}

const MAP_BYTES: usize = size_of::<Arena>();

struct Mapping {
    ptr: NonNull<Arena>,
    _handle: OwnedHandle,
    name: [u8; 64],
    _single_owner: PhantomData<Cell<()>>,
}

// SAFETY: `Mapping` is moved between threads, never shared concurrently; each process has
// one serialized endpoint and slot atomic transitions transfer exclusive ownership.
unsafe impl Send for Mapping {}

impl Mapping {
    fn new() -> Result<Self> {
        let seq = NEXT_IPC_SEQ.fetch_add(1, Ordering::Relaxed);
        let rand = crate::os_random::random_u64()?;
        let name = encode_fixed_name(&format!(
            "Local\\u4rd-ipc-{}-{seq}-{rand:016x}",
            std::process::id()
        ))?;
        let wide = name_bytes_to_wide(&name)?;
        let high = ((MAP_BYTES as u64) >> 32) as u32;
        let low = (MAP_BYTES as u64 & 0xFFFF_FFFF) as u32;
        // SAFETY: `wide` is NUL-terminated UTF-16; `INVALID_HANDLE_VALUE` creates a pagefile section.
        let handle = OwnedHandle::from_raw(unsafe {
            CreateFileMappingW(
                INVALID_HANDLE_VALUE,
                std::ptr::null_mut(),
                PAGE_READWRITE,
                high,
                low,
                wide.as_ptr(),
            )
        })?;
        // SAFETY: `GetLastError` reads the calling thread's Win32 error code.
        if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
            return Err(Error::Protocol("IPC arena mapping collision"));
        }
        Self::map_handle(handle, name)
    }

    fn open(name: [u8; 64]) -> Result<Self> {
        let wide = name_bytes_to_wide(&name)?;
        // SAFETY: `wide` is NUL-terminated UTF-16.
        let handle = OwnedHandle::from_raw(unsafe {
            OpenFileMappingW(FILE_MAP_ALL_ACCESS, 0, wide.as_ptr())
        })?;
        Self::map_handle(handle, name)
    }

    fn map_handle(handle: OwnedHandle, name: [u8; 64]) -> Result<Self> {
        // SAFETY: `handle` is a live section of at least `MAP_BYTES` bytes.
        let view = unsafe { MapViewOfFile(handle.as_raw(), FILE_MAP_ALL_ACCESS, 0, 0, MAP_BYTES) };
        let ptr = NonNull::new(view.cast::<Arena>())
            .ok_or_else(|| Error::Io(std::io::Error::last_os_error()))?;
        Ok(Self {
            ptr,
            _handle: handle,
            name,
            _single_owner: PhantomData,
        })
    }

    fn doorbell(&self) -> &AtomicU64 {
        // SAFETY: `MapViewOfFile` returns a page-aligned zeroed `Arena`.
        unsafe { &(*self.ptr.as_ptr()).header.doorbell }
    }

    fn daemon_sleeping(&self) -> &AtomicBool {
        // SAFETY: `MapViewOfFile` returns a page-aligned zeroed `Arena`.
        unsafe { &(*self.ptr.as_ptr()).header.daemon_sleeping }
    }

    fn slot(&self, i: usize) -> Result<&Slot> {
        if i >= SLOTS {
            return Err(Error::Stale);
        }
        // SAFETY: `MapViewOfFile` maps `SLOTS` zero-initialized `Slot` elements.
        Ok(unsafe { &(*self.ptr.as_ptr()).slots[i] })
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was returned by `MapViewOfFile` and remains owned until Drop.
        unsafe {
            UnmapViewOfFile(self.ptr.as_ptr().cast());
        }
    }
}

fn descriptor(slot: &Slot) -> Descriptor {
    // SAFETY: caller holds the atomic state transition owning descriptor reads.
    unsafe { *slot.desc.get() }
}

fn write_descriptor(slot: &Slot, d: Descriptor) {
    // SAFETY: caller owns the slot exclusively during WRITING/BUSY/CONSUMED.
    unsafe {
        *slot.desc.get() = d;
    }
}

#[derive(Debug)]
pub enum ControlEvent {
    None,
    Disconnected,
    RegMr {
        backing: [u8; 64],
        len: usize,
        access: AccessFlags,
    },
    DeregMr {
        mr_id: u64,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct ControlReply {
    pub status: i32,
    pub mr_id: u64,
    pub rkey: u64,
}

impl ControlReply {
    fn encode(self) -> [u8; CTRL_MSG_BYTES] {
        let mut b = [0u8; CTRL_MSG_BYTES];
        b[0..4].copy_from_slice(&self.status.to_le_bytes());
        b[8..16].copy_from_slice(&self.mr_id.to_le_bytes());
        b[16..24].copy_from_slice(&self.rkey.to_le_bytes());
        b
    }

    fn decode(b: &[u8; CTRL_MSG_BYTES]) -> Self {
        Self {
            status: i32::from_le_bytes(b[0..4].try_into().unwrap()),
            mr_id: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            rkey: u64::from_le_bytes(b[16..24].try_into().unwrap()),
        }
    }
}

fn last_error() -> u32 {
    // SAFETY: `GetLastError` reads the calling thread's Win32 last-error code with no pointers.
    unsafe { GetLastError() }
}

fn new_manual_reset_event() -> Result<OwnedHandle> {
    // SAFETY: null security attributes and null name create an unnamed manual-reset Win32 event.
    OwnedHandle::from_raw(unsafe { CreateEventW(std::ptr::null_mut(), 1, 0, std::ptr::null()) })
}

fn pipe_write_all(pipe: &OwnedHandle, data: &[u8], timeout: Duration) -> Result<()> {
    let ev = new_manual_reset_event()?;
    let mut offset = 0usize;
    let deadline = Instant::now() + timeout;
    while offset < data.len() {
        // SAFETY: `ev` is a valid manual-reset event.
        unsafe { ResetEvent(ev.as_raw()) };
        let mut ov = Overlapped {
            internal: 0,
            internal_high: 0,
            offset: 0,
            offset_high: 0,
            h_event: ev.as_raw(),
        };
        let mut written = 0u32;
        // SAFETY: `pipe` and `data[offset..]` and `ov` stay valid until `GetOverlappedResult` completes.
        let ok = unsafe {
            WriteFile(
                pipe.as_raw(),
                data[offset..].as_ptr().cast(),
                (data.len() - offset) as u32,
                &mut written,
                &mut ov,
            )
        };
        if ok == 0 {
            let err = last_error();
            if err != ERROR_IO_PENDING {
                return Err(std::io::Error::from_raw_os_error(err as i32).into());
            }
            let ms = deadline
                .saturating_duration_since(Instant::now())
                .as_millis()
                .clamp(1, u32::MAX as u128) as u32;
            // SAFETY: waiting on our stack `ov.h_event`.
            if unsafe { WaitForSingleObject(ev.as_raw(), ms) } != WAIT_OBJECT_0 {
                // SAFETY: cancel the pending overlapped write before `ov` leaves scope.
                unsafe {
                    CancelIoEx(pipe.as_raw(), &mut ov);
                    let mut cancelled = 0u32;
                    GetOverlappedResult(pipe.as_raw(), &mut ov, &mut cancelled, 1);
                }
                return Err(Error::Timeout);
            }
            // SAFETY: `ov` signaled completion; collect written byte count.
            if unsafe { GetOverlappedResult(pipe.as_raw(), &mut ov, &mut written, 1) } == 0 {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        if written == 0 {
            return Err(Error::Disconnected);
        }
        offset += written as usize;
    }
    Ok(())
}

fn pipe_read_exact(pipe: &OwnedHandle, out: &mut [u8], timeout: Duration) -> Result<()> {
    let ev = new_manual_reset_event()?;
    let mut offset = 0usize;
    let deadline = Instant::now() + timeout;
    while offset < out.len() {
        // SAFETY: `ev` is a valid manual-reset event.
        unsafe { ResetEvent(ev.as_raw()) };
        let mut ov = Overlapped {
            internal: 0,
            internal_high: 0,
            offset: 0,
            offset_high: 0,
            h_event: ev.as_raw(),
        };
        let mut read = 0u32;
        // SAFETY: `pipe`, `out[offset..]`, and `ov` stay valid until `GetOverlappedResult` completes.
        let ok = unsafe {
            ReadFile(
                pipe.as_raw(),
                out[offset..].as_mut_ptr().cast(),
                (out.len() - offset) as u32,
                &mut read,
                &mut ov,
            )
        };
        if ok == 0 {
            let err = last_error();
            if err != ERROR_IO_PENDING {
                return Err(std::io::Error::from_raw_os_error(err as i32).into());
            }
            let ms = deadline
                .saturating_duration_since(Instant::now())
                .as_millis()
                .clamp(1, u32::MAX as u128) as u32;
            // SAFETY: waiting on `ev`.
            if unsafe { WaitForSingleObject(ev.as_raw(), ms) } != WAIT_OBJECT_0 {
                // SAFETY: cancel pending overlapped read before `ov` and `out` leave scope.
                unsafe {
                    CancelIoEx(pipe.as_raw(), &mut ov);
                    let mut cancelled = 0u32;
                    GetOverlappedResult(pipe.as_raw(), &mut ov, &mut cancelled, 1);
                }
                return Err(Error::Timeout);
            }
            // SAFETY: `ov` signaled completion.
            if unsafe { GetOverlappedResult(pipe.as_raw(), &mut ov, &mut read, 1) } == 0 {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        if read == 0 {
            return Err(Error::Disconnected);
        }
        offset += read as usize;
    }
    Ok(())
}

fn pipe_broken(pipe: &OwnedHandle) -> Result<bool> {
    let mut avail = 0u32;
    // SAFETY: `PeekNamedPipe` with null buffer checks available bytes and pipe state non-blockingly.
    let ok = unsafe {
        PeekNamedPipe(
            pipe.as_raw(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            &mut avail,
            std::ptr::null_mut(),
        )
    };
    if ok != 0 {
        return Ok(false);
    }
    let err = last_error();
    if matches!(err, ERROR_BROKEN_PIPE | ERROR_NO_DATA) {
        return Ok(true);
    }
    Err(std::io::Error::from_raw_os_error(err as i32).into())
}

fn pipe_bytes_avail(pipe: &OwnedHandle) -> Result<Option<usize>> {
    let mut avail = 0u32;
    // SAFETY: `PeekNamedPipe` with null buffer checks available bytes non-blockingly.
    let ok = unsafe {
        PeekNamedPipe(
            pipe.as_raw(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            &mut avail,
            std::ptr::null_mut(),
        )
    };
    if ok != 0 {
        return Ok(Some(avail as usize));
    }
    let err = last_error();
    if matches!(err, ERROR_BROKEN_PIPE | ERROR_NO_DATA) {
        return Ok(None);
    }
    Err(std::io::Error::from_raw_os_error(err as i32).into())
}

fn read_marker_pipe_name(path: &Path) -> Result<[u8; 64]> {
    let bytes = std::fs::read(path)?;
    if bytes.len() != MARKER_LEN || bytes[..4] != MARKER_MAGIC {
        return Err(Error::Protocol(
            "IPC path is not a valid Windows IPC marker",
        ));
    }
    let mut name = [0u8; 64];
    name.copy_from_slice(&bytes[4..MARKER_LEN]);
    let _ = name_bytes_to_wide(&name)?;
    Ok(name)
}

pub struct Client {
    map: Mapping,
    pipe: OwnedHandle,
    wake_event: OwnedHandle,
    pub welcome: Welcome,
    leased: [bool; SLOTS],
    next_slot: usize,
}

impl Client {
    pub fn connect(path: &Path) -> Result<Self> {
        let pipe_name = read_marker_pipe_name(path)?;
        let wide = name_bytes_to_wide(&pipe_name)?;
        let deadline = Instant::now() + Duration::from_secs(5);
        let pipe = loop {
            // SAFETY: `wide` is a NUL-terminated UTF-16 pipe path.
            let raw = unsafe {
                CreateFileW(
                    wide.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    0,
                    std::ptr::null_mut(),
                    OPEN_EXISTING,
                    FILE_FLAG_OVERLAPPED,
                    std::ptr::null_mut(),
                )
            };
            if !raw.is_null() && raw != INVALID_HANDLE_VALUE {
                break OwnedHandle::from_raw(raw)?;
            }
            let err = last_error();
            if err == ERROR_PIPE_BUSY && Instant::now() < deadline {
                // SAFETY: wait briefly for the server to arm the next pipe instance.
                unsafe { WaitNamedPipeW(wide.as_ptr(), 100) };
                continue;
            }
            return Err(std::io::Error::from_raw_os_error(err as i32).into());
        };

        let mut handshake = [0u8; HANDSHAKE_BYTES];
        pipe_read_exact(&pipe, &mut handshake, Duration::from_secs(5))?;
        if handshake[..4] != IPC_MAGIC
            || handshake[4..8] != IPC_VERSION.to_le_bytes()
            || handshake[12..16] != (SLOTS as u32).to_le_bytes()
        {
            return Err(Error::Protocol("IPC version/layout"));
        }
        let welcome = Welcome {
            node: u32::from_le_bytes(handshake[8..12].try_into().unwrap()),
            epoch: u64::from_le_bytes(handshake[16..24].try_into().unwrap()),
            digest: handshake[24..56].try_into().unwrap(),
            client: u64::from_le_bytes(handshake[56..64].try_into().unwrap()),
        };
        let mut arena_name = [0u8; 64];
        arena_name.copy_from_slice(&handshake[64..128]);
        let mut wake_name = [0u8; 64];
        wake_name.copy_from_slice(&handshake[128..192]);

        let map = Mapping::open(arena_name)?;
        let wake_wide = name_bytes_to_wide(&wake_name)?;
        // SAFETY: `wake_wide` is a NUL-terminated UTF-16 event name created by the daemon.
        let wake_event = OwnedHandle::from_raw(unsafe {
            OpenEventW(EVENT_MODIFY_STATE | SYNCHRONIZE, 0, wake_wide.as_ptr())
        })?;

        Ok(Self {
            map,
            pipe,
            wake_event,
            welcome,
            leased: [false; SLOTS],
            next_slot: 0,
        })
    }

    pub fn alive(&mut self) -> Result<()> {
        match pipe_broken(&self.pipe) {
            Ok(false) => Ok(()),
            _ => Err(Error::Disconnected),
        }
    }

    /// Register a shared-memory backing mapping with the daemon for direct local/remote RDMA.
    pub fn register_mr(
        &mut self,
        backing: [u8; 64],
        len: usize,
        access: AccessFlags,
    ) -> Result<(u64, u64)> {
        let mut req = [0u8; CTRL_REG_BYTES];
        req[0..4].copy_from_slice(&CTRL_REG_MR.to_le_bytes());
        req[4..8].copy_from_slice(&access.bits().to_le_bytes());
        req[8..16].copy_from_slice(&(len as u64).to_le_bytes());
        req[24..88].copy_from_slice(&backing);

        pipe_write_all(&self.pipe, &req, Duration::from_secs(5))?;
        let mut reply = [0u8; CTRL_MSG_BYTES];
        pipe_read_exact(&self.pipe, &mut reply, Duration::from_secs(5))?;
        let reply = ControlReply::decode(&reply);
        if reply.status != STATUS_OK {
            return Err(match reply.status {
                STATUS_REMOTE_ACCESS_ERR => Error::AccessViolation,
                _ => Error::Exhausted,
            });
        }
        Ok((reply.mr_id, reply.rkey))
    }

    /// Deregister a previously registered shared-memory MR on the daemon.
    pub fn deregister_mr(&mut self, mr_id: u64) -> Result<()> {
        let mut req = [0u8; CTRL_MSG_BYTES];
        req[0..4].copy_from_slice(&CTRL_DEREG_MR.to_le_bytes());
        req[8..16].copy_from_slice(&mr_id.to_le_bytes());

        pipe_write_all(&self.pipe, &req, Duration::from_secs(5))?;
        let mut reply = [0u8; CTRL_MSG_BYTES];
        pipe_read_exact(&self.pipe, &mut reply, Duration::from_secs(5))?;
        let reply = ControlReply::decode(&reply);
        if reply.status != STATUS_OK {
            return Err(Error::Stale);
        }
        Ok(())
    }

    pub fn available(&self) -> usize {
        (0..SLOTS)
            .filter(|&i| {
                !self.leased[i]
                    && self
                        .map
                        .slot(i)
                        .is_ok_and(|s| s.state.load(Ordering::Acquire) == FREE)
            })
            .count()
    }

    pub fn post(&mut self, d: Descriptor, data: &[u8]) -> Result<Option<usize>> {
        d.validate()?;
        if data.len() > WINDOW {
            return Err(Error::Protocol("IPC payload exceeds window"));
        }
        if matches!(d.op, OP_SEND | OP_RDMA_WRITE)
            && d.local_mr_id == 0
            && data.len() != d.length as usize
        {
            return Err(Error::Protocol("IPC payload length mismatch"));
        }
        if d.local_mr_id != 0 && !data.is_empty() {
            return Err(Error::Protocol("unexpected inline payload with shared MR"));
        }
        for step in 0..SLOTS {
            let i = (self.next_slot + step) & (SLOTS - 1);
            if self.leased[i] {
                continue;
            }
            let s = self.map.slot(i)?;
            if s.state.load(Ordering::Relaxed) != FREE {
                continue;
            }
            if s.state
                .compare_exchange(FREE, 7, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
            {
                continue;
            }
            self.leased[i] = true;
            self.next_slot = (i + 1) & (SLOTS - 1);
            write_descriptor(s, d);
            // SAFETY: state `7` (WRITING) belongs exclusively to this client and `data.len() <= WINDOW`.
            unsafe {
                (&mut *s.data.get())[..data.len()].copy_from_slice(data);
            }
            s.state.store(POSTED, Ordering::Release);
            self.map.doorbell().fetch_add(1, Ordering::SeqCst);
            if self.map.daemon_sleeping().load(Ordering::SeqCst) {
                // SAFETY: `self.wake_event` is a live Win32 event handle.
                unsafe { SetEvent(self.wake_event.as_raw()) };
            }
            return Ok(Some(i));
        }
        Ok(None)
    }

    pub fn state(&self, i: usize) -> Result<u32> {
        if !self.leased.get(i).copied().unwrap_or(false) {
            return Err(Error::Stale);
        }
        Ok(self.map.slot(i)?.state.load(Ordering::Acquire))
    }

    pub fn response(&self, i: usize) -> Result<Descriptor> {
        if !matches!(self.state(i)?, READY | COMPLETE | FAILED) {
            return Err(Error::Protocol("response not published"));
        }
        Ok(descriptor(self.map.slot(i)?))
    }

    pub fn ready_payload(&self, i: usize) -> Result<(&[u8], Descriptor)> {
        if self.state(i)? != READY {
            return Err(Error::Protocol("payload not ready"));
        }
        self.payload(i)
    }

    pub fn read_payload(&self, i: usize, out: &mut [u8]) -> Result<Descriptor> {
        let (payload, d) = self.ready_payload(i)?;
        Self::copy_payload(payload, d, out)
    }

    pub fn read_completed_stats(&self, i: usize, out: &mut [u8]) -> Result<Descriptor> {
        if self.state(i)? != COMPLETE || descriptor(self.map.slot(i)?).op != OP_STATS {
            return Err(Error::Protocol("stats not complete"));
        }
        let (payload, d) = self.payload(i)?;
        Self::copy_payload(payload, d, out)
    }

    fn copy_payload(payload: &[u8], d: Descriptor, out: &mut [u8]) -> Result<Descriptor> {
        if out.len() < payload.len() {
            return Err(Error::Protocol("receive capacity"));
        }
        out[..payload.len()].copy_from_slice(payload);
        Ok(d)
    }

    fn payload(&self, i: usize) -> Result<(&[u8], Descriptor)> {
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        d.validate()?;
        // SAFETY: caller validated READY/COMPLETE/FAILED; daemon leaves slot immutable until consume/finish.
        let payload = unsafe { &(&*s.data.get())[..d.length as usize] };
        Ok((payload, d))
    }

    pub fn completed_payload(&self, i: usize) -> Result<(&[u8], Descriptor)> {
        if !matches!(self.state(i)?, COMPLETE | FAILED) {
            return Err(Error::Protocol("payload not complete"));
        }
        self.payload(i)
    }

    pub fn consume(&mut self, i: usize) -> Result<()> {
        if self.state(i)? != READY {
            return Err(Error::Protocol("consume state"));
        }
        self.map.slot(i)?.state.store(CONSUMED, Ordering::Release);
        self.map.doorbell().fetch_add(1, Ordering::SeqCst);
        if self.map.daemon_sleeping().load(Ordering::SeqCst) {
            // SAFETY: `self.wake_event` is a live Win32 event handle.
            unsafe { SetEvent(self.wake_event.as_raw()) };
        }
        Ok(())
    }

    pub fn finish(&mut self, i: usize) -> Result<Descriptor> {
        if !matches!(self.state(i)?, COMPLETE | FAILED) {
            return Err(Error::Protocol("request still active"));
        }
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        s.state.store(FREE, Ordering::Release);
        self.leased[i] = false;
        Ok(d)
    }
}

pub struct ServerClient {
    map: Mapping,
    pipe: OwnedHandle,
    wake_event: OwnedHandle,
    pub namespace: u64,
    seen_doorbell: u64,
}

impl Drop for ServerClient {
    fn drop(&mut self) {
        // SAFETY: cleanly disconnect server-side Named Pipe instance before closing handle.
        unsafe {
            DisconnectNamedPipe(self.pipe.as_raw());
        }
    }
}

impl ServerClient {
    pub fn wake_handle(&self) -> *mut c_void {
        self.wake_event.as_raw()
    }

    pub fn set_daemon_sleeping(&self, sleeping: bool) {
        self.map.daemon_sleeping().store(sleeping, Ordering::SeqCst);
    }

    pub fn drain_wake(&self) {
        // Auto-reset event clears automatically on WaitForMultipleObjects, or explicitly via ResetEvent.
        // SAFETY: `self.wake_event` is a live Win32 event handle.
        unsafe { ResetEvent(self.wake_event.as_raw()) };
    }

    pub fn has_doorbell(&self) -> bool {
        self.map.doorbell().load(Ordering::SeqCst) != self.seen_doorbell
    }

    pub fn poll_doorbell(&mut self) -> bool {
        let current = self.map.doorbell().load(Ordering::Acquire);
        if current != self.seen_doorbell {
            self.seen_doorbell = current;
            true
        } else {
            false
        }
    }

    pub fn poll_control(&mut self) -> Result<ControlEvent> {
        let Some(avail) = pipe_bytes_avail(&self.pipe)? else {
            return Ok(ControlEvent::Disconnected);
        };
        if avail < CTRL_MSG_BYTES {
            return Ok(ControlEvent::None);
        }
        let mut hdr = [0u8; CTRL_MSG_BYTES];
        if pipe_read_exact(&self.pipe, &mut hdr, Duration::from_secs(2)).is_err() {
            return Ok(ControlEvent::Disconnected);
        }
        let cmd = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
        let arg1 = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
        let arg2 = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        match cmd {
            CTRL_REG_MR => {
                let mut backing = [0u8; 64];
                if pipe_read_exact(&self.pipe, &mut backing, Duration::from_secs(2)).is_err() {
                    return Ok(ControlEvent::Disconnected);
                }
                let Ok(access) = AccessFlags::from_bits(arg1) else {
                    return Ok(ControlEvent::Disconnected);
                };
                let Ok(len) = usize::try_from(arg2) else {
                    return Ok(ControlEvent::Disconnected);
                };
                Ok(ControlEvent::RegMr {
                    backing,
                    len,
                    access,
                })
            }
            CTRL_DEREG_MR => Ok(ControlEvent::DeregMr { mr_id: arg2 }),
            _ => Ok(ControlEvent::Disconnected),
        }
    }

    pub fn reply_control(&mut self, reply: ControlReply) -> Result<()> {
        let bytes = reply.encode();
        pipe_write_all(&self.pipe, &bytes, Duration::from_secs(2))
    }

    pub fn read_range(&self, i: usize, offset: usize, out: &mut [u8]) -> Result<()> {
        if self.state(i)? != BUSY {
            return Err(Error::Protocol("server ownership"));
        }
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        let end = offset.checked_add(out.len()).ok_or(Error::Exhausted)?;
        if end > d.length as usize || end > WINDOW {
            return Err(Error::Protocol("send window range"));
        }
        // SAFETY: BUSY belongs exclusively to the server and bounds were checked.
        unsafe { out.copy_from_slice(&(&*s.data.get())[offset..end]) };
        Ok(())
    }

    pub fn write_range(&self, i: usize, offset: usize, data: &[u8]) -> Result<()> {
        if self.state(i)? != BUSY {
            return Err(Error::Protocol("server ownership"));
        }
        let end = offset.checked_add(data.len()).ok_or(Error::Exhausted)?;
        if end > WINDOW {
            return Err(Error::Protocol("receive window range"));
        }
        let s = self.map.slot(i)?;
        // SAFETY: BUSY gives the server exclusive access until READY release.
        unsafe { (&mut *s.data.get())[offset..end].copy_from_slice(data) };
        Ok(())
    }

    pub fn state(&self, i: usize) -> Result<u32> {
        Ok(self.map.slot(i)?.state.load(Ordering::Acquire))
    }

    pub fn claim(&mut self, i: usize) -> Result<Option<Descriptor>> {
        let s = self.map.slot(i)?;
        if s.state.load(Ordering::Relaxed) != POSTED {
            return Ok(None);
        }
        if s.state
            .compare_exchange(POSTED, BUSY, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Ok(None);
        }
        let d = descriptor(s);
        d.validate()?;
        Ok(Some(d))
    }

    pub fn read_payload(&self, i: usize, out: &mut [u8]) -> Result<Descriptor> {
        if self.state(i)? != BUSY {
            return Err(Error::Protocol("server ownership"));
        }
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        d.validate()?;
        if out.len() < d.length as usize {
            return Err(Error::Protocol("copy capacity"));
        }
        // SAFETY: BUSY is owned by server; bounds were validated.
        unsafe {
            out[..d.length as usize].copy_from_slice(&(&*s.data.get())[..d.length as usize]);
        }
        Ok(d)
    }

    pub fn publish(&mut self, i: usize, d: Descriptor, data: &[u8], state: u32) -> Result<()> {
        if !matches!(self.state(i)?, BUSY | CONSUMED)
            || !matches!(state, READY | COMPLETE | FAILED | BUSY)
        {
            return Err(Error::Protocol("server publication state"));
        }
        d.validate()?;
        if data.len() > WINDOW {
            return Err(Error::Protocol("server payload"));
        }
        let s = self.map.slot(i)?;
        write_descriptor(s, d);
        // SAFETY: server exclusively owns BUSY/CONSUMED; client awaits release publication.
        unsafe {
            (&mut *s.data.get())[..data.len()].copy_from_slice(data);
        }
        s.state.store(state, Ordering::Release);
        Ok(())
    }

    pub fn consumed(&self, i: usize) -> Result<Option<Descriptor>> {
        Ok(if self.state(i)? == CONSUMED {
            Some(descriptor(self.map.slot(i)?))
        } else {
            None
        })
    }

    pub fn fail_all(&mut self, status: i32) {
        for i in 0..SLOTS {
            if let Ok(s) = self.map.slot(i) {
                let state = s.state.load(Ordering::Acquire);
                let owned = if state == POSTED {
                    s.state
                        .compare_exchange(POSTED, BUSY, Ordering::Acquire, Ordering::Relaxed)
                        .is_ok()
                } else {
                    matches!(state, BUSY | CONSUMED)
                };
                if owned {
                    let mut d = descriptor(s);
                    d.status = status;
                    write_descriptor(s, d);
                    s.state.store(FAILED, Ordering::Release);
                }
            }
        }
    }
}

struct PendingPipe {
    pipe: Option<OwnedHandle>,
    event: OwnedHandle,
    ov: Box<Overlapped>,
    connected_now: bool,
}

// SAFETY: `PendingPipe` owns its Win32 pipe handle, event handle, and boxed `OVERLAPPED`.
unsafe impl Send for PendingPipe {}

impl PendingPipe {
    fn create(pipe_name: &[u8; 64], first: bool) -> Result<Self> {
        let wide = name_bytes_to_wide(pipe_name)?;
        let open_mode = PIPE_ACCESS_DUPLEX
            | FILE_FLAG_OVERLAPPED
            | if first {
                FILE_FLAG_FIRST_PIPE_INSTANCE
            } else {
                0
            };
        // SAFETY: `wide` is NUL-terminated UTF-16 pipe name; reject remote clients for local IPC.
        let pipe = OwnedHandle::from_raw(unsafe {
            CreateNamedPipeW(
                wide.as_ptr(),
                open_mode,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                32,
                64 * 1024,
                64 * 1024,
                0,
                std::ptr::null_mut(),
            )
        })?;
        // SAFETY: create an unnamed manual-reset event for overlapped `ConnectNamedPipe`.
        let event = OwnedHandle::from_raw(unsafe {
            CreateEventW(std::ptr::null_mut(), 1, 0, std::ptr::null())
        })?;
        let mut ov = Box::new(Overlapped {
            internal: 0,
            internal_high: 0,
            offset: 0,
            offset_high: 0,
            h_event: event.as_raw(),
        });
        // SAFETY: `pipe` and boxed `ov` remain pinned at fixed addresses until dropped/completed.
        let ok = unsafe { ConnectNamedPipe(pipe.as_raw(), &mut *ov) };
        let connected_now = if ok != 0 {
            true
        } else {
            let err = last_error();
            match err {
                ERROR_PIPE_CONNECTED => true,
                ERROR_IO_PENDING => false,
                _ => return Err(std::io::Error::from_raw_os_error(err as i32).into()),
            }
        };
        Ok(Self {
            pipe: Some(pipe),
            event,
            ov,
            connected_now,
        })
    }

    fn is_connected(&self) -> bool {
        if self.connected_now {
            return true;
        }
        // SAFETY: `self.event` is a live manual-reset event.
        unsafe { WaitForSingleObject(self.event.as_raw(), 0) == WAIT_OBJECT_0 }
    }

    fn take_pipe(mut self) -> OwnedHandle {
        self.pipe.take().expect("pending pipe already taken")
    }
}

impl Drop for PendingPipe {
    fn drop(&mut self) {
        if let Some(pipe) = self.pipe.as_ref()
            && !self.is_connected()
        {
            // SAFETY: cancel pending overlapped `ConnectNamedPipe` before `self.ov` drops.
            unsafe {
                CancelIoEx(pipe.as_raw(), &mut *self.ov);
                let mut dummy = 0u32;
                GetOverlappedResult(pipe.as_raw(), &mut *self.ov, &mut dummy, 1);
            }
        }
    }
}

pub struct Server {
    pending: Mutex<PendingPipe>,
    pipe_name: [u8; 64],
    marker: [u8; MARKER_LEN],
    _lock: File,
    path: PathBuf,
    welcome: Welcome,
    next: AtomicU64,
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Ok(bytes) = std::fs::read(&self.path)
            && bytes == self.marker
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl Server {
    pub fn bind(path: &Path, welcome: Welcome) -> Result<Self> {
        if let Some(p) = path.parent() {
            std::fs::create_dir_all(p)?;
        }
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let mut lock = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        let mut ov = Overlapped {
            internal: 0,
            internal_high: 0,
            offset: 0,
            offset_high: 0,
            h_event: std::ptr::null_mut(),
        };
        // SAFETY: `lock.as_raw_handle()` is live and `ov` is stack-allocated for non-blocking lock.
        if unsafe {
            LockFileEx(
                lock.as_raw_handle().cast(),
                LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
                0,
                1,
                0,
                &mut ov,
            )
        } == 0
        {
            return Err(std::io::Error::last_os_error().into());
        }

        if let Ok(meta) = std::fs::symlink_metadata(path) {
            if !meta.is_file() {
                return Err(Error::Protocol("IPC path is not a socket"));
            }
            let existing = std::fs::read(path)?;
            if existing.len() != MARKER_LEN || existing[..4] != MARKER_MAGIC {
                return Err(Error::Protocol("IPC path is not a socket"));
            }
            // Note: lock acquisition above already proved no live owner holds this endpoint.
            std::fs::remove_file(path)?;
        }

        let length = lock.metadata()?.len();
        if length > 65528 || length % 8 != 0 {
            return Err(Error::Protocol("IPC epoch journal invalid/full"));
        }
        let mut epochs = Vec::with_capacity(length as usize);
        lock.read_to_end(&mut epochs)?;
        if epochs
            .as_chunks::<8>()
            .0
            .iter()
            .any(|b| u64::from_le_bytes(*b) == welcome.epoch)
        {
            return Err(Error::Protocol("job epoch already used at IPC socket"));
        }
        lock.write_all(&welcome.epoch.to_le_bytes())?;
        lock.sync_all()?;

        let canonical = std::fs::canonicalize(path.parent().unwrap_or_else(|| Path::new(".")))
            .unwrap_or_else(|_| path.to_path_buf());
        let mut hasher = Sha256::new();
        hasher.update(canonical.to_string_lossy().as_bytes());
        hasher.update(b"|");
        if let Some(name) = path.file_name() {
            hasher.update(name.to_string_lossy().as_bytes());
        }
        hasher.update(b"|");
        hasher.update(welcome.epoch.to_le_bytes());
        let hash = hasher.finalize();
        let hex: String = hash[..12].iter().map(|b| format!("{b:02x}")).collect();
        let pipe_name = encode_fixed_name(&format!(r"\\.\pipe\u4rd-{hex}"))?;

        let pending = PendingPipe::create(&pipe_name, true)?;
        let mut marker = [0u8; MARKER_LEN];
        marker[..4].copy_from_slice(&MARKER_MAGIC);
        marker[4..].copy_from_slice(&pipe_name);
        std::fs::write(path, marker)?;

        Ok(Self {
            pending: Mutex::new(pending),
            pipe_name,
            marker,
            _lock: lock,
            path: path.to_path_buf(),
            welcome,
            next: AtomicU64::new(1),
        })
    }

    pub fn accept(&self) -> Result<Option<ServerClient>> {
        let mut guard = self
            .pending
            .lock()
            .map_err(|_| Error::Protocol("IPC accept mutex poisoned"))?;
        if !guard.is_connected() {
            return Ok(None);
        }
        let next_pending = PendingPipe::create(&self.pipe_name, false)?;
        let connected = std::mem::replace(&mut *guard, next_pending);
        drop(guard);

        let pipe = connected.take_pipe();
        Ok(self.accept_client(pipe).ok())
    }

    fn accept_client(&self, pipe: OwnedHandle) -> Result<ServerClient> {
        let map = Mapping::new()?;
        let seq = NEXT_IPC_SEQ.fetch_add(1, Ordering::Relaxed);
        let rand = crate::os_random::random_u64()?;
        let wake_name = encode_fixed_name(&format!(
            "Local\\u4rd-wake-{}-{seq}-{rand:016x}",
            std::process::id()
        ))?;
        let wake_wide = name_bytes_to_wide(&wake_name)?;
        // SAFETY: `wake_wide` is NUL-terminated UTF-16; create an auto-reset event.
        let wake_event = OwnedHandle::from_raw(unsafe {
            CreateEventW(std::ptr::null_mut(), 0, 0, wake_wide.as_ptr())
        })?;

        let mut welcome = self.welcome;
        welcome.client = self.next.fetch_add(1, Ordering::Relaxed);
        if welcome.client > u32::MAX as u64 {
            return Err(Error::Exhausted);
        }

        let mut handshake = [0u8; HANDSHAKE_BYTES];
        handshake[..64].copy_from_slice(&welcome_bytes(welcome));
        handshake[64..128].copy_from_slice(&map.name);
        handshake[128..192].copy_from_slice(&wake_name);
        pipe_write_all(&pipe, &handshake, Duration::from_secs(3))?;

        Ok(ServerClient {
            map,
            pipe,
            wake_event,
            namespace: welcome.client,
            seen_doorbell: 0,
        })
    }
}

fn welcome_bytes(w: Welcome) -> [u8; 64] {
    let mut b = [0; 64];
    b[..4].copy_from_slice(&IPC_MAGIC);
    b[4..8].copy_from_slice(&IPC_VERSION.to_le_bytes());
    b[8..12].copy_from_slice(&w.node.to_le_bytes());
    b[12..16].copy_from_slice(&(SLOTS as u32).to_le_bytes());
    b[16..24].copy_from_slice(&w.epoch.to_le_bytes());
    b[24..56].copy_from_slice(&w.digest);
    b[56..64].copy_from_slice(&w.client.to_le_bytes());
    b
}

#[cfg(test)]
mod tests {
    use super::mr::SharedRegion;
    use super::*;

    #[test]
    fn layout() {
        assert_eq!(size_of::<Descriptor>(), 104);
        assert_eq!(size_of::<Slot>(), 192 + WINDOW);
    }

    #[test]
    fn ipc_slot_ownership_and_mr_control() {
        let path = std::env::temp_dir().join(format!("u4rd-ipc-test-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.lock", path.display()));
        let server = Server::bind(
            &path,
            Welcome {
                node: 7,
                epoch: 1,
                digest: [3; 32],
                client: 0,
            },
        )
        .unwrap();
        let (complete, allow_complete) = std::sync::mpsc::sync_channel(0);
        let worker = std::thread::spawn(move || {
            let mut s = loop {
                if let Some(s) = server.accept().unwrap() {
                    break s;
                }
                std::thread::yield_now();
            };
            let mut mapped_mr: Option<SharedRegion> = None;
            for _ in 0..200_000 {
                match s.poll_control().unwrap() {
                    ControlEvent::RegMr {
                        backing,
                        len,
                        access,
                    } => {
                        let region = SharedRegion::open_backing(
                            &backing,
                            len,
                            access.contains(AccessFlags::REMOTE_WRITE),
                        )
                        .unwrap();
                        region.write_range(0, b"daemon-wrote").unwrap();
                        mapped_mr = Some(region);
                        s.reply_control(ControlReply {
                            status: STATUS_OK,
                            mr_id: 1,
                            rkey: 0xABCD_1234,
                        })
                        .unwrap();
                    }
                    ControlEvent::DeregMr { mr_id } => {
                        assert_eq!(mr_id, 1);
                        mapped_mr = None;
                        s.reply_control(ControlReply {
                            status: STATUS_OK,
                            mr_id,
                            rkey: 0,
                        })
                        .unwrap();
                    }
                    ControlEvent::Disconnected => break,
                    ControlEvent::None => {}
                }
                if let Some(d) = s.claim(0).unwrap() {
                    assert_eq!(d.tag_or_imm, 42);
                    let mut data = [0; 4];
                    s.read_payload(0, &mut data).unwrap();
                    assert_eq!(&data, b"test");
                    allow_complete.recv_timeout(Duration::from_secs(2)).unwrap();
                    s.publish(0, d, &[], COMPLETE).unwrap();
                }
                std::thread::yield_now();
            }
            assert!(mapped_mr.is_none());
        });

        let mut c = Client::connect(&path).unwrap();
        assert_eq!(c.welcome.node, 7);

        let mr = SharedRegion::allocate(4096).unwrap();
        let (mr_id, rkey) = c
            .register_mr(
                mr.backing_name(),
                mr.len(),
                AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE,
            )
            .unwrap();
        assert_eq!((mr_id, rkey), (1, 0xABCD_1234));
        let mut seen = [0u8; 12];
        mr.read_range(0, &mut seen).unwrap();
        assert_eq!(&seen, b"daemon-wrote");

        let i = c
            .post(
                Descriptor {
                    op: OP_SEND,
                    total: 4,
                    length: 4,
                    tag_or_imm: 42,
                    ..Default::default()
                },
                b"test",
            )
            .unwrap()
            .unwrap();
        assert!(c.finish(i).is_err());
        complete.send(()).unwrap();
        while c.state(i).unwrap() != COMPLETE {
            std::thread::yield_now();
        }
        c.finish(i).unwrap();
        c.deregister_mr(mr_id).unwrap();
        drop(c);
        worker.join().unwrap();
        assert!(!path.exists());
        std::fs::remove_file(format!("{}.lock", path.display())).unwrap();
    }

    #[test]
    fn socket_ownership_stale_recovery_and_foreign_path() {
        let path = std::env::temp_dir().join(format!("u4rd-ownership-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.lock", path.display()));
        let welcome = Welcome {
            node: 0,
            epoch: 1,
            digest: [0; 32],
            client: 0,
        };
        let first = Server::bind(&path, welcome).unwrap();
        assert!(Server::bind(&path, welcome).is_err());
        assert!(path.exists());
        drop(first);
        assert!(!path.exists());
        assert!(Server::bind(&path, welcome).is_err());

        // Write a stale U4WP marker without an active lock owner; bind with epoch 2 recovers it.
        let mut stale_marker = [0u8; MARKER_LEN];
        stale_marker[..4].copy_from_slice(&MARKER_MAGIC);
        let stale_name = br"\\.\pipe\u4rd-stale-test";
        stale_marker[4..4 + stale_name.len()].copy_from_slice(stale_name);
        std::fs::write(&path, stale_marker).unwrap();
        let recovered = Server::bind(
            &path,
            Welcome {
                epoch: 2,
                ..welcome
            },
        )
        .unwrap();
        drop(recovered);

        std::fs::write(&path, b"preserve").unwrap();
        assert!(Server::bind(&path, welcome).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"preserve");
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_file(format!("{}.lock", path.display())).unwrap();
    }
}
