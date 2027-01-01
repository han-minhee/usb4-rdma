use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    ptr::NonNull,
    sync::Arc,
};
use usb4_proto::{Error, Result};

/// Maximum decode-vector payload carried inline inside a pre-allocated
/// proxy slot / TX header-piggyback buffer (14 KiB).
pub const INLINE_DECODE_MAX: usize = 14 * 1024;

/// Payloads at least this large use 64 KiB chunk striping across links.
pub const DUAL_STRIPE_THRESHOLD: usize = 1024 * 1024;

/// Fixed stripe granularity for `>= 1 MiB` dual-cable transfers (64 KiB).
pub const DUAL_STRIPE_CHUNK: usize = 64 * 1024;

/// How a decode vector is represented on the submission path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodePath {
    /// `len <= INLINE_DECODE_MAX`: copy directly into the fixed inline buffer.
    Inline,
    /// `len > INLINE_DECODE_MAX`: use a scatter-gather descriptor instead.
    ScatterGather,
}

/// Classifies a decode-vector payload length for inline piggybacking.
#[inline]
pub const fn classify_decode_len(len: usize) -> DecodePath {
    if len <= INLINE_DECODE_MAX {
        DecodePath::Inline
    } else {
        DecodePath::ScatterGather
    }
}

/// Fixed-capacity inline decode payload stored inside a pre-allocated slot.
///
/// The buffer is zero-initialized once at construction; steady-state fills copy
/// directly into `data` with no per-packet heap allocation.
#[repr(C, align(64))]
#[derive(Clone, Copy)]
pub struct InlineDecode {
    len: usize,
    data: [u8; INLINE_DECODE_MAX],
}

impl InlineDecode {
    pub const fn new() -> Self {
        Self {
            len: 0,
            data: [0; INLINE_DECODE_MAX],
        }
    }

    /// Returns whether a payload of `len` bytes can travel inline.
    #[inline]
    pub const fn fits(len: usize) -> bool {
        len <= INLINE_DECODE_MAX
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.data[..self.len]
    }

    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.data[..self.len]
    }

    /// Stores `bytes` inline when they fit within `INLINE_DECODE_MAX`.
    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        if !Self::fits(bytes.len()) {
            return Err(Error::Protocol("inline decode payload exceeds 14 KiB"));
        }
        let mut slot = Self::new();
        slot.data[..bytes.len()].copy_from_slice(bytes);
        slot.len = bytes.len();
        Ok(slot)
    }

    /// Copies a borrowed slice into the fixed inline buffer.
    pub fn write(&mut self, bytes: &[u8]) -> Result<()> {
        if !Self::fits(bytes.len()) {
            return Err(Error::Protocol("inline decode payload exceeds 14 KiB"));
        }
        self.data[..bytes.len()].copy_from_slice(bytes);
        self.len = bytes.len();
        Ok(())
    }
}

impl Default for InlineDecode {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for InlineDecode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InlineDecode")
            .field("len", &self.len)
            .finish()
    }
}

/// One contiguous stripe piece assigned to a deterministic link.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StripeChunk {
    pub index: usize,
    pub link: usize,
    pub offset: usize,
    pub len: usize,
}

/// Zero-allocation plan splitting `[0..total_bytes)` into balanced 64 KiB
/// round-robin stripes across `num_links`.
///
/// Payloads below `DUAL_STRIPE_THRESHOLD` (or with fewer than two links) plan a
/// single contiguous chunk on link 0, preserving existing non-striped paths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StripeSchedule {
    total_bytes: usize,
    num_links: usize,
    chunk_count: usize,
    striped: bool,
}

impl StripeSchedule {
    pub fn new(total_bytes: usize, num_links: usize) -> Self {
        let links = num_links.max(1);
        let striped = num_links > 1 && total_bytes >= DUAL_STRIPE_THRESHOLD;
        let chunk_count = if total_bytes == 0 {
            0
        } else if striped {
            total_bytes.div_ceil(DUAL_STRIPE_CHUNK)
        } else {
            1
        };
        Self {
            total_bytes,
            num_links: links,
            chunk_count,
            striped,
        }
    }

    #[inline]
    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    #[inline]
    pub fn num_links(&self) -> usize {
        self.num_links
    }

    #[inline]
    pub fn is_striped(&self) -> bool {
        self.striped
    }

    #[inline]
    pub fn chunk_count(&self) -> usize {
        self.chunk_count
    }

    #[inline]
    pub fn chunk_at(&self, index: usize) -> Option<StripeChunk> {
        if index >= self.chunk_count {
            return None;
        }
        if !self.striped {
            return Some(StripeChunk {
                index: 0,
                link: 0,
                offset: 0,
                len: self.total_bytes,
            });
        }
        let offset = index * DUAL_STRIPE_CHUNK;
        let len = DUAL_STRIPE_CHUNK.min(self.total_bytes - offset);
        Some(StripeChunk {
            index,
            link: index % self.num_links,
            offset,
            len,
        })
    }

    #[inline]
    pub fn last_chunk(&self) -> Option<StripeChunk> {
        self.chunk_count
            .checked_sub(1)
            .and_then(|index| self.chunk_at(index))
    }

    #[inline]
    pub fn iter(&self) -> StripeIter {
        StripeIter {
            schedule: *self,
            next: 0,
        }
    }
}

impl IntoIterator for StripeSchedule {
    type Item = StripeChunk;
    type IntoIter = StripeIter;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl IntoIterator for &StripeSchedule {
    type Item = StripeChunk;
    type IntoIter = StripeIter;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator yielding deterministic round-robin 64 KiB stripe chunks.
#[derive(Clone, Copy, Debug)]
pub struct StripeIter {
    schedule: StripeSchedule,
    next: usize,
}

impl Iterator for StripeIter {
    type Item = StripeChunk;

    fn next(&mut self) -> Option<Self::Item> {
        let chunk = self.schedule.chunk_at(self.next)?;
        self.next += 1;
        Some(chunk)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.schedule.chunk_count - self.next;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for StripeIter {
    fn len(&self) -> usize {
        self.schedule.chunk_count - self.next
    }
}

impl std::iter::FusedIterator for StripeIter {}

/// Read-only reference to externally owned TX bytes kept alive for scatter-gather `writev`.
#[derive(Clone)]
pub struct TxBufferRef {
    ptr: *const u8,
    len: usize,
    _owner: Arc<dyn Send + Sync + 'static>,
}

// SAFETY: `owner` keeps the backing mapping alive for at least as long as `TxBufferRef`;
// callers uphold RDMA send immutability until the backing transport drains the frame.
unsafe impl Send for TxBufferRef {}
// SAFETY: `TxBufferRef` exposes only immutable pointer/length access synchronized by its transport.
unsafe impl Sync for TxBufferRef {}

impl TxBufferRef {
    /// # Safety
    /// When `len > 0`, `ptr` must be non-null and `ptr..ptr+len` must stay mapped,
    /// readable, and free of conflicting writes for as long as `owner` is held alive
    /// (unless consumers copy via raw pointers while synchronized externally).
    pub unsafe fn from_raw_parts(
        owner: Arc<dyn Send + Sync + 'static>,
        ptr: *const u8,
        len: usize,
    ) -> Self {
        debug_assert!(
            len == 0 || !ptr.is_null(),
            "TxBufferRef null ptr for len > 0"
        );
        Self {
            ptr,
            len,
            _owner: owner,
        }
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Page-aligned host allocation owned until `Drop`.
pub struct AlignedRegion {
    ptr: NonNull<u8>,
    layout: Layout,
    length: usize,
}

impl AlignedRegion {
    pub fn new(length: usize) -> Result<Self> {
        if length == 0 {
            return Err(Error::Protocol("zero allocation"));
        }
        // SAFETY: sysconf takes no pointers and only queries this process's platform.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page <= 0 {
            return Err(Error::Protocol("page size"));
        }
        let page = page as usize;
        let rem = length % page;
        let alloc_len = if rem == 0 {
            length
        } else {
            length.checked_add(page - rem).ok_or(Error::Exhausted)?
        };
        let layout = Layout::from_size_align(alloc_len, page).map_err(|_| Error::Exhausted)?;
        // SAFETY: layout is nonzero and page-rounded; ownership is retained until Drop.
        let ptr = NonNull::new(unsafe { alloc_zeroed(layout) }).ok_or(Error::Exhausted)?;
        Ok(Self {
            ptr,
            layout,
            length,
        })
    }

    pub fn len(&self) -> usize {
        self.length
    }

    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    pub fn alloc_len(&self) -> usize {
        self.layout.size()
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: allocation is initialized, uniquely borrowed, and lives with self.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.length) }
    }
}

impl Drop for AlignedRegion {
    fn drop(&mut self) {
        // SAFETY: ptr was allocated once with this exact layout and remains owned.
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) }
    }
}

/// Validates a borrowed subrange without dereferencing or assuming CPU readability.
pub fn contains(base: usize, length: usize, address: usize, size: usize) -> bool {
    address >= base
        && address
            .checked_add(size)
            .zip(base.checked_add(length))
            .is_some_and(|(a, b)| a <= b)
}

/// Memory domain descriptor for future vendor-neutral accelerator / DMA-BUF plugins.
///
/// The baseline `usb4-rdma` fabric operates exclusively on host memory (`Host`).
/// Future accelerator plugins (CUDA, ROCm/HIP, Level Zero, Vulkan DMA-BUF) can
/// integrate through explicit external staging or kernel DMA-BUF hooks without
/// coupling the core fabric to any GPU vendor runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryDomain {
    Host,
    DmaBuf,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unaligned_ranges() {
        assert!(contains(4096, 100, 4097, 3));
        assert!(!contains(4096, 100, usize::MAX, 2));
    }

    #[test]
    fn aligned_region_rounds_allocation_to_page_size() {
        let r = AlignedRegion::new(100).unwrap();
        assert_eq!(r.len(), 100);
        assert!(!r.is_empty());
        assert!(r.alloc_len() >= r.len());
        // SAFETY: querying platform page size via sysconf.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        assert_eq!(r.alloc_len() % page, 0);
        assert!(AlignedRegion::new(0).is_err());
    }

    #[test]
    fn inline_decode_boundary_and_round_trip() {
        assert_eq!(INLINE_DECODE_MAX, 14_336);
        assert_eq!(classify_decode_len(0), DecodePath::Inline);
        assert_eq!(classify_decode_len(1), DecodePath::Inline);
        assert_eq!(classify_decode_len(INLINE_DECODE_MAX), DecodePath::Inline);
        assert_eq!(
            classify_decode_len(INLINE_DECODE_MAX + 1),
            DecodePath::ScatterGather
        );
        assert_eq!(std::mem::align_of::<InlineDecode>(), 64);
        assert_eq!(std::mem::size_of::<InlineDecode>() % 64, 0);

        let exact = vec![0xA5u8; INLINE_DECODE_MAX];
        let slot = InlineDecode::from_slice(&exact).unwrap();
        assert_eq!(slot.len(), INLINE_DECODE_MAX);
        assert_eq!(slot.as_slice(), exact.as_slice());
        assert!(InlineDecode::from_slice(&vec![0u8; INLINE_DECODE_MAX + 1]).is_err());

        let mut slot = InlineDecode::new();
        slot.write(b"decode-vector").unwrap();
        assert_eq!(slot.as_slice(), b"decode-vector");
    }

    #[test]
    fn stripe_schedule_below_threshold_is_single_chunk() {
        let s = StripeSchedule::new(DUAL_STRIPE_THRESHOLD - 1, 2);
        assert!(!s.is_striped());
        assert_eq!(s.chunk_count(), 1);
        let chunks: Vec<_> = s.iter().collect();
        assert_eq!(
            chunks,
            vec![StripeChunk {
                index: 0,
                link: 0,
                offset: 0,
                len: DUAL_STRIPE_THRESHOLD - 1,
            }]
        );
    }

    #[test]
    fn stripe_schedule_exact_one_mib_balances_dual_links() {
        let s = StripeSchedule::new(DUAL_STRIPE_THRESHOLD, 2);
        assert!(s.is_striped());
        assert_eq!(s.chunk_count(), 16);
        let chunks: Vec<_> = s.iter().collect();
        assert_eq!(chunks.len(), 16);
        let mut bytes_per_link = [0usize; 2];
        for (i, chunk) in chunks.iter().enumerate() {
            assert_eq!(chunk.index, i);
            assert_eq!(chunk.link, i % 2);
            assert_eq!(chunk.offset, i * DUAL_STRIPE_CHUNK);
            assert_eq!(chunk.len, DUAL_STRIPE_CHUNK);
            bytes_per_link[chunk.link] += chunk.len;
        }
        assert_eq!(bytes_per_link, [512 * 1024, 512 * 1024]);
        assert_eq!(s.last_chunk().unwrap().offset, 15 * DUAL_STRIPE_CHUNK);
    }

    #[test]
    fn stripe_schedule_non_multiple_tail_is_exact() {
        let total = DUAL_STRIPE_THRESHOLD + DUAL_STRIPE_CHUNK + 1000;
        let s = StripeSchedule::new(total, 3);
        assert!(s.is_striped());
        assert_eq!(s.chunk_count(), 18);
        let chunks: Vec<_> = s.iter().collect();
        assert_eq!(chunks.iter().map(|c| c.len).sum::<usize>(), total);
        let tail = *chunks.last().unwrap();
        assert_eq!(tail.index, 17);
        assert_eq!(tail.link, 17 % 3);
        assert_eq!(tail.offset, 17 * DUAL_STRIPE_CHUNK);
        assert_eq!(tail.len, 1000);
        for pair in chunks.windows(2) {
            assert_eq!(pair[0].offset + pair[0].len, pair[1].offset);
        }
    }

    #[test]
    fn stripe_schedule_zero_and_single_link_edges() {
        let zero = StripeSchedule::new(0, 2);
        assert!(!zero.is_striped());
        assert_eq!(zero.chunk_count(), 0);
        assert_eq!(zero.iter().count(), 0);
        assert!(zero.last_chunk().is_none());
        assert!(zero.chunk_at(0).is_none());

        let single = StripeSchedule::new(2 * DUAL_STRIPE_THRESHOLD, 1);
        assert!(!single.is_striped());
        assert_eq!(single.chunk_count(), 1);
        let only = single.last_chunk().unwrap();
        assert_eq!(only.link, 0);
        assert_eq!(only.offset, 0);
        assert_eq!(only.len, 2 * DUAL_STRIPE_THRESHOLD);
    }
}
