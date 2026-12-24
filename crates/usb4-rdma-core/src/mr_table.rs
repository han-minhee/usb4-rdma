//! Daemon-side bounded registry of client shared-memory MRs for one-sided RDMA.

use crate::fast_hash::FastMap;
use crate::ipc::{MAX_CLIENT_MRS, mr::SharedRegion};
use crate::{Error, Result, rdma::AccessFlags};
use std::{cell::Cell, io::Read, os::fd::OwnedFd};

pub const DEFAULT_MAX_MR_BYTES: usize = 2 * 1024 * 1024 * 1024; // 2 GiB
const FAST_MR_CAP: usize = 4096;
// Below 4 KiB, copying into the inline frame avoids Arc refcount traffic and 2-iovec Writev.
const ZERO_COPY_MIN_BYTES: usize = 4096;

pub struct MappedMr {
    pub rkey: u64,
    pub access: AccessFlags,
    pub region: SharedRegion,
    pub active_ops: usize,
    pub pending_dereg: bool,
}

pub struct MrTable {
    mrs: FastMap<(usize, u64), MappedMr>,
    fast_mrs: Vec<Option<(usize, u64, MappedMr)>>,
    fast_free: Vec<usize>,
    rkeys: FastMap<u64, (usize, u64)>,
    client_counts: FastMap<usize, usize>,
    last_rkey: Cell<Option<(u64, usize, u64)>>,
    total_mapped_bytes: usize,
    max_total_bytes: usize,
    next_mr_id: u64,
    random: Option<std::fs::File>,
}

impl MrTable {
    pub fn new(max_total_bytes: usize) -> Self {
        Self {
            mrs: FastMap::with_capacity_and_hasher(64, Default::default()),
            fast_mrs: Vec::with_capacity(64),
            fast_free: Vec::with_capacity(64),
            rkeys: FastMap::with_capacity_and_hasher(64, Default::default()),
            client_counts: FastMap::with_capacity_and_hasher(16, Default::default()),
            last_rkey: Cell::new(None),
            total_mapped_bytes: 0,
            max_total_bytes,
            next_mr_id: 1,
            random: std::fs::File::open("/dev/urandom").ok(),
        }
    }

    #[inline]
    fn fast_slot(mr_id: u64) -> Option<usize> {
        let idx = (mr_id as usize) & (FAST_MR_CAP - 1);
        (mr_id != 0 && idx < FAST_MR_CAP).then_some(idx)
    }

    #[inline]
    fn get_mr(&self, client: usize, mr_id: u64) -> Option<&MappedMr> {
        if let Some(idx) = Self::fast_slot(mr_id)
            && let Some((c, id, mr)) = self.fast_mrs.get(idx).and_then(Option::as_ref)
            && *c == client
            && *id == mr_id
        {
            return Some(mr);
        }
        self.mrs.get(&(client, mr_id))
    }

    #[inline]
    fn get_mr_mut(&mut self, client: usize, mr_id: u64) -> Option<&mut MappedMr> {
        if let Some(idx) = Self::fast_slot(mr_id)
            && let Some((c, id, mr)) = self.fast_mrs.get_mut(idx).and_then(Option::as_mut)
            && *c == client
            && *id == mr_id
        {
            return Some(mr);
        }
        self.mrs.get_mut(&(client, mr_id))
    }

    #[inline]
    fn resolve_rkey(&self, rkey: u64) -> Option<(usize, u64)> {
        if let Some((cached_key, owner, mr_id)) = self.last_rkey.get()
            && cached_key == rkey
        {
            return Some((owner, mr_id));
        }
        let &(owner, mr_id) = self.rkeys.get(&rkey)?;
        self.last_rkey.set(Some((rkey, owner, mr_id)));
        Some((owner, mr_id))
    }

    fn gen_rkey(&mut self) -> Result<u64> {
        if self.random.is_none() {
            self.random = Some(std::fs::File::open("/dev/urandom")?);
        }
        let f = self.random.as_mut().unwrap();
        for _ in 0..8 {
            let mut b = [0u8; 8];
            f.read_exact(&mut b)?;
            let k = u64::from_le_bytes(b);
            if k != 0 && !self.rkeys.contains_key(&k) {
                return Ok(k);
            }
        }
        Err(Error::Exhausted)
    }

    pub fn register(
        &mut self,
        client: usize,
        fd: OwnedFd,
        len: usize,
        access: AccessFlags,
    ) -> Result<(u64, u64)> {
        let count = self.client_counts.get(&client).copied().unwrap_or(0);
        if count >= MAX_CLIENT_MRS {
            return Err(Error::Exhausted);
        }
        let daemon_writable =
            access.contains(AccessFlags::REMOTE_WRITE) || access.contains(AccessFlags::LOCAL_WRITE);
        let region = SharedRegion::map_fd(fd, len, daemon_writable)?;
        self.register_region(client, region, access)
    }

    pub fn register_dmabuf(
        &mut self,
        client: usize,
        fd: OwnedFd,
        len: usize,
        access: AccessFlags,
    ) -> Result<(u64, u64)> {
        let count = self.client_counts.get(&client).copied().unwrap_or(0);
        if count >= MAX_CLIENT_MRS {
            return Err(Error::Exhausted);
        }
        let daemon_writable =
            access.contains(AccessFlags::REMOTE_WRITE) || access.contains(AccessFlags::LOCAL_WRITE);
        let region = SharedRegion::map_dmabuf(fd, len, daemon_writable)?;
        self.register_region(client, region, access)
    }

    fn register_region(
        &mut self,
        client: usize,
        region: SharedRegion,
        access: AccessFlags,
    ) -> Result<(u64, u64)> {
        let new_total = self
            .total_mapped_bytes
            .checked_add(region.mapped_len())
            .ok_or(Error::Exhausted)?;
        if new_total > self.max_total_bytes {
            return Err(Error::Exhausted);
        }
        let gen_id = self.next_mr_id;
        self.next_mr_id = gen_id.checked_add(1).ok_or(Error::Exhausted)?;
        let slot = if let Some(free_idx) = self.fast_free.pop() {
            Some(free_idx)
        } else if self.fast_mrs.len() < FAST_MR_CAP - 1 {
            let idx = self.fast_mrs.len();
            self.fast_mrs.push(None);
            Some(idx)
        } else {
            None
        };
        let mr_id = match slot {
            Some(idx) => {
                let id = (gen_id << 12) | (idx as u64);
                debug_assert_ne!(id, 0);
                id
            }
            None => (gen_id << 12) | 0xFFF,
        };
        let rkey = if access.has_remote() {
            self.gen_rkey()?
        } else {
            0
        };
        if rkey != 0 {
            self.rkeys.insert(rkey, (client, mr_id));
        }
        self.total_mapped_bytes = new_total;
        *self.client_counts.entry(client).or_insert(0) += 1;
        let mapped = MappedMr {
            rkey,
            access,
            region,
            active_ops: 0,
            pending_dereg: false,
        };
        if let Some(idx) = slot {
            self.fast_mrs[idx] = Some((client, mr_id, mapped));
        } else {
            self.mrs.insert((client, mr_id), mapped);
        }
        Ok((mr_id, rkey))
    }

    /// Revokes `rkey` immediately. Returns `true` if unmapped now, `false` if deferred
    /// until in-flight read responders and registered transfers finish.
    pub fn deregister(&mut self, client: usize, mr_id: u64) -> Result<bool> {
        let Some(mr) = self.get_mr_mut(client, mr_id) else {
            return Err(Error::Stale);
        };
        if mr.pending_dereg {
            return Err(Error::Stale);
        }
        if mr.rkey != 0 {
            let old_rkey = mr.rkey;
            mr.rkey = 0;
            if self.last_rkey.get().is_some_and(|(k, _, _)| k == old_rkey) {
                self.last_rkey.set(None);
            }
            self.rkeys.remove(&old_rkey);
        }
        let mr = self.get_mr_mut(client, mr_id).unwrap();
        if mr.active_ops > 0 {
            mr.pending_dereg = true;
            return Ok(false);
        }
        self.remove_now(client, mr_id);
        Ok(true)
    }

    fn remove_now(&mut self, client: usize, mr_id: u64) {
        let removed = if let Some(idx) = Self::fast_slot(mr_id)
            && self
                .fast_mrs
                .get(idx)
                .and_then(Option::as_ref)
                .is_some_and(|(c, id, _)| *c == client && *id == mr_id)
        {
            self.fast_free.push(idx);
            self.fast_mrs[idx].take().map(|(_, _, mr)| mr)
        } else {
            self.mrs.remove(&(client, mr_id))
        };
        if let Some(mr) = removed {
            if mr.rkey != 0 {
                if self.last_rkey.get().is_some_and(|(k, _, _)| k == mr.rkey) {
                    self.last_rkey.set(None);
                }
                self.rkeys.remove(&mr.rkey);
            }
            self.total_mapped_bytes = self
                .total_mapped_bytes
                .saturating_sub(mr.region.mapped_len());
            if let Some(c) = self.client_counts.get_mut(&client) {
                *c = c.saturating_sub(1);
                if *c == 0 {
                    self.client_counts.remove(&client);
                }
            }
        }
    }

    pub fn drop_client(&mut self, client: usize) {
        let mut ids: Vec<u64> = self
            .mrs
            .keys()
            .filter_map(|&(c, id)| (c == client).then_some(id))
            .collect();
        for slot in &self.fast_mrs {
            if let Some((c, id, _)) = slot.as_ref()
                && *c == client
            {
                ids.push(*id);
            }
        }
        for id in ids {
            self.remove_now(client, id);
        }
    }

    pub fn read_local(&self, client: usize, mr_id: u64, offset: u64, out: &mut [u8]) -> Result<()> {
        let mr = self.get_mr(client, mr_id).ok_or(Error::Stale)?;
        if mr.pending_dereg
            || (!mr.access.contains(AccessFlags::LOCAL_READ)
                && !mr.access.contains(AccessFlags::LOCAL_WRITE))
        {
            return Err(Error::AccessViolation);
        }
        let off = usize::try_from(offset).map_err(|_| Error::AccessViolation)?;
        mr.region.read_range(off, out)
    }

    pub fn tx_buffer_local(
        &self,
        client: usize,
        mr_id: u64,
        offset: u64,
        len: usize,
    ) -> Result<Option<usb4_stream_hal::memory::TxBufferRef>> {
        if len < ZERO_COPY_MIN_BYTES {
            return Ok(None);
        }
        let mr = self.get_mr(client, mr_id).ok_or(Error::Stale)?;
        if mr.pending_dereg
            || (!mr.access.contains(AccessFlags::LOCAL_READ)
                && !mr.access.contains(AccessFlags::LOCAL_WRITE))
        {
            return Err(Error::AccessViolation);
        }
        let off = usize::try_from(offset).map_err(|_| Error::AccessViolation)?;
        mr.region.tx_buffer_ref(off, len)
    }

    pub fn begin_local_transfer(
        &mut self,
        client: usize,
        mr_id: u64,
        offset: u64,
        length: u64,
        access: AccessFlags,
    ) -> Result<()> {
        let mr = self.get_mr_mut(client, mr_id).ok_or(Error::Stale)?;
        let allowed = if access == AccessFlags::LOCAL_READ {
            mr.access.contains(AccessFlags::LOCAL_READ)
                || mr.access.contains(AccessFlags::LOCAL_WRITE)
        } else {
            mr.access.contains(access)
        };
        if mr.pending_dereg
            || !allowed
            || offset
                .checked_add(length)
                .is_none_or(|end| end > mr.region.len() as u64)
        {
            return Err(Error::AccessViolation);
        }
        mr.active_ops += 1;
        Ok(())
    }

    pub fn write_local(&self, client: usize, mr_id: u64, offset: u64, data: &[u8]) -> Result<()> {
        let mr = self.get_mr(client, mr_id).ok_or(Error::Stale)?;
        if mr.pending_dereg || !mr.access.contains(AccessFlags::LOCAL_WRITE) {
            return Err(Error::AccessViolation);
        }
        let off = usize::try_from(offset).map_err(|_| Error::AccessViolation)?;
        mr.region.write_range(off, data)
    }

    pub fn validate_and_write_remote(
        &self,
        target_client: usize,
        rkey: u64,
        remote_offset: u64,
        total: u64,
        chunk_offset: u64,
        data: &[u8],
    ) -> Result<()> {
        if rkey == 0 {
            return Err(Error::AccessViolation);
        }
        let (owner, mr_id) = self.resolve_rkey(rkey).ok_or(Error::AccessViolation)?;
        if owner != target_client {
            return Err(Error::AccessViolation);
        }
        let mr = self.get_mr(owner, mr_id).ok_or(Error::AccessViolation)?;
        if !mr.access.contains(AccessFlags::REMOTE_WRITE) {
            return Err(Error::AccessViolation);
        }
        if chunk_offset
            .checked_add(data.len() as u64)
            .is_none_or(|end| end > total)
        {
            return Err(Error::AccessViolation);
        }
        let end_total = remote_offset
            .checked_add(total)
            .ok_or(Error::AccessViolation)?;
        if end_total > mr.region.len() as u64 {
            return Err(Error::AccessViolation);
        }
        let write_off = remote_offset
            .checked_add(chunk_offset)
            .ok_or(Error::AccessViolation)?;
        let off = usize::try_from(write_off).map_err(|_| Error::AccessViolation)?;
        mr.region.write_range(off, data)
    }

    pub fn begin_remote_read(
        &mut self,
        target_client: usize,
        rkey: u64,
        remote_offset: u64,
        length: u64,
    ) -> Result<u64> {
        if rkey == 0 {
            return Err(Error::AccessViolation);
        }
        let (owner, mr_id) = self.resolve_rkey(rkey).ok_or(Error::AccessViolation)?;
        if owner != target_client {
            return Err(Error::AccessViolation);
        }
        let mr = self
            .get_mr_mut(owner, mr_id)
            .ok_or(Error::AccessViolation)?;
        if !mr.access.contains(AccessFlags::REMOTE_READ) {
            return Err(Error::AccessViolation);
        }
        let end = remote_offset
            .checked_add(length)
            .ok_or(Error::AccessViolation)?;
        if end > mr.region.len() as u64 {
            return Err(Error::AccessViolation);
        }
        mr.active_ops += 1;
        Ok(mr_id)
    }

    pub fn read_for_responder(
        &self,
        client: usize,
        mr_id: u64,
        offset: u64,
        out: &mut [u8],
    ) -> Result<()> {
        let mr = self.get_mr(client, mr_id).ok_or(Error::Stale)?;
        let off = usize::try_from(offset).map_err(|_| Error::AccessViolation)?;
        mr.region.read_range(off, out)
    }

    pub fn tx_buffer_for_responder(
        &self,
        client: usize,
        mr_id: u64,
        offset: u64,
        len: usize,
    ) -> Result<Option<usb4_stream_hal::memory::TxBufferRef>> {
        if len < ZERO_COPY_MIN_BYTES {
            return Ok(None);
        }
        let mr = self.get_mr(client, mr_id).ok_or(Error::Stale)?;
        let off = usize::try_from(offset).map_err(|_| Error::AccessViolation)?;
        mr.region.tx_buffer_ref(off, len)
    }

    /// Decrements `active_ops`; returns `Some(mr_id)` if a deferred deregistration just completed.
    pub fn end_operation(&mut self, client: usize, mr_id: u64) -> Option<u64> {
        let should_remove = if let Some(mr) = self.get_mr_mut(client, mr_id) {
            mr.active_ops = mr.active_ops.saturating_sub(1);
            mr.pending_dereg && mr.active_ops == 0
        } else {
            false
        };
        if should_remove {
            self.remove_now(client, mr_id);
            Some(mr_id)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc::mr::SharedRegion;

    #[test]
    fn mr_table_rejects_duplicate_dereg_and_validates_write_bounds() {
        let mut table = MrTable::new(1024 * 1024);
        let region = SharedRegion::allocate(4096).unwrap();
        let access = AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE;
        let (mr_id, rkey) = table.register_region(0, region, access).unwrap();
        assert!(
            table
                .begin_local_transfer(0, mr_id, 0, 16, AccessFlags::LOCAL_READ)
                .is_ok()
        );
        assert!(
            table
                .validate_and_write_remote(0, rkey, 0, 8, 4, &[1, 2, 3, 4, 5])
                .is_err()
        );
        assert!(
            table
                .validate_and_write_remote(0, rkey, 0, 8, 4, &[1, 2, 3, 4])
                .is_ok()
        );
        // Active op defers deregister; second deregister is rejected cleanly.
        assert!(!table.deregister(0, mr_id).unwrap());
        assert!(table.deregister(0, mr_id).is_err());
        assert_eq!(table.end_operation(0, mr_id), Some(mr_id));
        assert!(table.resolve_rkey(rkey).is_none());
    }
}
