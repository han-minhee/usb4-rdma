//! CPU access to a runtime-verified coherent UMA allocation and sysfs UMA topology inspection.

use std::{path::Path, ptr::NonNull};
use usb4_proto::{Error, Result};

const MINIMAL_CARVED_VRAM_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const LARGE_GTT_BYTES: u64 = 64 * 1024 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UmaStatus {
    pub card: String,
    pub vram_bytes: u64,
    pub gtt_bytes: u64,
    pub minimal_carved_vram: bool,
    pub expanded_gtt: bool,
}

/// Inspect `/sys/class/drm` (or a test fixture root) for AMD/APU carved VRAM and GTT pool sizes.
pub fn inspect_sysfs_uma(drm_root: &Path) -> Vec<UmaStatus> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(drm_root) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(index_str) = name.strip_prefix("card") else {
            continue;
        };
        if index_str.is_empty() || !index_str.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let dev = entry.path().join("device");
        let vram = std::fs::read_to_string(dev.join("mem_info_vram_total"))
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok());
        let gtt = std::fs::read_to_string(dev.join("mem_info_gtt_total"))
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok());
        if let (Some(vram_bytes), Some(gtt_bytes)) = (vram, gtt) {
            out.push(UmaStatus {
                card: name,
                vram_bytes,
                gtt_bytes,
                minimal_carved_vram: vram_bytes <= MINIMAL_CARVED_VRAM_BYTES,
                expanded_gtt: gtt_bytes >= LARGE_GTT_BYTES,
            });
        }
    }
    out.sort_by_key(|s| {
        s.card
            .strip_prefix("card")
            .and_then(|d| d.parse::<u64>().ok())
            .unwrap_or(u64::MAX)
    });
    out
}

pub struct CoherentRegion<'a> {
    bytes: &'a mut [u8],
}

impl<'a> CoherentRegion<'a> {
    /// Borrow a range after the runtime has classified the allocation and synchronized its producer.
    ///
    /// # Safety
    /// This must be the CPU mapping of a live, cache-coherent allocation. The caller
    /// holds exclusive access through the borrow and synchronizes the next device use.
    pub unsafe fn from_mapping(mapping: NonNull<u8>, len: usize) -> Result<Self> {
        if len > isize::MAX as usize || (mapping.as_ptr() as usize).checked_add(len).is_none() {
            return Err(Error::InvalidArg("UMA mapping length"));
        }
        // SAFETY: the verified CPU mapping and lifetime are guaranteed by the caller.
        let bytes = unsafe { std::slice::from_raw_parts_mut(mapping.as_ptr(), len) };
        Ok(Self { bytes })
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.bytes
    }
    pub fn as_mut_bytes(&mut self) -> &mut [u8] {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn inspects_drm_sysfs_uma_pools() {
        let root = std::env::temp_dir().join(format!(
            "u4rd-uma-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let dev0 = root.join("card0/device");
        std::fs::create_dir_all(&dev0).unwrap();
        std::fs::write(dev0.join("mem_info_vram_total"), "536870912\n").unwrap();
        std::fs::write(dev0.join("mem_info_gtt_total"), "128849018880\n").unwrap();
        // Connector entry should be ignored.
        std::fs::create_dir_all(root.join("card0-DP-1/device")).unwrap();

        let status = inspect_sysfs_uma(&root);
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].card, "card0");
        assert!(status[0].minimal_carved_vram);
        assert!(status[0].expanded_gtt);
        let _ = std::fs::remove_dir_all(&root);
    }
}
