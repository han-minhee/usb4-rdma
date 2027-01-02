//! Future-proof USB4v1 / USB4v2 (80G) / Thunderbolt 5 (120/40G) / verbs RDMA transport contract.

use crate::LinkCapabilities;
use serde::{Deserialize, Serialize};
use usb4_proto::Result;

/// Physical/protocol generation classification for scheduling and striping.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum LinkGeneration {
    /// USB4 v1 / Thunderbolt 3/4 symmetric 40 Gbps (2x20G).
    Usb4v1_40G,
    /// USB4 v2 symmetric 80 Gbps (2x40G PAM-3).
    Usb4v2_80G,
    /// Thunderbolt 5 / USB4 v2 asymmetric 120 Gbps / 40 Gbps PAM-3.
    Tb5Asymmetric120_40G,
    /// RoCEv2 / InfiniBand 100+ Gbps verbs link.
    VerbsRoce,
    /// Generic software/IP fallback.
    Generic,
}

/// Capability-driven descriptor for an RDMA-capable link (symmetric or asymmetric).
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct RdmaTransportDescriptor {
    pub generation: LinkGeneration,
    pub link_rate_gbps: u32,
    pub tx_gbps: f64,
    pub rx_gbps: f64,
    pub symmetric: bool,
    pub zero_copy_dmabuf: bool,
    pub verbs_rdma: bool,
    pub hardware_doorbell: bool,
    pub multi_rail_count: u8,
    pub max_inline_bytes: u32,
}

impl RdmaTransportDescriptor {
    /// Derive a hardware descriptor from negotiated [`LinkCapabilities`].
    pub fn from_link_capabilities(
        caps: &LinkCapabilities,
        zero_copy_dmabuf: bool,
        verbs_rdma: bool,
        multi_rail_count: u8,
    ) -> Self {
        let tx_gbps = f64::from(caps.tx_speed_mbps()) / 1000.0;
        let rx_gbps = f64::from(caps.effective_rx_speed_mbps()) / 1000.0;
        let max_dir = tx_gbps.max(rx_gbps);
        let min_dir = tx_gbps.min(rx_gbps);
        let symmetric = max_dir <= 0.0 || (max_dir - min_dir) / max_dir <= 0.01;
        let (generation, link_rate_gbps) = if verbs_rdma && max_dir >= 95.0 && symmetric {
            (LinkGeneration::VerbsRoce, max_dir.round() as u32)
        } else if !symmetric && max_dir >= 100.0 && min_dir >= 30.0 {
            (LinkGeneration::Tb5Asymmetric120_40G, 120)
        } else if max_dir >= 70.0 {
            (LinkGeneration::Usb4v2_80G, 80)
        } else if max_dir >= 15.0 {
            (LinkGeneration::Usb4v1_40G, 40)
        } else {
            (
                LinkGeneration::Generic,
                max_dir.round().clamp(1.0, 1000.0) as u32,
            )
        };
        let hardware_doorbell = matches!(
            caps.transport_kind,
            crate::TransportKind::ThunderboltRdma
                | crate::TransportKind::WindowsNd2
                | crate::TransportKind::Usb4Stream
        );
        let max_inline_bytes = if verbs_rdma { 512 } else { 256 };
        Self {
            generation,
            link_rate_gbps,
            tx_gbps,
            rx_gbps,
            symmetric,
            zero_copy_dmabuf: zero_copy_dmabuf || caps.zero_copy_dma,
            verbs_rdma,
            hardware_doorbell,
            multi_rail_count: multi_rail_count.max(1),
            max_inline_bytes,
        }
    }

    /// Optimal stripe count for a payload of `len` bytes.
    pub fn recommended_stripes(&self, len: usize) -> usize {
        if len < 64 * 1024 {
            return 1;
        }
        let per_rail = if self.link_rate_gbps >= 80 { 4 } else { 2 };
        (per_rail * usize::from(self.multi_rail_count)).clamp(1, 16)
    }
}

/// Pluggable RDMA transport abstraction spanning Linux `USB4STREAM`, USB4v2 80G,
/// Thunderbolt 5 120/40G asymmetric, macOS `0xFA57`/verbs, and RoCEv2 providers.
pub trait RdmaTransport: Send {
    fn descriptor(&self) -> RdmaTransportDescriptor;
    fn transport_label(&self) -> &'static str;
    fn supports_dmabuf(&self) -> bool {
        self.descriptor().zero_copy_dmabuf
    }
    /// Perform a polled progress step and return the number of completed operations.
    fn progress(&mut self) -> Result<usize>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TransportKind;

    fn caps(tx_mbps: u32, rx_mbps: u32, kind: TransportKind) -> LinkCapabilities {
        LinkCapabilities {
            peer: 1,
            speed_mbps: tx_mbps,
            rx_speed_mbps: rx_mbps,
            controller_group: 0,
            transport_kind: kind,
            kernel_copies: false,
            fixed_buffers: true,
            sqpoll: false,
            zero_copy_dma: false,
        }
    }

    #[test]
    fn classifies_tb5_asymmetric_usb4v2_and_usb4v1() {
        let tb5 = RdmaTransportDescriptor::from_link_capabilities(
            &caps(120_000, 40_000, TransportKind::ThunderboltRdma),
            true,
            true,
            1,
        );
        assert_eq!(tb5.generation, LinkGeneration::Tb5Asymmetric120_40G);
        assert_eq!(tb5.link_rate_gbps, 120);
        assert!(!tb5.symmetric);
        assert!(tb5.zero_copy_dmabuf);
        assert!(tb5.verbs_rdma);
        assert_eq!(tb5.recommended_stripes(1024), 1);
        assert_eq!(tb5.recommended_stripes(256 * 1024), 4);

        let v2 = RdmaTransportDescriptor::from_link_capabilities(
            &caps(80_000, 80_000, TransportKind::Usb4Stream),
            false,
            false,
            2,
        );
        assert_eq!(v2.generation, LinkGeneration::Usb4v2_80G);
        assert_eq!(v2.link_rate_gbps, 80);
        assert!(v2.symmetric);
        assert_eq!(v2.recommended_stripes(256 * 1024), 8);

        let v1 = RdmaTransportDescriptor::from_link_capabilities(
            &caps(40_000, 0, TransportKind::Usb4Stream),
            false,
            false,
            1,
        );
        assert_eq!(v1.generation, LinkGeneration::Usb4v1_40G);
        assert!(v1.symmetric);
        assert_eq!(v1.recommended_stripes(256 * 1024), 2);
    }
}
