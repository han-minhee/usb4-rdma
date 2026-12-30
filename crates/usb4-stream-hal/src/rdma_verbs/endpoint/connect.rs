use super::*;

impl RdmaPendingEndpoint {
    pub fn local_metadata(&self) -> RdmaQpMetadata {
        self.local
    }

    /// Transition the prepared QP through `RTR` -> `RTS` using the peer's metadata.
    pub fn connect(
        self,
        remote: &RdmaQpMetadata,
        mut caps: LinkCapabilities,
        rx_cap: usize,
    ) -> Result<RdmaVerbsLink> {
        let path_mtu = c_int::from(self.local.mtu.min(remote.mtu).max(IBV_MTU_256 as u8));
        let mut rtr_attr = IbvQpAttr {
            qp_state: IBV_QPS_RTR,
            path_mtu,
            dest_qp_num: remote.qpn,
            rq_psn: remote.psn,
            max_dest_rd_atomic: 1,
            min_rnr_timer: 12,
            ah_attr: IbvAhAttr {
                grh: IbvGlobalRoute {
                    dgid: IbvGid { raw: remote.gid },
                    flow_label: 0,
                    sgid_index: self.local.gid_index,
                    hop_limit: 1,
                    traffic_class: 0,
                },
                dlid: remote.lid,
                sl: 0,
                src_path_bits: 0,
                static_rate: 0,
                is_global: 1,
                port_num: 1,
            },
            ..Default::default()
        };
        // SAFETY: `self.handles.qp` is in `INIT` state and `rtr_attr` matches TN3205 RTR fields.
        let rtr_rc = unsafe {
            (self.handles.api.modify_qp)(
                self.handles.qp,
                &mut rtr_attr,
                IBV_QP_STATE
                    | IBV_QP_AV
                    | IBV_QP_PATH_MTU
                    | IBV_QP_DEST_QPN
                    | IBV_QP_RQ_PSN
                    | IBV_QP_MAX_DEST_RD_ATOMIC
                    | IBV_QP_MIN_RNR_TIMER,
            )
        };
        if rtr_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rtr_rc).into());
        }

        let mut rts_attr = IbvQpAttr {
            qp_state: IBV_QPS_RTS,
            timeout: 14,
            retry_cnt: 7,
            rnr_retry: 7,
            sq_psn: self.local.psn,
            max_rd_atomic: 1,
            ..Default::default()
        };
        // SAFETY: `self.handles.qp` is in `RTR` state.
        let rts_rc = unsafe {
            (self.handles.api.modify_qp)(
                self.handles.qp,
                &mut rts_attr,
                IBV_QP_STATE
                    | IBV_QP_TIMEOUT
                    | IBV_QP_RETRY_CNT
                    | IBV_QP_RNR_RETRY
                    | IBV_QP_SQ_PSN
                    | IBV_QP_MAX_QP_RD_ATOMIC,
            )
        };
        if rts_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rts_rc).into());
        }

        caps.transport_kind = TransportKind::ThunderboltRdma;
        let s = self.local.speed_mbps.min(remote.speed_mbps);
        caps.speed_mbps = if s > 0 { s } else { 40_000 };
        caps.rx_speed_mbps = caps.speed_mbps;
        caps.kernel_copies = false;
        caps.fixed_buffers = true;
        caps.sqpoll = false;
        caps.zero_copy_dma = true;

        Ok(RdmaVerbsLink {
            handles: self.handles,
            caps,
            pool: PacketPool::new(rx_cap.max(RX_SLOTS)),
            tx_base: self.tx_base,
            tx_lkey: self.tx_lkey,
            rx_base: self.rx_base,
            _rx_lkey: self.rx_lkey,
            _rx_sges: self.rx_sges,
            rx_wrs: self.rx_wrs,
            tx_free_mask: u64::MAX,
            tx_in_flight: [(0, 0); TX_SLOTS],
            next_id: 1,
            pending_rx: [(0, 0); 32],
            pending_rx_head: 0,
            pending_rx_len: 0,
            closed: false,
            comp_fd: self.comp_fd,
            poll_send_first: false,
            max_inline_data: self.max_inline_data,
        })
    }
}
