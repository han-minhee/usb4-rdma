use super::*;

#[cfg(target_os = "macos")]
#[test]
fn macos_verbs_ffi_matches_sdk_abi() {
    use std::mem::{offset_of, size_of};
    assert_eq!(size_of::<IbvGid>(), 16);
    assert_eq!(size_of::<IbvPortAttr>(), 52);
    assert_eq!(offset_of!(IbvPortAttr, lid), 34);
    assert_eq!(offset_of!(IbvPortAttr, link_layer), 46);
    assert_eq!(offset_of!(IbvPortAttr, port_cap_flags2), 48);
    assert_eq!(size_of::<IbvWc>(), 48);
    assert_eq!(offset_of!(IbvWc, byte_len), 20);
    assert_eq!(offset_of!(IbvWc, wc_flags), 36);
    assert_eq!(size_of::<IbvPd>(), 16);
    assert_eq!(size_of::<IbvMr>(), 48);
    assert_eq!(offset_of!(IbvMr, lkey), 36);
    assert_eq!(offset_of!(IbvMr, rkey), 40);
    assert_eq!(size_of::<IbvGlobalRoute>(), 24);
    assert_eq!(size_of::<IbvAhAttr>(), 32);
    assert_eq!(size_of::<IbvQpCap>(), 20);
    assert_eq!(size_of::<IbvQpInitAttr>(), 64);
    assert_eq!(size_of::<IbvQpAttr>(), 144);
    assert_eq!(offset_of!(IbvQpAttr, dest_qp_num), 28);
    assert_eq!(offset_of!(IbvQpAttr, ah_attr), 56);
    assert_eq!(offset_of!(IbvQpAttr, rate_limit), 136);
    assert_eq!(size_of::<IbvSge>(), 16);
    assert_eq!(size_of::<IbvSendWr>(), 128);
    assert_eq!(offset_of!(IbvSendWr, wr), 40);
    assert_eq!(size_of::<IbvRecvWr>(), 32);
    assert_eq!(size_of::<IbvQp>(), 184);
    assert_eq!(offset_of!(IbvQp, qp_num), 52);
    assert_eq!(size_of::<IbvCq>(), 152);
    assert_eq!(offset_of!(IbvCq, cqe), 28);
    assert_eq!(size_of::<IbvCompChannel>(), 16);
    assert_eq!(size_of::<IbvDevice>(), 664);
    assert_eq!(offset_of!(IbvDevice, transport_type), 20);
    assert_eq!(size_of::<IbvContextOps>(), 256);
    assert_eq!(offset_of!(IbvContextOps, poll_cq), 88);
    assert_eq!(offset_of!(IbvContextOps, req_notify_cq), 96);
    assert_eq!(offset_of!(IbvContextOps, post_send), 200);
    assert_eq!(offset_of!(IbvContextOps, post_recv), 208);
    assert_eq!(size_of::<IbvContext>(), 352);
    assert_eq!(offset_of!(IbvContext, abi_compat), 344);
    assert_eq!(size_of::<VerbsContext>(), 672);
    assert_eq!(offset_of!(VerbsContext, sz), 312);
    assert_eq!(offset_of!(VerbsContext, context), 320);
}

#[test]
fn discover_rdma_devices_never_panics() {
    let report = discover_rdma_devices();
    if cfg!(target_os = "macos") {
        // macOS ships /usr/lib/librdma.dylib even when rdma_ctl is disabled.
        assert!(report.library_loaded);
    } else {
        let _ = report.library_loaded;
    }
}
