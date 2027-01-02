use super::*;
use crate::{
    TransportKind,
    transport::{LinkGeneration, RdmaTransportDescriptor},
};
use std::mem::{align_of, offset_of, size_of};
use std::net::Ipv4Addr;

#[test]
fn guid_constants_match_ndprov_and_ndspi_headers() {
    assert_eq!(
        CLSID_ND_USB4_PROVIDER,
        Guid::from_fields(
            0x1f6a_4848,
            0x5d04,
            0x4c77,
            [0xb9, 0x6c, 0x4a, 0xb2, 0x8a, 0x39, 0x44, 0x9d]
        )
    );
    assert_eq!(
        IID_IND2_PROVIDER,
        Guid::from_fields(
            0x49ea_e6c1,
            0x76c4,
            0x46d0,
            [0x80, 0x03, 0x5c, 0x2e, 0xaa, 0x2c, 0x9a, 0x8e]
        )
    );
    assert_eq!(
        IID_IND2_ADAPTER,
        Guid::from_fields(
            0xd89c_798c,
            0x4823,
            0x4d69,
            [0x84, 0x6c, 0xdf, 0xdc, 0xcf, 0xf9, 0xe5, 0xf3]
        )
    );
    assert_eq!(
        IID_IND2_COMPLETION_QUEUE,
        Guid::from_fields(
            0x20cc_445e,
            0x64a0,
            0x4cbb,
            [0xaa, 0x75, 0xf6, 0xa7, 0x25, 0x1f, 0xda, 0x9e]
        )
    );
    assert_eq!(
        IID_IND2_MEMORY_REGION,
        Guid::from_fields(
            0x55df_ea2f,
            0xbc56,
            0x4982,
            [0x8a, 0x45, 0x03, 0x01, 0xbe, 0x46, 0xc4, 0x13]
        )
    );
    assert_eq!(
        IID_IND2_QUEUE_PAIR,
        Guid::from_fields(
            0xeef2_f332,
            0xb75d,
            0x4063,
            [0xbc, 0xe3, 0x3a, 0x0b, 0xad, 0x2d, 0x02, 0xce]
        )
    );
    assert_eq!(
        IID_IND2_CONNECTOR,
        Guid::from_fields(
            0x7dd6_15c4,
            0x6b4c,
            0x4866,
            [0x95, 0x0c, 0xf3, 0xb1, 0xd2, 0x5a, 0x53, 0x02]
        )
    );
    assert_eq!(
        IID_IND2_LISTENER,
        Guid::from_fields(
            0x65d2_3d83,
            0x3a57,
            0x4e02,
            [0x86, 0xa4, 0x35, 0x01, 0x65, 0xc2, 0xd1, 0x30]
        )
    );
    assert_eq!(
        CLSID_ND_USB4_PROVIDER.to_le_bytes(),
        [
            0x48, 0x48, 0x6a, 0x1f, 0x04, 0x5d, 0x77, 0x4c, 0xb9, 0x6c, 0x4a, 0xb2, 0x8a, 0x39,
            0x44, 0x9d
        ]
    );
}

#[test]
fn vtable_slot_counts_match_ndspi_idl() {
    let ptr = size_of::<usize>();
    assert_eq!(size_of::<ffi::IUnknownVtbl>() / ptr, 3);
    assert_eq!(size_of::<ffi::IND2ProviderVtbl>() / ptr, 6);
    assert_eq!(size_of::<ffi::IND2AdapterVtbl>() / ptr, 14);
    assert_eq!(size_of::<ffi::IND2OverlappedVtbl>() / ptr, 5);
    assert_eq!(size_of::<ffi::IND2CompletionQueueVtbl>() / ptr, 9);
    assert_eq!(size_of::<ffi::IND2MemoryRegionVtbl>() / ptr, 9);
    assert_eq!(size_of::<ffi::IND2QueuePairVtbl>() / ptr, 10);
    assert_eq!(size_of::<ffi::IND2ConnectorVtbl>() / ptr, 16);
    assert_eq!(size_of::<ffi::IND2ListenerVtbl>() / ptr, 9);
}

#[test]
fn struct_abi_layouts_match_windows_nddef() {
    assert_eq!(size_of::<Nd2Sge>(), 16);
    assert_eq!(offset_of!(Nd2Sge, buffer), 0);
    assert_eq!(offset_of!(Nd2Sge, buffer_length), 8);
    assert_eq!(offset_of!(Nd2Sge, memory_region_token), 12);

    assert_eq!(size_of::<Nd2Result>(), 32);
    assert_eq!(offset_of!(Nd2Result, status), 0);
    assert_eq!(offset_of!(Nd2Result, bytes_transferred), 4);
    assert_eq!(offset_of!(Nd2Result, queue_pair_context), 8);
    assert_eq!(offset_of!(Nd2Result, request_context), 16);
    assert_eq!(offset_of!(Nd2Result, request_type), 24);

    assert_eq!(size_of::<ffi::SockAddrIn>(), 16);
    assert_eq!(size_of::<ffi::SocketAddress>(), 16);
    assert_eq!(size_of::<ffi::Overlapped>(), 32);

    assert_eq!(offset_of!(Nd2AdapterInfo, adapter_id), 8);
    assert_eq!(offset_of!(Nd2AdapterInfo, max_registration_size), 16);
    assert_eq!(offset_of!(Nd2AdapterInfo, max_window_size), 24);
    assert_eq!(offset_of!(Nd2AdapterInfo, adapter_flags), 92);
    assert_eq!(size_of::<Nd2AdapterInfo>(), 96);
    assert_eq!(align_of::<Nd2AdapterInfo>(), 8);
}

#[test]
fn hresult_codes_match_ndstatus_mc() {
    assert!(hr_is_ok(ND_SUCCESS));
    assert!(hr_is_ok(ND_PENDING));
    assert!(hr_is_ok(ND_TIMEOUT));
    assert!(!hr_is_ok(ND_BUFFER_OVERFLOW));
    assert!(!hr_is_ok(ND_NOT_SUPPORTED));
    assert!(!hr_is_ok(ND_INVALID_ADDRESS));
    assert!(!hr_is_ok(ND_CONNECTION_ABORTED));
    assert_eq!(ND_BUFFER_OVERFLOW as u32, 0x8000_0005);
    assert_eq!(ND_NOT_SUPPORTED as u32, 0xC000_00BB);
    assert_eq!(ND_INVALID_ADDRESS as u32, 0xC000_0141);
    assert_eq!(ND_DEVICE_REMOVED as u32, 0xC000_02B6);
    assert_eq!(hr_name(ND_PENDING), "ND_PENDING");
    assert_eq!(hr_name(ND_NOT_SUPPORTED), "ND_NOT_SUPPORTED");
}

#[test]
fn slash30_and_link_local_ambiguity_detection() {
    // Single link-local adapter is unambiguous.
    let single_ll = analyze_addresses(&[Ipv4Addr::new(169, 254, 10, 2)]);
    assert!(!single_ll.has_ambiguous_link_local);
    assert!(single_ll.overlapping_slash30.is_empty());
    assert!(single_ll.warnings.is_empty());

    // Multiple adapters with link-local break NdResolveAddress on Windows.
    let multi_ll = analyze_addresses(&[
        Ipv4Addr::new(169, 254, 10, 2),
        Ipv4Addr::new(169, 254, 20, 2),
    ]);
    assert!(multi_ll.has_ambiguous_link_local);
    assert!(!multi_ll.warnings.is_empty());

    // Distinct /30 subnets are clean for multi-cable deployments.
    let dual_s30 = analyze_addresses(&[
        Ipv4Addr::new(192, 168, 10, 1),
        Ipv4Addr::new(192, 168, 20, 1),
    ]);
    assert!(!dual_s30.has_ambiguous_link_local);
    assert!(dual_s30.overlapping_slash30.is_empty());
    assert!(dual_s30.duplicate_ips.is_empty());
    assert!(dual_s30.warnings.is_empty());

    // Overlapping /30 on same host is flagged.
    let overlap = analyze_addresses(&[
        Ipv4Addr::new(192, 168, 10, 1),
        Ipv4Addr::new(192, 168, 10, 2),
    ]);
    assert_eq!(
        overlap.overlapping_slash30,
        vec![Ipv4Addr::new(192, 168, 10, 0)]
    );
    assert!(!overlap.warnings.is_empty());
}

#[test]
fn ring_layout_and_frame_header_round_trip() {
    let layout = Nd2RingLayout::from_config(Nd2Config {
        slot_bytes: 5000, // rounds up to 8192
        send_depth: 16,
        recv_depth: 32,
        poll_spin_iters: 100,
    })
    .unwrap();
    assert_eq!(layout.slot_bytes, 8192);
    assert_eq!(layout.send_region_bytes, 16 * 8192);
    assert_eq!(layout.recv_region_bytes, 32 * 8192);
    assert_eq!(layout.total_bytes % RDMA_PAGE_SIZE, 0);
    assert_eq!(layout.send_offset(1), 8192);
    assert_eq!(layout.recv_offset(0), 16 * 8192);

    assert!(
        Nd2RingLayout::from_config(Nd2Config {
            slot_bytes: 1024,
            ..Nd2Config::default()
        })
        .is_err()
    );
    assert!(
        Nd2RingLayout::from_config(Nd2Config {
            send_depth: (NDPROV_MAX_QUEUE_DEPTH as usize) + 1,
            ..Nd2Config::default()
        })
        .is_err()
    );

    let hdr = Nd2FrameHeader {
        magic: Nd2FrameHeader::MAGIC,
        payload_len: 1234,
    };
    let enc = hdr.encode();
    assert_eq!(Nd2FrameHeader::decode(&enc).unwrap(), hdr);
    assert!(Nd2FrameHeader::decode(&enc[..4]).is_err());
    let mut bad = enc;
    bad[0] ^= 0xFF;
    assert!(Nd2FrameHeader::decode(&bad).is_err());
}

#[test]
fn transport_kind_priority_and_descriptor() {
    assert_eq!(TransportKind::WindowsNd2.priority(), 4);
    assert_eq!(TransportKind::WindowsNd2.label(), "windows-nd2");
    assert!(TransportKind::WindowsNd2.priority() > TransportKind::Usb4Ip.priority());

    let caps = transport::default_nd2_capabilities(1, 7);
    let desc = RdmaTransportDescriptor::from_link_capabilities(&caps, false, true, 1);
    assert_eq!(desc.generation, LinkGeneration::Usb4v1_40G);
    assert!(desc.verbs_rdma);
    assert!(desc.hardware_doorbell);
    assert!(!desc.zero_copy_dmabuf);
}

#[test]
fn candidate_paths_include_default_and_bare_dll() {
    let paths = candidate_ndprov_paths();
    assert!(
        paths
            .iter()
            .any(|p| p.to_string_lossy().contains("ndprov.dll"))
    );
    assert!(paths.len() >= 2);
}

#[cfg(not(target_os = "windows"))]
#[test]
fn non_windows_probe_and_connect_fail_gracefully() {
    use std::net::SocketAddrV4;
    let rep = probe_nd2();
    assert!(!rep.available);
    assert!(!rep.dll_loaded);
    assert!(rep.reason.is_some());

    let caps = transport::default_nd2_capabilities(1, 0);
    let res = Nd2Link::connect(
        Ipv4Addr::new(192, 168, 10, 1),
        SocketAddrV4::new(Ipv4Addr::new(192, 168, 10, 2), DEFAULT_ND2_PORT),
        caps,
        Nd2Config::default(),
    );
    assert!(res.is_err());
}
