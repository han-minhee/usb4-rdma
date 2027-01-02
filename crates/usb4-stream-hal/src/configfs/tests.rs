use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn path_traversal() {
    let p = Provision {
        service: "../x".into(),
        name: "data".into(),
        in_hopid: -1,
        out_hopid: -1,
        ring_size: 256,
        throttling_ns: 8192,
    };
    assert!(p.validate().is_err());
}

#[test]
fn provision_teardown_and_coupling_lifecycle() {
    let root = std::env::temp_dir().join(format!(
        "u4rd-cfg-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let p = Provision {
        service: "0-1.0".into(),
        name: "u4rd".into(),
        in_hopid: -1,
        out_hopid: -1,
        ring_size: 256,
        throttling_ns: 0,
    };
    assert!(!p.teardown(&root).unwrap());
    let ep_dir = root.join("0-1.0").join("u4rd");
    fs::create_dir_all(&ep_dir).unwrap();
    assert!(p.teardown(&root).unwrap());
    assert!(!ep_dir.exists());

    let c = Coupling {
        name: "hop0".into(),
        left: "0-1.0".into(),
        right: "1-1.0".into(),
    };
    assert!(c.apply(&root, false).is_err());
    fs::create_dir_all(root.join("coupling")).unwrap();
    let c_dir = c.apply(&root, false).unwrap();
    assert_eq!(
        fs::read_to_string(c_dir.join("service_a")).unwrap(),
        "0-1.0"
    );
    assert_eq!(
        fs::read_to_string(c_dir.join("service_b")).unwrap(),
        "1-1.0"
    );
    assert!(
        !Coupling {
            name: "bad".into(),
            left: "0-1.0".into(),
            right: "0-1.0".into(),
        }
        .validate()
        .is_ok()
    );
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn provision_validate_rejects_unsafe_names_and_hopids() {
    let base = Provision {
        service: "0-1.0".into(),
        name: "u4rd".into(),
        in_hopid: -1,
        out_hopid: 8,
        ring_size: 256,
        throttling_ns: 0,
    };
    assert!(base.validate().is_ok());
    let mut long_name = base.clone();
    long_name.name = "toolongname".into();
    assert!(long_name.validate().is_err());
    let mut bad_char = base.clone();
    bad_char.name = "bad$1".into();
    assert!(bad_char.validate().is_err());
    let mut bad_hop = base.clone();
    bad_hop.in_hopid = 7;
    assert!(bad_hop.validate().is_err());
    let mut high_hop = base;
    high_hop.out_hopid = 2048;
    assert!(high_hop.validate().is_err());
}

#[test]
fn parses_router_depth_and_directional_speeds() {
    assert_eq!(router_depth_from_device_name("0-0"), Some(0));
    assert_eq!(router_depth_from_device_name("0-1"), Some(1));
    assert_eq!(router_depth_from_device_name("0-1.0"), Some(1));
    assert_eq!(router_depth_from_device_name("0-101"), Some(2));
    assert_eq!(router_depth_from_device_name("0-301.0"), Some(2));
    assert_eq!(router_depth_from_device_name("0-10301"), Some(3));
    assert_eq!(router_depth_from_device_name("bad"), None);

    let root = std::env::temp_dir().join(format!(
        "u4rd-sysfs-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let sysfs = root.join("sysfs");
    let cfg = root.join("configfs");
    let cases = [
        (
            "0-1",
            "10.0 Gb/s",
            "10.0 Gb/s",
            "1",
            "1",
            10.0,
            10.0,
            1,
            false,
        ),
        (
            "0-2",
            "20.0 Gb/s",
            "20.0 Gb/s",
            "1",
            "1",
            20.0,
            20.0,
            1,
            false,
        ),
        (
            "0-3",
            "20.0 Gb/s",
            "20.0 Gb/s",
            "2",
            "2",
            40.0,
            40.0,
            1,
            false,
        ),
        (
            "0-101",
            "40.0 Gb/s",
            "40.0 Gb/s",
            "2",
            "2",
            80.0,
            80.0,
            2,
            false,
        ),
        (
            "0-301",
            "40.0 Gb/s",
            "40.0 Gb/s",
            "3",
            "1",
            120.0,
            40.0,
            2,
            true,
        ),
    ];
    for (name, tx_s, rx_s, tx_l, rx_l, _, _, _, _) in cases {
        let dev = sysfs.join(name);
        let svc = dev.join(format!("{name}.0"));
        fs::create_dir_all(&svc).unwrap();
        fs::write(dev.join("tx_speed"), tx_s).unwrap();
        fs::write(dev.join("rx_speed"), rx_s).unwrap();
        fs::write(dev.join("tx_lanes"), tx_l).unwrap();
        fs::write(dev.join("rx_lanes"), rx_l).unwrap();
        fs::write(dev.join("unique_id"), format!("uuid-{name}")).unwrap();
        fs::write(svc.join("key"), "stream").unwrap();
        fs::write(svc.join("prtcid"), "1").unwrap();
        fs::write(svc.join("prtcvers"), "1").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&svc, sysfs.join(format!("{name}.0"))).unwrap();
        fs::create_dir_all(cfg.join(format!("{name}.0/u4rd"))).unwrap();
    }
    let plinks = physical_links(&sysfs).unwrap();
    assert_eq!(plinks.len(), 5);
    for (name, _, _, _, _, exp_tx, exp_rx, exp_depth, exp_asym) in cases {
        let l = plinks.iter().find(|x| x.name == name).unwrap();
        assert_eq!(l.tx_gbps, Some(exp_tx));
        assert_eq!(l.rx_gbps, Some(exp_rx));
        assert_eq!(l.router_depth, Some(exp_depth));
        assert_eq!(l.asymmetric, exp_asym);
        let ep = cfg.join(format!("{name}.0/u4rd"));
        assert_eq!(
            endpoint_negotiated_speeds_mbps(&ep, &sysfs),
            Some(((exp_tx * 1000.0) as u32, (exp_rx * 1000.0) as u32))
        );
    }
    let svcs = discover(&sysfs).unwrap();
    assert_eq!(svcs.len(), 5);
    let asym = svcs.iter().find(|s| s.name == "0-301.0").unwrap();
    assert_eq!(asym.tx_gbps, Some(120.0));
    assert_eq!(asym.rx_gbps, Some(40.0));
    assert_eq!(asym.tx_lanes, Some(3));
    assert_eq!(asym.rx_lanes, Some(1));
    assert_eq!(asym.router_depth, Some(2));
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn apply_with_busy_poll_reports_missing_kernel_attr() {
    let root = std::env::temp_dir().join(format!(
        "u4rd-no-busypoll-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let ep_dir = root.join("0-2.1").join("u4rd0");
    fs::create_dir_all(&ep_dir).unwrap();
    let p = Provision {
        service: "0-2.1".into(),
        name: "u4rd0".into(),
        in_hopid: 12,
        out_hopid: 13,
        ring_size: 256,
        throttling_ns: 0,
    };
    let err = p.apply_with_busy_poll(&root, true).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("lacks busy_poll"), "unexpected error: {msg}");
    assert!(msg.contains("--backend uring"), "unexpected error: {msg}");
    let _ = fs::remove_dir_all(&root);
}
