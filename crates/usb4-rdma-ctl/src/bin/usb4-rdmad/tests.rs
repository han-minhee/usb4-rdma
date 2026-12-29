use super::cli::{Backend, ChecksumArg, Cli, resolve_backend};
use super::cluster::{
    ClusterOpts, LocalTarget, discover_configfs_endpoints, resolve_serve_cluster,
    synthesize_two_node_cluster,
};
use super::links::native_device;
use clap::Parser;
use std::path::{Path, PathBuf};
use usb4_stream_hal::auto::NegotiateMode;
use usb4_stream_hal::usb4_ip;

#[test]
fn serve_accepts_explicit_readiness_backend_and_keeps_platform_default() {
    let args = [
        "usb4-rdmad",
        "--config",
        "fabric.toml",
        "--node",
        "0",
        "--socket",
        "node.sock",
    ];
    let cli = Cli::try_parse_from(args).unwrap();
    assert_eq!(
        resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
        Backend::Auto
    );
    let cli = Cli::try_parse_from(args.iter().copied().chain(["--backend", "usb4"])).unwrap();
    assert_eq!(
        resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
        Backend::Usb4
    );
    for (flag, expected) in [
        ("uring", Backend::Uring),
        ("rdma", Backend::Rdma),
        ("usb4-ip", Backend::Usb4Ip),
    ] {
        let cli = Cli::try_parse_from(args.iter().copied().chain(["--backend", flag])).unwrap();
        assert_eq!(
            resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
            expected
        );
    }
}

#[test]
fn cli_shortcuts_and_backend_resolution() {
    let cli = Cli::try_parse_from([
        "usb4-rdmad",
        "-c",
        "cluster.toml",
        "-n",
        "1",
        "-s",
        "n1.sock",
        "--emulated-dir",
        "/tmp/emu",
        "--max-mr-bytes",
        "512M",
    ])
    .unwrap();
    assert_eq!(cli.config, Some(PathBuf::from("cluster.toml")));
    assert_eq!(cli.node, 1);
    assert_eq!(cli.socket, Some(PathBuf::from("n1.sock")));
    assert_eq!(cli.max_mr_bytes, 512 * 1024 * 1024);
    assert_eq!(
        resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
        Backend::Emulated
    );
    assert!(resolve_backend(Some(Backend::Usb4), cli.emulated_dir.as_deref()).is_err());

    let defaults = Cli::try_parse_from(["usb4-rdmad"]).unwrap();
    assert_eq!(defaults.config, None);
    assert_eq!(defaults.node, 0);
    assert_eq!(defaults.epoch, 1);
    assert_eq!(defaults.socket, None);
}

#[test]
fn zero_config_cluster_symmetry_and_validation() {
    let c0 = synthesize_two_node_cluster(1, 2).unwrap();
    let c1 = synthesize_two_node_cluster(1, 2).unwrap();
    assert_eq!(c0.digest(), c1.digest());
    assert_eq!(c0.links.len(), 2);

    assert!(
        resolve_serve_cluster(ClusterOpts {
            config: None,
            node: 2,
            backend: Backend::Emulated,
            endpoints: &[],
            peer: None,
            listen_port: usb4_ip::DEFAULT_TCP_PORT,
            rdma_device: None,
            epoch: 1,
            configfs: Path::new("/nonexistent"),
        })
        .is_err()
    );
    assert!(
        resolve_serve_cluster(ClusterOpts {
            config: None,
            node: 0,
            backend: Backend::Emulated,
            endpoints: &[],
            peer: None,
            listen_port: usb4_ip::DEFAULT_TCP_PORT,
            rdma_device: None,
            epoch: 0,
            configfs: Path::new("/nonexistent"),
        })
        .is_err()
    );
    let (peer_c, peer_eps) = resolve_serve_cluster(ClusterOpts {
        config: None,
        node: 1,
        backend: Backend::Auto,
        endpoints: &[],
        peer: Some("169.254.1.1"),
        listen_port: 19450,
        rdma_device: None,
        epoch: 7,
        configfs: Path::new("/nonexistent"),
    })
    .unwrap();
    assert_eq!(peer_c.links.len(), 1);
    assert!(matches!(
        peer_eps.unwrap()[0].target,
        LocalTarget::Network {
            bind: None,
            peer: Some(ref p),
            mode: NegotiateMode::Auto,
            ..
        } if p == "169.254.1.1:19450"
    ));
}

#[test]
fn configfs_endpoint_discovery_sorts_and_filters() {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };
    let root = std::env::temp_dir().join(format!(
        "usb4-ctl-disc-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(root.join("1-1.0/u4rd")).unwrap();
    fs::create_dir_all(root.join("0-1.0/u4rd1")).unwrap();
    fs::create_dir_all(root.join("0-1.0/u4rd0")).unwrap();
    fs::create_dir_all(root.join("0-1.0/incomplete")).unwrap();
    fs::write(root.join("1-1.0/u4rd/index"), "2\n").unwrap();
    fs::write(root.join("0-1.0/u4rd1/index"), "1\n").unwrap();
    fs::write(root.join("0-1.0/u4rd0/index"), "0\n").unwrap();

    let eps = discover_configfs_endpoints(&root).unwrap();
    let names: Vec<(&str, String)> = eps
        .iter()
        .map(|ep| {
            let LocalTarget::ConfigFs(ref path) = ep.target else {
                unreachable!()
            };
            (
                ep.controller.as_str(),
                path.file_name().unwrap().to_string_lossy().into(),
            )
        })
        .collect();
    assert_eq!(
        names,
        vec![
            ("0-1.0", "u4rd0".to_string()),
            ("0-1.0", "u4rd1".to_string()),
            ("1-1.0", "u4rd".to_string()),
        ]
    );
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn native_backends_require_matching_configfs_profiles() {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };
    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let endpoint = std::env::temp_dir().join(format!(
        "usb4-ctl-profile-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&endpoint).unwrap();
    let fixture = Fixture(endpoint);
    let endpoint = &fixture.0;
    let dev = endpoint.join("dev");
    let device = dev.join("tbstream7");
    let map = |backend| native_device(endpoint, &dev, backend);
    let busy_poll = endpoint.join("busy_poll");
    let throttling = endpoint.join("throttling");
    fs::write(endpoint.join("index"), "7\n").unwrap();
    fs::write(&busy_poll, "0\n").unwrap();
    fs::write(&throttling, "8192\n").unwrap();

    assert_eq!(map(Backend::Usb4).unwrap(), device);
    let profile_error = map(Backend::Usb4BusyPoll).unwrap_err();
    assert!(profile_error.to_string().contains(&format!(
        "resolve the USB4STREAM device for {}",
        endpoint.display()
    )));
    let moderation_error = map(Backend::Uring).unwrap_err();
    assert!(moderation_error.to_string().contains(&format!(
        "io_uring backend requires zero ConfigFS moderation at {}",
        throttling.display()
    )));
    let missing_endpoint = native_device(&device, &dev, Backend::Usb4).unwrap_err();
    assert!(
        missing_endpoint
            .to_string()
            .contains(&format!("inspect USB4STREAM endpoint {}", device.display()))
    );
    assert_eq!(
        missing_endpoint
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .kind(),
        std::io::ErrorKind::NotFound
    );

    fs::write(&busy_poll, "1\n").unwrap();
    fs::write(&throttling, "0\n").unwrap();
    assert!(map(Backend::Usb4).is_err());
    assert_eq!(map(Backend::Usb4BusyPoll).unwrap(), device);
    assert!(map(Backend::Uring).is_err());

    fs::remove_file(busy_poll).unwrap();
    assert_eq!(map(Backend::Usb4).unwrap(), device);
    assert!(map(Backend::Usb4BusyPoll).is_err());
    assert_eq!(map(Backend::Uring).unwrap(), device);
}

#[test]
fn high_optimization_cli_flags_parse() {
    let cli = Cli::try_parse_from([
        "usb4-rdmad",
        "--checksum",
        "full",
        "--spin-us",
        "50000",
        "--cpu-dma-latency-us",
        "0",
        "--oob-iface",
        "usb4-oob0",
        "--oob-subnet",
        "10.254.1",
        "--oob-mtu",
        "1400",
    ])
    .unwrap();
    assert_eq!(cli.checksum, ChecksumArg::Full);
    assert_eq!(cli.spin_us, Some(50_000));
    assert_eq!(cli.cpu_dma_latency_us, Some(0));
    assert!(!cli.allow_cstates);
    assert_eq!(cli.oob_iface.as_deref(), Some("usb4-oob0"));
    assert_eq!(cli.oob_subnet, "10.254.1");
    assert_eq!(cli.oob_mtu, 1400);

    let default_cli = Cli::try_parse_from(["usb4-rdmad"]).unwrap();
    assert_eq!(default_cli.checksum, ChecksumArg::Header);
    assert_eq!(default_cli.streams, None);
    assert_eq!(default_cli.usb4_ip_uring, None);
    assert_eq!(default_cli.usb4_ip_express, None);

    let multi = Cli::try_parse_from([
        "usb4-rdmad",
        "--streams",
        "4",
        "--usb4-ip-uring",
        "false",
        "--usb4-ip-express",
        "false",
    ])
    .unwrap();
    assert_eq!(multi.streams, Some(4));
    assert_eq!(multi.usb4_ip_uring, Some(false));
    assert_eq!(multi.usb4_ip_express, Some(false));
    assert!(Cli::try_parse_from(["usb4-rdmad", "--streams", "0"]).is_err());
    assert!(Cli::try_parse_from(["usb4-rdmad", "--streams", "9"]).is_err());

    assert!(
        Cli::try_parse_from(["usb4-rdmad", "--allow-cstates", "--cpu-dma-latency-us", "0"])
            .is_err()
    );
}
