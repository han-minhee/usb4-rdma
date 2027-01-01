#[cfg(feature = "bench")]
use super::bench;
use super::{
    cli::{Cli, Command, TopologyCommand, TopologyKind},
    init::{resolve_init_service, resolve_init_targets},
    parse_byte_size,
    topology::{inspect_topology_value, parse_asymmetric_speed},
};
use clap::Parser;
use std::path::Path;
use usb4_stream_hal::configfs;
#[test]
fn cli_shortcuts_and_subcommands() {
    use clap::CommandFactory;
    Cli::command().debug_assert();
    assert!(matches!(
        Cli::try_parse_from(["usb4-rdma-ctl", "--json", "monitor", "-s", "n0.sock", "-l"]).unwrap(),
        Cli {
            json: true,
            quiet: false,
            verbose: false,
            command: Command::Monitor {
                socket: Some(_),
                links: true,
            }
        }
    ));
    assert!(matches!(
        Cli::try_parse_from(["usb4-rdma-ctl", "monitor", "--json", "-s", "n0.sock", "-l"]).unwrap(),
        Cli {
            json: true,
            quiet: false,
            verbose: false,
            command: Command::Monitor {
                socket: Some(_),
                links: true,
            }
        }
    ));
    assert!(matches!(
        Cli::try_parse_from(["usb4-rdma-ctl", "monitor"])
            .unwrap()
            .command,
        Command::Monitor {
            socket: None,
            links: false,
        }
    ));
    assert!(Cli::try_parse_from(["usb4-rdma-ctl", "-q", "doctor", "--json"]).is_ok());
    assert!(Cli::try_parse_from(["usb4-rdma-ctl", "completions", "bash"]).is_ok());
    #[cfg(feature = "bench")]
    assert!(matches!(
        Cli::try_parse_from([
            "usb4-rdma-ctl",
            "bench",
            "client",
            "198.51.100.2",
            "--socket",
            "n0.sock",
            "--bw-total-bytes",
            "64M"
        ])
        .unwrap()
        .command,
        Command::Bench(bench::Command::Client { .. })
    ));
    #[cfg(feature = "bench")]
    assert!(matches!(
        Cli::try_parse_from([
            "usb4-rdma-ctl",
            "bench",
            "client",
            "198.51.100.2",
            "--output",
            "out.json",
        ])
        .unwrap()
        .command,
        Command::Bench(bench::Command::Client {
            output: Some(_),
            ..
        })
    ));
    assert!(Cli::try_parse_from(["usb4-rdma-ctl", "teardown"]).is_err());
}

#[test]
fn init_service_auto_selection() {
    let svc = |name: &str, supported: bool| configfs::Service {
        name: name.into(),
        protocol: "stream".into(),
        protocol_id: Some(1),
        protocol_version: Some(1),
        supported,
        negotiated_speed: None,
        rx_gbps: None,
        tx_gbps: None,
        rx_lanes: None,
        tx_lanes: None,
        router_depth: None,
        peer_uuid: None,
        controller: None,
    };
    let sysfs = Path::new("/sys/bus/thunderbolt/devices");
    assert!(resolve_init_service(None, &[], sysfs).is_err());
    assert!(resolve_init_service(None, &[svc("0-1.0", false)], sysfs).is_err());
    assert_eq!(
        resolve_init_service(None, &[svc("0-1.0", true), svc("0-2.0", false)], sysfs).unwrap(),
        "0-1.0"
    );
    assert!(resolve_init_service(None, &[svc("0-1.0", true), svc("1-1.0", true)], sysfs).is_err());
    let multi = resolve_init_targets(
        None,
        true,
        "u4rd",
        &[svc("0-1.0", true), svc("0-2.0", false), svc("1-1.0", true)],
        sysfs,
    )
    .unwrap();
    let pairs: Vec<(&str, &str)> = multi
        .iter()
        .map(|(s, n, _)| (s.as_str(), n.as_str()))
        .collect();
    assert_eq!(pairs, vec![("0-1.0", "u4rd0"), ("1-1.0", "u4rd1")]);
    let single = resolve_init_targets(None, true, "u4rd", &[svc("0-1.0", true)], sysfs).unwrap();
    assert_eq!(single[0].0, "0-1.0");
    assert_eq!(single[0].1, "u4rd");
}

#[test]
fn topology_new_families_and_flags_parse_and_inspect() {
    for args in [
        vec![
            "usb4-rdma-ctl",
            "topology",
            "generate",
            "star",
            "--nodes",
            "5",
        ],
        vec![
            "usb4-rdma-ctl",
            "topology",
            "generate",
            "tree",
            "--nodes",
            "7",
            "--branching",
            "2",
        ],
        vec![
            "usb4-rdma-ctl",
            "topology",
            "generate",
            "grid",
            "--rows",
            "2",
            "--cols",
            "3",
        ],
        vec![
            "usb4-rdma-ctl",
            "topology",
            "generate",
            "torus",
            "--rows",
            "2",
            "--cols",
            "3",
        ],
        vec![
            "usb4-rdma-ctl",
            "topology",
            "generate",
            "skip-chain",
            "--nodes",
            "6",
            "--skip-stride",
            "2",
            "--hop-speeds",
            "80000,40000",
            "--asymmetric-speed",
            "120000:40000",
            "--routing",
            "wcmp",
            "--streams",
            "2",
            "--transport",
            "usb4-ip",
        ],
    ] {
        let parsed = Cli::try_parse_from(args).unwrap();
        assert!(matches!(
            parsed.command,
            Command::Topology(TopologyCommand::Generate { .. })
        ));
    }
    let (a, b) = parse_asymmetric_speed("120000:40000").unwrap();
    assert_eq!((a, b), (120_000, 40_000));
    assert!(parse_asymmetric_speed("0:40000").is_err());

    let mut c = usb4_rdma_core::config::Cluster::ring(4, 1, 80_000, 16, 4000, 9).unwrap();
    c.routing = usb4_rdma_core::RoutingPolicy::Wcmp;
    c.links[2].speed_mbps = 40_000;
    c.links[3].speed_mbps = 40_000;
    c.links[0].speed_a_to_b_mbps = Some(120_000);
    c.links[0].speed_b_to_a_mbps = Some(40_000);
    let routes = usb4_rdma_core::Routes::new(&c).unwrap();
    let report = inspect_topology_value(&c, &routes).unwrap();
    assert_eq!(report["routing"], "wcmp");
    assert_eq!(report["asymmetric_links"], 1);
    let pair_02 = report["routes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["source"] == 0 && r["destination"] == 2)
        .unwrap();
    assert!(pair_02["aggregate_bottleneck_mbps"].as_u64().unwrap() > 0);
    assert!(pair_02["paths"][0]["weight"].as_f64().unwrap() > 0.0);
}

#[test]
fn parse_byte_size_supports_binary_suffixes_and_rejects_invalid() {
    assert_eq!(parse_byte_size("64").unwrap(), 64);
    assert_eq!(parse_byte_size("4K").unwrap(), 4 * 1024);
    assert_eq!(parse_byte_size("4kib").unwrap(), 4 * 1024);
    assert_eq!(parse_byte_size("64M").unwrap(), 64 * 1024 * 1024);
    assert_eq!(parse_byte_size("2G").unwrap(), 2 * 1024 * 1024 * 1024);
    assert!(parse_byte_size("0").is_err());
    assert!(parse_byte_size("").is_err());
    assert!(parse_byte_size("16T").is_err());
}

#[test]
fn topology_cli_parses_and_inspects_ring() {
    assert!(matches!(
        Cli::try_parse_from([
            "usb4-rdma-ctl",
            "topology",
            "generate",
            "ring",
            "--nodes",
            "4",
            "--links-per-hop",
            "2",
        ])
        .unwrap()
        .command,
        Command::Topology(TopologyCommand::Generate {
            kind: TopologyKind::Ring,
            nodes: 4,
            links_per_hop: 2,
            ..
        })
    ));
    assert!(matches!(
        Cli::try_parse_from(["usb4-rdma-ctl", "topology", "inspect", "examples/ring.toml",])
            .unwrap()
            .command,
        Command::Topology(TopologyCommand::Inspect { .. })
    ));

    let cluster = usb4_rdma_core::config::Cluster::ring(4, 1, 40000, 16, 5000, 7).unwrap();
    let routes = usb4_rdma_core::Routes::new(&cluster).unwrap();
    let report = inspect_topology_value(&cluster, &routes).unwrap();
    assert_eq!(report["max_hops"], 2);
    assert_eq!(report["transit_vcs"], 2);
    assert_eq!(report["acyclic"], true);
    let pair_02 = report["routes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["source"] == 0 && r["destination"] == 2)
        .unwrap();
    assert_eq!(pair_02["path_count"], 2);
}

#[test]
fn init_reset_teardown_and_couple_cli_parse() {
    assert!(matches!(
        Cli::try_parse_from(["usb4-rdma-ctl", "init", "--reset", "--busy-poll"])
            .unwrap()
            .command,
        Command::Init {
            reset: true,
            busy_poll: true,
            ..
        }
    ));
    assert!(matches!(
        Cli::try_parse_from(["usb4-rdma-ctl", "init", "--teardown", "--service", "0-1.0"])
            .unwrap()
            .command,
        Command::Init {
            teardown: true,
            service: Some(_),
            ..
        }
    ));
    assert!(matches!(
        Cli::try_parse_from([
            "usb4-rdma-ctl",
            "couple",
            "hop0",
            "0-1.0",
            "1-1.0",
            "--reset",
        ])
        .unwrap()
        .command,
        Command::Couple { reset: true, .. }
    ));
}

#[test]
fn llms_txt_links_and_cli_subcommands_stay_in_sync() {
    use clap::CommandFactory;

    let Some(root) = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
    else {
        return;
    };
    let llms_path = root.join("llms.txt");
    if !llms_path.is_file() {
        return;
    }
    let llms_text = std::fs::read_to_string(&llms_path).unwrap();
    for sub in Cli::command().get_subcommands() {
        let name = sub.get_name();
        if name == "help" {
            continue;
        }
        assert!(
            llms_text.contains(name),
            "usb4-rdma-ctl subcommand `{name}` missing from llms.txt"
        );
    }
    for doc_name in ["llms.txt", "AGENTS.md"] {
        let doc_text = std::fs::read_to_string(root.join(doc_name)).unwrap();
        let mut rest = doc_text.as_str();
        while let Some(open) = rest.find("](") {
            let after = &rest[open + 2..];
            let Some(close) = after.find(')') else {
                break;
            };
            let target = after[..close].split_whitespace().next().unwrap_or("");
            if !target.is_empty()
                && !target.starts_with("http://")
                && !target.starts_with("https://")
                && !target.starts_with("mailto:")
                && !target.starts_with('#')
            {
                let rel = target.split('#').next().unwrap_or(target);
                assert!(
                    root.join(rel).exists(),
                    "{doc_name} has broken relative link: {target}"
                );
            }
            rest = &after[close + 1..];
        }
    }
}
