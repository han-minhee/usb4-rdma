use super::super::*;
use super::{bonded_pair_cluster, link_pair, pair_cluster, ready_bonded_pair};

#[test]
fn startup_timeout_reports_unready_link() {
    let (link, _peer) = link_pair();
    let mut fabric = Fabric::new(&pair_cluster(100), 0, vec![Box::new(link)]).unwrap();
    let expired = fabric.started + Duration::from_millis(100);
    assert!(matches!(fabric.poll_at(expired), Err(Error::Timeout)));
    assert_eq!(
        fabric.link_failure(),
        Some(LinkFailure {
            port: 0,
            peer: 1,
            cause: LinkFailureCause::StartupTimeout,
        })
    );
}

#[test]
fn handshake_and_liveness_timeout_with_injected_time() {
    let c = pair_cluster(100);
    let (a, b) = link_pair();
    let mut f0 = Fabric::new(&c, 0, vec![Box::new(a)]).unwrap();
    let mut f1 = Fabric::new(&c, 1, vec![Box::new(b)]).unwrap();
    let base = Instant::now();
    for step in 0..200 {
        let t = base + Duration::from_millis(step);
        f0.poll_at(t).unwrap();
        f1.poll_at(t).unwrap();
        if f0.ready() && f1.ready() {
            break;
        }
    }
    assert!(f0.ready() && f1.ready());
    let expired = base + Duration::from_secs(5);
    assert!(matches!(f0.poll_at(expired), Err(Error::Timeout)));
    assert!(f0.failed());
    assert_eq!(
        f0.link_failure(),
        Some(LinkFailure {
            port: 0,
            peer: 1,
            cause: LinkFailureCause::HeartbeatTimeout,
        })
    );
}

#[test]
fn bond_peer_close_reports_the_local_link_and_stays_terminal() {
    let cluster = bonded_pair_cluster(1000);
    let (mut f0, mut f1, now) = ready_bonded_pair(&cluster);
    assert!(f0.link_failure().is_none());

    drop(f1.ports.remove(1));
    assert!(matches!(f0.poll_at(now), Err(Error::Disconnected)));
    assert!(f0.failed() && !f0.ready());
    let failure = Some(LinkFailure {
        port: 1,
        peer: 1,
        cause: LinkFailureCause::Closed,
    });
    assert_eq!(f0.link_failure(), failure);
    assert!(matches!(f0.poll_at(now), Err(Error::Disconnected)));
    assert_eq!(f0.link_failure(), failure);
}

#[test]
fn observed_bond_eof_takes_precedence_over_the_stop_barrier() {
    let cluster = bonded_pair_cluster(1000);
    let path = std::env::temp_dir().join(format!("u4rd-stop-boundary-{}.sock", std::process::id()));
    let server = crate::ipc::Server::bind(
        &path,
        crate::ipc::Welcome {
            node: 0,
            epoch: cluster.epoch,
            digest: cluster.digest(),
            client: 0,
        },
    )
    .unwrap();
    // Binding syncs the epoch journal to disk. Start the heartbeat clock afterward.
    let (local, mut peer, _) = ready_bonded_pair(&cluster);
    // Closing an actual Unix transport delivers EOF before the local stop boundary.
    drop(peer.ports.remove(1));
    let mut failure = None;
    let result = crate::Service::with_max_mr_bytes(local, server, cluster.timeout_ms, 1024)
        .run_with_stop_barrier(
            0,
            || true,
            |error| failure = Some(error),
            Some(|| panic!("a terminal peer EOF must prevent PREPARED")),
        );
    assert!(matches!(result, Err(Error::Disconnected)), "{result:?}");
    assert_eq!(
        failure,
        Some(LinkFailure {
            port: 1,
            peer: 1,
            cause: LinkFailureCause::Closed
        })
    );
    assert!(!path.exists());
    std::fs::remove_file(path.with_extension("sock.lock")).unwrap();
}

#[test]
fn probe_interval_applies_only_after_recent_transfer() {
    let (link, _peer) = link_pair();
    let mut fabric = Fabric::new(&pair_cluster(100), 0, vec![Box::new(link)])
        .unwrap()
        .with_active_probe_interval(Duration::from_micros(100));
    let start = fabric.started;
    let port = &mut fabric.ports[0];
    port.control.clear();
    port.link_control.clear();
    port.ready = true;
    port.peer_nonce = Some(9);

    fabric.timers(start + Duration::from_micros(100)).unwrap();
    assert!(fabric.ports[0].link_control.is_empty());

    fabric.ports[0].last_transfer = Some(start);
    fabric.timers(start + Duration::from_micros(99)).unwrap();
    assert!(fabric.ports[0].link_control.is_empty());
    fabric.timers(start + Duration::from_micros(100)).unwrap();
    assert_eq!(fabric.ports[0].link_control.len(), 1);
    assert_eq!(fabric.ports[0].link_control[0].header.kind, Kind::Ping);
}
