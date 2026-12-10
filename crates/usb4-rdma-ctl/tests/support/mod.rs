use std::{
    fs,
    os::{
        fd::AsRawFd,
        unix::{net::UnixStream, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use usb4_rdma_core::Context;

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

pub(super) struct TestCluster {
    pub(super) dir: PathBuf,
    pub(super) children: Vec<Child>,
    sockets: Vec<PathBuf>,
    pub(super) controls: Vec<UnixStream>,
}

impl TestCluster {
    pub(super) fn spawn(config_toml: &str, node_ids: &[u32]) -> Self {
        Self::spawn_inner(config_toml, node_ids, false)
    }

    #[allow(dead_code)] // Used by rdma_integration; shared with bench_smoke.
    pub(super) fn spawn_with_extra(
        config_toml: &str,
        node_ids: &[u32],
        extra_args: &[&str],
    ) -> Self {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("u4rd-it-{}-{seq}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("cluster.toml");
        fs::write(&cfg, config_toml).unwrap();
        Self::spawn_with_args(dir, node_ids, Some(&cfg), false, extra_args)
    }

    pub(super) fn spawn_inner(config_toml: &str, node_ids: &[u32], controlled_stop: bool) -> Self {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("u4rd-it-{}-{seq}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("cluster.toml");
        fs::write(&cfg, config_toml).unwrap();
        Self::spawn_with_args(dir, node_ids, Some(&cfg), controlled_stop, &[])
    }

    #[allow(dead_code)] // Used by rdma_integration; shared with bench_smoke.
    pub(super) fn spawn_zero_config() -> Self {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("u4rd-zero-cfg-{}-{seq}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        Self::spawn_with_args(dir, &[0, 1], None, false, &[])
    }

    fn spawn_with_args(
        dir: PathBuf,
        node_ids: &[u32],
        cfg: Option<&Path>,
        controlled_stop: bool,
        extra_args: &[&str],
    ) -> Self {
        let emu_dir = dir.join("emu");
        fs::create_dir_all(&emu_dir).unwrap();

        let bin = env!("CARGO_BIN_EXE_usb4-rdmad");
        let mut cluster = Self {
            dir,
            children: Vec::new(),
            sockets: Vec::new(),
            controls: Vec::new(),
        };
        for &node in node_ids {
            let sock = cluster.dir.join(format!("n{node}.sock"));
            let mut command = Command::new(bin);
            if let Some(cfg) = cfg {
                command.args([
                    "--config",
                    cfg.to_str().unwrap(),
                    "--node",
                    &node.to_string(),
                ]);
            } else if node != 0 {
                command.args(["-n", &node.to_string()]);
            }
            command
                .args([
                    "--socket",
                    sock.to_str().unwrap(),
                    "--emulated-dir",
                    emu_dir.to_str().unwrap(),
                ])
                .args(extra_args)
                .stderr(Stdio::null())
                .stdout(Stdio::null());
            if controlled_stop {
                const CHILD_FD: i32 = 198;
                let (owner, control) = UnixStream::pair().unwrap();
                owner
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let fd = control.as_raw_fd();
                command.args(["--shutdown-fd", &CHILD_FD.to_string()]);
                // SAFETY: control remains live through spawn. The child only runs
                // async-signal-safe FD operations before exec. Its copy is private.
                unsafe {
                    command.pre_exec(move || {
                        if libc::dup2(fd, CHILD_FD) < 0
                            || libc::fcntl(CHILD_FD, libc::F_SETFD, 0) < 0
                        {
                            return Err(std::io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
                cluster
                    .children
                    .push(command.spawn().expect("spawn controlled daemon"));
                cluster.controls.push(owner);
            } else {
                cluster
                    .children
                    .push(command.spawn().expect("spawn usb4-rdmad"));
            }
            cluster.sockets.push(sock);
        }

        // Wait until every daemon socket is up and its fabric handshake is ready.
        let deadline = Instant::now() + Duration::from_secs(10);
        for sock in &cluster.sockets {
            loop {
                if let Ok(ctx) = Context::open(sock)
                    && let Ok(stats) = ctx.stats()
                    && stats.ready
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "daemon at {} did not become ready",
                    sock.display()
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }

        cluster
    }

    pub(super) fn socket(&self, idx: usize) -> &Path {
        &self.sockets[idx]
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for c in &mut self.children {
            let _ = c.kill();
            let _ = c.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub(super) const TWO_NODE_CFG: &str = r#"
epoch = 101
queue_depth = 16
timeout_ms = 5000

[[nodes]]
id = 0
name = "node0"

[[nodes]]
id = 1
name = "node1"

[[links]]
id = "l0"
a = 0
b = 1
endpoint_a = "e0"
endpoint_b = "e1"
controller_a = "c0"
controller_b = "c0"
speed_mbps = 40000
"#;
