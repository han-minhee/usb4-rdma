use std::{
    fs,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use usb4_rdma_core::Context;

pub struct Cluster {
    dir: PathBuf,
    children: Vec<Child>,
    pub sockets: Vec<PathBuf>,
}

impl Cluster {
    pub fn spawn(name: &str, config: &str, count: u32) -> Self {
        let exe = std::env::current_exe().expect("current_exe");
        let daemon = exe
            .parent()
            .and_then(|p| p.parent())
            .expect("profile dir")
            .join("usb4-rdma-ctl");
        assert!(
            daemon.exists(),
            "build usb4-rdma-ctl first (cargo build -p usb4-rdma-ctl)"
        );

        let dir = std::env::temp_dir().join(format!("u4rd-ex-{name}-{}", std::process::id()));
        fs::create_dir(&dir).expect("create example directory");
        let mut cluster = Self {
            dir,
            children: Vec::new(),
            sockets: Vec::new(),
        };
        let emu = cluster.dir.join("emu");
        let cfg = cluster.dir.join("cluster.toml");
        fs::create_dir(&emu).unwrap();
        fs::write(&cfg, config).unwrap();
        for node in 0..count {
            let sock = cluster.dir.join(format!("n{node}.sock"));
            cluster.children.push(
                Command::new(&daemon)
                    .args(["serve", "--config"])
                    .arg(&cfg)
                    .arg("--node")
                    .arg(node.to_string())
                    .arg("--socket")
                    .arg(&sock)
                    .args(["--backend", "emulated", "--emulated-dir"])
                    .arg(&emu)
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .expect("spawn daemon"),
            );
            cluster.sockets.push(sock);
        }

        let deadline = Instant::now() + Duration::from_secs(10);
        for sock in &cluster.sockets {
            while Context::open(sock)
                .and_then(|c| c.stats())
                .map_or(true, |s| !s.ready)
            {
                assert!(Instant::now() < deadline, "daemon startup timed out");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        cluster
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}
