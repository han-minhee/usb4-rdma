use super::*;

#[derive(Debug, Clone, Serialize)]
pub struct Provision {
    pub service: String,
    pub name: String,
    pub in_hopid: i32,
    pub out_hopid: i32,
    pub ring_size: u32,
    pub throttling_ns: u32,
}

fn component(s: &str) -> bool {
    let mut c = Path::new(s).components();
    matches!(c.next(), Some(Component::Normal(_))) && c.next().is_none() && !s.is_empty()
}

fn safe_ascii_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

impl Provision {
    pub fn validate(&self) -> Result<()> {
        if !component(&self.service)
            || !component(&self.name)
            || !safe_ascii_token(&self.service)
            || !safe_ascii_token(&self.name)
            || self.name.len() > 8
            || !self.service.contains('.')
            || !(self.in_hopid == -1 || (8..=2047).contains(&self.in_hopid))
            || !(self.out_hopid == -1 || (8..=2047).contains(&self.out_hopid))
            || !(32..=4096).contains(&self.ring_size)
            || self.throttling_ns > 16_776_960
        {
            return Err(Error::Config("invalid provisioning attributes".into()));
        }
        Ok(())
    }

    pub fn apply(&self, root: &Path) -> Result<PathBuf> {
        self.apply_with_busy_poll(root, false)
    }

    pub fn apply_with_busy_poll(&self, root: &Path, busy_poll: bool) -> Result<PathBuf> {
        self.validate()?;
        if !root.is_dir() {
            return Err(Error::Config(
                "mount configfs and load thunderbolt-stream on the host first".into(),
            ));
        }
        let dir = root.join(&self.service).join(&self.name);
        fs::create_dir_all(&dir)?;
        let polling = dir.join("busy_poll");
        if busy_poll {
            let current = match fs::read_to_string(&polling) {
                Ok(v) => v,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    return Err(Error::Config(format!(
                        "{} not found: kernel thunderbolt_stream lacks busy_poll; re-run without --busy-poll and use --backend uring --threaded (or --backend usb4 --threaded)",
                        polling.display()
                    )));
                }
                Err(err) => {
                    return Err(Error::Config(format!(
                        "cannot read {}: {err}",
                        polling.display()
                    )));
                }
            };
            if current.trim() != "1" {
                fs::write(&polling, "1")?;
            }
        }
        check_busy_poll(&dir, busy_poll)?;
        for (name, value) in [
            ("ring_size", self.ring_size.to_string()),
            ("throttling", self.throttling_ns.to_string()),
            ("in_hopid", self.in_hopid.to_string()),
            ("out_hopid", self.out_hopid.to_string()),
        ] {
            let p = dir.join(name);
            let current = fs::read_to_string(&p)?;
            // Never replace an existing positive HopID with auto-allocation.
            if name.ends_with("hopid")
                && value == "-1"
                && current.trim().parse::<i32>().unwrap_or(0) > 0
            {
                continue;
            }
            if current.trim() != value {
                fs::write(p, value)?;
            }
        }
        map_device_with_busy_poll(&dir, Path::new("/dev"), busy_poll)
    }
    pub fn teardown(&self, root: &Path) -> Result<bool> {
        self.validate()?;
        let dir = root.join(&self.service).join(&self.name);
        if !dir.exists() {
            return Ok(false);
        }
        fs::remove_dir(&dir)?;
        Ok(true)
    }

    pub fn reset_and_apply_with_busy_poll(&self, root: &Path, busy_poll: bool) -> Result<PathBuf> {
        self.teardown(root)?;
        self.apply_with_busy_poll(root, busy_poll)
    }
}

/// Linux 7.5+ USB4STREAM ConfigFS hardware-hop coupling between two remote stream services.
#[derive(Debug, Clone, Serialize)]
pub struct Coupling {
    pub name: String,
    pub left: String,
    pub right: String,
}

impl Coupling {
    pub fn validate(&self) -> Result<()> {
        if !component(&self.name)
            || !component(&self.left)
            || !component(&self.right)
            || !self.left.contains('.')
            || !self.right.contains('.')
            || self.left == self.right
        {
            return Err(Error::Config(
                "invalid USB4STREAM coupling attributes".into(),
            ));
        }
        Ok(())
    }

    pub fn teardown(&self, root: &Path) -> Result<bool> {
        self.validate()?;
        let dir = root.join("coupling").join(&self.name);
        if !dir.exists() {
            return Ok(false);
        }
        fs::remove_dir(&dir)?;
        Ok(true)
    }

    pub fn apply(&self, root: &Path, reset: bool) -> Result<PathBuf> {
        self.validate()?;
        let coupling_root = root.join("coupling");
        if !coupling_root.is_dir() {
            return Err(Error::Config(
                "USB4STREAM ConfigFS coupling directory not found (requires Linux 7.5+)".into(),
            ));
        }
        if reset {
            self.teardown(root)?;
        }
        let dir = coupling_root.join(&self.name);
        fs::create_dir_all(&dir)?;
        let (attr_a, attr_b) = [
            ("service_a", "service_b"),
            ("service0", "service1"),
            ("in_service", "out_service"),
            ("ep0", "ep1"),
        ]
        .into_iter()
        .find(|(a, b)| dir.join(a).exists() && dir.join(b).exists())
        .unwrap_or(("service_a", "service_b"));
        fs::write(dir.join(attr_a), &self.left)?;
        fs::write(dir.join(attr_b), &self.right)?;
        Ok(dir)
    }
}

pub fn map_device(endpoint: &Path, dev: &Path) -> Result<PathBuf> {
    map_device_with_busy_poll(endpoint, dev, false)
}

fn check_busy_poll(endpoint: &Path, busy_poll: bool) -> Result<()> {
    match fs::read_to_string(endpoint.join("busy_poll")) {
        Ok(value) if value.trim() == if busy_poll { "1" } else { "0" } => {}
        Err(err) if !busy_poll && err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
        _ => {
            let message = if busy_poll {
                "usb4-busy-poll requires a ConfigFS endpoint with busy_poll=1"
            } else {
                "busy_poll disables readiness polling; turn it off before opening streams"
            };
            return Err(Error::Config(message.into()));
        }
    }
    Ok(())
}

pub fn map_device_with_busy_poll(endpoint: &Path, dev: &Path, busy_poll: bool) -> Result<PathBuf> {
    check_busy_poll(endpoint, busy_poll)?;
    let index: u32 = fs::read_to_string(endpoint.join("index"))?
        .trim()
        .parse()
        .map_err(|_| Error::Config("invalid stream index".into()))?;
    Ok(dev.join(format!("tbstream{index}")))
}
