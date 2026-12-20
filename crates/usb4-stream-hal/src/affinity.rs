//! Linux L3/CCD physical core discovery and best-effort thread pinning.

/// Parse a Linux sysfs CPU list such as `"0-7,16-23"` into sorted unique CPU IDs.
pub fn parse_cpu_list(raw: &str) -> Vec<usize> {
    let mut out = Vec::new();
    for part in raw.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((a, b)) = part.split_once('-') {
            if let (Ok(start), Ok(end)) = (a.trim().parse::<usize>(), b.trim().parse::<usize>())
                && start <= end
                && end < 65_536
            {
                out.extend(start..=end);
            }
        } else if let Ok(cpu) = part.parse::<usize>()
            && cpu < 65_536
        {
            out.push(cpu);
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// Filter `cpus` to distinct physical cores by picking the lowest CPU in each `thread_siblings_list`.
fn select_primary_physical_cores<F>(cpus: &[usize], mut read_siblings: F) -> Vec<usize>
where
    F: FnMut(usize) -> Option<String>,
{
    let mut seen = Vec::with_capacity(cpus.len());
    let mut primary = Vec::with_capacity(cpus.len());
    for &cpu in cpus {
        let rep = read_siblings(cpu)
            .and_then(|s| parse_cpu_list(&s).into_iter().next())
            .unwrap_or(cpu);
        if !seen.contains(&rep) {
            seen.push(rep);
            primary.push(rep);
        }
    }
    primary.sort_unstable();
    primary.dedup();
    primary
}

/// Discover distinct physical cores sharing the primary L3/CCD cache on Linux.
/// Falls back cleanly to available online logical CPUs if sysfs cache topology is unavailable.
pub fn ccd_physical_cores() -> Vec<usize> {
    let l3_cpus =
        std::fs::read_to_string("/sys/devices/system/cpu/cpu0/cache/index3/shared_cpu_list")
            .ok()
            .map(|s| parse_cpu_list(&s))
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| {
                let online = std::fs::read_to_string("/sys/devices/system/cpu/online")
                    .ok()
                    .map(|s| parse_cpu_list(&s))
                    .unwrap_or_default();
                if online.is_empty() {
                    (0..std::thread::available_parallelism().map_or(1, |n| n.get())).collect()
                } else {
                    online
                }
            });
    select_primary_physical_cores(&l3_cpus, |cpu| {
        std::fs::read_to_string(format!(
            "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
        ))
        .ok()
    })
}

/// Best-effort pin of the calling OS thread onto `cpu`; silently ignores cgroup/permission restrictions.
pub fn pin_current_thread(cpu: usize) {
    #[cfg(target_os = "linux")]
    // SAFETY: zeroed cpu_set_t is valid for CPU_ZERO/CPU_SET on Linux.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        if cpu < libc::CPU_SETSIZE as usize {
            libc::CPU_SET(cpu, &mut set);
            let _ = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = cpu;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dual_ccd_topology_to_primary_physical_cores() {
        let l3 = parse_cpu_list("0-7,16-23");
        assert_eq!(l3.len(), 16);
        let cores = select_primary_physical_cores(&l3, |cpu| {
            let base = if cpu >= 16 { cpu - 16 } else { cpu };
            Some(format!("{base},{}", base + 16))
        });
        assert_eq!(cores, vec![0, 1, 2, 3, 4, 5, 6, 7]);
    }
}
