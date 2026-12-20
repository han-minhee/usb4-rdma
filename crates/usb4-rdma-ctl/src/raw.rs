use anyhow::{Result, ensure};
use std::{
    io::{Read, Write},
    os::fd::AsRawFd,
    path::Path,
    time::{Duration, Instant},
};
use usb4_stream_hal::{configfs, stream::open_device};

fn wait_ready(fd: i32, receive: bool, remaining: Duration) -> std::io::Result<()> {
    let mut pfd = libc::pollfd {
        fd,
        events: if receive { libc::POLLIN } else { libc::POLLOUT },
        revents: 0,
    };
    let timeout_ms = remaining.as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
    // SAFETY: `pfd` is a valid stack `pollfd` referencing the live descriptor `fd`.
    let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
    if rc < 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            return Ok(());
        }
        return Err(err);
    }
    Ok(())
}

pub fn run(
    endpoint: &Path,
    bytes: u64,
    receive: bool,
    busy_poll: bool,
    timeout: Duration,
) -> Result<()> {
    ensure!(
        bytes > 0 && !timeout.is_zero(),
        "a positive byte count and timeout are required"
    );
    let device = configfs::map_device_with_busy_poll(endpoint, Path::new("/dev"), busy_poll)?;
    let mut io = open_device(&device)?;
    let fd = io.as_raw_fd();
    // Use a repeatable pattern whose period divides the I/O slab size.
    let expected: Vec<u8> = (0..256 * 1024)
        .map(|i| (i as u8).wrapping_mul(31))
        .collect();
    let mut received = vec![0; expected.len()];
    let start = Instant::now();
    let mut measure_start: Option<Instant> = (!receive).then_some(start);
    let mut done = 0;
    while done < bytes {
        let elapsed = start.elapsed();
        ensure!(elapsed < timeout, "raw benchmark timed out at {done} bytes");
        let offset = (done % expected.len() as u64) as usize;
        let count = (bytes - done).min((expected.len() - offset) as u64) as usize;
        let result = if receive {
            io.read(&mut received[..count])
        } else {
            io.write(&expected[offset..offset + count])
        };
        match result {
            Ok(0) => anyhow::bail!("USB4 stream closed at byte {done}"),
            Ok(n) => {
                if measure_start.is_none() {
                    measure_start = Some(Instant::now());
                }
                ensure!(
                    !receive || received[..n] == expected[offset..offset + n],
                    "payload mismatch at byte {done}"
                );
                done += n as u64;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if busy_poll {
                    std::thread::yield_now();
                } else {
                    wait_ready(fd, receive, timeout.saturating_sub(elapsed))?;
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
    let measured_secs = measure_start
        .map_or_else(|| start.elapsed(), |t| t.elapsed())
        .as_secs_f64()
        .max(1e-9);
    println!(
        "{}",
        serde_json::json!({"bytes": done, "receive": receive, "gbps": done as f64 * 8e-9 / measured_secs, "validated_payload": receive})
    );
    Ok(())
}
