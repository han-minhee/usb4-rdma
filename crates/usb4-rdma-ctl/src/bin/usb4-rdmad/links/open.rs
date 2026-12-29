use super::super::Backend;
use super::LinkRuntime;
use anyhow::Context;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use usb4_rdma_core::config::{Cluster, Link};
use usb4_stream_hal::{LinkCapabilities, StreamTransport, configfs, stream::StreamLink};

pub(super) fn open_emulated_link(
    c: &Cluster,
    node: u32,
    l: &Link,
    dir: Option<&Path>,
    caps: LinkCapabilities,
    rt: LinkRuntime,
) -> anyhow::Result<Box<dyn StreamTransport>> {
    let dir = dir
        .ok_or_else(|| anyhow::anyhow!("--emulated-dir is required for software stream testing"))?;
    std::fs::create_dir_all(dir)?;
    anyhow::ensure!(
        !l.id.contains('/') && !l.id.contains(".."),
        "invalid emulated link name"
    );
    let path = dir.join(format!("link-{}.sock", l.id));
    let stream = usb4_sim::unix::open(&path, l.a == node, Duration::from_millis(c.timeout_ms))?;
    if matches!(rt.backend, Backend::EmulatedUring) {
        #[cfg(all(target_os = "linux", feature = "uring"))]
        {
            let file = std::fs::File::from(std::os::fd::OwnedFd::from(stream));
            if rt.threaded {
                return Ok(Box::new(
                    usb4_stream_hal::threaded::ThreadedLink::spawn_uring_pinned(
                        file, caps, rt.spin_us, rt.sqpoll, None,
                    )?
                    .with_receive_capacity(rt.rx_cap),
                ));
            }
            return Ok(Box::new(
                usb4_stream_hal::uring::UringLink::from_file(file, caps, rt.sqpoll)?
                    .with_receive_capacity(rt.rx_cap),
            ));
        }
        #[cfg(not(all(target_os = "linux", feature = "uring")))]
        {
            anyhow::bail!("emulated-uring requires Linux with the uring feature");
        }
    }
    let fd = std::os::fd::OwnedFd::from(stream);
    let file = usb4_stream_hal::stream::ReadyFile::from_file(std::fs::File::from(fd))?;
    let raw = file.as_raw_fd();
    let io: Box<dyn usb4_stream_hal::stream::StreamIo> = Box::new(file);
    let transport: Box<dyn StreamTransport> = Box::new(
        StreamLink::new(io, caps)
            .with_raw_fd(raw)
            .with_tx_capacity(64)
            .with_receive_capacity(rt.rx_cap),
    );
    let transport = if rt.threaded {
        Box::new(
            usb4_stream_hal::threaded::ThreadedLink::spawn(transport, rt.spin_us)?
                .with_receive_capacity(rt.rx_cap),
        ) as Box<dyn StreamTransport>
    } else {
        transport
    };
    Ok(transport)
}

pub(super) fn open_native_link(
    endpoint: &str,
    caps: LinkCapabilities,
    rt: LinkRuntime,
    pin_core: Option<usize>,
) -> anyhow::Result<Box<dyn StreamTransport>> {
    let device = native_device(Path::new(endpoint), Path::new("/dev"), rt.backend)?;
    if matches!(rt.backend, Backend::Uring) {
        #[cfg(all(target_os = "linux", feature = "uring"))]
        {
            if rt.threaded {
                let file = usb4_stream_hal::stream::open_device(&device)
                    .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
                return Ok(Box::new(
                    usb4_stream_hal::threaded::ThreadedLink::spawn_uring_pinned(
                        file, caps, rt.spin_us, rt.sqpoll, pin_core,
                    )?
                    .with_receive_capacity(rt.rx_cap),
                ));
            }
            let link = usb4_stream_hal::uring::UringLink::open(&device, caps, rt.sqpoll)
                .with_context(|| {
                    format!("open USB4STREAM device {} with io_uring", device.display())
                })?;
            Ok(Box::new(link.with_receive_capacity(rt.rx_cap)))
        }
        #[cfg(not(all(target_os = "linux", feature = "uring")))]
        {
            anyhow::bail!("uring backend requires Linux with the uring feature");
        }
    } else if rt.threaded {
        let file = usb4_stream_hal::stream::open_device(&device)
            .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
        let poll_ready = matches!(rt.backend, Backend::Usb4);
        Ok(Box::new(
            usb4_stream_hal::threaded::ThreadedLink::spawn_stream_pinned(
                file, caps, rt.spin_us, poll_ready, pin_core,
            )?
            .with_receive_capacity(rt.rx_cap),
        ))
    } else {
        let link = if matches!(rt.backend, Backend::Usb4BusyPoll) {
            let file = usb4_stream_hal::stream::open_device(&device)
                .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
            StreamLink::new(Box::new(file), caps)
        } else {
            let file = usb4_stream_hal::stream::ReadyFile::open(&device)
                .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
            let fd = file.as_raw_fd();
            StreamLink::new(Box::new(file), caps).with_raw_fd(fd)
        };
        Ok(Box::new(
            link.with_tx_capacity(64).with_receive_capacity(rt.rx_cap),
        ))
    }
}

pub(crate) fn native_device(
    endpoint: &Path,
    dev: &Path,
    backend: Backend,
) -> anyhow::Result<PathBuf> {
    let metadata = endpoint
        .metadata()
        .with_context(|| format!("inspect USB4STREAM endpoint {}", endpoint.display()))?;
    anyhow::ensure!(
        metadata.is_dir(),
        "native USB4 backends require a ConfigFS endpoint directory for profile readback: {}",
        endpoint.display()
    );
    if matches!(backend, Backend::Uring) {
        let path = endpoint.join("throttling");
        let throttling = std::fs::read_to_string(&path)
            .with_context(|| format!("read USB4STREAM moderation from {}", path.display()))?;
        anyhow::ensure!(
            throttling.trim() == "0",
            "io_uring backend requires zero ConfigFS moderation at {}",
            path.display()
        );
    }
    configfs::map_device_with_busy_poll(endpoint, dev, matches!(backend, Backend::Usb4BusyPoll))
        .with_context(|| format!("resolve the USB4STREAM device for {}", endpoint.display()))
}
