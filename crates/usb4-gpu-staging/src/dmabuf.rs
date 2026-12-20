//! Linux `DMA_BUF_IOCTL_SYNC` helpers for GPU and UMA `dma-buf` file descriptors.

use std::os::fd::RawFd;

#[cfg(target_os = "linux")]
const DMA_BUF_IOCTL_SYNC: libc::Ioctl = 0x4008_6200_u32 as libc::Ioctl;
const DMA_BUF_SYNC_READ: u64 = 1 << 0;
const DMA_BUF_SYNC_WRITE: u64 = 1 << 1;
const DMA_BUF_SYNC_START: u64 = 0 << 2;
const DMA_BUF_SYNC_END: u64 = 1 << 2;

#[cfg(target_os = "linux")]
#[repr(C)]
struct DmaBufSync {
    flags: u64,
}

fn sync_ioctl(fd: RawFd, flags: u64) -> std::io::Result<()> {
    if fd < 0 {
        return Err(std::io::Error::from_raw_os_error(libc::EBADF));
    }
    #[cfg(target_os = "linux")]
    {
        let mut arg = DmaBufSync { flags };
        loop {
            // SAFETY: `fd` is a caller-borrowed live file descriptor and `arg` matches `struct dma_buf_sync`.
            let rc = unsafe { libc::ioctl(fd, DMA_BUF_IOCTL_SYNC, &mut arg) };
            if rc == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.kind() != std::io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (fd, flags);
        Err(std::io::Error::from_raw_os_error(libc::ENOTTY))
    }
}

pub fn sync_start_read(fd: RawFd) -> std::io::Result<()> {
    sync_ioctl(fd, DMA_BUF_SYNC_START | DMA_BUF_SYNC_READ)
}

pub fn sync_end_read(fd: RawFd) -> std::io::Result<()> {
    sync_ioctl(fd, DMA_BUF_SYNC_END | DMA_BUF_SYNC_READ)
}

pub fn sync_start_write(fd: RawFd) -> std::io::Result<()> {
    sync_ioctl(fd, DMA_BUF_SYNC_START | DMA_BUF_SYNC_WRITE)
}

pub fn sync_end_write(fd: RawFd) -> std::io::Result<()> {
    sync_ioctl(fd, DMA_BUF_SYNC_END | DMA_BUF_SYNC_WRITE)
}

/// Query the byte size of an open `dma-buf` (or regular/memfd) file descriptor.
pub fn dmabuf_size(fd: RawFd) -> std::io::Result<u64> {
    // SAFETY: `st` is zero-initialized `libc::stat` filled by `fstat` on live `fd`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is a live file descriptor and `st` is valid writable storage.
    if unsafe { libc::fstat(fd, &mut st) } == 0 && st.st_size > 0 {
        return Ok(st.st_size as u64);
    }
    // SAFETY: save current cursor before probing `SEEK_END` so callers see no offset change.
    let saved = unsafe { libc::lseek(fd, 0, libc::SEEK_CUR) };
    // SAFETY: `lseek(SEEK_END)` queries the backing size when `st_size` is zero.
    let end = unsafe { libc::lseek(fd, 0, libc::SEEK_END) };
    if saved >= 0 {
        // SAFETY: restore the previous cursor position.
        let _ = unsafe { libc::lseek(fd, saved, libc::SEEK_SET) };
    }
    if end < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(end as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd;

    #[test]
    fn dmabuf_size_reads_memfd_and_sync_fails_cleanly_with_enotty() {
        let dir = std::env::temp_dir().join(format!("u4rd-dmabuf-test-{}", std::process::id()));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&dir)
            .unwrap();
        let _ = std::fs::remove_file(&dir);
        file.set_len(8192).unwrap();
        assert_eq!(dmabuf_size(file.as_raw_fd()).unwrap(), 8192);
        let err = sync_start_read(file.as_raw_fd()).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ENOTTY));
    }
}
