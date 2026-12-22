//! Shared helpers for the `usb4-rdma-ctl` CLI and `usb4-rdmad` daemon binaries.

pub mod common;
#[cfg(unix)]
pub mod lifecycle;
