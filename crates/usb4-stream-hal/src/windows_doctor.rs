//! Windows diagnostics for Microsoft's USB4 RDMA / NetworkDirect v2 stack.

use crate::ndv2::NdProvider;
use serde::Serialize;
use std::ffi::c_void;

const HKEY_LOCAL_MACHINE: isize = -2_147_483_646; // 0x80000002
const RRF_RT_REG_DWORD: u32 = 0x0000_0010;

#[link(name = "advapi32")]
unsafe extern "system" {
    fn RegGetValueW(
        hkey: isize,
        lp_sub_key: *const u16,
        lp_value: *const u16,
        dw_flags: u32,
        pdw_type: *mut u32,
        pv_data: *mut c_void,
        pcb_data: *mut u32,
    ) -> i32;
}

#[derive(Debug, Serialize)]
pub struct WindowsDoctor {
    pub os: &'static str,
    pub arch: &'static str,
    pub enable_inter_domain_rdma: Option<u32>,
    pub ndprov_dll: String,
    pub ndprov_loaded: bool,
    pub ndprov_error: Option<String>,
    pub provider_addresses: Vec<String>,
    pub hardware_acceptance: bool,
    pub notes: Vec<String>,
}

fn to_wide_nul(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}

fn read_enable_inter_domain_rdma() -> Option<u32> {
    let subkey = to_wide_nul(r"SYSTEM\CurrentControlSet\Services\Usb4HostRouter\Parameters");
    let value_name = to_wide_nul("EnableInterDomainRdma");
    let mut data: u32 = 0;
    let mut size: u32 = std::mem::size_of::<u32>() as u32;
    // SAFETY: `subkey` and `value_name` are NUL-terminated UTF-16 strings and `data` is writable stack storage.
    let status = unsafe {
        RegGetValueW(
            HKEY_LOCAL_MACHINE,
            subkey.as_ptr(),
            value_name.as_ptr(),
            RRF_RT_REG_DWORD,
            std::ptr::null_mut(),
            (&mut data as *mut u32).cast(),
            &mut size,
        )
    };
    (status == 0).then_some(data)
}

pub fn doctor() -> WindowsDoctor {
    let dll = std::env::var("USB4_ND_PROVIDER_DLL").unwrap_or_else(|_| "ndprov.dll".into());
    let (ndprov_loaded, ndprov_error, provider_addresses) = match NdProvider::load(None) {
        Ok(provider) => match provider.query_address_list() {
            Ok(addrs) => (
                true,
                None,
                addrs.into_iter().map(|ip| ip.to_string()).collect(),
            ),
            Err(err) => (true, Some(err.to_string()), Vec::new()),
        },
        Err(err) => (false, Some(err.to_string()), Vec::new()),
    };

    WindowsDoctor {
        os: std::env::consts::OS,
        arch: std::env::consts::ARCH,
        enable_inter_domain_rdma: read_enable_inter_domain_rdma(),
        ndprov_dll: dll,
        ndprov_loaded,
        ndprov_error,
        provider_addresses,
        hardware_acceptance: false,
        notes: vec![
            "Reference stack: microsoft/windows-usb4-rdma NetworkDirect SPI v2 provider (ndprov.dll)".into(),
            "Requires Windows 11 Insider (Experimental / Future Platforms) with Usb4HostRouter EnableInterDomainRdma=1 and ndprov_install.exe".into(),
            "Use --backend emulated for local Windows TCP+NamedPipe software tests without Insider NDv2 hardware".into(),
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doctor_reports_windows_metadata_without_panicking() {
        let report = doctor();
        assert_eq!(report.os, "windows");
        assert!(!report.hardware_acceptance);
        assert!(!report.notes.is_empty());
    }
}
