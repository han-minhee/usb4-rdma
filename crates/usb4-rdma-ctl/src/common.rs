use std::path::PathBuf;

fn non_empty_env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Parse a positive byte count accepting plain integers and binary suffixes (`K`, `M`, `G`).
pub fn parse_byte_size(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("size must be a positive integer or size like 64K, 4M, 2G".into());
    }
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (digits, suffix) = trimmed.split_at(split);
    if digits.is_empty() {
        return Err(format!("expected a positive byte size, got `{raw}`"));
    }
    let base: u64 = digits
        .parse()
        .map_err(|_| format!("invalid positive byte size `{raw}`"))?;
    let scale: u64 = match suffix.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        other => {
            return Err(format!(
                "unsupported size suffix `{other}` (use B, K, M, or G)"
            ));
        }
    };
    let value = base
        .checked_mul(scale)
        .ok_or_else(|| format!("byte size `{raw}` overflows u64"))?;
    if value == 0 {
        return Err("byte size must be positive".into());
    }
    Ok(value)
}

pub fn parse_byte_size_usize(raw: &str) -> Result<usize, String> {
    let value = parse_byte_size(raw)?;
    usize::try_from(value).map_err(|_| format!("byte size `{raw}` overflows platform usize"))
}

pub fn resolve_socket(arg: Option<PathBuf>) -> PathBuf {
    arg.filter(|p| !p.as_os_str().is_empty())
        .or_else(|| non_empty_env_path("USB4_RDMA_SOCKET"))
        .unwrap_or_else(usb4_rdma_core::default_socket_path)
}

pub fn resolve_optional_socket(arg: Option<PathBuf>) -> Option<PathBuf> {
    arg.filter(|p| !p.as_os_str().is_empty())
        .or_else(|| non_empty_env_path("USB4_RDMA_SOCKET"))
        .or_else(|| {
            let default = usb4_rdma_core::default_socket_path();
            default.exists().then_some(default)
        })
}
