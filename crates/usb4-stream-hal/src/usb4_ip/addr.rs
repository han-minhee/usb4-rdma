use super::{DEFAULT_TCP_PORT, tuning::configure_tcp_socket};
use std::{
    ffi::CString,
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, TcpListener, TcpStream},
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    time::{Duration, Instant},
};
use usb4_proto::{Error, Result};

/// Split `host:port` (including bracketed IPv6 like `[fe80::1%en1]:19400`) or bare `host`.
pub fn split_host_port(spec: &str, default_port: u16) -> Result<(String, u16)> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err(Error::Config("empty USB4-IP address".into()));
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((host, after)) = rest.split_once(']') else {
            return Err(Error::Config(format!("invalid bracketed address: {spec}")));
        };
        if host.is_empty() {
            return Err(Error::Config(format!("empty host in: {spec}")));
        }
        if after.is_empty() {
            return Ok((host.to_string(), default_port));
        }
        let Some(port_str) = after.strip_prefix(':') else {
            return Err(Error::Config(format!("invalid port suffix in: {spec}")));
        };
        let port = port_str
            .parse::<u16>()
            .map_err(|_| Error::Config(format!("invalid port in: {spec}")))?;
        return Ok((host.to_string(), port));
    }
    if trimmed.matches(':').count() == 1
        && let Some((host, port_str)) = trimmed.split_once(':')
    {
        if host.is_empty() {
            return Err(Error::Config(format!("empty host in: {spec}")));
        }
        let port = port_str
            .parse::<u16>()
            .map_err(|_| Error::Config(format!("invalid port in: {spec}")))?;
        return Ok((host.to_string(), port));
    }
    Ok((trimmed.to_string(), default_port))
}

/// Resolve a `host[:port]` string (including scoped IPv6 like `[fe80::1%en2]:19400`)
/// into concrete `SocketAddr` values via `getaddrinfo`.
pub fn resolve_socket_addrs(spec: &str, default_port: u16) -> Result<Vec<SocketAddr>> {
    let (host, port) = split_host_port(spec, default_port)?;
    let chost = CString::new(host.as_str())
        .map_err(|_| Error::Config("address contains NUL byte".into()))?;
    let cport = CString::new(port.to_string())
        .map_err(|_| Error::Config("port contains NUL byte".into()))?;

    // SAFETY: zeroed `addrinfo` is valid hints storage.
    let mut hints: libc::addrinfo = unsafe { std::mem::zeroed() };
    hints.ai_family = libc::AF_UNSPEC;
    hints.ai_socktype = libc::SOCK_STREAM;

    let mut res: *mut libc::addrinfo = std::ptr::null_mut();
    // SAFETY: `chost` and `cport` are NUL-terminated; `res` is freed via `freeaddrinfo`.
    let rc = unsafe { libc::getaddrinfo(chost.as_ptr(), cport.as_ptr(), &hints, &mut res) };
    if rc != 0 || res.is_null() {
        return Err(Error::Config(format!(
            "cannot resolve USB4-IP address '{spec}'"
        )));
    }
    struct AddrGuard(*mut libc::addrinfo);
    impl Drop for AddrGuard {
        fn drop(&mut self) {
            // SAFETY: `self.0` was returned by a successful `getaddrinfo` call.
            unsafe { libc::freeaddrinfo(self.0) };
        }
    }
    let _guard = AddrGuard(res);
    let mut addrs = Vec::new();
    let mut cur = res;
    while !cur.is_null() {
        // SAFETY: `cur` points to a valid `addrinfo` entry.
        let info = unsafe { &*cur };
        if !info.ai_addr.is_null() {
            // SAFETY: `ai_addr` matches `ai_family`.
            let family = unsafe { (*info.ai_addr).sa_family } as libc::c_int;
            if family == libc::AF_INET
                && info.ai_addrlen as usize >= std::mem::size_of::<libc::sockaddr_in>()
            {
                // SAFETY: `ai_family == AF_INET` guarantees `sockaddr_in`.
                let sin = unsafe { &*(info.ai_addr.cast::<libc::sockaddr_in>()) };
                let ip = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
                let port = u16::from_be(sin.sin_port);
                addrs.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
            } else if family == libc::AF_INET6
                && info.ai_addrlen as usize >= std::mem::size_of::<libc::sockaddr_in6>()
            {
                // SAFETY: `ai_family == AF_INET6` guarantees `sockaddr_in6`.
                let sin6 = unsafe { &*(info.ai_addr.cast::<libc::sockaddr_in6>()) };
                let ip = Ipv6Addr::from(sin6.sin6_addr.s6_addr);
                let port = u16::from_be(sin6.sin6_port);
                addrs.push(SocketAddr::V6(SocketAddrV6::new(
                    ip,
                    port,
                    sin6.sin6_flowinfo,
                    sin6.sin6_scope_id,
                )));
            }
        }
        cur = info.ai_next;
    }
    if addrs.is_empty() {
        return Err(Error::Config(format!(
            "no IPv4/IPv6 addresses resolved for '{spec}'"
        )));
    }
    Ok(addrs)
}

/// Bind a live TCP socket descriptor to a specific network interface name (`SO_BINDTODEVICE`
/// on Linux, `IP_BOUND_IF`/`IPV6_BOUND_IF` on macOS).
pub fn bind_socket_to_iface(fd: RawFd, iface: &str, is_ipv6: bool) -> io::Result<()> {
    if iface.is_empty()
        || iface.len() > 15
        || !iface.is_ascii()
        || iface.bytes().any(|b| b == 0 || b == b'/' || b == b'\\')
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid network interface name",
        ));
    }
    let cif = CString::new(iface)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "interface contains NUL"))?;
    #[cfg(target_os = "linux")]
    {
        let _ = is_ipv6;
        // SAFETY: `fd` is a live socket descriptor and `cif` is a NUL-terminated ASCII interface name.
        if unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_BINDTODEVICE,
                cif.as_ptr().cast(),
                cif.as_bytes_with_nul().len() as libc::socklen_t,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        // SAFETY: `cif` is a NUL-terminated C string.
        let idx = unsafe { libc::if_nametoindex(cif.as_ptr()) };
        if idx == 0 {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown network interface '{iface}'"),
            ));
        }
        const IP_BOUND_IF: libc::c_int = 25;
        const IPV6_BOUND_IF: libc::c_int = 125;
        let (level, opt) = if is_ipv6 {
            (libc::IPPROTO_IPV6, IPV6_BOUND_IF)
        } else {
            (libc::IPPROTO_IP, IP_BOUND_IF)
        };
        // SAFETY: `fd` is a live socket descriptor and `idx` is an initialized interface index.
        if unsafe {
            libc::setsockopt(
                fd,
                level,
                opt,
                (&idx as *const libc::c_uint).cast(),
                std::mem::size_of_val(&idx) as libc::socklen_t,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (fd, is_ipv6, cif);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "interface binding unsupported on this OS",
        ))
    }
}

/// Convert `SocketAddr` into initialized raw `sockaddr` storage and invoke `f`.
fn with_raw_sockaddr<R>(
    addr: SocketAddr,
    f: impl FnOnce(*const libc::sockaddr, libc::socklen_t) -> R,
) -> R {
    match addr {
        SocketAddr::V4(v4) => {
            // SAFETY: zero-initialized `sockaddr_in` is valid.
            let mut sin: libc::sockaddr_in = unsafe { std::mem::zeroed() };
            sin.sin_family = libc::AF_INET as libc::sa_family_t;
            sin.sin_port = v4.port().to_be();
            sin.sin_addr = libc::in_addr {
                s_addr: u32::from_ne_bytes(v4.ip().octets()),
            };
            f(
                (&sin as *const libc::sockaddr_in).cast(),
                std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
            )
        }
        SocketAddr::V6(v6) => {
            // SAFETY: zero-initialized `sockaddr_in6` is valid.
            let mut sin6: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
            sin6.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            sin6.sin6_port = v6.port().to_be();
            sin6.sin6_flowinfo = v6.flowinfo();
            sin6.sin6_addr = libc::in6_addr {
                s6_addr: v6.ip().octets(),
            };
            sin6.sin6_scope_id = v6.scope_id();
            f(
                (&sin6 as *const libc::sockaddr_in6).cast(),
                std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
            )
        }
    }
}

pub(super) fn bind_raw_socket(fd: RawFd, addr: SocketAddr) -> io::Result<()> {
    // SAFETY: `fd` is a live socket and `sa`/`len` describe an initialized sockaddr matching `addr`.
    let rc = with_raw_sockaddr(addr, |sa, len| unsafe { libc::bind(fd, sa, len) });
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(super) fn bind_reuse_listener_on_iface(
    addr: SocketAddr,
    iface: Option<&str>,
) -> io::Result<TcpListener> {
    let domain = if addr.is_ipv4() {
        libc::AF_INET
    } else {
        libc::AF_INET6
    };
    // SAFETY: valid domain/SOCK_STREAM arguments; FD is wrapped immediately.
    let raw = unsafe { libc::socket(domain, libc::SOCK_STREAM, 0) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a newly created owned socket FD.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    // SAFETY: `fd` is live; set `FD_CLOEXEC`.
    let _ = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
    if let Some(ifname) = iface {
        bind_socket_to_iface(fd.as_raw_fd(), ifname, addr.is_ipv6())?;
    }
    let one: libc::c_int = 1;
    // SAFETY: `fd` is live and `one` is an initialized `c_int`.
    let _ = unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of_val(&one) as libc::socklen_t,
        )
    };
    bind_raw_socket(fd.as_raw_fd(), addr)?;
    // SAFETY: `fd` is a bound TCP socket.
    if unsafe { libc::listen(fd.as_raw_fd(), 16) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(TcpListener::from(fd))
}

pub(super) fn connect_with_optional_bind_on_iface(
    remote: SocketAddr,
    local_addr: Option<SocketAddr>,
    iface: Option<&str>,
    step_timeout: Duration,
) -> io::Result<TcpStream> {
    let bind_ip = local_addr.filter(|laddr| {
        (laddr.is_ipv4() && remote.is_ipv4()) || (laddr.is_ipv6() && remote.is_ipv6())
    });
    if bind_ip.is_some() || iface.is_some() {
        let domain = if remote.is_ipv4() {
            libc::AF_INET
        } else {
            libc::AF_INET6
        };
        // SAFETY: valid domain/SOCK_STREAM arguments; FD is wrapped immediately.
        let raw = unsafe { libc::socket(domain, libc::SOCK_STREAM, 0) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw` is a newly created owned socket FD.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: `fd` is live; set `FD_CLOEXEC`.
        let _ = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
        if let Some(ifname) = iface {
            bind_socket_to_iface(fd.as_raw_fd(), ifname, remote.is_ipv6())?;
        }
        if let Some(mut laddr) = bind_ip {
            laddr.set_port(0);
            bind_raw_socket(fd.as_raw_fd(), laddr)?;
        }
        let stream = TcpStream::from(fd);
        connect_raw_with_timeout(&stream, remote, step_timeout)?;
        return Ok(stream);
    }
    TcpStream::connect_timeout(&remote, step_timeout)
}

fn connect_raw_with_timeout(
    stream: &TcpStream,
    remote: SocketAddr,
    timeout: Duration,
) -> io::Result<()> {
    stream.set_nonblocking(true)?;
    // SAFETY: `stream` is live and `sa`/`len` describe an initialized sockaddr matching `remote`.
    let rc = with_raw_sockaddr(remote, |sa, len| unsafe {
        libc::connect(stream.as_raw_fd(), sa, len)
    });
    if rc == 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if !matches!(err.raw_os_error(), Some(libc::EINPROGRESS | libc::EINTR)) {
        return Err(err);
    }
    let deadline = Instant::now() + timeout;
    let mut pfd = [libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    }];
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "connect timed out"));
        }
        let ready = crate::os::wait_fds(&mut pfd, rem)?;
        if ready > 0 {
            break;
        }
    }
    let mut so_err: libc::c_int = 0;
    let mut len = std::mem::size_of_val(&so_err) as libc::socklen_t;
    // SAFETY: `stream` is live and `so_err` is valid writable storage.
    if unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ERROR,
            (&mut so_err as *mut libc::c_int).cast(),
            &mut len,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    if so_err != 0 {
        return Err(io::Error::from_raw_os_error(so_err));
    }
    Ok(())
}

/// Bind a reusable non-blocking TCP listener for `local_bind` (default `0.0.0.0:19400`).
pub fn bind_listener_for_peer(local_bind: Option<&str>) -> Result<TcpListener> {
    bind_listener_for_peer_on_iface(local_bind, None)
}

/// Bind a reusable non-blocking TCP listener, optionally pinned to `iface`.
pub fn bind_listener_for_peer_on_iface(
    local_bind: Option<&str>,
    iface: Option<&str>,
) -> Result<TcpListener> {
    let bind_spec = local_bind.unwrap_or("0.0.0.0:19400");
    let addrs = resolve_socket_addrs(bind_spec, DEFAULT_TCP_PORT)?;
    let listener = bind_reuse_listener_on_iface(addrs[0], iface)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

/// Accept one incoming TCP connection on `listener` and tune it.
pub fn accept_one(listener: &TcpListener, timeout: Duration) -> Result<TcpStream> {
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                configure_tcp_socket(&stream)?;
                return Ok(stream);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(Error::Timeout);
                }
                let mut pfd = [libc::pollfd {
                    fd: listener.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                }];
                let _ = crate::os::wait_fds(&mut pfd, rem.min(Duration::from_millis(25)));
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Connect one tuned non-blocking TCP stream to `peer_addr` (returning the connected `SocketAddr`).
pub fn connect_tcp_with_addr(
    local_bind: Option<&str>,
    peer_addr: &str,
    timeout: Duration,
) -> Result<(TcpStream, SocketAddr, Option<SocketAddr>)> {
    connect_tcp_with_addr_on_iface(local_bind, peer_addr, None, timeout)
}

/// Connect one tuned non-blocking TCP stream, optionally pinned to `iface`.
pub fn connect_tcp_with_addr_on_iface(
    local_bind: Option<&str>,
    peer_addr: &str,
    iface: Option<&str>,
    timeout: Duration,
) -> Result<(TcpStream, SocketAddr, Option<SocketAddr>)> {
    let deadline = Instant::now() + timeout;
    let peers = resolve_socket_addrs(peer_addr, DEFAULT_TCP_PORT)?;
    let local_addr = local_bind
        .and_then(|s| resolve_socket_addrs(s, DEFAULT_TCP_PORT).ok())
        .and_then(|v| v.into_iter().next())
        .filter(|addr| !addr.ip().is_unspecified());
    loop {
        for &remote in &peers {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(Error::Timeout);
            }
            match connect_with_optional_bind_on_iface(
                remote,
                local_addr,
                iface,
                rem.min(Duration::from_millis(250)),
            ) {
                Ok(stream) => {
                    configure_tcp_socket(&stream)?;
                    return Ok((stream, remote, local_addr));
                }
                Err(_) => {
                    if Instant::now() >= deadline {
                        return Err(Error::Timeout);
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Establish a tuned non-blocking TCP connection between two fabric peers.
///
/// The initiator (`is_listener == false`) connects to `peer_addr` (optionally binding a
/// local interface IP parsed from `local_bind`), while the acceptor (`is_listener == true`)
/// binds `local_bind` (or `0.0.0.0:DEFAULT_TCP_PORT`) and accepts one connection.
pub fn connect_tcp_peer(
    local_bind: Option<&str>,
    peer_addr: Option<&str>,
    is_listener: bool,
    timeout: Duration,
) -> Result<TcpStream> {
    connect_tcp_peer_on_iface(local_bind, peer_addr, None, is_listener, timeout)
}

/// Like [`connect_tcp_peer`], optionally binding the socket to `iface`.
pub fn connect_tcp_peer_on_iface(
    local_bind: Option<&str>,
    peer_addr: Option<&str>,
    iface: Option<&str>,
    is_listener: bool,
    timeout: Duration,
) -> Result<TcpStream> {
    if is_listener {
        let listener = bind_listener_for_peer_on_iface(local_bind, iface)?;
        accept_one(&listener, timeout)
    } else {
        let peer = peer_addr
            .ok_or_else(|| Error::Config("USB4-IP connector requires a peer address".into()))?;
        let (stream, _, _) = connect_tcp_with_addr_on_iface(local_bind, peer, iface, timeout)?;
        Ok(stream)
    }
}
