use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use hob_protocol::{HearthKind, NetworkMode};
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream, UnixListener},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

/// Maximum incoming HTTP `CONNECT` request header block size (8 KiB) to defeat memory DoS.
pub const MAX_CONNECT_HEADER_BYTES: usize = 8 * 1024;

/// Guest localhost HTTP forwarder port bridged to `--proxy-bridge` inside `hob-hearth`.
pub const GUEST_LOCAL_PROXY_PORT: u16 = 8118;
pub const GUEST_LOCAL_PROXY_URL: &str = "http://127.0.0.1:8118";

/// Default `AF_VSOCK` ports for MicroVM RPC and allowlist proxy.
pub const DEFAULT_VSOCK_RPC_PORT: u32 = 5050;
pub const DEFAULT_VSOCK_PROXY_PORT: u32 = 5051;

/// Default guest TCP ports inside `HearthKind::Microvm` (`libkrun` TSI / `passt`).
pub const MICROVM_GUEST_RPC_PORT: u16 = 15050;
pub const MICROVM_GUEST_PROXY_PORT: u16 = 15051;

/// Non-global IPv4 destination CIDRs dropped in `NetworkMode::PublicOnly` host-netns firewall rules.
pub const NON_GLOBAL_IPV4_CIDRS: &[&str] = &[
    "0.0.0.0/8",
    "10.0.0.0/8",
    "100.64.0.0/10",
    "127.0.0.0/8",
    "169.254.0.0/16",
    "172.16.0.0/12",
    "192.0.0.0/24",
    "192.0.2.0/24",
    "192.88.99.0/24",
    "192.168.0.0/16",
    "198.18.0.0/15",
    "198.51.100.0/24",
    "203.0.113.0/24",
    "224.0.0.0/4",
    "240.0.0.0/4",
];

/// Non-global IPv6 destination CIDRs dropped in `NetworkMode::PublicOnly` host-netns firewall rules.
pub const NON_GLOBAL_IPV6_CIDRS: &[&str] = &[
    "::/128",
    "::1/128",
    "::ffff:0:0/96",
    "64:ff9b::/96",
    "64:ff9b:1::/48",
    "100::/64",
    "2001:2::/48",
    "2001:10::/28",
    "2001:20::/28",
    "2001:db8::/32",
    "3fff::/20",
    "fc00::/7",
    "fe80::/10",
    "fec0::/10",
    "ff00::/8",
];

#[async_trait]
pub trait DnsResolver: Send + Sync {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>>;
}

#[derive(Debug, Clone, Default)]
pub struct SystemDnsResolver;

#[async_trait]
impl DnsResolver for SystemDnsResolver {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>> {
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .with_context(|| format!("DNS lookup failed for {host}:{port}"))?
            .collect();
        Ok(addrs)
    }
}

#[async_trait]
pub trait UpstreamDialer: Send + Sync {
    async fn connect(&self, validated_addr: SocketAddr, timeout: Duration)
    -> Result<TcpStream>;
}

#[derive(Debug, Clone, Default)]
pub struct DirectTcpDialer;

#[async_trait]
impl UpstreamDialer for DirectTcpDialer {
    async fn connect(
        &self,
        validated_addr: SocketAddr,
        timeout: Duration,
    ) -> Result<TcpStream> {
        let stream = tokio::time::timeout(timeout, TcpStream::connect(validated_addr))
            .await
            .map_err(|_| anyhow::anyhow!("timed out connecting to {validated_addr}"))?
            .with_context(|| format!("failed connecting to {validated_addr}"))?;
        let _ = stream.set_nodelay(true);
        Ok(stream)
    }
}

/// Returns `true` strictly for globally routable public unicast IPv4/IPv6 addresses.
/// Rejects loopback, RFC1918 private, CGNAT, link-local, unspecified, broadcast, multicast,
/// documentation, benchmarking, reserved, ULA, NAT64, and non-global IPv4-mapped/6to4 IPv6 addresses.
pub fn is_globally_routable_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_globally_routable_ipv4(v4),
        IpAddr::V6(v6) => is_globally_routable_ipv6(v6),
    }
}

pub fn is_globally_routable_ipv4(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    let [a, b, c, _d] = octets;

    // 0.0.0.0/8 — Unspecified / "this host on this network"
    if a == 0 {
        return false;
    }
    // 10.0.0.0/8 — RFC1918 Private
    if a == 10 {
        return false;
    }
    // 100.64.0.0/10 — RFC6598 Shared Address Space (CGNAT)
    if a == 100 && (64..=127).contains(&b) {
        return false;
    }
    // 127.0.0.0/8 — Loopback
    if a == 127 {
        return false;
    }
    // 169.254.0.0/16 — Link-local / cloud metadata (169.254.169.254)
    if a == 169 && b == 254 {
        return false;
    }
    // 172.16.0.0/12 — RFC1918 Private
    if a == 172 && (16..=31).contains(&b) {
        return false;
    }
    // 192.0.0.0/24 — IETF Protocol Assignments
    if a == 192 && b == 0 && c == 0 {
        return false;
    }
    // 192.0.2.0/24 — Documentation (TEST-NET-1)
    if a == 192 && b == 0 && c == 2 {
        return false;
    }
    // 192.88.99.0/24 — Deprecated 6to4 Relay Anycast
    if a == 192 && b == 88 && c == 99 {
        return false;
    }
    // 192.168.0.0/16 — RFC1918 Private
    if a == 192 && b == 168 {
        return false;
    }
    // 198.18.0.0/15 — Benchmarking (RFC2544)
    if a == 198 && (b == 18 || b == 19) {
        return false;
    }
    // 198.51.100.0/24 — Documentation (TEST-NET-2)
    if a == 198 && b == 51 && c == 100 {
        return false;
    }
    // 203.0.113.0/24 — Documentation (TEST-NET-3)
    if a == 203 && b == 0 && c == 113 {
        return false;
    }
    // 224.0.0.0/4 — Multicast (224..=239), 240.0.0.0/4 — Reserved & Broadcast (255.255.255.255)
    if a >= 224 {
        return false;
    }

    true
}

pub fn is_globally_routable_ipv6(v6: Ipv6Addr) -> bool {
    if v6.is_loopback() || v6.is_unspecified() || v6.is_multicast() {
        return false;
    }

    // Unwrap IPv4-mapped IPv6 (`::ffff:a.b.c.d`) and run full IPv4 global routability validation.
    if let Some(mapped_v4) = v6.to_ipv4_mapped() {
        return is_globally_routable_ipv4(mapped_v4);
    }

    let seg = v6.segments();

    // `::/96` — Deprecated IPv4-compatible IPv6
    if seg[0..6] == [0, 0, 0, 0, 0, 0] {
        return false;
    }
    // `::ffff:0:0:0/96` — IPv4-translated IPv6 (RFC 2765)
    if seg[0..6] == [0, 0, 0, 0, 0xffff, 0] {
        return false;
    }
    // `64:ff9b::/96` & `64:ff9b:1::/48` — NAT64 translation prefixes
    if seg[0] == 0x0064 && seg[1] == 0xff9b {
        return false;
    }
    // `100::/64` — Discard-only prefix (RFC 6666)
    if seg[0] == 0x0100 && seg[1] == 0 && seg[2] == 0 && seg[3] == 0 {
        return false;
    }
    // `2001::/32` (Teredo), `2001:2::/48` (Benchmarking), `2001:10::/28` & `2001:20::/28` (ORCHID), `2001:db8::/32` (Documentation)
    if seg[0] == 0x2001 {
        if seg[1] == 0x0000 {
            return false;
        }
        if seg[1] == 0x0002 && seg[2] == 0 {
            return false;
        }
        if (seg[1] & 0xfff0) == 0x0010 || (seg[1] & 0xfff0) == 0x0020 {
            return false;
        }
        if seg[1] == 0x0db8 {
            return false;
        }
    }
    // `2002::/16` — 6to4 embeds an IPv4 address in segments 1..=2
    if seg[0] == 0x2002 {
        let embedded = Ipv4Addr::from(((seg[1] as u32) << 16) | (seg[2] as u32));
        return is_globally_routable_ipv4(embedded);
    }
    // `3fff::/20` — Documentation (RFC 9637)
    if (seg[0] & 0xfff0) == 0x3ff0 {
        return false;
    }
    // `fc00::/7` — Unique Local Addresses (ULA: fc00::/8 and fd00::/8)
    if (seg[0] & 0xfe00) == 0xfc00 {
        return false;
    }
    // `fe80::/10` — Link-Local Unicast
    if (seg[0] & 0xffc0) == 0xfe80 {
        return false;
    }
    // `fec0::/10` — Deprecated Site-Local
    if (seg[0] & 0xffc0) == 0xfec0 {
        return false;
    }

    true
}

/// Returns `true` if `host` is a raw IPv4/IPv6 literal (including bracketed IPv6 or numeric/hex IPv4).
pub fn is_ip_literal(host: &str) -> bool {
    let trimmed = host.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with('[') || trimmed.ends_with(']') || trimmed.contains(':') {
        return true;
    }
    let unbracketed = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if unbracketed.parse::<IpAddr>().is_ok() {
        return true;
    }
    // Also reject non-standard numeric/hex IPv4 representations (e.g. `2130706433` or `0x7f.0.0.1`):
    // any valid DNS hostname must have an alphabetic character in its final label (TLD).
    let normalized = unbracketed.trim_end_matches('.');
    if let Some(tld) = normalized.rsplit('.').next()
        && !tld.is_empty()
        && !tld.chars().any(|c| c.is_ascii_alphabetic())
    {
        return true;
    }
    false
}

/// Matches `host` against `allowed_domains` using case-insensitive exact match or `.domain` suffix match.
pub fn is_domain_allowed(host: &str, allowed_domains: &[String]) -> bool {
    let trimmed = host.trim();
    if trimmed.is_empty() || is_ip_literal(trimmed) {
        return false;
    }
    let normalized = trimmed.trim_end_matches('.').to_ascii_lowercase();
    if normalized.is_empty()
        || normalized.starts_with('.')
        || normalized.contains("..")
        || normalized
            .bytes()
            .any(|b| !(b.is_ascii_alphanumeric() || b == b'-' || b == b'.'))
    {
        return false;
    }

    for raw_allowed in allowed_domains {
        let allowed = raw_allowed
            .trim()
            .trim_start_matches('.')
            .trim_end_matches('.')
            .to_ascii_lowercase();
        if allowed.is_empty() {
            continue;
        }
        if normalized == allowed {
            return true;
        }
        if let Some(prefix) = normalized.strip_suffix(&allowed)
            && prefix.ends_with('.')
        {
            return true;
        }
    }
    false
}

/// Host-enforced HTTP `CONNECT` proxy for `NetworkMode::Allowlist` with DNS-rebinding protection.
pub struct ConnectAllowlistProxy {
    allowed_domains: Vec<String>,
    resolver: Arc<dyn DnsResolver>,
    dialer: Arc<dyn UpstreamDialer>,
    header_timeout: Duration,
    connect_timeout: Duration,
}

impl ConnectAllowlistProxy {
    pub fn new(allowed_domains: Vec<String>) -> Self {
        Self {
            allowed_domains,
            resolver: Arc::new(SystemDnsResolver),
            dialer: Arc::new(DirectTcpDialer),
            header_timeout: Duration::from_secs(15),
            connect_timeout: Duration::from_secs(15),
        }
    }

    pub fn with_resolver(mut self, resolver: Arc<dyn DnsResolver>) -> Self {
        self.resolver = resolver;
        self
    }

    pub fn with_dialer(mut self, dialer: Arc<dyn UpstreamDialer>) -> Self {
        self.dialer = dialer;
        self
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Binds a `0600` `UnixListener` at `socket_path` and spawns the proxy accept loop.
    pub fn serve_unix(
        self: Arc<Self>,
        socket_path: &Path,
        cancel: CancellationToken,
    ) -> Result<JoinHandle<()>> {
        if let Some(parent) = socket_path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("failed to create proxy socket parent {}", parent.display())
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
        if socket_path.exists() {
            let _ = std::fs::remove_file(socket_path);
        }

        let listener = UnixListener::bind(socket_path)
            .with_context(|| format!("failed to bind allowlist proxy {}", socket_path.display()))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))
                .with_context(|| {
                    format!("failed to chmod 0600 proxy socket {}", socket_path.display())
                })?;
        }

        let cleanup_path = socket_path.to_path_buf();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let proxy = Arc::clone(&self);
                                tokio::spawn(async move {
                                    let _ = proxy.handle_connection(stream).await;
                                });
                            }
                            Err(err) => {
                                tracing::warn!("allowlist unix proxy accept error: {err}");
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                        }
                    }
                }
            }
            let _ = std::fs::remove_file(&cleanup_path);
        });

        Ok(handle)
    }

    /// Binds a `TcpListener` (e.g. `127.0.0.1:0` inside an isolated netns) and spawns the proxy accept loop.
    pub async fn serve_tcp(
        self: Arc<Self>,
        bind_addr: SocketAddr,
        cancel: CancellationToken,
    ) -> Result<(SocketAddr, JoinHandle<()>)> {
        let listener = TcpListener::bind(bind_addr)
            .await
            .with_context(|| format!("failed to bind allowlist TCP proxy on {bind_addr}"))?;
        let local_addr = listener.local_addr()?;

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let _ = stream.set_nodelay(true);
                                let proxy = Arc::clone(&self);
                                tokio::spawn(async move {
                                    let _ = proxy.handle_connection(stream).await;
                                });
                            }
                            Err(err) => {
                                tracing::warn!("allowlist tcp proxy accept error: {err}");
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok((local_addr, handle))
    }

    /// Binds an `AF_VSOCK` listener on Linux (e.g. `VMADDR_CID_ANY`, port `5051`) and spawns the proxy accept loop.
    #[cfg(target_os = "linux")]
    pub fn serve_vsock(
        self: Arc<Self>,
        cid: u32,
        port: u32,
        cancel: CancellationToken,
    ) -> Result<(u32, JoinHandle<()>)> {
        let listener = tokio_vsock::VsockListener::bind(tokio_vsock::VsockAddr::new(cid, port))
            .with_context(|| {
                format!("failed to bind allowlist vsock proxy on cid={cid} port={port}")
            })?;
        let local_port = listener.local_addr().map(|a| a.port()).unwrap_or(port);

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let proxy = Arc::clone(&self);
                                tokio::spawn(async move {
                                    let _ = proxy.handle_connection(stream).await;
                                });
                            }
                            Err(err) => {
                                tracing::warn!("allowlist vsock proxy accept error: {err}");
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok((local_port, handle))
    }

    /// Handles a single incoming client connection on the allowlist proxy.
    pub async fn handle_connection<S>(&self, mut client: S) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let header_read =
            tokio::time::timeout(self.header_timeout, read_connect_header(&mut client)).await;

        let (header_bytes, trailing_bytes) = match header_read {
            Ok(Ok(pair)) => pair,
            Ok(Err(HeaderReadError::TooLarge)) => {
                write_http_error(&mut client, 431, "Request Header Fields Too Large").await;
                bail!("CONNECT header exceeded {MAX_CONNECT_HEADER_BYTES} bytes");
            }
            Ok(Err(HeaderReadError::UnexpectedEof)) => {
                return Ok(());
            }
            Ok(Err(HeaderReadError::Io(err))) => {
                bail!("I/O error reading CONNECT header: {err}");
            }
            Err(_) => {
                write_http_error(&mut client, 408, "Request Timeout").await;
                bail!("timed out reading CONNECT header");
            }
        };

        let header_str = match std::str::from_utf8(&header_bytes) {
            Ok(s) => s,
            Err(_) => {
                write_http_error(&mut client, 400, "Bad Request").await;
                bail!("non-UTF8 CONNECT header");
            }
        };

        let Some(request_line) = header_str.lines().next() else {
            write_http_error(&mut client, 400, "Bad Request").await;
            bail!("empty request line");
        };

        let mut parts = request_line.split_ascii_whitespace();
        let (Some(method), Some(target), Some(_http_version)) =
            (parts.next(), parts.next(), parts.next())
        else {
            write_http_error(&mut client, 400, "Bad Request").await;
            bail!("malformed HTTP request line");
        };
        if parts.next().is_some() {
            write_http_error(&mut client, 400, "Bad Request").await;
            bail!("unexpected extra tokens in HTTP request line");
        }

        if method != "CONNECT" {
            write_http_error(&mut client, 405, "Method Not Allowed").await;
            bail!("rejected non-CONNECT method '{method}'");
        }

        let (raw_host, port) = match parse_connect_authority(target) {
            Ok(hp) => hp,
            Err(AuthorityParseError::IpLiteral) => {
                write_http_error(&mut client, 403, "Forbidden").await;
                bail!("rejected raw IP literal in CONNECT target '{target}'");
            }
            Err(AuthorityParseError::Malformed) => {
                write_http_error(&mut client, 400, "Bad Request").await;
                bail!("malformed CONNECT authority '{target}'");
            }
        };

        if is_ip_literal(raw_host) {
            write_http_error(&mut client, 403, "Forbidden").await;
            bail!("rejected raw IP literal '{raw_host}'");
        }

        if port != 80 && port != 443 {
            write_http_error(&mut client, 403, "Forbidden").await;
            bail!("rejected disallowed CONNECT port {port}");
        }

        if !is_domain_allowed(raw_host, &self.allowed_domains) {
            write_http_error(&mut client, 403, "Forbidden").await;
            bail!("rejected unallowed CONNECT host '{raw_host}'");
        }

        let normalized_host = raw_host.trim().trim_end_matches('.').to_ascii_lowercase();

        // DNS-rebinding defense: resolve on host, fail closed if empty OR if ANY resolved IP
        // falls in a non-global range, then dial the validated SocketAddr directly.
        let resolved_addrs = match self.resolver.resolve(&normalized_host, port).await {
            Ok(addrs) if !addrs.is_empty() => addrs,
            Ok(_) => {
                write_http_error(&mut client, 403, "Forbidden").await;
                bail!("DNS resolution returned zero addresses for '{normalized_host}:{port}'");
            }
            Err(err) => {
                write_http_error(&mut client, 403, "Forbidden").await;
                bail!("DNS resolution failed for '{normalized_host}:{port}': {err}");
            }
        };

        for addr in &resolved_addrs {
            if !is_globally_routable_ip(addr.ip()) {
                write_http_error(&mut client, 403, "Forbidden").await;
                bail!(
                    "DNS-rebinding guard blocked '{normalized_host}:{port}': non-global resolved address {}",
                    addr.ip()
                );
            }
        }

        let mut upstream = None;
        let mut last_err = None;
        for validated_addr in resolved_addrs {
            // Ensure port matches the validated port before direct dial.
            let target_addr = SocketAddr::new(validated_addr.ip(), port);
            match self.dialer.connect(target_addr, self.connect_timeout).await {
                Ok(stream) => {
                    upstream = Some(stream);
                    break;
                }
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }

        let Some(mut upstream_stream) = upstream else {
            write_http_error(&mut client, 502, "Bad Gateway").await;
            bail!(
                "failed dialing validated upstream addresses for '{normalized_host}:{port}': {:?}",
                last_err
            );
        };

        client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .context("failed writing 200 Connection Established")?;
        client.flush().await?;

        if !trailing_bytes.is_empty() {
            upstream_stream
                .write_all(&trailing_bytes)
                .await
                .context("failed forwarding pipelined bytes to upstream")?;
            upstream_stream.flush().await?;
        }

        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream_stream).await;
        Ok(())
    }
}

enum HeaderReadError {
    TooLarge,
    UnexpectedEof,
    Io(std::io::Error),
}

async fn read_connect_header<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> std::result::Result<(Vec<u8>, Vec<u8>), HeaderReadError> {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0_u8; 1024];

    loop {
        if let Some(end_idx) = find_header_terminator(&buf) {
            let trailing = buf[end_idx..].to_vec();
            buf.truncate(end_idx);
            return Ok((buf, trailing));
        }
        if buf.len() >= MAX_CONNECT_HEADER_BYTES {
            return Err(HeaderReadError::TooLarge);
        }

        let max_to_read = (MAX_CONNECT_HEADER_BYTES + 4 - buf.len()).min(chunk.len());
        let n = reader
            .read(&mut chunk[..max_to_read])
            .await
            .map_err(HeaderReadError::Io)?;
        if n == 0 {
            if buf.is_empty() {
                return Err(HeaderReadError::UnexpectedEof);
            }
            return Err(HeaderReadError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed before HTTP header terminator",
            )));
        }
        buf.extend_from_slice(&chunk[..n]);

        if buf.len() > MAX_CONNECT_HEADER_BYTES && find_header_terminator(&buf).is_none() {
            return Err(HeaderReadError::TooLarge);
        }
    }
}

fn find_header_terminator(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|idx| idx + 4)
}

enum AuthorityParseError {
    IpLiteral,
    Malformed,
}

fn parse_connect_authority(target: &str) -> std::result::Result<(&str, u16), AuthorityParseError> {
    if target.starts_with('[') {
        let Some(close_idx) = target.find(']') else {
            return Err(AuthorityParseError::Malformed);
        };
        let rest = &target[close_idx + 1..];
        let Some(port_str) = rest.strip_prefix(':') else {
            return Err(AuthorityParseError::Malformed);
        };
        let _: u16 = port_str.parse().map_err(|_| AuthorityParseError::Malformed)?;
        // Any bracketed authority is an IPv6 literal, which is strictly forbidden.
        return Err(AuthorityParseError::IpLiteral);
    }

    let Some((host, port_str)) = target.rsplit_once(':') else {
        return Err(AuthorityParseError::Malformed);
    };
    if host.is_empty() {
        return Err(AuthorityParseError::Malformed);
    }
    if host.contains(':') {
        // Unbracketed IPv6 literal.
        return Err(AuthorityParseError::IpLiteral);
    }
    let port: u16 = port_str.parse().map_err(|_| AuthorityParseError::Malformed)?;
    Ok((host, port))
}

async fn write_http_error<W: AsyncWrite + Unpin>(writer: &mut W, status: u16, reason: &str) {
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    let _ = writer.write_all(resp.as_bytes()).await;
    let _ = writer.flush().await;
    let _ = writer.shutdown().await;
}

/// Host proxy endpoint specification passed to `build_network_args` in `NetworkMode::Allowlist`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProxyEndpointSpec {
    /// Host `AF_UNIX` socket file bind-mounted at `/run/hob/proxy.sock` (`HearthKind::Podman` only).
    Unix { host_path: PathBuf },
    /// Isolated container netns loopback TCP listener (`libkrun` TSI for `HearthKind::Microvm`).
    Tcp(SocketAddr),
    /// Host `AF_VSOCK` listener port (`5051` default for `HearthKind::Microvm`).
    Vsock { port: u32 },
}

/// Host-enforced container/VM network flags, safe proxy env vars, and `hob-hearth` bridge flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworkPlan {
    pub podman_args: Vec<String>,
    pub guest_env: Vec<(String, String)>,
    pub hearth_args: Vec<String>,
    pub requires_allowlist_proxy: bool,
    pub requires_public_only_firewall: bool,
}

/// Builds host-enforced network CLI flags for all 4 `NetworkMode`s across `Native`, `Podman` (`crun`), and `Microvm` (`krun`).
pub fn build_network_args(
    kind: HearthKind,
    mode: NetworkMode,
    proxy_endpoint: Option<&ProxyEndpointSpec>,
) -> Result<NetworkPlan> {
    if kind == HearthKind::Kvm {
        bail!("HearthKind::Kvm is reserved for v2; use Native, Podman, or Microvm");
    }

    match mode {
        NetworkMode::None => Ok(NetworkPlan {
            podman_args: if kind == HearthKind::Native {
                vec!["--unshare-net".to_string()]
            } else {
                vec!["--network=none".to_string()]
            },
            guest_env: Vec::new(),
            hearth_args: Vec::new(),
            requires_allowlist_proxy: false,
            requires_public_only_firewall: false,
        }),
        NetworkMode::Allowlist => {
            let mut podman_args = if kind == HearthKind::Native {
                vec!["--unshare-net".to_string()]
            } else {
                vec!["--network=none".to_string()]
            };
            let bridge_uri = match (kind, proxy_endpoint) {
                (HearthKind::Podman, Some(ProxyEndpointSpec::Unix { host_path })) => {
                    podman_args.push("--volume".to_string());
                    podman_args.push(format!("{}:/run/hob/proxy.sock:rw", host_path.display()));
                    "unix:///run/hob/proxy.sock".to_string()
                }
                (HearthKind::Podman, None) => {
                    bail!(
                        "HearthKind::Podman in NetworkMode::Allowlist requires a Unix proxy_endpoint"
                    );
                }
                (HearthKind::Podman, Some(ProxyEndpointSpec::Tcp(addr))) => {
                    format!("tcp://{addr}")
                }
                (HearthKind::Podman, Some(ProxyEndpointSpec::Vsock { .. })) => {
                    bail!("HearthKind::Podman cannot use AF_VSOCK proxy_endpoint");
                }
                (HearthKind::Microvm, Some(ProxyEndpointSpec::Unix { .. })) => {
                    bail!(
                        "HearthKind::Microvm cannot share host AF_UNIX proxy sockets across virtio-fs; use Tcp (TSI) or Vsock"
                    );
                }
                (HearthKind::Microvm, Some(ProxyEndpointSpec::Tcp(addr))) => {
                    format!("tcp://{addr}")
                }
                (HearthKind::Microvm, Some(ProxyEndpointSpec::Vsock { port })) => {
                    format!("vsock://{port}")
                }
                (HearthKind::Microvm, None) => {
                    format!("vsock://{DEFAULT_VSOCK_PROXY_PORT}")
                }
                (HearthKind::Native, Some(ProxyEndpointSpec::Unix { host_path })) => {
                    podman_args.push("--bind".to_string());
                    podman_args.push(host_path.display().to_string());
                    podman_args.push("/run/hob/proxy.sock".to_string());
                    "unix:///run/hob/proxy.sock".to_string()
                }
                (HearthKind::Native, Some(ProxyEndpointSpec::Tcp(addr))) => {
                    format!("tcp://{addr}")
                }
                (HearthKind::Native, Some(ProxyEndpointSpec::Vsock { .. })) => {
                    bail!("HearthKind::Native cannot use AF_VSOCK proxy_endpoint");
                }
                (HearthKind::Native, None) => {
                    bail!(
                        "HearthKind::Native in NetworkMode::Allowlist requires a Unix proxy_endpoint"
                    );
                }
                (HearthKind::Kvm, _) => unreachable!(),
            };

            let guest_env = vec![
                ("HTTP_PROXY".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
                ("HTTPS_PROXY".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
                ("http_proxy".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
                ("https_proxy".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
                ("NO_PROXY".to_string(), "127.0.0.1,localhost".to_string()),
                ("no_proxy".to_string(), "127.0.0.1,localhost".to_string()),
            ];

            let hearth_args = vec!["--proxy-bridge".to_string(), bridge_uri];

            Ok(NetworkPlan {
                podman_args,
                guest_env,
                hearth_args,
                requires_allowlist_proxy: true,
                requires_public_only_firewall: false,
            })
        }
        NetworkMode::PublicOnly => {
            let mut podman_args = Vec::new();
            if kind == HearthKind::Microvm {
                podman_args.push("--annotation=krun.use_passt=1".to_string());
            }
            if kind != HearthKind::Native {
                podman_args
                    .push("--network=pasta:--no-map-gw,--dns-forward,169.254.1.1".to_string());
            }

            Ok(NetworkPlan {
                podman_args,
                guest_env: Vec::new(),
                hearth_args: Vec::new(),
                requires_allowlist_proxy: false,
                requires_public_only_firewall: true,
            })
        }
        NetworkMode::Unrestricted => {
            let mut podman_args = Vec::new();
            if kind == HearthKind::Microvm {
                podman_args.push("--annotation=krun.use_passt=1".to_string());
            }
            if kind != HearthKind::Native {
                podman_args.push("--network=pasta".to_string());
            }

            Ok(NetworkPlan {
                podman_args,
                guest_env: Vec::new(),
                hearth_args: Vec::new(),
                requires_allowlist_proxy: false,
                requires_public_only_firewall: false,
            })
        }
    }
}

/// Generates an atomic `nft -f -` ruleset installed inside the container network namespace for
/// `NetworkMode::PublicOnly`, dropping egress to all non-global IPv4/IPv6 CIDRs while keeping
/// loopback (`lo`) and `pasta`'s isolated DNS forwarder (`169.254.1.1:53`) functional.
pub fn build_public_only_nft_ruleset() -> String {
    let v4_set = NON_GLOBAL_IPV4_CIDRS.join(", ");
    let v6_set = NON_GLOBAL_IPV6_CIDRS.join(", ");
    format!(
        "table inet hob_public_only {{\n\
         \tchain output {{\n\
         \t\ttype filter hook output priority 0; policy accept;\n\
         \t\toifname \"lo\" accept\n\
         \t\tct state established,related accept\n\
         \t\tip daddr 169.254.1.1 udp dport 53 accept\n\
         \t\tip daddr 169.254.1.1 tcp dport 53 accept\n\
         \t\tip daddr {{ {v4_set} }} drop\n\
         \t\tip6 daddr {{ {v6_set} }} drop\n\
         \t}}\n\
         }}\n"
    )
}

/// Generates fallback `iptables` / `ip6tables` argv sequences for `NetworkMode::PublicOnly`
/// non-global egress blocking inside a container's network namespace.
pub fn build_public_only_iptables_commands() -> Vec<Vec<String>> {
    let mut cmds = vec![
        vec![
            "iptables".into(),
            "-A".into(),
            "OUTPUT".into(),
            "-o".into(),
            "lo".into(),
            "-j".into(),
            "ACCEPT".into(),
        ],
        vec![
            "iptables".into(),
            "-A".into(),
            "OUTPUT".into(),
            "-d".into(),
            "169.254.1.1/32".into(),
            "-p".into(),
            "udp".into(),
            "--dport".into(),
            "53".into(),
            "-j".into(),
            "ACCEPT".into(),
        ],
        vec![
            "iptables".into(),
            "-A".into(),
            "OUTPUT".into(),
            "-d".into(),
            "169.254.1.1/32".into(),
            "-p".into(),
            "tcp".into(),
            "--dport".into(),
            "53".into(),
            "-j".into(),
            "ACCEPT".into(),
        ],
    ];

    for cidr in NON_GLOBAL_IPV4_CIDRS {
        cmds.push(vec![
            "iptables".into(),
            "-A".into(),
            "OUTPUT".into(),
            "-d".into(),
            (*cidr).into(),
            "-j".into(),
            "DROP".into(),
        ]);
    }

    cmds.push(vec![
        "ip6tables".into(),
        "-A".into(),
        "OUTPUT".into(),
        "-o".into(),
        "lo".into(),
        "-j".into(),
        "ACCEPT".into(),
    ]);

    for cidr in NON_GLOBAL_IPV6_CIDRS {
        cmds.push(vec![
            "ip6tables".into(),
            "-A".into(),
            "OUTPUT".into(),
            "-d".into(),
            (*cidr).into(),
            "-j".into(),
            "DROP".into(),
        ]);
    }

    cmds
}

/// Returns `(nsenter_argv, nft_stdin_script)` to apply `PublicOnly` egress filtering inside a
/// rootless Podman container's user + network namespace by PID.
pub fn build_netns_firewall_invocation(container_pid: u32) -> (Vec<String>, String) {
    let argv = vec![
        "nsenter".to_string(),
        "-U".to_string(),
        "--preserve-credentials".to_string(),
        "-n".to_string(),
        "-t".to_string(),
        container_pid.to_string(),
        "--".to_string(),
        "nft".to_string(),
        "-f".to_string(),
        "-".to_string(),
    ];
    (argv, build_public_only_nft_ruleset())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashMap,
        sync::Mutex,
    };
    use tokio::net::UnixStream;

    struct StaticDnsResolver {
        records: HashMap<String, Vec<SocketAddr>>,
    }

    impl StaticDnsResolver {
        fn new(entries: impl IntoIterator<Item = (&'static str, Vec<&'static str>)>) -> Self {
            let mut records = HashMap::new();
            for (host, ips) in entries {
                let parsed = ips
                    .into_iter()
                    .map(|s| s.parse::<SocketAddr>().unwrap())
                    .collect();
                records.insert(host.to_string(), parsed);
            }
            Self { records }
        }
    }

    #[async_trait]
    impl DnsResolver for StaticDnsResolver {
        async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>> {
            let Some(addrs) = self.records.get(host) else {
                bail!("NXDOMAIN for {host}");
            };
            Ok(addrs
                .iter()
                .map(|a| SocketAddr::new(a.ip(), port))
                .collect())
        }
    }

    struct LoopbackRedirectDialer {
        backend_addr: SocketAddr,
        dialed_targets: Mutex<Vec<SocketAddr>>,
    }

    #[async_trait]
    impl UpstreamDialer for LoopbackRedirectDialer {
        async fn connect(
            &self,
            validated_addr: SocketAddr,
            _timeout: Duration,
        ) -> Result<TcpStream> {
            self.dialed_targets.lock().unwrap().push(validated_addr);
            Ok(TcpStream::connect(self.backend_addr).await?)
        }
    }

    async fn send_raw_proxy_request(sock_path: &Path, req: &[u8]) -> String {
        let mut stream = UnixStream::connect(sock_path).await.unwrap();
        stream.write_all(req).await.unwrap();
        stream.flush().await.unwrap();
        let mut buf = vec![0_u8; 512];
        let n = stream.read(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf[..n]).to_string()
    }

    #[test]
    fn exhaustive_non_global_ip_rejection() {
        let rejected = [
            "0.0.0.0",
            "0.1.2.3",
            "127.0.0.1",
            "127.255.255.254",
            "10.0.0.1",
            "10.255.255.255",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.1.1",
            "192.168.255.254",
            "100.64.0.1",
            "100.127.255.254",
            "169.254.0.1",
            "169.254.169.254",
            "192.0.0.1",
            "192.0.2.1",
            "192.88.99.1",
            "198.18.0.1",
            "198.19.255.254",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "239.255.255.250",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "fc00::1",
            "fd00::1",
            "fd12:3456:789a::1",
            "fe80::1",
            "febf::1",
            "fec0::1",
            "ff02::1",
            "2001:db8::1",
            "2001:2::1",
            "64:ff9b::10.0.0.1",
            "100::1",
            "3fff::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "::ffff:192.168.1.1",
            "::ffff:172.16.0.1",
            "::ffff:100.64.0.1",
            "::ffff:169.254.169.254",
            "2002:7f00:0001::1", // 6to4 embedding 127.0.0.1
            "2002:0a00:0001::1", // 6to4 embedding 10.0.0.1
        ];

        for raw in rejected {
            let ip: IpAddr = raw.parse().unwrap_or_else(|e| panic!("parse {raw}: {e}"));
            assert!(
                !is_globally_routable_ip(ip),
                "expected non-global IP {raw} ({ip}) to be REJECTED"
            );
        }

        let allowed = [
            "1.1.1.1",
            "8.8.8.8",
            "151.101.1.195",
            "172.15.255.254",
            "172.32.0.1",
            "100.63.255.254",
            "100.128.0.1",
            "::ffff:151.101.1.195",
            "2606:4700:4700::1111",
            "2a04:4e42::223",
        ];

        for raw in allowed {
            let ip: IpAddr = raw.parse().unwrap();
            assert!(
                is_globally_routable_ip(ip),
                "expected global IP {raw} ({ip}) to be ALLOWED"
            );
        }
    }

    #[test]
    fn domain_allowlist_matching_and_ip_literal_rejection() {
        let allowed = vec!["crates.io".to_string(), "registry.npmjs.org".to_string()];

        assert!(is_domain_allowed("crates.io", &allowed));
        assert!(is_domain_allowed("CRATES.IO", &allowed));
        assert!(is_domain_allowed("static.crates.io", &allowed));
        assert!(is_domain_allowed("index.crates.io.", &allowed));
        assert!(is_domain_allowed("registry.npmjs.org", &allowed));

        // Boundary / spoofing rejections
        assert!(!is_domain_allowed("evilcrates.io", &allowed));
        assert!(!is_domain_allowed("crates.io.evil.com", &allowed));
        assert!(!is_domain_allowed(".crates.io", &allowed));
        assert!(!is_domain_allowed("sub..crates.io", &allowed));
        assert!(!is_domain_allowed("127.0.0.1", &allowed));
        assert!(!is_domain_allowed("151.101.1.195", &allowed));
        assert!(!is_domain_allowed("[::1]", &allowed));
        assert!(!is_domain_allowed("::1", &allowed));
        assert!(!is_domain_allowed("2130706433", &allowed));
    }

    #[tokio::test]
    async fn proxy_rejects_bad_methods_ports_ip_literals_domains_and_dns_rebinding() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("proxy.sock");

        let resolver = Arc::new(StaticDnsResolver::new([
            // Valid public resolution
            ("static.crates.io", vec!["151.101.1.195:443"]),
            // DNS-rebinding attack: allowed domain returns one public IP + one loopback IP!
            ("crates.io", vec!["151.101.1.195:443", "127.0.0.1:443"]),
            // IPv4-mapped IPv6 private address smuggling
            ("index.crates.io", vec!["[::ffff:10.0.0.1]:443"]),
            // IPv4-mapped IPv6 loopback smuggling
            ("loop.crates.io", vec!["[::ffff:127.0.0.1]:443"]),
            // CGNAT & metadata & ULA & link-local responses
            ("cgnat.crates.io", vec!["100.64.0.1:443"]),
            ("meta.crates.io", vec!["169.254.169.254:80"]),
            ("ula.crates.io", vec!["[fd00::1]:443"]),
            ("ll.crates.io", vec!["[fe80::1]:443"]),
        ]));

        let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend.local_addr().unwrap();
        let dialer = Arc::new(LoopbackRedirectDialer {
            backend_addr,
            dialed_targets: Mutex::new(Vec::new()),
        });

        let proxy = Arc::new(
            ConnectAllowlistProxy::new(vec!["crates.io".to_string()])
                .with_resolver(resolver)
                .with_dialer(Arc::clone(&dialer) as Arc<dyn UpstreamDialer>),
        );
        let cancel = CancellationToken::new();
        let handle = Arc::clone(&proxy).serve_unix(&sock_path, cancel.clone()).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "proxy.sock must enforce 0600 permissions");
        }

        // 1. Non-CONNECT method -> 405
        let r = send_raw_proxy_request(&sock_path, b"GET http://crates.io/ HTTP/1.1\r\n\r\n").await;
        assert!(r.starts_with("HTTP/1.1 405"), "got: {r}");

        // 2. Non-80/443 ports -> 403
        for bad_port in [22, 8080, 8443, 5432] {
            let req = format!("CONNECT static.crates.io:{bad_port} HTTP/1.1\r\n\r\n");
            let r = send_raw_proxy_request(&sock_path, req.as_bytes()).await;
            assert!(r.starts_with("HTTP/1.1 403"), "port {bad_port} got: {r}");
        }

        // 3. Raw IPv4 / IPv6 / IPv4-mapped literals -> 403
        for ip_target in [
            "127.0.0.1:443",
            "192.168.1.1:443",
            "10.0.0.1:443",
            "172.16.0.1:443",
            "100.64.0.1:443",
            "169.254.169.254:80",
            "151.101.1.195:443",
            "[::1]:443",
            "[fd00::1]:443",
            "[fe80::1]:443",
            "[::ffff:127.0.0.1]:443",
            "[::ffff:10.0.0.1]:443",
        ] {
            let req = format!("CONNECT {ip_target} HTTP/1.1\r\n\r\n");
            let r = send_raw_proxy_request(&sock_path, req.as_bytes()).await;
            assert!(r.starts_with("HTTP/1.1 403"), "target {ip_target} got: {r}");
        }

        // 4. Unallowed domain -> 403
        let r = send_raw_proxy_request(
            &sock_path,
            b"CONNECT evilcrates.io:443 HTTP/1.1\r\nHost: evilcrates.io:443\r\n\r\n",
        )
        .await;
        assert!(r.starts_with("HTTP/1.1 403"), "evilcrates.io got: {r}");

        // 5. DNS-rebinding & private DNS resolution on allowed subdomains -> 403 and ZERO upstream dials!
        for rebind_target in [
            "crates.io:443",
            "index.crates.io:443",
            "loop.crates.io:443",
            "cgnat.crates.io:443",
            "meta.crates.io:80",
            "ula.crates.io:443",
            "ll.crates.io:443",
        ] {
            let req = format!("CONNECT {rebind_target} HTTP/1.1\r\n\r\n");
            let r = send_raw_proxy_request(&sock_path, req.as_bytes()).await;
            assert!(r.starts_with("HTTP/1.1 403"), "rebind {rebind_target} got: {r}");
        }

        assert!(
            dialer.dialed_targets.lock().unwrap().is_empty(),
            "dialer must never be invoked when any validation or DNS-rebinding check fails"
        );

        // 6. Oversized > 8 KiB header without terminator -> 431
        let mut huge = b"CONNECT static.crates.io:443 HTTP/1.1\r\nX-Pad: ".to_vec();
        huge.extend(vec![b'a'; MAX_CONNECT_HEADER_BYTES + 128]);
        let r = send_raw_proxy_request(&sock_path, &huge).await;
        assert!(r.starts_with("HTTP/1.1 431"), "oversized header got: {r}");

        cancel.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn proxy_end_to_end_bidirectional_tunnel_dials_validated_socket_addr() {
        // Start a mock upstream target server echoing bytes back in uppercase.
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = upstream_listener.local_addr().unwrap();

        let upstream_task = tokio::spawn(async move {
            let (mut conn, _) = upstream_listener.accept().await.unwrap();
            let mut buf = [0_u8; 64];
            let n = conn.read(&mut buf).await.unwrap();
            let reply = String::from_utf8_lossy(&buf[..n]).to_ascii_uppercase();
            conn.write_all(reply.as_bytes()).await.unwrap();
            conn.shutdown().await.unwrap();
        });

        let resolver = Arc::new(StaticDnsResolver::new([(
            "static.crates.io",
            vec!["151.101.1.195:443"],
        )]));
        let dialer = Arc::new(LoopbackRedirectDialer {
            backend_addr,
            dialed_targets: Mutex::new(Vec::new()),
        });

        let proxy = Arc::new(
            ConnectAllowlistProxy::new(vec!["crates.io".to_string()])
                .with_resolver(resolver)
                .with_dialer(Arc::clone(&dialer) as Arc<dyn UpstreamDialer>),
        );

        let cancel = CancellationToken::new();
        let (proxy_addr, proxy_task) = Arc::clone(&proxy)
            .serve_tcp("127.0.0.1:0".parse().unwrap(), cancel.clone())
            .await
            .unwrap();

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(
                b"CONNECT static.crates.io:443 HTTP/1.1\r\nHost: static.crates.io:443\r\n\r\n",
            )
            .await
            .unwrap();

        let mut resp_buf = [0_u8; 128];
        let n = client.read(&mut resp_buf).await.unwrap();
        let status_hdr = String::from_utf8_lossy(&resp_buf[..n]);
        assert_eq!(status_hdr, "HTTP/1.1 200 Connection Established\r\n\r\n");

        // Verify bidirectional byte pumping across the established CONNECT tunnel.
        client.write_all(b"ping-through-tunnel").await.unwrap();
        client.flush().await.unwrap();

        let mut echoed = Vec::new();
        client.read_to_end(&mut echoed).await.unwrap();
        assert_eq!(echoed, b"PING-THROUGH-TUNNEL");

        // Verify the proxy dialed the exact DNS-validated public SocketAddr directly.
        assert_eq!(
            *dialer.dialed_targets.lock().unwrap(),
            vec!["151.101.1.195:443".parse::<SocketAddr>().unwrap()]
        );

        upstream_task.await.unwrap();
        cancel.cancel();
        proxy_task.await.unwrap();
    }

    #[test]
    fn build_network_args_covers_all_four_modes_across_podman_and_microvm() {
        let proxy_sock = ProxyEndpointSpec::Unix {
            host_path: PathBuf::from("/run/user/1000/hob/agents/a1/proxy.sock"),
        };
        let tsi_proxy = ProxyEndpointSpec::Tcp("127.0.0.1:25051".parse().unwrap());

        // 1. None
        let p_none = build_network_args(HearthKind::Podman, NetworkMode::None, None).unwrap();
        assert_eq!(p_none.podman_args, vec!["--network=none"]);
        assert!(p_none.guest_env.is_empty());
        assert!(p_none.hearth_args.is_empty());
        assert!(!p_none.requires_allowlist_proxy);

        let m_none = build_network_args(HearthKind::Microvm, NetworkMode::None, None).unwrap();
        assert_eq!(m_none.podman_args, vec!["--network=none"]);
        assert!(m_none.hearth_args.is_empty());

        // 2. Allowlist (Podman -> proxy.sock mounted, Microvm -> TSI/vsock, Unix rejected on Microvm)
        let p_allow =
            build_network_args(HearthKind::Podman, NetworkMode::Allowlist, Some(&proxy_sock))
                .unwrap();
        assert!(p_allow.podman_args.contains(&"--network=none".to_string()));
        assert!(p_allow.podman_args.contains(
            &"/run/user/1000/hob/agents/a1/proxy.sock:/run/hob/proxy.sock:rw".to_string()
        ));
        assert_eq!(
            p_allow.hearth_args,
            vec!["--proxy-bridge", "unix:///run/hob/proxy.sock"]
        );
        assert!(
            p_allow
                .guest_env
                .contains(&("HTTP_PROXY".into(), "http://127.0.0.1:8118".into()))
        );
        assert!(
            p_allow
                .guest_env
                .contains(&("HTTPS_PROXY".into(), "http://127.0.0.1:8118".into()))
        );

        assert!(
            build_network_args(
                HearthKind::Microvm,
                NetworkMode::Allowlist,
                Some(&proxy_sock)
            )
            .is_err(),
            "Microvm must reject AF_UNIX proxy sockets over virtio-fs"
        );

        let m_allow =
            build_network_args(HearthKind::Microvm, NetworkMode::Allowlist, Some(&tsi_proxy))
                .unwrap();
        assert_eq!(m_allow.podman_args, vec!["--network=none"]);
        assert_eq!(
            m_allow.hearth_args,
            vec!["--proxy-bridge", "tcp://127.0.0.1:25051"]
        );

        // 3. PublicOnly
        let p_pub = build_network_args(HearthKind::Podman, NetworkMode::PublicOnly, None).unwrap();
        assert_eq!(
            p_pub.podman_args,
            vec!["--network=pasta:--no-map-gw,--dns-forward,169.254.1.1"]
        );
        assert!(p_pub.requires_public_only_firewall);

        let m_pub =
            build_network_args(HearthKind::Microvm, NetworkMode::PublicOnly, None).unwrap();
        assert_eq!(
            m_pub.podman_args,
            vec![
                "--annotation=krun.use_passt=1",
                "--network=pasta:--no-map-gw,--dns-forward,169.254.1.1"
            ]
        );
        assert!(m_pub.requires_public_only_firewall);

        let nft = build_public_only_nft_ruleset();
        assert!(nft.contains("10.0.0.0/8"));
        assert!(nft.contains("100.64.0.0/10"));
        assert!(nft.contains("169.254.0.0/16"));
        assert!(nft.contains("fc00::/7"));

        // 4. Unrestricted
        let p_unr =
            build_network_args(HearthKind::Podman, NetworkMode::Unrestricted, None).unwrap();
        assert_eq!(p_unr.podman_args, vec!["--network=pasta"]);

        let m_unr =
            build_network_args(HearthKind::Microvm, NetworkMode::Unrestricted, None).unwrap();
        assert_eq!(
            m_unr.podman_args,
            vec!["--annotation=krun.use_passt=1", "--network=pasta"]
        );
    }
}
