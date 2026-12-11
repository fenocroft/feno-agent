use crate::{HearthError, HearthResult};
use std::{
    fmt,
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

#[cfg(target_os = "linux")]
use tokio_vsock::{VMADDR_CID_ANY, VMADDR_CID_HOST, VsockAddr, VsockListener, VsockStream};

/// Parsed transport endpoint for `--listen` or `--proxy-bridge`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    Unix(PathBuf),
    Tcp(String),
    Vsock { cid: Option<u32>, port: u32 },
}

impl Endpoint {
    pub fn parse(raw: &str) -> HearthResult<Self> {
        let trimmed = raw.trim();
        if let Some(rest) = trimmed.strip_prefix("unix://") {
            if rest.is_empty() {
                return Err(HearthError::InvalidEndpoint(raw.to_string()));
            }
            Ok(Self::Unix(PathBuf::from(rest)))
        } else if let Some(rest) = trimmed.strip_prefix("tcp://") {
            if rest.is_empty() || !rest.contains(':') {
                return Err(HearthError::InvalidEndpoint(raw.to_string()));
            }
            Ok(Self::Tcp(rest.to_string()))
        } else if let Some(rest) = trimmed.strip_prefix("vsock://") {
            if rest.is_empty() {
                return Err(HearthError::InvalidEndpoint(raw.to_string()));
            }
            if let Some((cid_str, port_str)) = rest.split_once(':') {
                let cid = cid_str
                    .parse::<u32>()
                    .map_err(|_| HearthError::InvalidEndpoint(raw.to_string()))?;
                let port = port_str
                    .parse::<u32>()
                    .map_err(|_| HearthError::InvalidEndpoint(raw.to_string()))?;
                Ok(Self::Vsock {
                    cid: Some(cid),
                    port,
                })
            } else {
                let port = rest
                    .parse::<u32>()
                    .map_err(|_| HearthError::InvalidEndpoint(raw.to_string()))?;
                Ok(Self::Vsock { cid: None, port })
            }
        } else {
            Err(HearthError::InvalidEndpoint(raw.to_string()))
        }
    }
}

impl FromStr for Endpoint {
    type Err = HearthError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
            Self::Tcp(addr) => write!(f, "tcp://{addr}"),
            Self::Vsock {
                cid: Some(cid),
                port,
            } => write!(f, "vsock://{cid}:{port}"),
            Self::Vsock { cid: None, port } => write!(f, "vsock://{port}"),
        }
    }
}

pub trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> AsyncStream for T {}

pub type BoxedStream = Box<dyn AsyncStream>;

pub enum BoundListener {
    Unix {
        listener: UnixListener,
        path: PathBuf,
    },
    Tcp {
        listener: TcpListener,
        local_addr: SocketAddr,
    },
    #[cfg(target_os = "linux")]
    Vsock {
        listener: VsockListener,
        port: u32,
    },
}

impl BoundListener {
    pub async fn bind(endpoint: &Endpoint) -> HearthResult<Self> {
        match endpoint {
            Endpoint::Unix(path) => {
                prepare_unix_socket_path(path)?;
                let listener = UnixListener::bind(path)?;
                Ok(Self::Unix {
                    listener,
                    path: path.clone(),
                })
            }
            Endpoint::Tcp(addr) => {
                let listener = TcpListener::bind(addr).await?;
                let local_addr = listener.local_addr()?;
                Ok(Self::Tcp {
                    listener,
                    local_addr,
                })
            }
            Endpoint::Vsock { cid, port } => {
                #[cfg(target_os = "linux")]
                {
                    let bind_cid = cid.unwrap_or(VMADDR_CID_ANY);
                    let listener = VsockListener::bind(VsockAddr::new(bind_cid, *port))?;
                    Ok(Self::Vsock {
                        listener,
                        port: *port,
                    })
                }
                #[cfg(not(target_os = "linux"))]
                {
                    let _ = (cid, port);
                    Err(HearthError::InvalidEndpoint(
                        "vsock endpoints are only supported on Linux".to_string(),
                    ))
                }
            }
        }
    }

    pub fn resolved_endpoint(&self) -> Endpoint {
        match self {
            Self::Unix { path, .. } => Endpoint::Unix(path.clone()),
            Self::Tcp { local_addr, .. } => Endpoint::Tcp(local_addr.to_string()),
            #[cfg(target_os = "linux")]
            Self::Vsock { port, .. } => Endpoint::Vsock {
                cid: None,
                port: *port,
            },
        }
    }

    pub async fn accept(&self) -> std::io::Result<BoxedStream> {
        match self {
            Self::Unix { listener, .. } => {
                let (stream, _) = listener.accept().await?;
                Ok(Box::new(stream))
            }
            Self::Tcp { listener, .. } => {
                let (stream, _) = listener.accept().await?;
                let _ = stream.set_nodelay(true);
                Ok(Box::new(stream))
            }
            #[cfg(target_os = "linux")]
            Self::Vsock { listener, .. } => {
                let (stream, _) = listener.accept().await?;
                Ok(Box::new(stream))
            }
        }
    }
}

fn prepare_unix_socket_path(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    if path.exists() || std::fs::symlink_metadata(path).is_ok() {
        let _ = std::fs::remove_file(path);
    }
    Ok(())
}

/// Connects to an upstream endpoint (used by `--proxy-bridge`).
pub async fn connect_endpoint(endpoint: &Endpoint) -> HearthResult<BoxedStream> {
    match endpoint {
        Endpoint::Unix(path) => {
            let stream = UnixStream::connect(path).await?;
            Ok(Box::new(stream))
        }
        Endpoint::Tcp(addr) => {
            let stream = TcpStream::connect(addr).await?;
            let _ = stream.set_nodelay(true);
            Ok(Box::new(stream))
        }
        Endpoint::Vsock { cid, port } => {
            #[cfg(target_os = "linux")]
            {
                let target_cid = cid.unwrap_or(VMADDR_CID_HOST);
                let stream = VsockStream::connect(VsockAddr::new(target_cid, *port)).await?;
                Ok(Box::new(stream))
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (cid, port);
                Err(HearthError::InvalidEndpoint(
                    "vsock endpoints are only supported on Linux".to_string(),
                ))
            }
        }
    }
}

pub struct ProxyBridgeHandle {
    pub listen_addr: SocketAddr,
    pub task: JoinHandle<()>,
}

/// Binds a local TCP forwarder inside the guest (e.g. `127.0.0.1:8118` for `HTTP_PROXY`/`HTTPS_PROXY`)
/// and bidirectionally forwards raw TCP streams to the host's `--proxy-bridge` endpoint.
pub async fn spawn_proxy_bridge(
    proxy_listen: SocketAddr,
    upstream: Endpoint,
    shutdown: CancellationToken,
) -> HearthResult<ProxyBridgeHandle> {
    let listener = TcpListener::bind(proxy_listen).await?;
    let listen_addr = listener.local_addr()?;
    tracing::info!(
        listen = %listen_addr,
        upstream = %upstream,
        "started guest HTTP proxy bridge"
    );

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    tracing::debug!("shutting down guest HTTP proxy bridge");
                    break;
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((mut inbound, peer)) => {
                            let _ = inbound.set_nodelay(true);
                            let target = upstream.clone();
                            tokio::spawn(async move {
                                match connect_endpoint(&target).await {
                                    Ok(mut outbound) => {
                                        if let Err(err) = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await {
                                            tracing::debug!(%peer, error = %err, "proxy stream closed with error");
                                        }
                                    }
                                    Err(err) => {
                                        tracing::warn!(%peer, upstream = %target, error = %err, "failed to connect proxy bridge upstream");
                                    }
                                }
                            });
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "proxy bridge accept error");
                        }
                    }
                }
            }
        }
    });

    Ok(ProxyBridgeHandle { listen_addr, task })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_supported_endpoints() {
        assert_eq!(
            Endpoint::parse("unix:///run/hob/rpc.sock").unwrap(),
            Endpoint::Unix(PathBuf::from("/run/hob/rpc.sock"))
        );
        assert_eq!(
            Endpoint::parse("tcp://127.0.0.1:5050").unwrap(),
            Endpoint::Tcp("127.0.0.1:5050".to_string())
        );
        assert_eq!(
            Endpoint::parse("vsock://5050").unwrap(),
            Endpoint::Vsock {
                cid: None,
                port: 5050
            }
        );
        assert_eq!(
            Endpoint::parse("vsock://2:5051").unwrap(),
            Endpoint::Vsock {
                cid: Some(2),
                port: 5051
            }
        );
        assert!(Endpoint::parse("http://127.0.0.1:8080").is_err());
        assert!(Endpoint::parse("unix://").is_err());
    }
}
