pub mod bridge;
pub mod callbacks;
pub mod provider;
pub mod registry;
pub mod transport;

pub use bridge::{AcpBridgeContext, HostBridgeServer, UpstreamProxyConfig};
pub use callbacks::AcpCallbackHandler;
pub use provider::{AcpProvider, build_acp_initial_prompt, probe_acp_provider};
pub use registry::{install_acp_agent, list_acp_registry};
