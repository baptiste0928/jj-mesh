//! Iroh endpoint construction.

use anyhow::Result;
use iroh::{
    Endpoint, RelayProtocolVersion,
    endpoint::{QuicTransportConfig, presets},
    tls::CaTlsConfig,
};

use super::sync::MAX_UNI_STREAMS;
use crate::config::MachineKey;

/// Bytes a peer may send on one stream ahead of our reads: 16 MiB, about
/// 160 MB/s at 100 ms of latency.
const STREAM_WINDOW: u32 = 16 << 20;

/// Bytes a peer may send across all streams of a connection ahead of our
/// reads, and that we send ahead of acknowledgments: one fetch at full
/// speed, with room left for the other streams while it stalls on pack
/// ingest, bounding what any endpoint that completes a handshake can make
/// us buffer.
const CONNECTION_WINDOW: u32 = STREAM_WINDOW + (4 << 20);

/// How the iroh endpoint reaches the network.
#[derive(Debug, Clone, Default)]
pub enum EndpointOptions {
    /// The n0 defaults: public relays with pkarr/DNS discovery, verifying
    /// their TLS certificates against the system CA store. Relays must speak
    /// protocol v3, whose handshake can't be replayed to another relay.
    #[default]
    Production,
    /// Hermetic mode for tests: no relays, no external discovery. The bound
    /// endpoint registers its own address in `lookup` and resolves peers
    /// through it, so endpoints sharing one lookup can dial each other by
    /// id without leaving localhost.
    #[cfg(feature = "test-util")]
    LocalTest {
        lookup: iroh::address_lookup::MemoryLookup,
    },
}

impl EndpointOptions {
    /// Whether endpoints bound with these options use iroh relays.
    pub fn uses_relays(&self) -> bool {
        match self {
            EndpointOptions::Production => true,
            #[cfg(feature = "test-util")]
            EndpointOptions::LocalTest { .. } => false,
        }
    }
}

/// Binds the iroh endpoint with this machine's identity key. `alpns` lists
/// the protocols accepted for incoming connections (empty for dial-only
/// use).
pub async fn bind_endpoint(
    key: &MachineKey,
    alpns: Vec<Vec<u8>>,
    options: &EndpointOptions,
) -> Result<Endpoint> {
    match options {
        EndpointOptions::Production => {
            let endpoint = Endpoint::builder(presets::N0)
                .ca_tls_config(CaTlsConfig::system())
                .min_relay_protocol_version(RelayProtocolVersion::V3)
                .secret_key(key.secret().clone())
                .alpns(alpns)
                .transport_config(transport())
                .bind()
                .await?;
            Ok(endpoint)
        }
        #[cfg(feature = "test-util")]
        EndpointOptions::LocalTest { lookup } => {
            let endpoint = Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .portmapper_config(iroh::endpoint::PortmapperConfig::Disabled)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .secret_key(key.secret().clone())
                .alpns(alpns)
                .transport_config(transport())
                .bind()
                .await?;
            endpoint
                .address_lookup()
                .expect("endpoint was just bound")
                .add(lookup.clone());
            lookup.add_endpoint_info(endpoint.addr());
            Ok(endpoint)
        }
    }
}

/// The QUIC transport: iroh's defaults, with the peer's uni streams capped
/// so stream credit, not dropped messages, holds back a bursting sender,
/// and windows letting one fetch fill a long link (the defaults cap it
/// near 1 MiB per round trip).
fn transport() -> QuicTransportConfig {
    QuicTransportConfig::builder()
        .max_concurrent_uni_streams(MAX_UNI_STREAMS.into())
        .stream_receive_window(STREAM_WINDOW.into())
        .receive_window(CONNECTION_WINDOW.into())
        .send_window(CONNECTION_WINDOW.into())
        .build()
}
