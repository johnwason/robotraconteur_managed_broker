//! In-process scheme providers: schemes whose targets are not (only) members of this broker,
//! for example `rr+mesh` in racmeshd.

use crate::policy::{Attestation, MemberInfo};
use crate::Broker;
use async_trait::async_trait;
use robotraconteur::transport::ParsedConnectionUrl;
use robotraconteur::{NodeID, RRResult};
use tokio::net::UnixStream;

/// Where a provider routes a member's connection request.
pub enum Resolution {
    /// Route to this member (by broker member id) using the normal `direct`/`broker` modes.
    Member(u64),
    /// The provider takes the data stream itself (proxied mode). The broker gives the requester a
    /// `broker` mode ticket and, once the requester has dialed and sent it, passes the stream to
    /// `sink`. The stream then carries ordinary Robot Raconteur framing, starting with the
    /// requester's `CreateConnection`.
    Takeover {
        /// What the broker tells the requester about the target.
        peer: Attestation,
        sink: tokio::sync::oneshot::Sender<TakeoverStream>,
    },
}

/// A data stream handed to a provider.
pub struct TakeoverStream {
    pub stream: UnixStream,
    pub connection_id: u32,
}

/// One row of a `QueryNodes` answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryEntry {
    pub nodeid: NodeID,
    pub nodename: String,
    /// Node address, e.g. `rr+mesh://site/?nodeid=<uuid>`.
    pub url: String,
    pub service_nonce: String,
}

#[async_trait]
pub trait SchemeProvider: Send + Sync + 'static {
    /// Schemes handled by this provider.
    fn schemes(&self) -> Vec<String>;

    /// Resolve a URL requested by a member. Return `Err(RRError::node_not_found(..))` if there is
    /// no such node.
    async fn resolve(&self, broker: &Broker, requester: &MemberInfo, url: &ParsedConnectionUrl) -> RRResult<Resolution>;

    /// Directory entries for `QueryNodes` on `scheme`.
    async fn query_nodes(&self, _broker: &Broker, _requester: &MemberInfo, _scheme: &str) -> Vec<DirectoryEntry> {
        Vec::new()
    }
}
