//! Broker policy: who may join, which connections are allowed, which mode is used and what the
//! broker attests.

use async_trait::async_trait;
use robotraconteur::transport::ParsedConnectionUrl;
use robotraconteur::{NodeID, RRError, RRResult};
use robotraconteur_managed_proto::{constant_time_eq, ManagedConnectRequest};
use std::collections::HashMap;

/// Peer credentials of a member socket (`SO_PEERCRED`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerCred {
    pub uid: u32,
    pub gid: u32,
    pub pid: Option<i32>,
}

/// What the policy sees when a member joins.
#[derive(Clone, Debug)]
pub struct MemberJoinInfo {
    pub request: ManagedConnectRequest,
    /// `None` if credentials are unavailable (e.g. non-Unix).
    pub peer: Option<PeerCred>,
    /// True for members on a socket the broker created and handed to a child it launched.
    pub inherited: bool,
}

/// The policy's answer to a join.
#[derive(Clone, Debug, Default)]
pub struct MemberGrant {
    /// Accepted schemes; must be a subset of the requested ones.
    pub schemes: Vec<String>,
    /// Identity assigned to a member that did not request one.
    pub assign_nodeid: Option<NodeID>,
    pub assign_nodename: Option<String>,
    /// Ask the member not to publish itself through other transports.
    pub exclusive: bool,
    /// Close `direct` streams when the control link drops.
    pub close_direct_on_broker_loss: bool,
    /// Principal the member authenticated as (reported as `peer_username` to its peers).
    pub principal: Option<String>,
    /// Attributes attached to the member and attested to its peers (`attr.<name>`).
    pub attrs: HashMap<String, String>,
    /// Make this member the broker identity member (spec 4.1): it is registered with the
    /// broker's NodeID and serves services on the broker's behalf. At most one member.
    pub broker_identity: bool,
}

/// A joined member, as seen by the policy.
#[derive(Clone, Debug, Default)]
pub struct MemberInfo {
    pub id: u64,
    pub nodeid: NodeID,
    pub nodename: String,
    pub schemes: Vec<String>,
    pub role_client: bool,
    pub role_server: bool,
    pub can_listen: bool,
    pub peer: Option<PeerCred>,
    pub pid: Option<u32>,
    pub inherited: bool,
    pub principal: Option<String>,
    pub attrs: HashMap<String, String>,
    pub service_nonce: String,
    pub exclusive: bool,
    /// The broker identity member (registered with the broker's NodeID).
    pub broker_identity: bool,
}

/// Data stream mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Direct,
    Broker,
}

impl Mode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Mode::Direct => robotraconteur_managed_proto::modes::DIRECT,
            Mode::Broker => robotraconteur_managed_proto::modes::BROKER,
        }
    }
}

/// What the broker tells one side about the other.
#[derive(Clone, Debug, Default)]
pub struct Attestation {
    pub verified: bool,
    pub nodeid: Option<NodeID>,
    pub nodename: Option<String>,
    pub username: Option<String>,
    pub attrs: HashMap<String, String>,
}

impl Attestation {
    /// The default attestation of a member: its registered identity and principal.
    pub fn of_member(m: &MemberInfo, verified: bool) -> Attestation {
        Attestation {
            verified,
            nodeid: Some(m.nodeid),
            nodename: (!m.nodename.is_empty()).then(|| m.nodename.clone()),
            username: m.principal.clone(),
            attrs: m.attrs.clone(),
        }
    }
}

/// Broker policy. Every method has a permissive default except [`BrokerPolicy::authenticate`].
#[async_trait]
pub trait BrokerPolicy: Send + Sync + 'static {
    /// Authenticate a joining member and decide its schemes, identity and flags.
    async fn authenticate(&self, join: &MemberJoinInfo) -> RRResult<MemberGrant>;

    /// May `from` connect to `to` using `url`?
    async fn authorize_connection(
        &self,
        _from: &MemberInfo,
        _to: &MemberInfo,
        _url: &ParsedConnectionUrl,
    ) -> RRResult<()> {
        Ok(())
    }

    /// May `requester` see `target` in `QueryNodes`?
    fn can_discover(&self, _requester: &MemberInfo, _target: &MemberInfo) -> bool {
        true
    }

    /// Mode for a member↔member connection. The broker forces `Broker` when the target cannot
    /// listen or the requester asked for `prefer=broker`, whatever this returns.
    fn choose_mode(&self, _from: &MemberInfo, _to: &MemberInfo) -> Mode {
        Mode::Direct
    }

    /// What the broker attests about `peer` to `to`.
    fn attest(&self, peer: &MemberInfo, _to: &MemberInfo) -> Attestation {
        Attestation::of_member(peer, true)
    }
}

/// The default policy: same user (`SO_PEERCRED`) plus an optional token. Inherited sockets are
/// trusted. Members keep their requested schemes and identity.
#[derive(Clone, Debug)]
pub struct DefaultPolicy {
    pub token: Option<String>,
    pub require_same_uid: bool,
    /// Schemes members may claim; `None` allows any non-reserved scheme.
    pub allowed_schemes: Option<Vec<String>>,
    pub exclusive: bool,
    pub close_direct_on_broker_loss: bool,
    /// Attest member identities as verified.
    pub attest_verified: bool,
    /// Always use `broker` mode (e.g. for metering).
    pub force_broker_mode: bool,
    /// Assign `<prefix><n>` to members that join without a node name.
    pub assign_nodename_prefix: Option<String>,
    /// Counter behind `assign_nodename_prefix` (shared by clones).
    #[doc(hidden)]
    pub assigned: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl Default for DefaultPolicy {
    fn default() -> Self {
        DefaultPolicy {
            token: None,
            require_same_uid: true,
            allowed_schemes: None,
            exclusive: false,
            close_direct_on_broker_loss: false,
            attest_verified: true,
            force_broker_mode: false,
            assign_nodename_prefix: None,
            assigned: Default::default(),
        }
    }
}

fn current_uid() -> u32 {
    // SAFETY: getuid has no failure modes
    unsafe { libc::getuid() }
}

#[async_trait]
impl BrokerPolicy for DefaultPolicy {
    async fn authenticate(&self, join: &MemberJoinInfo) -> RRResult<MemberGrant> {
        if !join.inherited {
            if let Some(t) = &self.token {
                let given = join.request.token.as_deref().unwrap_or("");
                if !constant_time_eq(given.as_bytes(), t.as_bytes()) {
                    return Err(RRError::authentication("Invalid broker token"));
                }
            }
            if self.require_same_uid {
                match join.peer {
                    Some(p) if p.uid == current_uid() => {}
                    _ => return Err(RRError::authentication("Member user not permitted")),
                }
            }
        }
        let schemes: Vec<String> = match &self.allowed_schemes {
            Some(a) => join
                .request
                .schemes
                .iter()
                .filter(|s| a.contains(s))
                .cloned()
                .collect(),
            None => join.request.schemes.clone(),
        };
        if schemes.is_empty() {
            return Err(RRError::permission_denied("No requested scheme is permitted"));
        }
        let assign_nodename = match &self.assign_nodename_prefix {
            Some(p) if join.request.nodename.is_none() && join.request.sender_node_name.is_empty() => {
                let n = self.assigned.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                Some(format!("{p}{n}"))
            }
            _ => None,
        };
        Ok(MemberGrant {
            schemes,
            assign_nodeid: None,
            assign_nodename,
            exclusive: self.exclusive,
            close_direct_on_broker_loss: self.close_direct_on_broker_loss,
            principal: join.peer.map(|p| format!("uid:{}", p.uid)),
            attrs: HashMap::new(),
            broker_identity: false,
        })
    }

    fn choose_mode(&self, _from: &MemberInfo, _to: &MemberInfo) -> Mode {
        if self.force_broker_mode {
            Mode::Broker
        } else {
            Mode::Direct
        }
    }

    fn attest(&self, peer: &MemberInfo, _to: &MemberInfo) -> Attestation {
        Attestation::of_member(peer, self.attest_verified)
    }
}
