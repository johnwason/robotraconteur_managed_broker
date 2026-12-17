//! ManagedTransport **member** for the Rust Robot Raconteur node (spec: `managed_transport.md`).
//!
//! This crate uses only the public API of the `robotraconteur` crate. It is meant to move into
//! that crate as `transport/managed.rs` behind a `managed` feature; until then it lives here.
//!
//! ```no_run
//! # async fn f(node: robotraconteur::RobotRaconteurNode) -> robotraconteur::RRResult<()> {
//! use robotraconteur_managed::{ManagedTransport, ManagedTransportOptions};
//! let t = ManagedTransport::new(&node, "/run/user/1000/app/broker.sock", &["rr+workers"], ManagedTransportOptions::default())?;
//! node.register_transport(t.clone());
//! t.start().await?;
//! let c = node.connect_service("rr+workers:///?nodename=worker1&service=svc").await?;
//! # Ok(()) }
//! ```
//!
//! Differences from the C++ reference member:
//! * A Rust node always has a NodeID, so only a node name can be assigned by the broker.
//! * Attested peer identity is exposed through [`ManagedTransport::connection_info`] and
//!   [`ManagedTransport::peer_info`]. Outbound connections also report it through
//!   `TransportConnection::secure_peer_identity`; inbound connections cannot until the transport
//!   moves into the `robotraconteur` crate.

#![allow(clippy::result_large_err)]

mod peer_check;

use async_trait::async_trait;
use robotraconteur::discovery::{NodeDiscoveryInfo, NodeDiscoveryInfoUrl};
use robotraconteur::message::{MessageElement, MessageEntry};
use robotraconteur::node::WeakNode;
use robotraconteur::transport::stream::{StreamConnection, StreamConnectionConfig};
use robotraconteur::transport::{ParsedConnectionUrl, Transport, TransportConnection};
use robotraconteur::{NodeID, RRError, RRResult, RobotRaconteurNode};
use robotraconteur_managed_proto::*;
use std::collections::{HashMap, VecDeque};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime};
use tokio::net::{UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

pub use robotraconteur_managed_proto as proto;

/// Member options. [`ManagedTransportOptions::from_map`] accepts the string options of the C++
/// member (`token`, `role`, `nodename`, `can_listen`, `reconnect_period`, `start_timeout`,
/// `connect_in_background`).
#[derive(Clone, Debug)]
pub struct ManagedTransportOptions {
    pub token: Option<String>,
    pub role_client: bool,
    pub role_server: bool,
    /// Requested node name, used if the node has none.
    pub nodename: Option<String>,
    /// `false` forces `relay` mode for incoming streams.
    pub can_listen: bool,
    /// Reconnect a lost control link after this period (`None` disables).
    pub reconnect_period: Option<Duration>,
    pub start_timeout: Duration,
    /// [`ManagedTransport::start`] does not wait for the broker: the transport keeps trying every
    /// `reconnect_period` until a broker answers, for a broker that is started later. Needs a
    /// `reconnect_period` and a broker socket path. `start` applies `nodename` to the node if it
    /// has none.
    pub connect_in_background: bool,
    /// Stream settings of data connections.
    pub stream_config: StreamConnectionConfig,
}

impl Default for ManagedTransportOptions {
    fn default() -> Self {
        ManagedTransportOptions {
            token: None,
            role_client: true,
            role_server: true,
            nodename: None,
            can_listen: true,
            reconnect_period: Some(Duration::from_secs(5)),
            start_timeout: Duration::from_secs(10),
            connect_in_background: false,
            stream_config: StreamConnectionConfig {
                heartbeat_period: Duration::from_secs(30),
                receive_timeout: Duration::from_secs(600),
                ..Default::default()
            },
        }
    }
}

impl ManagedTransportOptions {
    pub fn from_map(m: &HashMap<String, String>) -> RRResult<Self> {
        let mut o = Self::default();
        let ms = |k: &str, v: &str| -> RRResult<u64> {
            v.parse()
                .map_err(|_| RRError::invalid_argument(format!("Invalid ManagedTransport option {k}={v}")))
        };
        for (k, v) in m {
            match k.as_str() {
                "token" => o.token = Some(v.clone()),
                "role" => {
                    o.role_client = v.split(',').any(|r| r.trim() == "client");
                    o.role_server = v.split(',').any(|r| r.trim() == "server");
                    if !o.role_client && !o.role_server {
                        return Err(RRError::invalid_argument(format!("Invalid ManagedTransport role \"{v}\"")));
                    }
                }
                "nodename" => o.nodename = Some(v.clone()),
                "nodeid" => {
                    return Err(RRError::invalid_argument(
                        "ManagedTransport option nodeid is not supported; set the node's NodeID instead",
                    ))
                }
                "can_listen" => o.can_listen = matches!(v.as_str(), "true" | "1" | "yes"),
                "reconnect_period" => {
                    let n = ms(k, v)?;
                    o.reconnect_period = (n > 0).then(|| Duration::from_millis(n));
                }
                "start_timeout" => o.start_timeout = Duration::from_millis(ms(k, v)?),
                "connect_in_background" => o.connect_in_background = matches!(v.as_str(), "true" | "1" | "yes"),
                _ => return Err(RRError::invalid_argument(format!("Unknown ManagedTransport option \"{k}\""))),
            }
        }
        Ok(o)
    }

    fn role(&self) -> String {
        match (self.role_client, self.role_server) {
            (true, true) => "client,server",
            (true, false) => "client",
            _ => "server",
        }
        .to_string()
    }
}

/// Broker-supplied information about one data connection.
#[derive(Clone, Debug, Default)]
pub struct ConnectionInfo {
    pub mode: String,
    pub scheme: String,
    pub connection_id: u64,
    /// Broker session that `connection_id` belongs to (spec §2.6).
    pub session: String,
    /// True for connections this member requested.
    pub outbound: bool,
    pub attested_verified: bool,
    pub peer_nodeid: Option<NodeID>,
    pub peer_nodename: String,
    pub peer_username: String,
    pub attrs: HashMap<String, String>,
    /// NodeID from the Robot Raconteur handshake (`ANY` until it completes).
    pub remote_node_id: NodeID,
}

impl ConnectionInfo {
    /// True if the broker attests the peer and the handshake NodeID matches the attestation.
    pub fn is_verified(&self) -> bool {
        self.attested_verified && self.peer_nodeid.is_some_and(|p| !p.is_any() && p == self.remote_node_id)
    }

    /// Attributes as reported by the C++ member's `GetConnectionAttributes`.
    pub fn attributes(&self) -> HashMap<String, String> {
        let mut m = HashMap::new();
        m.insert("mode".into(), self.mode.clone());
        m.insert("scheme".into(), self.scheme.clone());
        m.insert("connection_id".into(), self.connection_id.to_string());
        m.insert("verified".into(), if self.is_verified() { "true" } else { "false" }.into());
        if let Some(p) = self.peer_nodeid {
            m.insert("peer_nodeid".into(), p.to_string());
        }
        if !self.peer_nodename.is_empty() {
            m.insert("peer_nodename".into(), self.peer_nodename.clone());
        }
        if !self.peer_username.is_empty() {
            m.insert("peer_username".into(), self.peer_username.clone());
        }
        for (k, v) in &self.attrs {
            m.insert(format!("attr.{k}"), v.clone());
        }
        m
    }

    fn from_entry(
        e: &MessageEntry,
        session: &str,
        mode: &str,
        scheme: &str,
        outbound: bool,
    ) -> RRResult<ConnectionInfo> {
        // Not ignored if malformed: the peer would go unchecked
        let peer_nodeid = get_opt_string(e, "peer_nodeid")
            .filter(|s| !s.is_empty())
            .map(|s| s.parse::<NodeID>())
            .transpose()?
            .filter(|p| !p.is_any());
        Ok(ConnectionInfo {
            mode: mode.to_string(),
            scheme: scheme.to_string(),
            connection_id: get_u64(e, "connection_id", 0),
            session: session.to_string(),
            outbound,
            attested_verified: get_u32(e, "verified", 0) != 0,
            peer_nodeid,
            peer_nodename: get_string(e, "peer_nodename"),
            peer_username: get_string(e, "peer_username"),
            attrs: get_string_map(e, "attrs"),
            remote_node_id: NodeID::ANY,
        })
    }
}

enum Target {
    Path(PathBuf),
    Fd(Mutex<Option<std::os::unix::net::UnixStream>>),
}

/// Scheme strings must be `'static` for the `Transport` trait; intern them.
fn intern(s: &str) -> &'static str {
    static POOL: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());
    let mut p = POOL.lock().unwrap();
    if let Some(x) = p.iter().find(|x| **x == s) {
        return x;
    }
    let x: &'static str = Box::leak(s.to_string().into_boxed_str());
    p.push(x);
    x
}

struct ConnEntry {
    conn: Weak<dyn TransportConnection>,
    info: ConnectionInfo,
}

/// A data stream being set up.
struct PendingEntry {
    session: String,
    connection_id: u64,
    direct: bool,
    cancel: CancellationToken,
}

/// Revoked ids remembered per broker session.
const MAX_REVOKED_IDS: usize = 4096;

/// Every data stream of the transport, and what the broker revoked. One lock covers both, so a
/// revoked stream cannot attach (spec §2.6).
#[derive(Default)]
struct StreamTable {
    /// Current broker session.
    session: String,
    conns: HashMap<usize, ConnEntry>,
    pending: HashMap<u64, PendingEntry>,
    next_pending: u64,
    /// Ids revoked in this session. A stream whose setup arrives later is refused.
    revoked: VecDeque<u64>,
}

/// Tracks one stream during setup. Dropping it before [`Inner::register_conn`] reports a `direct`
/// stream as closed.
struct PendingStream {
    inner: Arc<Inner>,
    key: u64,
    session: String,
    connection_id: u64,
    direct: bool,
    cancel: CancellationToken,
    attached: bool,
}

impl PendingStream {
    fn revoked_error() -> RRError {
        RRError::connection("ManagedTransport connection was revoked or the transport was closed")
    }
}

impl Drop for PendingStream {
    fn drop(&mut self) {
        self.inner.streams.lock().unwrap().pending.remove(&self.key);
        if !self.attached && self.direct {
            self.inner.report_closed(&self.session, self.connection_id);
        }
    }
}

/// Closes a connection unless it is released.
struct CloseOnDrop(Option<Arc<StreamConnection>>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if let Some(c) = self.0.take() {
            c.close();
        }
    }
}

/// Why an outbound attempt failed.
enum AttemptError {
    /// Could not connect to the `direct` listener: ask for relay mode.
    Unreachable(RRError),
    Failed(RRError),
}

impl From<RRError> for AttemptError {
    fn from(e: RRError) -> Self {
        AttemptError::Failed(e)
    }
}

#[derive(Default)]
struct CtlState {
    link: Option<Arc<ControlLink>>,
    connect: Option<ManagedConnectResponse>,
    started: bool,
    reconnecting: bool,
}

struct Inner {
    node: WeakNode,
    target: Target,
    schemes: Vec<String>,
    schemes_static: &'static [&'static str],
    opts: ManagedTransportOptions,
    state: Mutex<CtlState>,
    streams: Mutex<StreamTable>,
    closed: CancellationToken,
    self_weak: Weak<Inner>,
}

/// A node's attachment to one broker. Register it with the node, then call
/// [`ManagedTransport::start`].
pub struct ManagedTransport(Arc<Inner>);

fn conn_key(c: &Arc<dyn TransportConnection>) -> usize {
    Arc::as_ptr(c) as *const () as usize
}

fn build_url(u: &ParsedConnectionUrl) -> String {
    let host = if u.port > 0 { format!("{}:{}", u.host, u.port) } else { u.host.clone() };
    let mut q = Vec::new();
    if !u.nodeid.is_any() {
        q.push(format!("nodeid={}", u.nodeid.to_string_no_braces()));
    }
    if !u.nodename.is_empty() {
        q.push(format!("nodename={}", u.nodename));
    }
    q.push(format!("service={}", u.service));
    format!("{}://{}{}?{}", u.scheme, host, u.path, q.join("&"))
}

fn retryable(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    matches!(e.kind(), NotFound | ConnectionRefused | WouldBlock)
}

/// Dial a `direct` listener, retrying while it is not there yet (spec §3.2).
async fn dial_direct(addr: &str) -> std::io::Result<UnixStream> {
    let mut delay = Duration::from_millis(10);
    let mut total = Duration::ZERO;
    let budget = Duration::from_secs(2);
    loop {
        match UnixStream::connect(addr).await {
            Ok(s) => return Ok(s),
            Err(e) if retryable(&e) && total < budget => {
                let d = delay.min(budget - total);
                tokio::time::sleep(d).await;
                total += d;
                delay *= 2;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Outbound connection wrapper that reports broker attestation.
struct ManagedClientConnection {
    inner: Arc<StreamConnection>,
    verified: Option<NodeID>,
}

#[async_trait]
impl TransportConnection for ManagedClientConnection {
    async fn send_message(&self, m: robotraconteur::message::Message) -> RRResult<()> {
        self.inner.send_message(m).await
    }
    fn close(&self) {
        self.inner.close()
    }
    fn closed_token(&self) -> CancellationToken {
        self.inner.closed_token()
    }
    fn remote_node_id(&self) -> NodeID {
        self.inner.remote_node_id()
    }
    fn check_capability_active(&self, cap: u32) -> bool {
        self.inner.check_capability_active(cap)
    }
    fn set_endpoints(&self, local: u32, remote: u32) {
        self.inner.set_endpoints(local, remote)
    }
    fn url_scheme(&self) -> &'static str {
        self.inner.url_scheme()
    }
    fn connection_url(&self) -> String {
        self.inner.connection_url()
    }
    fn secure_peer_identity(&self) -> Option<NodeID> {
        self.verified
    }
}

impl ManagedTransport {
    /// Attach to the broker at the AF_UNIX path `broker`.
    pub fn new(
        node: &RobotRaconteurNode,
        broker: impl Into<PathBuf>,
        schemes: &[&str],
        opts: ManagedTransportOptions,
    ) -> RRResult<Arc<ManagedTransport>> {
        Self::create(node, Target::Path(broker.into()), schemes, opts)
    }

    /// Attach over a connected socket inherited from the broker (`fd:<N>`). Takes ownership of
    /// the descriptor and makes it close-on-exec, so child processes do not share the control
    /// link. A member on an inherited socket cannot reconnect.
    ///
    /// # Safety
    /// `fd` must be an open AF_UNIX stream socket that nothing else owns.
    pub unsafe fn from_fd(
        node: &RobotRaconteurNode,
        fd: std::os::fd::RawFd,
        schemes: &[&str],
        opts: ManagedTransportOptions,
    ) -> RRResult<Arc<ManagedTransport>> {
        use std::os::fd::FromRawFd;
        let flags = libc::fcntl(fd, libc::F_GETFD);
        if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) < 0 {
            return Err(RRError::invalid_argument(format!(
                "Invalid inherited broker socket fd:{fd}: {}",
                std::io::Error::last_os_error()
            )));
        }
        let s = std::os::unix::net::UnixStream::from_raw_fd(fd);
        Self::create(node, Target::Fd(Mutex::new(Some(s))), schemes, opts)
    }

    fn create(
        node: &RobotRaconteurNode,
        target: Target,
        schemes: &[&str],
        opts: ManagedTransportOptions,
    ) -> RRResult<Arc<ManagedTransport>> {
        if schemes.is_empty() {
            return Err(RRError::invalid_argument("ManagedTransport requires at least one scheme"));
        }
        if opts.connect_in_background {
            if opts.reconnect_period.is_none() {
                return Err(RRError::invalid_argument(
                    "ManagedTransport option connect_in_background needs a reconnect_period",
                ));
            }
            if !matches!(target, Target::Path(_)) {
                return Err(RRError::invalid_argument(
                    "ManagedTransport option connect_in_background needs a broker socket path",
                ));
            }
        }
        let mut list: Vec<String> = Vec::new();
        for s in schemes {
            if !is_valid_scheme(s) {
                return Err(RRError::invalid_argument(format!("Invalid ManagedTransport scheme \"{s}\"")));
            }
            if is_reserved_scheme(s) {
                return Err(RRError::invalid_argument(format!("ManagedTransport scheme \"{s}\" is reserved")));
            }
            if list.iter().any(|x| x == s) {
                return Err(RRError::invalid_argument(format!("Duplicate ManagedTransport scheme \"{s}\"")));
            }
            list.push(s.to_string());
        }
        // Schemes may not overlap a transport already registered on the node.
        for t in node.transports() {
            if let Some(s) = t.url_schemes().iter().find(|x| list.iter().any(|l| l == *x)) {
                return Err(RRError::invalid_argument(format!(
                    "Scheme \"{s}\" is already handled by another transport on this node"
                )));
            }
        }
        let st: Vec<&'static str> = list.iter().map(|s| intern(s)).collect();
        let schemes_static: &'static [&'static str] = Box::leak(st.into_boxed_slice());
        let inner = Arc::new_cyclic(|w| Inner {
            node: node.downgrade(),
            target,
            schemes: list,
            schemes_static,
            opts,
            state: Mutex::new(CtlState::default()),
            streams: Mutex::new(StreamTable::default()),
            closed: CancellationToken::new(),
            self_weak: w.clone(),
        });
        Ok(Arc::new(ManagedTransport(inner)))
    }

    /// Connect to the broker and complete the handshake.
    /// Connect to the broker and complete the handshake. With
    /// [`ManagedTransportOptions::connect_in_background`] it returns at once, and the transport connects
    /// in the background when the broker is available.
    pub async fn start(&self) -> RRResult<()> {
        let i = &self.0;
        if i.opts.connect_in_background {
            // The node is used before the broker answers: apply the requested name now
            let node = i.node()?;
            if let Some(n) = i.opts.nodename.as_ref().filter(|_| node.node_name().is_empty()) {
                node.set_node_name(n)?;
            }
            i.state.lock().unwrap().started = true;
            i.reconnect_loop_now(true);
            return Ok(());
        }
        let r = tokio::time::timeout(i.opts.start_timeout, i.connect_once())
            .await
            .map_err(|_| RRError::request_timeout("ManagedTransport start timed out"))?;
        r?;
        i.state.lock().unwrap().started = true;
        Ok(())
    }

    /// Create, register and start one instance per `ROBOTRACONTEUR_MANAGED_BROKERS` entry. If any
    /// entry fails, the instances already started are closed and the error is returned.
    pub async fn create_from_environment(node: &RobotRaconteurNode) -> RRResult<Vec<Arc<ManagedTransport>>> {
        let v = match std::env::var(BROKERS_ENV_VAR) {
            Ok(v) => v,
            Err(_) => return Ok(Vec::new()),
        };
        let mut out = Vec::new();
        for e in parse_brokers_env(&v)? {
            if let Err(err) = Self::start_env_entry(node, &e, &mut out).await {
                for t in &out {
                    Transport::close(&**t);
                }
                return Err(err);
            }
        }
        Ok(out)
    }

    async fn start_env_entry(
        node: &RobotRaconteurNode,
        e: &BrokerEnvEntry,
        out: &mut Vec<Arc<ManagedTransport>>,
    ) -> RRResult<()> {
        let opts = ManagedTransportOptions {
            token: e.token.clone(),
            ..Default::default()
        };
        let schemes: Vec<&str> = e.schemes.iter().map(String::as_str).collect();
        let t = match &e.target {
            BrokerTarget::Path(p) => ManagedTransport::new(node, p, &schemes, opts)?,
            // SAFETY: the broker handed this descriptor to us for exactly this purpose
            BrokerTarget::Fd(fd) => unsafe { ManagedTransport::from_fd(node, *fd, &schemes, opts)? },
        };
        node.register_transport(t.clone());
        out.push(t.clone());
        t.start().await
    }

    pub fn schemes(&self) -> &[String] {
        &self.0.schemes
    }
    pub fn is_broker_connected(&self) -> bool {
        self.0.link().is_some()
    }
    pub fn is_exclusive_requested(&self) -> bool {
        self.0.has_flag(flags::EXCLUSIVE)
    }
    pub fn broker_node_id(&self) -> Option<NodeID> {
        self.0.state.lock().unwrap().connect.as_ref().map(|c| c.broker_id)
    }
    /// URL of a service on the broker's own node (the broker identity member, spec 4.1):
    /// `<scheme>:///?nodeid=<broker NodeID>&service=<service>`, using the first accepted scheme.
    /// Check the connection's attested peer NodeID against [`Self::broker_node_id`] to confirm
    /// it reached the broker.
    pub fn broker_service_url(&self, service: &str) -> RRResult<String> {
        if service.is_empty() || !service.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-')) {
            return Err(RRError::invalid_argument("Invalid service name"));
        }
        let c = self
            .0
            .connect_info()
            .ok_or_else(|| RRError::invalid_operation("ManagedTransport is not connected to a broker"))?;
        let scheme = c
            .schemes
            .first()
            .ok_or_else(|| RRError::invalid_operation("ManagedTransport is not connected to a broker"))?;
        if c.broker_id.is_any() {
            return Err(RRError::invalid_operation("ManagedTransport broker did not report a NodeID"));
        }
        Ok(format!("{scheme}:///?nodeid={}&service={service}", c.broker_id.to_string_no_braces()))
    }
    /// Broker information about a data connection of this transport.
    pub fn connection_info(&self, c: &Arc<dyn TransportConnection>) -> Option<ConnectionInfo> {
        let k = conn_key(c);
        self.0.streams.lock().unwrap().conns.get(&k).map(|e| {
            let mut i = e.info.clone();
            i.remote_node_id = c.remote_node_id();
            i
        })
    }
    /// Broker information about the live connection(s) to or from `remote`.
    pub fn peer_info(&self, remote: NodeID) -> Vec<ConnectionInfo> {
        self.connections().into_iter().filter(|c| c.remote_node_id == remote).collect()
    }
    /// All live data connections.
    pub fn connections(&self) -> Vec<ConnectionInfo> {
        let g = self.0.streams.lock().unwrap();
        g.conns
            .values()
            .filter_map(|e| {
                let c = e.conn.upgrade()?;
                let mut i = e.info.clone();
                i.remote_node_id = c.remote_node_id();
                Some(i)
            })
            .collect()
    }
}

impl Inner {
    fn node(&self) -> RRResult<RobotRaconteurNode> {
        self.node.upgrade().ok_or_else(|| RRError::invalid_operation("Node has been released"))
    }
    fn link(&self) -> Option<Arc<ControlLink>> {
        self.state.lock().unwrap().link.clone().filter(|l| !l.is_closed())
    }
    fn has_flag(&self, f: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .connect
            .as_ref()
            .map(|c| c.has_flag(f))
            .unwrap_or(false)
    }
    fn connect_info(&self) -> Option<ManagedConnectResponse> {
        self.state.lock().unwrap().connect.clone()
    }
    fn accepted_schemes(&self) -> Vec<String> {
        self.connect_info().map(|c| c.schemes).unwrap_or_default()
    }
    /// `scheme` if the broker accepted it, otherwise the first accepted scheme.
    fn select_accepted_scheme(&self, scheme: Option<String>) -> String {
        let accepted = self.accepted_schemes();
        scheme
            .filter(|s| accepted.contains(s))
            .or_else(|| accepted.into_iter().next())
            .unwrap_or_else(|| self.schemes[0].clone())
    }
    fn scheme_static(&self, s: &str) -> &'static str {
        self.schemes_static
            .iter()
            .find(|x| **x == s)
            .copied()
            .unwrap_or(self.schemes_static[0])
    }

    async fn connect_once(self: &Arc<Self>) -> RRResult<()> {
        if self.closed.is_cancelled() {
            return Err(RRError::invalid_operation("ManagedTransport closed"));
        }
        let node = self.node()?;
        let (s, resp) = self.handshake(&node).await?;
        // Requests can arrive as soon as the link starts, so install the broker's answer first
        let resumed = self.begin_session(resp.session.as_deref());
        let broker_id = resp.broker_id;
        self.state.lock().unwrap().connect = Some(resp);
        let me: Arc<Inner> = self.clone();
        let h: Arc<dyn ControlHandler> = me;
        let link = ControlLink::start(
            s,
            Arc::downgrade(&h),
            node.node_id(),
            node.node_name(),
            broker_id,
            ControlLinkConfig::default(),
        );
        self.state.lock().unwrap().link = Some(link.clone());
        if self.closed.is_cancelled() {
            link.close();
            return Err(RRError::invalid_operation("ManagedTransport closed"));
        }
        if resumed {
            self.send_connections_resumed(&link);
        }
        self.send_services_changed();
        Ok(())
    }

    /// Connect and do the `ManagedConnect` handshake. Repeats it if the node's identity changed
    /// meanwhile, for example because another broker assigned one (spec §2.3).
    async fn handshake(&self, node: &RobotRaconteurNode) -> RRResult<(UnixStream, ManagedConnectResponse)> {
        const MAX_RETRIES: u32 = 6;
        let mut retries = 0;
        loop {
            let err = match self.handshake_once(node).await {
                Ok((s, resp, true)) => return Ok((s, resp)),
                Ok((_, _, false)) => RRError::connection(
                    "ManagedTransport broker registered this node with an identity that is not the node's",
                ),
                // The broker may not have removed the first registration yet
                Err(e)
                    if retries > 0
                        && (e.name == "RobotRaconteur.NodeIDAlreadyInUse"
                            || e.name == "RobotRaconteur.NodeNameAlreadyInUse") =>
                {
                    e
                }
                Err(e) => return Err(e),
            };
            if retries >= MAX_RETRIES || !matches!(self.target, Target::Path(_)) {
                return Err(err);
            }
            tracing::debug!("ManagedTransport repeating the broker handshake: {err}");
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(25 << retries)) => {}
                _ = self.closed.cancelled() => return Err(RRError::invalid_operation("ManagedTransport closed")),
            }
            retries += 1;
        }
    }

    /// One handshake. The flag is false if the broker registered an identity that the node does not
    /// have.
    async fn handshake_once(&self, node: &RobotRaconteurNode) -> RRResult<(UnixStream, ManagedConnectResponse, bool)> {
        let mut s = match &self.target {
            Target::Path(p) => UnixStream::connect(p).await.map_err(|e| {
                RRError::connection(format!("Could not connect to broker {}: {e}", p.display()))
            })?,
            Target::Fd(m) => {
                let std_s = m
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| RRError::connection("Inherited broker socket already used"))?;
                std_s.set_nonblocking(true)?;
                UnixStream::from_std(std_s)?
            }
        };
        let member_caps = if self.opts.can_listen { capabilities::CAN_LISTEN } else { 0 };
        let req = ManagedConnectRequest {
            schemes: self.schemes.clone(),
            role: self.opts.role(),
            token: self.opts.token.clone(),
            nodeid: None,
            nodename: if node.node_name().is_empty() { self.opts.nodename.clone() } else { None },
            capabilities: capabilities::member_offer(member_caps),
            pid: Some(std::process::id()),
            sender_node_id: node.node_id(),
            sender_node_name: node.node_name(),
        };
        let resp = member_handshake(&mut s, &req, self.opts.start_timeout).await?;
        if resp.schemes.is_empty() {
            return Err(RRError::connection("Broker accepted no schemes"));
        }
        let registered = match &resp.nodeid {
            Some(i) => i.parse::<NodeID>()?,
            None => req.sender_node_id,
        };
        if registered != node.node_id() {
            return Ok((s, resp, false));
        }
        let name = node.node_name();
        if name.is_empty() {
            if let Some(n) = resp.nodename.clone().or_else(|| self.opts.nodename.clone()) {
                node.set_node_name(&n)?;
            }
        } else if resp.nodename.as_ref().is_some_and(|n| *n != name) {
            return Ok((s, resp, false));
        }
        Ok((s, resp, true))
    }

    /// Switch to the broker session of a new control link. True if it is the one before.
    fn begin_session(&self, session: Option<&str>) -> bool {
        // Without a session id every handshake starts a new one
        let s = session.map(String::from).unwrap_or_else(|| format!("local:{}", random_name(16)));
        let mut g = self.streams.lock().unwrap();
        if g.session == s {
            return true;
        }
        g.session = s;
        g.revoked.clear();
        false
    }

    fn session(&self) -> String {
        self.streams.lock().unwrap().session.clone()
    }

    /// Tell the broker which `direct` streams survived the control link loss, and close the ones
    /// it refuses.
    fn send_connections_resumed(self: &Arc<Self>, link: &Arc<ControlLink>) {
        let (session, ids) = {
            let g = self.streams.lock().unwrap();
            let live = g
                .conns
                .values()
                .filter(|e| e.info.mode == modes::DIRECT && e.info.session == g.session)
                .map(|e| e.info.connection_id);
            let pending = g
                .pending
                .values()
                .filter(|p| p.direct && p.session == g.session)
                .map(|p| p.connection_id);
            (g.session.clone(), live.chain(pending).collect::<Vec<u64>>())
        };
        let (me, link) = (self.clone(), link.clone());
        tokio::spawn(async move {
            let els = vec![u64_array_el("connection_ids", &ids)];
            match link.request(ops::CONNECTIONS_RESUMED, els, Duration::from_secs(10)).await {
                Ok(r) => me.revoke(&session, &get_u64_array(&r, "close_ids")),
                // An older broker: keep the streams
                Err(e) => tracing::debug!("ManagedTransport could not resume connections: {e}"),
            }
        });
    }

    /// Tell the broker that a `direct` stream ended. After a lost link the broker learns it from
    /// `ConnectionsResumed` instead.
    fn report_closed(&self, session: &str, connection_id: u64) {
        if self.session() != session {
            return;
        }
        let Some(link) = self.link() else { return };
        let Ok(rt) = tokio::runtime::Handle::try_current() else { return };
        rt.spawn(async move {
            let els = vec![u64_array_el("connection_ids", &[connection_id])];
            let _ = link.request(ops::CONNECTIONS_CLOSED, els, Duration::from_secs(10)).await;
        });
    }

    /// Start tracking a stream that is being set up. Fails if the broker already revoked it.
    fn begin_stream(self: &Arc<Self>, info: &ConnectionInfo) -> RRResult<PendingStream> {
        let mut g = self.streams.lock().unwrap();
        if g.session == info.session && g.revoked.contains(&info.connection_id) {
            return Err(PendingStream::revoked_error());
        }
        g.next_pending += 1;
        let key = g.next_pending;
        let direct = info.mode == modes::DIRECT;
        let cancel = self.closed.child_token();
        g.pending.insert(
            key,
            PendingEntry {
                session: info.session.clone(),
                connection_id: info.connection_id,
                direct,
                cancel: cancel.clone(),
            },
        );
        Ok(PendingStream {
            inner: self.clone(),
            key,
            session: info.session.clone(),
            connection_id: info.connection_id,
            direct,
            cancel,
            attached: false,
        })
    }

    /// Close every live and pending stream with one of these ids, and refuse them from now on.
    fn revoke(&self, session: &str, ids: &[u64]) {
        let (pending, conns) = {
            let mut g = self.streams.lock().unwrap();
            if g.session != session {
                return;
            }
            for id in ids {
                if !g.revoked.contains(id) {
                    g.revoked.push_back(*id);
                }
            }
            while g.revoked.len() > MAX_REVOKED_IDS {
                g.revoked.pop_front();
            }
            let pending: Vec<CancellationToken> = g
                .pending
                .values()
                .filter(|p| p.session == session && ids.contains(&p.connection_id))
                .map(|p| p.cancel.clone())
                .collect();
            let conns: Vec<Arc<dyn TransportConnection>> = g
                .conns
                .values()
                .filter(|e| e.info.session == session && ids.contains(&e.info.connection_id))
                .filter_map(|e| e.conn.upgrade())
                .collect();
            (pending, conns)
        };
        for p in pending {
            p.cancel();
        }
        for c in conns {
            c.close();
        }
    }

    fn cancel_pending(&self) {
        let v: Vec<CancellationToken> =
            self.streams.lock().unwrap().pending.values().map(|p| p.cancel.clone()).collect();
        for c in v {
            c.cancel();
        }
    }

    fn send_services_changed(self: &Arc<Self>) {
        let Some(link) = self.link() else { return };
        let Ok(node) = self.node() else { return };
        let nonce = node.service_state_nonce();
        tokio::spawn(async move {
            let _ = link
                .request(ops::SERVICES_CHANGED, vec![string_el("service_nonce", &nonce)], Duration::from_secs(10))
                .await;
        });
    }

    /// Turn a pending stream into a live one. Closes `c` and fails if the stream was revoked.
    fn register_conn(
        self: &Arc<Self>,
        mut pending: PendingStream,
        c: &Arc<dyn TransportConnection>,
        info: ConnectionInfo,
    ) -> RRResult<()> {
        let k = conn_key(c);
        {
            let mut g = self.streams.lock().unwrap();
            let revoked = g.session == pending.session && g.revoked.contains(&pending.connection_id);
            if revoked || pending.cancel.is_cancelled() {
                drop(g);
                c.close();
                return Err(PendingStream::revoked_error());
            }
            g.pending.remove(&pending.key);
            pending.attached = true;
            g.conns.insert(
                k,
                ConnEntry {
                    conn: Arc::downgrade(c),
                    info,
                },
            );
        }
        let w = self.self_weak.clone();
        let tok = c.closed_token();
        let (session, id, direct) = (pending.session.clone(), pending.connection_id, pending.direct);
        tokio::spawn(async move {
            tok.cancelled().await;
            if let Some(i) = w.upgrade() {
                i.streams.lock().unwrap().conns.remove(&k);
                if direct {
                    i.report_closed(&session, id);
                }
            }
        });
        if self.closed.is_cancelled() {
            c.close();
        }
        Ok(())
    }

    fn close_conns(&self, pred: impl Fn(&ConnectionInfo) -> bool) {
        let v: Vec<Arc<dyn TransportConnection>> = self
            .streams
            .lock()
            .unwrap()
            .conns
            .values()
            .filter(|e| pred(&e.info))
            .filter_map(|e| e.conn.upgrade())
            .collect();
        for c in v {
            c.close();
        }
    }

    fn reconnect_loop(self: &Arc<Self>) {
        self.reconnect_loop_now(false)
    }

    /// Reconnect every `reconnect_period` until connected. With `now`, try once at once.
    fn reconnect_loop_now(self: &Arc<Self>, now: bool) {
        let Some(period) = self.opts.reconnect_period else { return };
        if !matches!(self.target, Target::Path(_)) {
            return;
        }
        {
            let mut st = self.state.lock().unwrap();
            if st.reconnecting || !st.started || st.link.is_some() {
                return;
            }
            st.reconnecting = true;
        }
        let w = self.self_weak.clone();
        let closed = self.closed.clone();
        tokio::spawn(async move {
            let mut first = now;
            loop {
                let wait = if first { Duration::ZERO } else { period };
                first = false;
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = closed.cancelled() => break,
                }
                let Some(i) = w.upgrade() else { return };
                match i.connect_once().await {
                    Ok(()) => {
                        tracing::debug!("ManagedTransport reconnected to broker");
                        break;
                    }
                    Err(e) => tracing::debug!("ManagedTransport reconnect failed: {e}"),
                }
            }
            if let Some(i) = w.upgrade() {
                i.state.lock().unwrap().reconnecting = false;
            }
        });
    }

    // -------------------------------------------------------------------------------------
    // Inbound

    async fn incoming(self: &Arc<Self>, req: &MessageEntry) -> RRResult<Vec<MessageElement>> {
        if !self.opts.role_server {
            return Err(RRError::connection("ManagedTransport member is not configured as a server"));
        }
        let ticket = decode_ticket(&get_string(req, "ticket"))
            .ok_or_else(|| RRError::protocol("ManagedTransport invalid ticket"))?;
        let mode = get_string(req, "mode");
        let url = get_string(req, "url");
        let scheme = robotraconteur::transport::parse_connection_url(&url)
            .ok()
            .map(|u| u.scheme);
        let scheme = self.select_accepted_scheme(scheme);
        let info = ConnectionInfo::from_entry(req, &self.session(), &mode, &scheme, false)?;
        let ci = self.connect_info().unwrap_or_default();
        match mode.as_str() {
            modes::DIRECT => {
                if !self.opts.can_listen {
                    return Err(RRError::connection("ManagedTransport member cannot listen"));
                }
                let dir = get_opt_string(req, "listen_dir")
                    .or(ci.listen_dir)
                    .ok_or_else(|| RRError::connection("ManagedTransport broker did not supply listen_dir"))?;
                let pending = self.begin_stream(&info)?;
                let mut tries = 0;
                let (listener, path) = loop {
                    let n = format!("{}.sock", random_name(16));
                    let path = PathBuf::from(&dir).join(n);
                    if path.as_os_str().len() > 107 {
                        return Err(RRError::system_resource("ManagedTransport listen path exceeds UNIX_PATH_MAX"));
                    }
                    match UnixListener::bind(&path) {
                        Ok(l) => break (l, path),
                        Err(e) => {
                            tries += 1;
                            if tries > 4 {
                                return Err(e.into());
                            }
                        }
                    }
                };
                let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
                let me = self.clone();
                let p2 = path.clone();
                tokio::spawn(async move { me.accept_direct(listener, p2, ticket, info, pending).await });
                Ok(vec![string_el("address", &path.to_string_lossy())])
            }
            modes::RELAY => {
                let addr = get_opt_string(req, "address")
                    .or(ci.data_address)
                    .ok_or_else(|| RRError::connection("ManagedTransport broker did not supply a data address"))?;
                let pending = self.begin_stream(&info)?;
                let me = self.clone();
                tokio::spawn(async move {
                    let dial = async {
                        let mut s = UnixStream::connect(&addr).await?;
                        client_preface(&mut s, &ticket, Duration::from_secs(10)).await?;
                        Ok::<_, RRError>(s)
                    };
                    let r = tokio::select! {
                        biased;
                        _ = pending.cancel.cancelled() => Err(PendingStream::revoked_error()),
                        r = dial => r,
                    };
                    match r {
                        Ok(s) => me.attach_server(s, info, pending),
                        Err(e) => tracing::debug!("ManagedTransport relay mode dial failed: {e}"),
                    }
                });
                Ok(Vec::new())
            }
            _ => Err(RRError::protocol(format!("ManagedTransport unsupported mode \"{mode}\""))),
        }
    }

    async fn accept_direct(
        self: Arc<Self>,
        l: UnixListener,
        path: PathBuf,
        ticket: Vec<u8>,
        info: ConnectionInfo,
        pending: PendingStream,
    ) {
        // cancelled when the stream is revoked or the transport closes
        let cancel = pending.cancel.clone();
        let r = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            r = l.accept() => r.ok(),
            _ = tokio::time::sleep(Duration::from_secs(10)) => None,
        };
        // one-shot: close and unlink before reading the preface
        drop(l);
        let _ = std::fs::remove_file(&path);
        let Some((mut s, _)) = r else {
            tracing::debug!("ManagedTransport direct listener timed out or was cancelled");
            return;
        };
        let preface = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            r = server_read_preface(&mut s, Duration::from_secs(5)) => r,
        };
        match preface {
            Ok(PrefaceRead::Ticket(t)) => {
                if !constant_time_eq(&t, &ticket) {
                    let _ = server_write_preface_reply(&mut s, status::BAD_TICKET).await;
                    return;
                }
                if server_write_preface_reply(&mut s, status::OK).await.is_ok() {
                    self.attach_server(s, info, pending);
                }
            }
            Ok(PrefaceRead::Reject(st)) => {
                let _ = server_write_preface_reply(&mut s, st).await;
            }
            Err(_) => {}
        }
    }

    fn attach_server(self: &Arc<Self>, s: UnixStream, info: ConnectionInfo, pending: PendingStream) {
        let Ok(node) = self.node() else { return };
        if pending.cancel.is_cancelled() {
            return;
        }
        let (r, w) = s.into_split();
        let (conn, _rx) = StreamConnection::start(
            &node,
            peer_check::PeerCheckedReader::new(r, info.peer_nodeid),
            w,
            true,
            0,
            self.scheme_static(&info.scheme),
            self.opts.stream_config.clone(),
        );
        conn.set_connection_url(format!("{}:///", info.scheme));
        let c: Arc<dyn TransportConnection> = conn;
        if let Err(e) = self.register_conn(pending, &c, info) {
            tracing::debug!("ManagedTransport incoming connection refused: {e}");
        }
    }

    // -------------------------------------------------------------------------------------
    // Outbound

    async fn request(&self, link: &ControlLink, url: &str, prefer_relay: bool) -> RRResult<MessageEntry> {
        let mut els = vec![string_el("url", url)];
        if prefer_relay {
            els.push(string_el("prefer", modes::RELAY));
        }
        link.request(ops::REQUEST_TRANSPORT_CONNECTION, els, Duration::from_secs(15))
            .await
    }

    async fn create_connection(
        self: &Arc<Self>,
        url: &ParsedConnectionUrl,
        local_endpoint: u32,
    ) -> RRResult<Arc<dyn TransportConnection>> {
        if self.closed.is_cancelled() {
            return Err(RRError::connection("ManagedTransport closed"));
        }
        if !self.opts.role_client {
            return Err(RRError::connection("ManagedTransport member is not configured as a client"));
        }
        let link = self
            .link()
            .ok_or_else(|| RRError::connection("ManagedTransport not connected to broker"))?;
        let session = self.session();
        let url_s = build_url(url);
        let r = self.request(&link, &url_s, false).await?;
        match self.attempt_connection(&r, &session, url, local_endpoint).await {
            Ok(c) => Ok(c),
            Err(AttemptError::Failed(e)) => Err(e),
            Err(AttemptError::Unreachable(_)) => {
                tracing::debug!("ManagedTransport direct listener not reachable, asking for relay mode");
                let r = self.request(&link, &url_s, true).await?;
                match self.attempt_connection(&r, &session, url, local_endpoint).await {
                    Ok(c) => Ok(c),
                    Err(AttemptError::Failed(e) | AttemptError::Unreachable(e)) => Err(e),
                }
            }
        }
    }

    /// Set up the stream described by a `RequestTransportConnection` response.
    async fn attempt_connection(
        self: &Arc<Self>,
        r: &MessageEntry,
        session: &str,
        url: &ParsedConnectionUrl,
        local_endpoint: u32,
    ) -> Result<Arc<dyn TransportConnection>, AttemptError> {
        let node = self.node()?;
        let mode = get_string(r, "mode");
        if mode != modes::RELAY && mode != modes::DIRECT {
            return Err(RRError::protocol(format!("ManagedTransport unsupported mode \"{mode}\"")).into());
        }
        let mut info = ConnectionInfo::from_entry(r, session, &mode, &url.scheme, true)?;
        let pending = self.begin_stream(&info)?;
        let cancel = pending.cancel.clone();
        let setup = async {
            let addr = get_string(r, "address");
            let ticket = decode_ticket(&get_string(r, "ticket"))
                .ok_or_else(|| RRError::protocol("ManagedTransport invalid ticket from broker"))?;
            let dialed = if mode == modes::DIRECT {
                dial_direct(&addr).await
            } else {
                UnixStream::connect(&addr).await
            };
            let mut s = dialed.map_err(|e| {
                let err = RRError::connection(format!("ManagedTransport connect to {addr} failed: {e}"));
                if mode == modes::DIRECT {
                    AttemptError::Unreachable(err)
                } else {
                    AttemptError::Failed(err)
                }
            })?;
            client_preface(&mut s, &ticket, Duration::from_secs(10)).await?;
            let (rd, wr) = s.into_split();
            let (conn, rx) = StreamConnection::start(
                &node,
                rd,
                wr,
                false,
                local_endpoint,
                self.scheme_static(&url.scheme),
                self.opts.stream_config.clone(),
            );
            let mut guard = CloseOnDrop(Some(conn.clone()));
            conn.client_handshake(rx, url.nodeid, &url.nodename).await?;
            if info.peer_nodeid.is_some_and(|p| p != conn.remote_node_id()) {
                return Err(
                    RRError::connection("ManagedTransport peer identity does not match broker attestation").into(),
                );
            }
            guard.0 = None;
            Ok::<_, AttemptError>(conn)
        };
        let conn = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PendingStream::revoked_error().into()),
            c = setup => c?,
        };
        let remote = conn.remote_node_id();
        info.remote_node_id = remote;
        let verified = info.is_verified().then_some(remote);
        let c: Arc<dyn TransportConnection> = Arc::new(ManagedClientConnection { inner: conn, verified });
        self.register_conn(pending, &c, info)?;
        Ok(c)
    }

    async fn query_nodes(&self) -> Vec<NodeDiscoveryInfo> {
        let Some(link) = self.link() else { return Vec::new() };
        let schemes = self.accepted_schemes();
        let r = match link
            .request(ops::QUERY_NODES, vec![string_list_el("schemes", &schemes)], Duration::from_secs(10))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!("ManagedTransport QueryNodes failed: {e}");
                return Vec::new();
            }
        };
        let ids = get_string_list(&r, "nodeids");
        let names = get_string_list(&r, "nodenames");
        let urls = get_string_list(&r, "urls");
        let nonces = get_string_list(&r, "service_nonces");
        let mut out: Vec<NodeDiscoveryInfo> = Vec::new();
        for (i, id) in ids.iter().enumerate() {
            let Ok(nid) = id.parse::<NodeID>() else { continue };
            let Some(u) = urls.get(i) else { continue };
            let ok_scheme = u.split("://").next().map(|s| schemes.iter().any(|x| x == s)).unwrap_or(false);
            if !ok_scheme {
                continue;
            }
            let sep = if u.contains('?') { '&' } else { '?' };
            let url = NodeDiscoveryInfoUrl {
                url: format!("{u}{sep}service=RobotRaconteurServiceIndex"),
                last_announce_time: SystemTime::now(),
            };
            match out.iter_mut().find(|o| o.node_id == nid) {
                Some(o) => o.urls.push(url),
                None => out.push(NodeDiscoveryInfo {
                    node_id: nid,
                    node_name: names.get(i).cloned().unwrap_or_default(),
                    urls: vec![url],
                    service_state_nonce: nonces.get(i).cloned().unwrap_or_default(),
                }),
            }
        }
        out
    }

    fn local_node_services(&self, req: &MessageEntry) -> RRResult<Vec<MessageElement>> {
        use robotraconteur::generated::RobotRaconteurServiceIndex as idx;
        use robotraconteur::value::{pack_map_int32, pack_structure, RRValue};
        let node = self.node()?;
        let scheme = self.select_accepted_scheme(get_opt_string(req, "scheme"));
        let base_url = format!("{scheme}:///");
        let node_id = node.node_id().to_string_no_braces();
        let mut out: HashMap<i32, idx::ServiceInfo> = HashMap::new();
        let mut names = node.service_names();
        names.sort();
        for name in names {
            let Ok(c) = node.get_service(&name) else { continue };
            let root = c.root_object_type();
            let short = root.rsplit('.').next().unwrap_or(&root).to_string();
            let f = c.factory();
            let Some(obj) = f.service_def().objects.iter().find(|o| o.name == short) else { continue };
            let attributes: HashMap<String, RRValue> = c
                .attributes()
                .into_iter()
                .filter(|(_, v)| matches!(v, RRValue::Array(_)))
                .collect();
            let info = idx::ServiceInfo {
                Name: name.clone(),
                RootObjectType: root.clone(),
                RootObjectImplements: Some(
                    obj.implements.iter().enumerate().map(|(i, s)| (i as i32, s.clone())).collect(),
                ),
                ConnectionURL: Some(HashMap::from([(1, format!("{base_url}?nodeid={node_id}&service={name}"))])),
                Attributes: Some(attributes),
            };
            out.insert(out.len() as i32, info);
        }
        let services = pack_map_int32(Some(&out), |x| pack_structure(Some(x)))?;
        Ok(vec![
            MessageElement::new("services", services),
            string_el("service_nonce", &node.service_state_nonce()),
        ])
    }
}

#[async_trait]
impl ControlHandler for Inner {
    async fn handle_request(&self, _link: Arc<ControlLink>, req: MessageEntry) -> RRResult<Vec<MessageElement>> {
        let me = self.self_weak.upgrade().ok_or_else(|| RRError::connection("ManagedTransport released"))?;
        match req.member_name.as_str() {
            ops::INCOMING_TRANSPORT_CONNECTION => me.incoming(&req).await,
            ops::GET_LOCAL_NODE_SERVICES => me.local_node_services(&req),
            ops::CLOSE_CONNECTIONS => {
                let ids = get_u64_array(&req, "connection_ids");
                me.revoke(&me.session(), &ids);
                Ok(Vec::new())
            }
            _ => Err(RRError::member_not_found("Unknown ManagedNodeControl operation")),
        }
    }

    /// Nothing will use the stream of a late connection response, so release it (spec §2.5).
    fn late_response(&self, link: &Arc<ControlLink>, res: MessageEntry) {
        if res.member_name != ops::REQUEST_TRANSPORT_CONNECTION
            || res.check_error().is_err()
            || get_string(&res, "mode") != modes::DIRECT
            || !self.link().is_some_and(|l| Arc::ptr_eq(&l, link))
        {
            return;
        }
        self.report_closed(&self.session(), get_u64(&res, "connection_id", 0));
    }

    fn link_closed(&self, link: &Arc<ControlLink>) {
        let Some(me) = self.self_weak.upgrade() else { return };
        let close_direct = {
            let mut st = me.state.lock().unwrap();
            let current = st.link.as_ref().map(|l| Arc::ptr_eq(l, link)).unwrap_or(false);
            if !current {
                return;
            }
            st.link = None;
            st.connect.as_ref().map(|c| c.has_flag(flags::CLOSE_DIRECT_ON_BROKER_LOSS)).unwrap_or(false)
        };
        tracing::debug!("ManagedTransport lost broker connection");
        if close_direct {
            me.cancel_pending();
            me.close_conns(|_| true);
        }
        if !me.closed.is_cancelled() {
            me.reconnect_loop();
        }
    }
}

#[async_trait]
impl Transport for ManagedTransport {
    fn url_schemes(&self) -> &'static [&'static str] {
        self.0.schemes_static
    }

    fn can_connect_service(&self, url: &str) -> bool {
        if self.0.closed.is_cancelled() {
            return false;
        }
        let scheme = url.split("://").next().unwrap_or("");
        self.0.schemes.iter().any(|s| s == scheme)
    }

    async fn create_transport_connection(
        &self,
        url: &ParsedConnectionUrl,
        local_endpoint: u32,
    ) -> RRResult<Arc<dyn TransportConnection>> {
        self.0.create_connection(url, local_endpoint).await
    }

    fn server_listen_urls(&self) -> Vec<String> {
        if self.0.link().is_none() || !self.0.opts.role_server {
            return Vec::new();
        }
        let Ok(node) = self.0.node() else { return Vec::new() };
        let id = node.node_id().to_string_no_braces();
        self.0
            .accepted_schemes()
            .iter()
            .map(|s| format!("{s}:///?nodeid={id}"))
            .collect()
    }

    fn local_node_services_changed(&self) {
        self.0.send_services_changed();
    }

    async fn get_detected_nodes(&self) -> Vec<NodeDiscoveryInfo> {
        self.0.query_nodes().await
    }

    fn close(&self) {
        let i = &self.0;
        if i.closed.is_cancelled() {
            return;
        }
        i.closed.cancel();
        let link = i.state.lock().unwrap().link.take();
        if let Some(l) = link {
            l.close();
        }
        i.close_conns(|_| true);
    }
}

impl Drop for ManagedTransport {
    fn drop(&mut self) {
        Transport::close(self);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options() {
        let m: HashMap<String, String> = [("role", "server"), ("can_listen", "false"), ("reconnect_period", "0")]
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect();
        let o = ManagedTransportOptions::from_map(&m).unwrap();
        assert!(o.role_server && !o.role_client && !o.can_listen && o.reconnect_period.is_none());
        let bad: HashMap<String, String> = [("bogus".to_string(), "1".to_string())].into();
        assert!(ManagedTransportOptions::from_map(&bad).is_err());
    }

    #[test]
    fn urls() {
        let u = robotraconteur::transport::parse_connection_url("rr+w:///?nodename=a&service=s").unwrap();
        assert_eq!(build_url(&u), "rr+w:///?nodename=a&service=s");
    }
}
