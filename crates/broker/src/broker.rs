use crate::policy::*;
use crate::provider::*;
use async_trait::async_trait;
use robotraconteur::message::{MessageElement, MessageEntry};
use robotraconteur::transport::{parse_connection_url, ParsedConnectionUrl};
use robotraconteur::{NodeID, RRError, RRResult};
use robotraconteur_managed_proto::*;
use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Tunables.
#[derive(Clone, Debug)]
pub struct BrokerOptions {
    /// Mode of the control and data sockets.
    pub socket_mode: u32,
    /// Timeout of broker → member requests.
    pub request_timeout: Duration,
    /// Timeout for a member to complete the handshake.
    pub handshake_timeout: Duration,
    /// How long an unused ticket stays valid.
    pub ticket_lifetime: Duration,
    /// How long `direct` connection records are kept after a member's control link drops, so the
    /// member can resume them when it reconnects (spec §2.6).
    pub resume_retention: Duration,
    pub link: ControlLinkConfig,
}

impl Default for BrokerOptions {
    fn default() -> Self {
        BrokerOptions {
            socket_mode: 0o600,
            request_timeout: Duration::from_secs(10),
            handshake_timeout: Duration::from_secs(10),
            ticket_lifetime: Duration::from_secs(30),
            resume_retention: Duration::from_secs(30),
            link: ControlLinkConfig::default(),
        }
    }
}

/// Broker events.
#[derive(Clone, Debug)]
pub enum BrokerEvent {
    MemberJoined(MemberInfo),
    MemberLeft(MemberInfo),
    ServicesChanged(MemberInfo),
}

enum BrokerSocket {
    Path(PathBuf),
    Listener(std::os::unix::net::UnixListener),
}

/// Builds and starts a [`Broker`].
pub struct BrokerBuilder {
    socket: BrokerSocket,
    data_path: Option<PathBuf>,
    listen_dir: Option<PathBuf>,
    policy: Arc<dyn BrokerPolicy>,
    providers: Vec<Arc<dyn SchemeProvider>>,
    broker_id: Option<NodeID>,
    options: BrokerOptions,
}

impl BrokerBuilder {
    /// Broker listening on the AF_UNIX path `socket`. By default the data socket is
    /// `<socket stem>-data.sock` and the listen directory `<socket stem>-listen` next to it.
    pub fn new(socket: impl Into<PathBuf>) -> BrokerBuilder {
        Self::with_socket(BrokerSocket::Path(socket.into()))
    }

    /// Broker on a pre-bound listener (socket activation, inherited listeners). The data path and
    /// listen directory default to locations next to the listener's path.
    pub fn with_listener(l: std::os::unix::net::UnixListener) -> BrokerBuilder {
        Self::with_socket(BrokerSocket::Listener(l))
    }

    fn with_socket(socket: BrokerSocket) -> BrokerBuilder {
        BrokerBuilder {
            socket,
            data_path: None,
            listen_dir: None,
            policy: Arc::new(DefaultPolicy::default()),
            providers: Vec::new(),
            broker_id: None,
            options: BrokerOptions::default(),
        }
    }

    /// Data socket for `relay` mode. Must be an absolute path. The default is next to the control
    /// socket.
    pub fn data_path(mut self, p: impl Into<PathBuf>) -> Self {
        self.data_path = Some(p.into());
        self
    }
    /// Private directory for `direct` listeners. Must be an absolute path. The default is next to
    /// the control socket.
    pub fn listen_dir(mut self, p: impl Into<PathBuf>) -> Self {
        self.listen_dir = Some(p.into());
        self
    }
    pub fn policy(mut self, p: Arc<dyn BrokerPolicy>) -> Self {
        self.policy = p;
        self
    }
    pub fn provider(mut self, p: Arc<dyn SchemeProvider>) -> Self {
        self.providers.push(p);
        self
    }
    pub fn broker_id(mut self, id: NodeID) -> Self {
        self.broker_id = Some(id);
        self
    }
    pub fn options(mut self, o: BrokerOptions) -> Self {
        self.options = o;
        self
    }

    /// Bind the sockets and start serving on the current tokio runtime.
    pub async fn start(self) -> RRResult<Broker> {
        let mode = self.options.socket_mode;
        let (control, control_path) = match self.socket {
            BrokerSocket::Path(p) => (bind_socket(&p, mode).await?, Some(std::path::absolute(&p)?)),
            BrokerSocket::Listener(l) => {
                let path = l.local_addr().ok().and_then(|a| a.as_pathname().map(Path::to_path_buf));
                l.set_nonblocking(true)?;
                (UnixListener::from_std(l)?, path.map(std::path::absolute).transpose()?)
            }
        };
        // Absolute, because members and child processes have their own working directory
        let base = control_path.clone().ok_or_else(|| {
            RRError::invalid_argument("data_path and listen_dir are required for unnamed listeners")
        });
        let stem = |suffix: &str| -> RRResult<PathBuf> {
            let b = base.clone()?;
            let name = b.file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
            Ok(b.with_file_name(format!("{name}{suffix}")))
        };
        let data_path = match self.data_path {
            Some(p) => p,
            None => stem("-data.sock")?,
        };
        check_absolute("Data socket", &data_path)?;
        let listen_dir = match self.listen_dir {
            Some(p) => p,
            None => stem("-listen")?,
        };
        check_listen_dir(&listen_dir)?;
        std::fs::create_dir_all(&listen_dir)?;
        std::fs::set_permissions(&listen_dir, std::fs::Permissions::from_mode(0o700))?;
        let data = bind_socket(&data_path, mode).await?;
        let (events, _) = broadcast::channel(256);
        let inner = Arc::new_cyclic(|w| Inner {
            self_weak: w.clone(),
            broker_id: self.broker_id.unwrap_or_else(NodeID::new_random),
            session: new_ticket(),
            control_path,
            data_path,
            listen_dir,
            policy: self.policy,
            providers: self.providers,
            options: self.options,
            state: Mutex::new(State::default()),
            events,
            closed: CancellationToken::new(),
            relayed_bytes: AtomicU64::new(0),
        });
        tokio::spawn(control_accept_loop(Arc::downgrade(&inner), control, inner.closed.clone()));
        tokio::spawn(data_accept_loop(Arc::downgrade(&inner), data, inner.closed.clone()));
        tokio::spawn(ticket_reaper(Arc::downgrade(&inner), inner.closed.clone()));
        Ok(Broker(inner))
    }
}

/// For paths sent to members, which use them from their own working directory.
fn check_absolute(what: &str, p: &Path) -> RRResult<()> {
    if !p.is_absolute() {
        return Err(RRError::invalid_argument(format!("{what} {} is not an absolute path", p.display())));
    }
    Ok(())
}

/// Members append a separator and `<16 characters>.sock` to the listen directory, and the result
/// must fit in `sun_path` (spec §3.2).
fn check_listen_dir(p: &Path) -> RRResult<()> {
    check_absolute("Listen directory", p)?;
    const MAX: usize = if cfg!(any(target_os = "linux", target_os = "android")) { 85 } else { 81 };
    if p.as_os_str().len() > MAX {
        return Err(RRError::system_resource(format!(
            "Listen directory {} is too long: {} bytes, the limit is {MAX}",
            p.display(),
            p.as_os_str().len()
        )));
    }
    Ok(())
}

async fn bind_socket(p: &Path, mode: u32) -> RRResult<UnixListener> {
    if p.as_os_str().len() > 107 {
        return Err(RRError::system_resource(format!("Socket path {} is too long", p.display())));
    }
    if p.exists() {
        // Stale socket from a crashed broker, or a live one?
        if UnixStream::connect(p).await.is_ok() {
            return Err(RRError::system_resource(format!("A broker is already listening on {}", p.display())));
        }
        let _ = std::fs::remove_file(p);
    }
    if let Some(d) = p.parent() {
        if !d.as_os_str().is_empty() {
            std::fs::create_dir_all(d)?;
        }
    }
    let l = UnixListener::bind(p)?;
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode))?;
    Ok(l)
}

/// A running broker. Cheap to clone.
#[derive(Clone)]
pub struct Broker(Arc<Inner>);

struct Inner {
    self_weak: Weak<Inner>,
    broker_id: NodeID,
    /// Random per broker start. Scopes connection ids (spec §2.6).
    session: String,
    control_path: Option<PathBuf>,
    data_path: PathBuf,
    listen_dir: PathBuf,
    policy: Arc<dyn BrokerPolicy>,
    providers: Vec<Arc<dyn SchemeProvider>>,
    options: BrokerOptions,
    state: Mutex<State>,
    events: broadcast::Sender<BrokerEvent>,
    closed: CancellationToken,
    relayed_bytes: AtomicU64,
}

#[derive(Default)]
struct State {
    next_member: u64,
    members: HashMap<u64, Arc<Member>>,
    next_conn: u64,
    conns: HashMap<u64, ConnRecord>,
    tickets: Vec<TicketSlot>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecordKind {
    /// Both members report the end of the stream with `ConnectionsClosed`.
    Direct,
    /// The record ends with its [`ProxyPair`].
    Relay,
    /// One end is a scheme provider. The record ends when the member leaves.
    Provider,
}

enum PartyState {
    /// On a member's current control link.
    Attached,
    /// The member's control link dropped at this time. It may resume the stream.
    Detached(Instant),
    /// The member reported that its side ended.
    Released,
}

struct Party {
    member: u64,
    nodeid: NodeID,
    state: PartyState,
}

impl Party {
    fn of(m: &MemberInfo) -> Party {
        Party {
            member: m.id,
            nodeid: m.nodeid,
            state: PartyState::Attached,
        }
    }
    fn attached_to(&self, member: u64) -> bool {
        self.member == member && matches!(self.state, PartyState::Attached)
    }
}

impl State {
    /// Remove the unused tickets of these connections. Drop the result with the state unlocked.
    fn take_conn_tickets(&mut self, ids: &[u64]) -> Vec<TicketSlot> {
        let (gone, keep) = std::mem::take(&mut self.tickets)
            .into_iter()
            .partition(|t| ids.contains(&t.kind.conn_id()));
        self.tickets = keep;
        gone
    }
}

struct ConnRecord {
    kind: RecordKind,
    /// The member sides: requester and target, or only one of them with a provider.
    parties: Vec<Party>,
    cancel: CancellationToken,
}

impl ConnRecord {
    /// No side is attached, and none can resume any more.
    fn is_finished(&self, retention: Duration) -> bool {
        self.parties.iter().all(|p| match p.state {
            PartyState::Attached => false,
            PartyState::Detached(t) => t.elapsed() >= retention,
            PartyState::Released => true,
        })
    }
}

struct TicketSlot {
    ticket: Vec<u8>,
    expires: Instant,
    kind: SlotKind,
}

enum SlotKind {
    Pair { pair: Arc<ProxyPair>, side_a: bool },
    Takeover { conn_id: u64, sink: oneshot::Sender<TakeoverStream> },
    Incoming { conn_id: u64, sink: oneshot::Sender<UnixStream> },
}

impl SlotKind {
    fn conn_id(&self) -> u64 {
        match self {
            SlotKind::Pair { pair, .. } => pair.conn_id,
            SlotKind::Takeover { conn_id, .. } | SlotKind::Incoming { conn_id, .. } => *conn_id,
        }
    }
}

/// The two ends of a relayed stream. Held by its unused tickets and then by the pump; the
/// connection record goes when the last of them does. Never drop one with the state locked.
struct ProxyPair {
    broker: Weak<Inner>,
    conn_id: u64,
    cancel: CancellationToken,
    slots: Mutex<(Option<UnixStream>, Option<UnixStream>)>,
}

impl Drop for ProxyPair {
    fn drop(&mut self) {
        if let Some(b) = self.broker.upgrade() {
            b.state.lock().unwrap().conns.remove(&self.conn_id);
        }
    }
}

struct Member {
    id: u64,
    broker: Weak<Inner>,
    info: Mutex<MemberInfo>,
    link: OnceLock<Arc<ControlLink>>,
}

impl Member {
    fn info(&self) -> MemberInfo {
        self.info.lock().unwrap().clone()
    }
    fn link(&self) -> RRResult<Arc<ControlLink>> {
        self.link
            .get()
            .cloned()
            .filter(|l| !l.is_closed())
            .ok_or_else(|| RRError::connection("Member disconnected"))
    }
}

#[async_trait]
impl ControlHandler for Member {
    async fn handle_request(&self, _link: Arc<ControlLink>, req: MessageEntry) -> RRResult<Vec<MessageElement>> {
        let b = self.broker.upgrade().ok_or_else(|| RRError::connection("Broker closed"))?;
        let me = b
            .state
            .lock()
            .unwrap()
            .members
            .get(&self.id)
            .cloned()
            .ok_or_else(|| RRError::connection("Member removed"))?;
        b.handle_member_request(&me, req).await
    }

    fn link_closed(&self, _link: &Arc<ControlLink>) {
        if let Some(b) = self.broker.upgrade() {
            b.remove_member(self.id);
        }
    }
}

fn attestation_elements(a: &Attestation, out: &mut Vec<MessageElement>) {
    if let Some(id) = a.nodeid {
        out.push(string_el("peer_nodeid", &id.to_string()));
    }
    if let Some(n) = &a.nodename {
        out.push(string_el("peer_nodename", n));
    }
    if let Some(u) = &a.username {
        out.push(string_el("peer_username", u));
    }
    out.push(u32_el("verified", a.verified as u32));
    if !a.attrs.is_empty() {
        out.push(string_map_el("attrs", &a.attrs));
    }
}

fn valid_nodename(s: &str) -> bool {
    let mut c = s.chars();
    matches!(c.next(), Some(f) if f.is_ascii_alphabetic())
        && c.all(|x| x.is_ascii_alphanumeric() || x == '_' || x == '.' || x == '-')
}

fn uuid_str(id: NodeID) -> String {
    id.to_string_no_braces()
}

impl Inner {
    fn member(&self, id: u64) -> Option<Arc<Member>> {
        self.state.lock().unwrap().members.get(&id).cloned()
    }

    fn provider_for(&self, scheme: &str) -> Option<Arc<dyn SchemeProvider>> {
        self.providers
            .iter()
            .find(|p| p.schemes().iter().any(|s| s == scheme))
            .cloned()
    }

    fn new_conn(&self, kind: RecordKind, parties: Vec<Party>) -> (u64, CancellationToken) {
        let mut st = self.state.lock().unwrap();
        loop {
            st.next_conn += 1;
            let id = st.next_conn;
            if id != 0 && !st.conns.contains_key(&id) {
                let cancel = self.closed.child_token();
                st.conns.insert(
                    id,
                    ConnRecord {
                        kind,
                        parties,
                        cancel: cancel.clone(),
                    },
                );
                return (id, cancel);
            }
        }
    }

    /// Forget a connection: cut it if it is relayed, and void its unused tickets.
    fn drop_conn(&self, id: u64) {
        let (rec, tickets) = {
            let mut st = self.state.lock().unwrap();
            (st.conns.remove(&id), st.take_conn_tickets(&[id]))
        };
        if let Some(c) = rec {
            c.cancel.cancel();
        }
        drop(tickets);
    }

    /// Error if connection `id` was revoked while it was being set up.
    fn check_not_revoked(&self, id: u64) -> RRResult<()> {
        if self.state.lock().unwrap().conns.contains_key(&id) {
            Ok(())
        } else {
            Err(RRError::connection("Connection was revoked"))
        }
    }

    /// `ConnectionsClosed`: release this member's side of its `direct` connections.
    fn connections_closed(&self, m: &MemberInfo, ids: &[u64]) {
        let mut st = self.state.lock().unwrap();
        for id in ids {
            let Some(c) = st.conns.get_mut(id).filter(|c| c.kind == RecordKind::Direct) else { continue };
            for p in c.parties.iter_mut().filter(|p| p.nodeid == m.nodeid) {
                p.state = PartyState::Released;
            }
            if c.is_finished(self.options.resume_retention) {
                st.conns.remove(id);
            }
        }
    }

    /// `ConnectionsResumed`: move the listed `direct` connections to the member's new control
    /// link and release the ones it no longer has. Returns the ids the member must close.
    fn connections_resumed(&self, m: &MemberInfo, ids: &[u64]) -> Vec<u64> {
        let mut st = self.state.lock().unwrap();
        let mut accepted = Vec::new();
        for (id, c) in st.conns.iter_mut().filter(|(_, c)| c.kind == RecordKind::Direct) {
            for p in c.parties.iter_mut().filter(|p| p.nodeid == m.nodeid) {
                match p.state {
                    PartyState::Released => {}
                    _ if ids.contains(id) => {
                        p.member = m.id;
                        p.state = PartyState::Attached;
                        accepted.push(*id);
                    }
                    PartyState::Detached(_) => p.state = PartyState::Released,
                    PartyState::Attached => {}
                }
            }
        }
        st.conns
            .retain(|_, c| c.kind != RecordKind::Direct || !c.is_finished(self.options.resume_retention));
        ids.iter().filter(|id| !accepted.contains(id)).copied().collect()
    }

    fn add_ticket(&self, ticket: Vec<u8>, kind: SlotKind) {
        let expires = Instant::now() + self.options.ticket_lifetime;
        self.state
            .lock()
            .unwrap()
            .tickets
            .push(TicketSlot { ticket, expires, kind });
    }

    /// Remove and return the slot for `t`. Compares every outstanding ticket in constant time.
    fn take_ticket(&self, t: &[u8]) -> Result<SlotKind, u16> {
        let mut st = self.state.lock().unwrap();
        let mut found = None;
        for (i, s) in st.tickets.iter().enumerate() {
            if constant_time_eq(&s.ticket, t) {
                found = Some(i);
            }
        }
        let Some(i) = found else {
            return Err(status::BAD_TICKET);
        };
        let s = st.tickets.swap_remove(i);
        if s.expires < Instant::now() {
            return Err(status::EXPIRED);
        }
        Ok(s.kind)
    }

    fn emit(&self, e: BrokerEvent) {
        let _ = self.events.send(e);
    }

    // ---------------------------------------------------------------------------------------
    // Members

    async fn accept_member(
        self: &Arc<Self>,
        mut s: UnixStream,
        inherited: bool,
        broker_identity: bool,
    ) -> RRResult<u64> {
        let peer = s.peer_cred().ok().map(|c| PeerCred {
            uid: c.uid(),
            gid: c.gid(),
            pid: c.pid(),
        });
        let req = broker_read_handshake(&mut s, self.options.handshake_timeout).await?;
        let r = self.join(&req, peer, inherited, broker_identity).await;
        let member_id = match &r {
            Ok((m, _)) => m.info().nodeid,
            Err(_) => NodeID::ANY,
        };
        let resp = r.as_ref().map(|(_, resp)| resp.clone()).map_err(|e| e.clone());
        let msg = ManagedConnectResponse::to_message(&resp, self.broker_id, member_id);
        let (m, _) = match r {
            Ok(v) => v,
            Err(e) => {
                tracing::info!("Broker refused member: {e}");
                let _ = write_frame(&mut s, &msg).await;
                return Err(e);
            }
        };
        if let Err(e) = write_frame(&mut s, &msg).await {
            self.remove_member(m.id);
            return Err(e);
        }
        let info = m.info();
        let h: Arc<dyn ControlHandler> = m.clone();
        let link = ControlLink::start(
            s,
            Arc::downgrade(&h),
            self.broker_id,
            String::new(),
            info.nodeid,
            self.options.link.clone(),
        );
        let _ = m.link.set(link.clone());
        if self.closed.is_cancelled() {
            link.close();
        }
        tracing::debug!("Broker member {} joined as {} ({})", m.id, info.nodeid, info.nodename);
        self.emit(BrokerEvent::MemberJoined(info));
        Ok(m.id)
    }

    async fn join(
        self: &Arc<Self>,
        req: &ManagedConnectRequest,
        peer: Option<PeerCred>,
        inherited: bool,
        broker_identity: bool,
    ) -> RRResult<(Arc<Member>, ManagedConnectResponse)> {
        let caps = capabilities::broker_answer(&req.capabilities)?;
        if req.schemes.is_empty() {
            return Err(RRError::invalid_argument("No schemes requested"));
        }
        for s in &req.schemes {
            if !is_valid_scheme(s) || is_reserved_scheme(s) {
                return Err(RRError::invalid_argument(format!("Invalid or reserved scheme \"{s}\"")));
            }
        }
        if !req.is_client() && !req.is_server() {
            return Err(RRError::invalid_argument("Invalid role"));
        }
        let join = MemberJoinInfo {
            request: req.clone(),
            peer,
            inherited,
        };
        let grant = self.policy.authenticate(&join).await?;
        let schemes: Vec<String> = grant
            .schemes
            .iter()
            .filter(|s| req.schemes.contains(s))
            .cloned()
            .collect();
        if schemes.is_empty() {
            return Err(RRError::permission_denied("No requested scheme was accepted"));
        }
        // A member keeps its own identity; otherwise it gets the requested or assigned one.
        // The response reports the registered identity for whatever the header lacked.
        // The broker identity member is registered with the broker's NodeID (spec 4.1).
        let designated = broker_identity || grant.broker_identity;
        let nodeid = if designated {
            let requested = req.nodeid.as_ref().map(|s| s.parse::<NodeID>()).transpose()?;
            if (!req.sender_node_id.is_any() && req.sender_node_id != self.broker_id)
                || requested.is_some_and(|r| r != self.broker_id)
            {
                return Err(RRError::permission_denied(
                    "The broker identity member must use the broker NodeID",
                ));
            }
            self.broker_id
        } else if !req.sender_node_id.is_any() {
            req.sender_node_id
        } else if let Some(s) = &req.nodeid {
            s.parse::<NodeID>()?
        } else {
            grant.assign_nodeid.unwrap_or_else(NodeID::new_random)
        };
        let assigned_id = req.sender_node_id.is_any().then_some(nodeid);
        let nodename = if !req.sender_node_name.is_empty() {
            req.sender_node_name.clone()
        } else if let Some(n) = &req.nodename {
            n.clone()
        } else if let Some(n) = &grant.assign_nodename {
            n.clone()
        } else {
            String::new()
        };
        let assigned_name = (req.sender_node_name.is_empty() && !nodename.is_empty()).then(|| nodename.clone());
        if nodeid.is_any() {
            return Err(RRError::invalid_argument("Invalid NodeID"));
        }
        if !nodename.is_empty() && !valid_nodename(&nodename) {
            return Err(RRError::invalid_argument(format!("\"{nodename}\" is an invalid NodeName")));
        }
        let info = MemberInfo {
            id: 0,
            nodeid,
            nodename: nodename.clone(),
            schemes: schemes.clone(),
            role_client: req.is_client(),
            role_server: req.is_server(),
            can_listen: req.has_member_capability(capabilities::CAN_LISTEN),
            peer,
            pid: req.pid,
            inherited,
            principal: grant.principal.clone(),
            attrs: grant.attrs.clone(),
            service_nonce: String::new(),
            exclusive: grant.exclusive,
            broker_identity: designated,
        };
        if !designated && nodeid == self.broker_id {
            return Err(RRError::node_id_in_use(&nodeid.to_string()));
        }
        let m = {
            let mut st = self.state.lock().unwrap();
            for o in st.members.values() {
                let oi = o.info.lock().unwrap();
                if oi.nodeid == nodeid {
                    return Err(RRError::node_id_in_use(&nodeid.to_string()));
                }
                if !nodename.is_empty() && oi.nodename == nodename {
                    return Err(RRError::node_name_in_use(&nodename));
                }
            }
            st.next_member += 1;
            let id = st.next_member;
            let m = Arc::new(Member {
                id,
                broker: self.self_weak.clone(),
                info: Mutex::new(MemberInfo { id, ..info }),
                link: OnceLock::new(),
            });
            st.members.insert(id, m.clone());
            m
        };
        let mut flags = Vec::new();
        if grant.exclusive {
            flags.push(robotraconteur_managed_proto::flags::EXCLUSIVE.to_string());
        }
        if grant.close_direct_on_broker_loss {
            flags.push(robotraconteur_managed_proto::flags::CLOSE_DIRECT_ON_BROKER_LOSS.to_string());
        }
        let resp = ManagedConnectResponse {
            capabilities: caps,
            schemes,
            nodeid: assigned_id.map(|i| i.to_string()),
            nodename: assigned_name,
            data_address: Some(self.data_path.to_string_lossy().to_string()),
            listen_dir: Some(self.listen_dir.to_string_lossy().to_string()),
            flags,
            session: Some(self.session.clone()),
            broker_id: self.broker_id,
        };
        Ok((m, resp))
    }

    fn remove_member(&self, id: u64) {
        let m = {
            let mut st = self.state.lock().unwrap();
            let Some(m) = st.members.remove(&id) else { return };
            // The member may reconnect and resume its direct streams. Relayed streams end on their
            // own.
            let now = Instant::now();
            for p in st.conns.values_mut().flat_map(|c| c.parties.iter_mut()) {
                if p.attached_to(id) {
                    p.state = PartyState::Detached(now);
                }
            }
            st.conns
                .retain(|_, c| c.kind != RecordKind::Provider || !c.is_finished(Duration::ZERO));
            m
        };
        if let Some(l) = m.link.get() {
            l.close();
        }
        let info = m.info();
        tracing::debug!("Broker member {} left", info.id);
        self.emit(BrokerEvent::MemberLeft(info));
    }

    async fn handle_member_request(self: &Arc<Self>, m: &Arc<Member>, req: MessageEntry) -> RRResult<Vec<MessageElement>> {
        match req.member_name.as_str() {
            ops::SERVICES_CHANGED => {
                let info = {
                    let mut i = m.info.lock().unwrap();
                    i.service_nonce = get_string(&req, "service_nonce");
                    i.clone()
                };
                self.emit(BrokerEvent::ServicesChanged(info));
                Ok(Vec::new())
            }
            ops::CONNECTIONS_CLOSED => {
                self.connections_closed(&m.info(), &get_u64_array(&req, "connection_ids"));
                Ok(Vec::new())
            }
            ops::CONNECTIONS_RESUMED => {
                let close = self.connections_resumed(&m.info(), &get_u64_array(&req, "connection_ids"));
                Ok(vec![u64_array_el("close_ids", &close)])
            }
            ops::QUERY_NODES => self.query_nodes(m, &req).await,
            ops::REQUEST_TRANSPORT_CONNECTION => self.request_connection(m, &req).await,
            _ => Err(RRError::member_not_found("Unknown ManagedNodeControl operation")),
        }
    }

    async fn query_nodes(self: &Arc<Self>, m: &Arc<Member>, req: &MessageEntry) -> RRResult<Vec<MessageElement>> {
        let me = m.info();
        let schemes: Vec<String> = get_string_list(req, "schemes")
            .into_iter()
            .filter(|s| me.schemes.contains(s))
            .collect();
        let mut rows: Vec<DirectoryEntry> = Vec::new();
        let broker = Broker(self.clone());
        for s in &schemes {
            if let Some(p) = self.provider_for(s) {
                rows.extend(p.query_nodes(&broker, &me, s).await);
                continue;
            }
            let members: Vec<MemberInfo> = self.state.lock().unwrap().members.values().map(|x| x.info()).collect();
            for o in members {
                if o.id == me.id || !o.role_server || !o.schemes.contains(s) || !self.policy.can_discover(&me, &o) {
                    continue;
                }
                rows.push(DirectoryEntry {
                    nodeid: o.nodeid,
                    nodename: o.nodename.clone(),
                    url: format!("{s}:///?nodeid={}", uuid_str(o.nodeid)),
                    service_nonce: o.service_nonce.clone(),
                });
            }
        }
        let col = |f: &dyn Fn(&DirectoryEntry) -> String| rows.iter().map(f).collect::<Vec<String>>();
        Ok(vec![
            string_list_el("nodeids", &col(&|r| r.nodeid.to_string())),
            string_list_el("nodenames", &col(&|r| r.nodename.clone())),
            string_list_el("urls", &col(&|r| r.url.clone())),
            string_list_el("service_nonces", &col(&|r| r.service_nonce.clone())),
        ])
    }

    /// The one member that matches `url`, among those `me` may see.
    fn find_target(&self, me: &MemberInfo, url: &ParsedConnectionUrl) -> RRResult<Arc<Member>> {
        let st = self.state.lock().unwrap();
        let mut found: Option<&Arc<Member>> = None;
        for o in st.members.values() {
            let i = o.info.lock().unwrap();
            if i.id == me.id || !i.role_server || !i.schemes.contains(&url.scheme) {
                continue;
            }
            if !url.nodeid.is_any() && i.nodeid != url.nodeid {
                continue;
            }
            if !url.nodename.is_empty() && i.nodename != url.nodename {
                continue;
            }
            if !self.policy.can_discover(me, &i) {
                continue;
            }
            if found.replace(o).is_some() {
                return Err(RRError::invalid_argument(
                    "The URL matches more than one member, add a nodeid or nodename",
                ));
            }
        }
        found.cloned().ok_or_else(|| RRError::node_not_found("Node not found"))
    }

    async fn request_connection(self: &Arc<Self>, a: &Arc<Member>, req: &MessageEntry) -> RRResult<Vec<MessageElement>> {
        let url_s = get_string(req, "url");
        let prefer_relay = get_string(req, "prefer") == modes::RELAY;
        let url = parse_connection_url(&url_s)?;
        let ai = a.info();
        if !ai.role_client {
            return Err(RRError::permission_denied("Member is not a client"));
        }
        if !ai.schemes.contains(&url.scheme) {
            return Err(RRError::permission_denied(format!("Scheme \"{}\" not granted to member", url.scheme)));
        }

        let b = match self.provider_for(&url.scheme) {
            Some(p) => match p.resolve(&Broker(self.clone()), &ai, &url).await? {
                Resolution::Member(id) => self.member(id).ok_or_else(|| RRError::node_not_found("Node not found"))?,
                Resolution::Takeover { peer, sink } => {
                    let (conn_id, _) = self.new_conn(RecordKind::Provider, vec![Party::of(&ai)]);
                    let t = new_ticket_bytes(MIN_TICKET_LEN);
                    self.add_ticket(t.clone(), SlotKind::Takeover { conn_id, sink });
                    let mut ret = vec![
                        string_el("mode", modes::RELAY),
                        string_el("address", &self.data_path.to_string_lossy()),
                        string_el("ticket", &encode_ticket(&t)),
                        u64_el("connection_id", conn_id),
                    ];
                    attestation_elements(&peer, &mut ret);
                    return Ok(ret);
                }
            },
            None => self.find_target(&ai, &url)?,
        };
        let bi = b.info();
        self.policy.authorize_connection(&ai, &bi, &url).await?;
        let mut mode = self.policy.choose_mode(&ai, &bi);
        if prefer_relay || !bi.can_listen {
            mode = Mode::Relay;
        }
        let blink = b.link()?;
        // A relay fallback stays within the time of one attempt, because A is waiting (spec §3.2)
        let deadline = Instant::now() + self.options.request_timeout;
        if mode == Mode::Direct {
            if let Some(ret) = self.direct_connection(&ai, &bi, &blink, &url_s).await? {
                return Ok(ret);
            }
        }
        let timeout = deadline.saturating_duration_since(Instant::now());
        self.relay_connection(&ai, &bi, &blink, &url_s, timeout).await
    }

    /// Register a connection and start its two messages: the `IncomingTransportConnection`
    /// request and the answer to the requester.
    fn begin_connection(
        &self,
        ai: &MemberInfo,
        bi: &MemberInfo,
        mode: Mode,
        url: &str,
    ) -> (u64, CancellationToken, Vec<MessageElement>, Vec<MessageElement>) {
        let kind = match mode {
            Mode::Direct => RecordKind::Direct,
            Mode::Relay => RecordKind::Relay,
        };
        let (conn_id, cancel) = self.new_conn(kind, vec![Party::of(ai), Party::of(bi)]);
        let mut inc = vec![
            string_el("mode", mode.as_str()),
            u64_el("connection_id", conn_id),
            string_el("url", url),
        ];
        attestation_elements(&self.policy.attest(ai, bi), &mut inc);
        let mut ret = vec![string_el("mode", mode.as_str()), u64_el("connection_id", conn_id)];
        attestation_elements(&self.policy.attest(bi, ai), &mut ret);
        (conn_id, cancel, inc, ret)
    }

    /// Arrange a `direct` stream. `None` if the target answered that it cannot: use relay mode.
    async fn direct_connection(
        &self,
        ai: &MemberInfo,
        bi: &MemberInfo,
        blink: &ControlLink,
        url: &str,
    ) -> RRResult<Option<Vec<MessageElement>>> {
        let (conn_id, _, mut inc, mut ret) = self.begin_connection(ai, bi, Mode::Direct, url);
        let t = encode_ticket(&new_ticket_bytes(MIN_TICKET_LEN));
        inc.push(string_el("ticket", &t));
        inc.push(string_el("listen_dir", &self.listen_dir.to_string_lossy()));
        ret.push(string_el("ticket", &t));
        let timeout = self.options.request_timeout;
        let r = match blink.request(ops::INCOMING_TRANSPORT_CONNECTION, inc, timeout).await {
            Ok(r) => r,
            Err(e) => {
                let revoked = self.check_not_revoked(conn_id);
                self.drop_conn(conn_id);
                revoked?;
                if blink.is_closed() || e.name == "RobotRaconteur.RequestTimeout" {
                    return Err(RRError::connection(format!("Target refused connection: {}", e.message)));
                }
                tracing::debug!("Target cannot accept a direct connection, using relay mode: {e}");
                return Ok(None);
            }
        };
        let addr = get_string(&r, "address");
        if !Path::new(&addr).starts_with(&self.listen_dir) {
            self.drop_conn(conn_id);
            return Err(RRError::connection("Target listened outside the broker listen directory"));
        }
        ret.push(string_el("address", &addr));
        self.check_not_revoked(conn_id)?;
        Ok(Some(ret))
    }

    async fn relay_connection(
        &self,
        ai: &MemberInfo,
        bi: &MemberInfo,
        blink: &ControlLink,
        url: &str,
        timeout: Duration,
    ) -> RRResult<Vec<MessageElement>> {
        let (conn_id, cancel, mut inc, mut ret) = self.begin_connection(ai, bi, Mode::Relay, url);
        let ta = new_ticket_bytes(MIN_TICKET_LEN);
        let tb = new_ticket_bytes(MIN_TICKET_LEN);
        let pair = Arc::new(ProxyPair {
            broker: self.self_weak.clone(),
            conn_id,
            cancel,
            slots: Mutex::new((None, None)),
        });
        self.add_ticket(ta.clone(), SlotKind::Pair { pair: pair.clone(), side_a: true });
        self.add_ticket(tb.clone(), SlotKind::Pair { pair, side_a: false });
        let data = self.data_path.to_string_lossy().to_string();
        inc.push(string_el("ticket", &encode_ticket(&tb)));
        inc.push(string_el("address", &data));
        ret.push(string_el("ticket", &encode_ticket(&ta)));
        ret.push(string_el("address", &data));
        if let Err(e) = blink.request(ops::INCOMING_TRANSPORT_CONNECTION, inc, timeout).await {
            self.drop_conn(conn_id);
            return Err(RRError::connection(format!("Target refused connection: {}", e.message)));
        }
        self.check_not_revoked(conn_id)?;
        Ok(ret)
    }

    // ---------------------------------------------------------------------------------------
    // Data path

    async fn handle_data(self: Arc<Self>, mut s: UnixStream) {
        let t = match server_read_preface(&mut s, Duration::from_secs(5)).await {
            Ok(PrefaceRead::Ticket(t)) => t,
            Ok(PrefaceRead::Reject(st)) => {
                let _ = server_write_preface_reply(&mut s, st).await;
                return;
            }
            Err(_) => return,
        };
        let slot = match self.take_ticket(&t) {
            Ok(k) => k,
            Err(st) => {
                let _ = server_write_preface_reply(&mut s, st).await;
                return;
            }
        };
        if server_write_preface_reply(&mut s, status::OK).await.is_err() {
            return;
        }
        match slot {
            SlotKind::Pair { pair, side_a } => {
                let both = {
                    let mut g = pair.slots.lock().unwrap();
                    if side_a {
                        g.0 = Some(s);
                    } else {
                        g.1 = Some(s);
                    }
                    if g.0.is_some() && g.1.is_some() {
                        Some((g.0.take().unwrap(), g.1.take().unwrap()))
                    } else {
                        None
                    }
                };
                if let Some((x, y)) = both {
                    let me = self.clone();
                    tokio::spawn(async move {
                        // holds the pair, and so the connection record, until the stream ends
                        pump(x, y, pair.cancel.clone(), &me.relayed_bytes).await;
                    });
                }
            }
            SlotKind::Takeover { conn_id, sink } => {
                let _ = sink.send(TakeoverStream { stream: s, connection_id: conn_id });
            }
            SlotKind::Incoming { sink, .. } => {
                let _ = sink.send(s);
            }
        }
    }

    fn close(&self) {
        if self.closed.is_cancelled() {
            return;
        }
        self.closed.cancel();
        let (members, tickets): (Vec<Arc<Member>>, Vec<TicketSlot>) = {
            let mut st = self.state.lock().unwrap();
            st.conns.clear();
            (st.members.values().cloned().collect(), std::mem::take(&mut st.tickets))
        };
        drop(tickets);
        for m in members {
            if let Some(l) = m.link.get() {
                l.close();
            }
        }
        if let Some(p) = &self.control_path {
            let _ = std::fs::remove_file(p);
        }
        let _ = std::fs::remove_file(&self.data_path);
    }
}

async fn pipe_one(
    mut r: tokio::net::unix::OwnedReadHalf,
    mut w: tokio::net::unix::OwnedWriteHalf,
    counter: &AtomicU64,
) -> std::io::Result<()> {
    let mut buf = vec![0u8; 65536];
    loop {
        let n = r.read(&mut buf).await?;
        if n == 0 {
            let _ = w.shutdown().await;
            return Ok(());
        }
        counter.fetch_add(n as u64, Ordering::Relaxed);
        w.write_all(&buf[..n]).await?;
    }
}

/// Pipe bytes both ways until both directions end, either side fails, or `cancel` fires.
async fn pump(a: UnixStream, b: UnixStream, cancel: CancellationToken, counter: &AtomicU64) {
    let (ar, aw) = a.into_split();
    let (br, bw) = b.into_split();
    let ab = pipe_one(ar, bw, counter);
    let ba = pipe_one(br, aw, counter);
    tokio::select! {
        _ = futures::future::try_join(ab, ba) => {}
        _ = cancel.cancelled() => {}
    }
}

async fn control_accept_loop(w: Weak<Inner>, l: UnixListener, closed: CancellationToken) {
    loop {
        let s = tokio::select! {
            r = l.accept() => match r { Ok((s, _)) => s, Err(e) => { tracing::warn!("Broker accept failed: {e}"); tokio::time::sleep(Duration::from_millis(100)).await; continue } },
            _ = closed.cancelled() => return,
        };
        let Some(b) = w.upgrade() else { return };
        tokio::spawn(async move {
            let _ = b.accept_member(s, false, false).await;
        });
    }
}

async fn data_accept_loop(w: Weak<Inner>, l: UnixListener, closed: CancellationToken) {
    loop {
        let s = tokio::select! {
            r = l.accept() => match r { Ok((s, _)) => s, Err(e) => { tracing::warn!("Broker data accept failed: {e}"); tokio::time::sleep(Duration::from_millis(100)).await; continue } },
            _ = closed.cancelled() => return,
        };
        let Some(b) = w.upgrade() else { return };
        tokio::spawn(b.handle_data(s));
    }
}

async fn ticket_reaper(w: Weak<Inner>, closed: CancellationToken) {
    let mut iv = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = iv.tick() => {}
            _ = closed.cancelled() => return,
        }
        let Some(b) = w.upgrade() else { return };
        let now = Instant::now();
        let expired: Vec<TicketSlot> = {
            let mut st = b.state.lock().unwrap();
            let (keep, gone): (Vec<_>, Vec<_>) = std::mem::take(&mut st.tickets).into_iter().partition(|t| t.expires >= now);
            st.tickets = keep;
            let retention = b.options.resume_retention;
            st.conns
                .retain(|_, c| c.kind != RecordKind::Direct || !c.is_finished(retention));
            gone
        };
        for t in expired {
            b.drop_conn(t.kind.conn_id());
        }
    }
}

impl Broker {
    pub fn broker_id(&self) -> NodeID {
        self.0.broker_id
    }
    /// Control socket path, if the broker has one.
    pub fn control_path(&self) -> Option<&Path> {
        self.0.control_path.as_deref()
    }
    pub fn data_path(&self) -> &Path {
        &self.0.data_path
    }
    pub fn listen_dir(&self) -> &Path {
        &self.0.listen_dir
    }
    pub fn is_closed(&self) -> bool {
        self.0.closed.is_cancelled()
    }
    /// Total bytes piped in `relay` mode.
    pub fn relayed_bytes(&self) -> u64 {
        self.0.relayed_bytes.load(Ordering::Relaxed)
    }
    pub fn subscribe(&self) -> broadcast::Receiver<BrokerEvent> {
        self.0.events.subscribe()
    }
    pub fn members(&self) -> Vec<MemberInfo> {
        let st = self.0.state.lock().unwrap();
        let mut v: Vec<MemberInfo> = st.members.values().map(|m| m.info()).collect();
        v.sort_by_key(|m| m.id);
        v
    }
    pub fn member(&self, id: u64) -> Option<MemberInfo> {
        self.0.member(id).map(|m| m.info())
    }
    pub fn find_member_by_name(&self, name: &str) -> Option<MemberInfo> {
        self.members().into_iter().find(|m| m.nodename == name)
    }
    pub fn find_member_by_id(&self, id: NodeID) -> Option<MemberInfo> {
        self.members().into_iter().find(|m| m.nodeid == id)
    }
    /// Number of tracked connections: relayed, pending and direct ones, including direct ones
    /// kept for a member that may reconnect.
    pub fn connection_count(&self) -> usize {
        self.0.state.lock().unwrap().conns.len()
    }

    /// Attach a member on an already connected socket the broker trusts (e.g. a socketpair end
    /// handed to a child process). Returns the member id once the handshake completes.
    pub async fn attach_inherited(&self, s: UnixStream) -> RRResult<u64> {
        self.0.accept_member(s, true, false).await
    }

    /// Attach the broker identity member (spec 4.1) on an already connected socket the broker
    /// trusts, such as a socketpair end used by the owner's own node. The member is registered
    /// with the broker's NodeID; clients reach it at
    /// `<scheme>:///?nodeid=<broker NodeID>&service=<name>`. Returns the member id.
    pub async fn attach_broker_identity(&self, s: UnixStream) -> RRResult<u64> {
        self.0.accept_member(s, true, true).await
    }

    /// The broker identity member, if one has joined.
    pub fn broker_member(&self) -> Option<MemberInfo> {
        self.find_member_by_id(self.0.broker_id)
    }

    /// Pull a member's service index (`GetLocalNodeServices`). Returns the raw response entry
    /// with the `services` and `service_nonce` elements.
    pub async fn get_member_services(&self, member: u64, scheme: Option<&str>) -> RRResult<MessageEntry> {
        let m = self.0.member(member).ok_or_else(|| RRError::node_not_found("No such member"))?;
        let mut els = Vec::new();
        if let Some(s) = scheme {
            els.push(string_el("scheme", s));
        }
        m.link()?
            .request(ops::GET_LOCAL_NODE_SERVICES, els, self.0.options.request_timeout)
            .await
    }

    /// Open an incoming connection to a member on behalf of a scheme provider (e.g. a remote
    /// mesh peer). The member dials back in `relay` mode; the returned stream carries Robot
    /// Raconteur framing in which the provider's remote side is the client and must send
    /// `CreateConnection`.
    pub async fn open_incoming(&self, member: u64, url: &str, peer: &Attestation) -> RRResult<(UnixStream, u64)> {
        let inner = &self.0;
        let m = inner.member(member).ok_or_else(|| RRError::node_not_found("No such member"))?;
        let mi = m.info();
        if !mi.role_server {
            return Err(RRError::connection("Member is not a server"));
        }
        let link = m.link()?;
        let (conn_id, _) = inner.new_conn(RecordKind::Provider, vec![Party::of(&mi)]);
        let t = new_ticket_bytes(MIN_TICKET_LEN);
        let (tx, rx) = oneshot::channel();
        inner.add_ticket(t.clone(), SlotKind::Incoming { conn_id, sink: tx });
        let mut inc = vec![
            string_el("mode", modes::RELAY),
            u64_el("connection_id", conn_id),
            string_el("url", url),
            string_el("ticket", &encode_ticket(&t)),
            string_el("address", &inner.data_path.to_string_lossy()),
        ];
        attestation_elements(peer, &mut inc);
        let timeout = inner.options.request_timeout;
        if let Err(e) = link.request(ops::INCOMING_TRANSPORT_CONNECTION, inc, timeout).await {
            inner.drop_conn(conn_id);
            return Err(e);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(s)) => Ok((s, conn_id)),
            _ => {
                inner.drop_conn(conn_id);
                Err(RRError::connection("Member did not dial back"))
            }
        }
    }

    /// Revoke connections: relayed streams are cut and both parties are told to close them
    /// (`CloseConnections`).
    pub async fn revoke(&self, conn_ids: &[u64]) {
        let inner = &self.0;
        let mut per_member: HashMap<u64, Vec<u64>> = HashMap::new();
        let tickets = {
            let mut st = inner.state.lock().unwrap();
            for id in conn_ids {
                if let Some(c) = st.conns.remove(id) {
                    c.cancel.cancel();
                    // A detached side learns of it when it resumes (spec §2.6)
                    for p in c.parties.iter().filter(|p| matches!(p.state, PartyState::Attached)) {
                        per_member.entry(p.member).or_default().push(*id);
                    }
                }
            }
            st.take_conn_tickets(conn_ids)
        };
        drop(tickets);
        for (mid, ids) in per_member {
            if let Some(m) = inner.member(mid) {
                if let Ok(l) = m.link() {
                    let _ = l
                        .request(
                            ops::CLOSE_CONNECTIONS,
                            vec![u64_array_el("connection_ids", &ids)],
                            inner.options.request_timeout,
                        )
                        .await;
                }
            }
        }
    }

    /// Connection ids in which `member` takes part.
    pub fn member_connections(&self, member: u64) -> Vec<u64> {
        let st = self.0.state.lock().unwrap();
        let mut v: Vec<u64> = st
            .conns
            .iter()
            .filter(|(_, c)| c.parties.iter().any(|p| p.attached_to(member)))
            .map(|(k, _)| *k)
            .collect();
        v.sort();
        v
    }

    /// Disconnect a member's control link.
    pub fn disconnect_member(&self, member: u64) {
        self.0.remove_member(member);
    }

    /// `ROBOTRACONTEUR_MANAGED_BROKERS` entry for this broker's control socket.
    pub fn env_entry(&self, schemes: &[String], token: Option<&str>) -> Option<String> {
        let p = self.0.control_path.as_ref()?;
        Some(
            BrokerEnvEntry {
                schemes: schemes.to_vec(),
                target: BrokerTarget::Path(p.to_string_lossy().to_string()),
                token: token.map(String::from),
            }
            .to_string(),
        )
    }

    /// Stop accepting, close every member link and relayed stream, and remove the sockets.
    pub fn close(&self) {
        self.0.close();
    }

    /// Launch a child process attached to this broker over an inherited socketpair
    /// (`fd:<N>` entry appended to `ROBOTRACONTEUR_MANAGED_BROKERS`, see [`child_brokers_env`]).
    /// The child is trusted.
    #[cfg(feature = "spawn")]
    pub async fn spawn(
        &self,
        cmd: &mut tokio::process::Command,
        schemes: &[String],
    ) -> RRResult<tokio::process::Child> {
        use std::os::fd::AsRawFd;
        let (parent, child) = std::os::unix::net::UnixStream::pair()?;
        let fd = child.as_raw_fd();
        let entry = BrokerEnvEntry {
            schemes: schemes.to_vec(),
            target: BrokerTarget::Fd(fd),
            token: None,
        };
        let inherited = std::env::var(BROKERS_ENV_VAR).ok();
        cmd.env(BROKERS_ENV_VAR, child_brokers_env(inherited.as_deref(), &entry));
        // SAFETY: only async-signal-safe fcntl calls between fork and exec
        unsafe {
            cmd.pre_exec(move || {
                let flags = libc::fcntl(fd, libc::F_GETFD);
                if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let proc = cmd.spawn()?;
        drop(child);
        parent.set_nonblocking(true)?;
        let s = UnixStream::from_std(parent)?;
        let inner = self.0.clone();
        tokio::spawn(async move {
            if let Err(e) = inner.accept_member(s, true, false).await {
                tracing::info!("Spawned member failed to attach: {e}");
            }
        });
        Ok(proc)
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.close();
    }
}

