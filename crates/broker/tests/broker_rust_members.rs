//! Rust broker ⇄ Rust members (robotraconteur-managed), running the ported C++ service tests
//! over a managed scheme.

use async_trait::async_trait;
use robotraconteur::transport::ParsedConnectionUrl;
use robotraconteur::{RRError, RRResult, RobotRaconteurNode};
use robotraconteur_managed_broker::*;
use robotraconteur_managed::{ManagedTransport, ManagedTransportOptions};
use robotraconteur_test::{register_all_service_types, service_test, service_test_client};
use std::sync::Arc;
use std::time::Duration;

const SCHEME: &str = "rr+workers";

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
}

struct Fixture {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
    broker: Broker,
}

async fn broker_with(policy: DefaultPolicy, opts: BrokerOptions) -> Fixture {
    init_tracing();
    let dir = tempfile::Builder::new().prefix("rrb").tempdir_in("/tmp").unwrap();
    let path = dir.path().join("broker.sock");
    let broker = BrokerBuilder::new(&path)
        .policy(Arc::new(policy))
        .options(opts)
        .start()
        .await
        .unwrap();
    Fixture { _dir: dir, path, broker }
}

async fn broker() -> Fixture {
    broker_with(DefaultPolicy::default(), BrokerOptions::default()).await
}

fn opts(role: &str) -> ManagedTransportOptions {
    let mut o = ManagedTransportOptions {
        reconnect_period: Some(Duration::from_millis(200)),
        ..Default::default()
    };
    o.role_client = role.contains("client");
    o.role_server = role.contains("server");
    o
}

async fn server(f: &Fixture, name: &str, o: ManagedTransportOptions) -> (RobotRaconteurNode, Arc<ManagedTransport>) {
    server_schemes(f, name, o, &[SCHEME]).await
}

async fn server_schemes(
    f: &Fixture,
    name: &str,
    o: ManagedTransportOptions,
    schemes: &[&str],
) -> (RobotRaconteurNode, Arc<ManagedTransport>) {
    let node = RobotRaconteurNode::new();
    if !name.is_empty() {
        node.set_node_name(name).unwrap();
    }
    let t = ManagedTransport::new(&node, &f.path, schemes, o).unwrap();
    node.register_transport(t.clone());
    t.start().await.unwrap();
    service_test::register_test_services(&node).unwrap();
    (node, t)
}

async fn client_schemes(f: &Fixture, schemes: &[&str]) -> (RobotRaconteurNode, Arc<ManagedTransport>) {
    let node = RobotRaconteurNode::new();
    register_all_service_types(&node).unwrap();
    let t = ManagedTransport::new(&node, &f.path, schemes, opts("client")).unwrap();
    node.register_transport(t.clone());
    t.start().await.unwrap();
    (node, t)
}

async fn client(f: &Fixture) -> (RobotRaconteurNode, Arc<ManagedTransport>) {
    client_schemes(f, &[SCHEME]).await
}

fn url(name: &str, svc: &str) -> String {
    format!("{SCHEME}:///?nodename={name}&service={svc}")
}

async fn full_test(c: &RobotRaconteurNode, name: &str) {
    service_test_client::run_full_test(c, &url(name, "RobotRaconteurTestService"), &url(name, "RobotRaconteurTestService_auth"))
        .await
        .unwrap();
    service_test_client::run_full_test2(c, &url(name, "RobotRaconteurTestService2"))
        .await
        .unwrap();
}

async fn ping(c: &RobotRaconteurNode, name: &str) -> RRResult<robotraconteur::ClientContext> {
    c.connect_service(&url(name, "RobotRaconteurTestService")).await
}

async fn wait_for(mut f: impl FnMut() -> bool, what: &str) {
    for _ in 0..200 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_test_direct() {
    let f = broker().await;
    let (_s, st) = server(&f, "managed_server", opts("server")).await;
    let (c, ct) = client(&f).await;
    full_test(&c, "managed_server").await;
    assert_eq!(f.broker.relayed_bytes(), 0, "direct mode must not pass through the broker");
    let _ctx = ping(&c, "managed_server").await.unwrap();
    let infos = ct.connections();
    assert!(!infos.is_empty());
    for i in &infos {
        assert_eq!(i.mode, "direct");
        assert!(i.is_verified(), "{i:?}");
        assert_eq!(i.attributes()["verified"], "true");
    }
    let sinfos = st.peer_info(c.node_id());
    assert!(!sinfos.is_empty());
    assert!(sinfos.iter().all(|i| i.is_verified() && !i.outbound));
    assert!(st.server_listen_urls_contains_scheme());
}

trait ListenUrls {
    fn server_listen_urls_contains_scheme(&self) -> bool;
}
impl ListenUrls for ManagedTransport {
    fn server_listen_urls_contains_scheme(&self) -> bool {
        use robotraconteur::transport::Transport;
        self.server_listen_urls().iter().any(|u| u.starts_with("rr+workers:///?nodeid="))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_test_relay_mode() {
    let f = broker_with(
        DefaultPolicy {
            force_relay: true,
            ..Default::default()
        },
        BrokerOptions::default(),
    )
    .await;
    let (_s, _) = server(&f, "managed_server", opts("server")).await;
    let (c, ct) = client(&f).await;
    full_test(&c, "managed_server").await;
    assert!(f.broker.relayed_bytes() > 0);
    assert!(ct.connections().iter().all(|i| i.mode == "relay"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cannot_listen_uses_relay_mode() {
    let f = broker().await;
    let mut o = opts("server");
    o.can_listen = false;
    let (_s, _) = server(&f, "managed_server", o).await;
    let (c, ct) = client(&f).await;
    let ctx = ping(&c, "managed_server").await.unwrap();
    let _ = ctx;
    assert!(f.broker.relayed_bytes() > 0);
    assert_eq!(ct.connections()[0].mode, "relay");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discovery_and_services() {
    let f = broker().await;
    let (s, _) = server(&f, "managed_server", opts("server")).await;
    let (c, _) = client(&f).await;
    let found = c
        .find_service_by_type("com.robotraconteur.testing.TestService1.testroot", &[SCHEME], Duration::from_secs(5))
        .await;
    let svc = found
        .iter()
        .find(|x| x.name == "RobotRaconteurTestService")
        .expect("service found through the broker");
    assert_eq!(svc.node_id, s.node_id());
    assert!(svc.connection_url[0].starts_with("rr+workers:///?nodeid="), "{:?}", svc.connection_url);
    let n = c.find_node_by_name("managed_server", &[SCHEME]).await;
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].node_id, s.node_id());
    // not visible on other transports
    assert!(c.find_node_by_id(s.node_id(), &["rr+local", "rr+tcp"]).await.is_empty());

    // the broker pulls the service index, and hears about changes
    let m = f.broker.find_member_by_name("managed_server").unwrap();
    let e = f.broker.get_member_services(m.id, None).await.unwrap();
    use robotraconteur::generated::RobotRaconteurServiceIndex as idx;
    let services = robotraconteur::value::unpack_map_int32(e.find_element("services").unwrap().data.clone(), |x| {
        robotraconteur::value::unpack_structure::<idx::ServiceInfo>(x)
    })
    .unwrap()
    .unwrap();
    assert!(services.values().flatten().any(|x| x.Name == "RobotRaconteurTestService"));
    let mut ev = f.broker.subscribe();
    let before = f.broker.find_member_by_name("managed_server").unwrap().service_nonce;
    s.close_service("RobotRaconteurTestService2").unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(BrokerEvent::ServicesChanged(i)) = ev.recv().await {
                if i.nodename == "managed_server" {
                    return i;
                }
            }
        }
    })
    .await
    .unwrap();
    assert_ne!(got.service_nonce, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn token_and_identity() {
    let f = broker_with(
        DefaultPolicy {
            token: Some("s3cret".into()),
            exclusive: true,
            assign_nodename_prefix: Some("worker".into()),
            ..Default::default()
        },
        BrokerOptions::default(),
    )
    .await;
    // wrong token
    let node = RobotRaconteurNode::new();
    let t = ManagedTransport::new(&node, &f.path, &[SCHEME], opts("server")).unwrap();
    let e = t.start().await.unwrap_err();
    assert_eq!(e.name, "RobotRaconteur.AuthenticationError", "{e}");
    // right token, no name: the broker assigns one
    let mut o = opts("client,server");
    o.token = Some("s3cret".into());
    let node = RobotRaconteurNode::new();
    let t = ManagedTransport::new(&node, &f.path, &[SCHEME], o.clone()).unwrap();
    node.register_transport(t.clone());
    t.start().await.unwrap();
    assert_eq!(node.node_name(), "worker1");
    assert!(t.is_exclusive_requested());
    assert_eq!(t.broker_node_id(), Some(f.broker.broker_id()));
    // a second member may not claim the same name
    let node2 = RobotRaconteurNode::new();
    node2.set_node_name("worker1").unwrap();
    let t2 = ManagedTransport::new(&node2, &f.path, &[SCHEME], o.clone()).unwrap();
    let e = t2.start().await.unwrap_err();
    assert!(e.message.contains("worker1"), "{e}");
    // nor the same NodeID
    let node3 = RobotRaconteurNode::new();
    node3.set_node_id(node.node_id());
    let t3 = ManagedTransport::new(&node3, &f.path, &[SCHEME], o).unwrap();
    assert!(t3.start().await.is_err());
    // reserved and overlapping schemes are refused locally
    assert!(ManagedTransport::new(&node3, &f.path, &["rr+tcp"], opts("client")).is_err());
    assert!(ManagedTransport::new(&node, &f.path, &[SCHEME], opts("client")).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocation() {
    for relay in [false, true] {
        let f = broker_with(
            DefaultPolicy {
                force_relay: relay,
                ..Default::default()
            },
            BrokerOptions::default(),
        )
        .await;
        let (_s, _) = server(&f, "managed_server", opts("server")).await;
        let (c, _) = client(&f).await;
        let ctx = ping(&c, "managed_server").await.unwrap();
        let m = f.broker.find_member_by_name("managed_server").unwrap();
        let ids = f.broker.member_connections(m.id);
        assert_eq!(ids.len(), 1);
        f.broker.revoke(&ids).await;
        let tok = ctx.closed_token();
        tokio::time::timeout(Duration::from_secs(5), tok.cancelled())
            .await
            .unwrap_or_else(|_| panic!("revoked connection still open (relay mode {relay})"));
    }
}

struct NoRequests;
#[async_trait]
impl proto::ControlHandler for NoRequests {
    async fn handle_request(
        &self,
        _l: Arc<proto::ControlLink>,
        _r: robotraconteur::message::MessageEntry,
    ) -> RRResult<Vec<robotraconteur::message::MessageElement>> {
        Err(RRError::member_not_found("no operations"))
    }
}

/// A client member that only speaks the control protocol, so a test can stop between the
/// broker's answer and the dial.
async fn raw_client(f: &Fixture) -> Arc<proto::ControlLink> {
    let mut s = tokio::net::UnixStream::connect(&f.path).await.unwrap();
    let req = proto::ManagedConnectRequest {
        capabilities: proto::capabilities::member_offer(0),
        schemes: vec![SCHEME.into()],
        role: "client".into(),
        ..Default::default()
    };
    let r = proto::member_handshake(&mut s, &req, Duration::from_secs(5)).await.unwrap();
    assert!(r.session.is_some_and(|s| s.len() >= 32));
    let any = robotraconteur::NodeID::ANY;
    proto::ControlLink::start_owned(s, Arc::new(NoRequests), any, String::new(), r.broker_id, Default::default())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocation_of_pending_direct_stream() {
    let f = broker().await;
    let (_s, st) = server(&f, "managed_server", opts("server")).await;
    let raw = raw_client(&f).await;
    let ask = || raw.request(
        proto::ops::REQUEST_TRANSPORT_CONNECTION,
        vec![proto::string_el("url", &url("managed_server", "RobotRaconteurTestService"))],
        Duration::from_secs(5),
    );

    // Revoked while the listener waits: the listener goes away
    let r = ask().await.unwrap();
    let (id, addr) = (proto::get_u64(&r, "connection_id", 0), proto::get_string(&r, "address"));
    assert!(std::path::Path::new(&addr).exists());
    f.broker.revoke(&[id]).await;
    wait_for(|| !std::path::Path::new(&addr).exists(), "the listener to be removed").await;
    assert!(tokio::net::UnixStream::connect(&addr).await.is_err());

    // Revoked after the dial but before the preface: the ticket is refused
    let r = ask().await.unwrap();
    let (id, addr) = (proto::get_u64(&r, "connection_id", 0), proto::get_string(&r, "address"));
    let mut s = tokio::net::UnixStream::connect(&addr).await.unwrap();
    wait_for(|| !std::path::Path::new(&addr).exists(), "the accept").await;
    f.broker.revoke(&[id]).await;
    let ticket = proto::decode_ticket(&proto::get_string(&r, "ticket")).unwrap();
    assert!(proto::client_preface(&mut s, &ticket, Duration::from_secs(5)).await.is_err());
    assert!(st.connections().is_empty());
    assert_eq!(f.broker.connection_count(), 0);

    let m = f.broker.find_member_by_name("managed_server").unwrap();
    assert!(f.broker.member_connections(m.id).is_empty());
    raw.close();
}

/// `connect_in_background`: start before the broker exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connect_in_background() {
    init_tracing();
    let dir = tempfile::Builder::new().prefix("rrb").tempdir_in("/tmp").unwrap();
    let path = dir.path().join("broker.sock");
    let mut o = opts("client,server");
    o.connect_in_background = true;
    o.nodename = Some("late_server".into());
    let node = RobotRaconteurNode::new();
    let st = ManagedTransport::new(&node, &path, &[SCHEME], o.clone()).unwrap();
    node.register_transport(st.clone());
    service_test::register_test_services(&node).unwrap();
    let start = std::time::Instant::now();
    st.start().await.unwrap();
    assert_eq!(node.node_name(), "late_server");
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(!st.is_broker_connected());
    st.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let broker = BrokerBuilder::new(&path).start().await.unwrap();
    let f = Fixture { _dir: dir, path, broker };
    wait_for(|| st.is_broker_connected(), "the transport to connect").await;
    let (c, _ct) = client(&f).await;
    let _ctx = ping(&c, "late_server").await.unwrap();
    st.start().await.unwrap();
    assert_eq!(f.broker.members().len(), 2);

    let mut bad = o.clone();
    bad.reconnect_period = None;
    assert!(ManagedTransport::new(&node, &f.path, &["rr+other"], bad).is_err());
}

/// How [`StubServer`] answers a `direct` request.
enum DirectAnswer {
    Refuse,
    Address(String),
    /// Answers after the delay, then reports its own side closed.
    Slow(Duration, String),
}

/// A server member that only speaks the control protocol and records the requested modes.
struct StubServer {
    direct: DirectAnswer,
    modes: std::sync::Mutex<Vec<String>>,
}

#[async_trait]
impl proto::ControlHandler for StubServer {
    async fn handle_request(
        &self,
        l: Arc<proto::ControlLink>,
        r: robotraconteur::message::MessageEntry,
    ) -> RRResult<Vec<robotraconteur::message::MessageElement>> {
        if r.member_name != proto::ops::INCOMING_TRANSPORT_CONNECTION {
            return Err(RRError::member_not_found("unknown"));
        }
        let mode = proto::get_string(&r, "mode");
        self.modes.lock().unwrap().push(mode.clone());
        if mode == "relay" {
            return Ok(Vec::new());
        }
        match &self.direct {
            DirectAnswer::Refuse => Err(RRError::system_resource("cannot listen")),
            DirectAnswer::Address(a) => Ok(vec![proto::string_el("address", a)]),
            DirectAnswer::Slow(d, a) => {
                tokio::time::sleep(*d).await;
                let ids = vec![proto::u64_array_el("connection_ids", &[proto::get_u64(&r, "connection_id", 0)])];
                tokio::spawn(async move {
                    let _ = l.request(proto::ops::CONNECTIONS_CLOSED, ids, Duration::from_secs(5)).await;
                });
                Ok(vec![proto::string_el("address", a)])
            }
        }
    }
}

async fn stub_server(f: &Fixture, direct: DirectAnswer) -> (Arc<StubServer>, Arc<proto::ControlLink>) {
    let mut s = tokio::net::UnixStream::connect(&f.path).await.unwrap();
    let req = proto::ManagedConnectRequest {
        capabilities: proto::capabilities::member_offer(proto::capabilities::CAN_LISTEN),
        schemes: vec![SCHEME.into()],
        role: "server".into(),
        nodename: Some("stub".into()),
        ..Default::default()
    };
    let r = proto::member_handshake(&mut s, &req, Duration::from_secs(5)).await.unwrap();
    let h = Arc::new(StubServer { direct, modes: Default::default() });
    let any = robotraconteur::NodeID::ANY;
    let l = proto::ControlLink::start_owned(s, h.clone(), any, String::new(), r.broker_id, Default::default());
    (h, l)
}

/// The broker uses relay mode if the target cannot open a listener.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn target_listen_failure_uses_relay_mode() {
    let f = broker().await;
    let (stub, _sl) = stub_server(&f, DirectAnswer::Refuse).await;
    let raw = raw_client(&f).await;
    let r = raw
        .request(
            proto::ops::REQUEST_TRANSPORT_CONNECTION,
            vec![proto::string_el("url", &url("stub", "svc"))],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(proto::get_string(&r, "mode"), "relay");
    assert_eq!(*stub.modes.lock().unwrap(), ["direct", "relay"]);
    // only the relay record is left
    assert_eq!(f.broker.connection_count(), 1);
}

/// A connect error other than "listener not there" asks for relay mode without retries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreachable_listener_uses_relay_mode() {
    use robotraconteur::transport::{parse_connection_url, Transport};
    let f = broker().await;
    // ENOTDIR: the parent is a file
    let file = f.broker.listen_dir().join("file");
    std::fs::write(&file, b"").unwrap();
    let addr = file.join("x.sock").to_string_lossy().to_string();
    let (stub, _sl) = stub_server(&f, DirectAnswer::Address(addr)).await;
    let (_c, ct) = client(&f).await;
    let u = parse_connection_url(&url("stub", "svc")).unwrap();
    let start = std::time::Instant::now();
    let t = tokio::spawn(async move { ct.create_transport_connection(&u, 1).await.map(|_| ()) });
    wait_for(|| stub.modes.lock().unwrap().len() == 2, "the relay request").await;
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(*stub.modes.lock().unwrap(), ["direct", "relay"]);
    t.abort();
}

/// The member releases a stream whose answer arrives after the caller gave up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_connection_response_is_released() {
    use robotraconteur::transport::{parse_connection_url, Transport};
    let f = broker().await;
    let addr = f.broker.listen_dir().join("x.sock").to_string_lossy().to_string();
    let (stub, _sl) = stub_server(&f, DirectAnswer::Slow(Duration::from_millis(500), addr)).await;
    let (_c, ct) = client(&f).await;
    let u = parse_connection_url(&url("stub", "svc")).unwrap();
    let r = tokio::time::timeout(Duration::from_millis(200), ct.create_transport_connection(&u, 1)).await;
    assert!(r.is_err());
    assert_eq!(f.broker.connection_count(), 1);
    wait_for(|| f.broker.connection_count() == 0, "the record to be released").await;
    assert_eq!(*stub.modes.lock().unwrap(), ["direct"]);
    assert!(ct.is_broker_connected());
}

/// A client member that claims another NodeID on the stream than the one it registered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn target_checks_client_nodeid() {
    use robotraconteur::message::{read_message, write_message, Message, MessageEntryType};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn send(s: &mut tokio::net::UnixStream, id: robotraconteur::NodeID, t: MessageEntryType, name: &str) -> bool {
        let mut m = Message::new();
        m.header.sender_node_id = id;
        m.header.sender_endpoint = 1234;
        let e = m.add_entry(t, name);
        if t == MessageEntryType::ConnectClient {
            e.service_path = "RobotRaconteurTestService".into();
        }
        let _ = s.write_all(&write_message(&m, 2).unwrap()).await;
        let mut b = vec![0u8; 8];
        // The server closes the stream, or answers
        match tokio::time::timeout(Duration::from_secs(5), s.read_exact(&mut b)).await.expect("no answer") {
            Err(_) => false,
            Ok(_) => {
                let n = u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
                b.resize(n, 0);
                s.read_exact(&mut b[8..]).await.unwrap();
                read_message(&b).unwrap();
                true
            }
        }
    }

    for relay in [false, true] {
        let f = broker_with(DefaultPolicy { force_relay: relay, ..Default::default() }, BrokerOptions::default()).await;
        let (_s, _st) = server(&f, "managed_server", opts("server")).await;
        let raw = raw_client(&f).await;
        let me = f.broker.members().into_iter().find(|m| !m.role_server).unwrap().nodeid;
        let other = robotraconteur::NodeID::new_random();
        let open = || async {
            let r = raw
                .request(
                    proto::ops::REQUEST_TRANSPORT_CONNECTION,
                    vec![proto::string_el("url", &url("managed_server", "RobotRaconteurTestService"))],
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
            let mut s = tokio::net::UnixStream::connect(proto::get_string(&r, "address")).await.unwrap();
            let ticket = proto::decode_ticket(&proto::get_string(&r, "ticket")).unwrap();
            proto::client_preface(&mut s, &ticket, Duration::from_secs(5)).await.unwrap();
            s
        };
        const CREATE: &str = "CreateConnection";
        let mut s = open().await;
        assert!(send(&mut s, me, MessageEntryType::StreamOp, CREATE).await);
        assert!(send(&mut s, me, MessageEntryType::ConnectClient, "").await);
        // Another NodeID in CreateConnection, and after it
        assert!(!send(&mut open().await, other, MessageEntryType::StreamOp, CREATE).await);
        let mut s = open().await;
        assert!(send(&mut s, me, MessageEntryType::StreamOp, CREATE).await);
        assert!(!send(&mut s, other, MessageEntryType::ConnectClient, "").await);
        raw.close();
    }
}

/// Gives the node a name while the broker handles its handshake, as a second broker could.
struct RenamingPolicy {
    inner: DefaultPolicy,
    node: RobotRaconteurNode,
    joins: std::sync::atomic::AtomicU32,
}

#[async_trait]
impl BrokerPolicy for RenamingPolicy {
    async fn authenticate(&self, join: &MemberJoinInfo) -> RRResult<MemberGrant> {
        if self.joins.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            self.node.set_node_name("gained_name")?;
        }
        self.inner.authenticate(join).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identity_gained_during_handshake() {
    use std::os::fd::IntoRawFd;
    let dir = tempfile::Builder::new().prefix("rrb").tempdir_in("/tmp").unwrap();
    for inherited in [false, true] {
        let path = dir.path().join(format!("b{inherited}.sock"));
        let node = RobotRaconteurNode::new();
        let policy = Arc::new(RenamingPolicy {
            inner: DefaultPolicy { assign_nodename_prefix: Some("worker".into()), ..Default::default() },
            node: node.clone(),
            joins: Default::default(),
        });
        let broker = BrokerBuilder::new(&path).policy(policy.clone()).start().await.unwrap();
        if inherited {
            // Cannot repeat the handshake
            let s = std::os::unix::net::UnixStream::connect(&path).unwrap();
            // SAFETY: a fresh socket owned by nothing else
            let t = unsafe { ManagedTransport::from_fd(&node, s.into_raw_fd(), &[SCHEME], opts("server")) }.unwrap();
            assert!(t.start().await.is_err());
            continue;
        }
        let t = ManagedTransport::new(&node, &path, &[SCHEME], opts("server")).unwrap();
        t.start().await.unwrap();
        assert_eq!(policy.joins.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(node.node_name(), "gained_name");
        assert_eq!(broker.find_member_by_name("gained_name").unwrap().nodeid, node.node_id());
        wait_for(|| broker.members().len() == 1, "the first registration to end").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ambiguous_url_is_refused() {
    let f = broker().await;
    let (_s1, st1) = server(&f, "server_a", opts("server")).await;
    let (c, _ct) = client(&f).await;
    let any = format!("{SCHEME}:///?service=RobotRaconteurTestService");
    // One match is enough
    c.connect_service(&any).await.unwrap();
    let (_s2, _st2) = server(&f, "server_b", opts("server")).await;
    let e = c.connect_service(&any).await.unwrap_err();
    assert_eq!(e.name, "RobotRaconteur.InvalidArgument", "{e}");
    ping(&c, "server_a").await.unwrap();
    use robotraconteur::transport::Transport;
    Transport::close(&*st1);
    wait_for(|| f.broker.find_member_by_name("server_a").is_none(), "server_a to leave").await;
    c.connect_service(&any).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paths_sent_to_members_must_be_absolute() {
    let dir = tempfile::Builder::new().prefix("rrb").tempdir_in("/tmp").unwrap();
    let r = BrokerBuilder::new(dir.path().join("a.sock")).listen_dir("relative-listen").start().await;
    assert_eq!(r.err().unwrap().name, "RobotRaconteur.InvalidArgument");
    assert!(!std::path::Path::new("relative-listen").exists());
    let r = BrokerBuilder::new(dir.path().join("a.sock")).data_path("relative-data.sock").start().await;
    assert_eq!(r.err().unwrap().name, "RobotRaconteur.InvalidArgument");
    assert!(!std::path::Path::new("relative-data.sock").exists());

    // The defaults are absolute even if the control socket path is not
    let dir = tempfile::Builder::new().prefix("rrb").tempdir_in(".").unwrap();
    let path = std::path::Path::new(dir.path().file_name().unwrap()).join("b.sock");
    assert!(path.is_relative());
    let broker = BrokerBuilder::new(&path).start().await.unwrap();
    assert!(broker.listen_dir().is_absolute());
    assert!(broker.data_path().is_absolute());
    // and so is the path given to child processes
    let env = broker.env_entry(&[SCHEME.to_string()], None).unwrap();
    assert_eq!(env, format!("{SCHEME}@{}", std::path::absolute(&path).unwrap().display()));
    let f = Fixture { _dir: dir, path, broker };
    let (_s, _st) = server(&f, "managed_server", opts("server")).await;
    let (c, ct) = client(&f).await;
    let _ctx = ping(&c, "managed_server").await.unwrap();
    assert_eq!(ct.connections()[0].mode, "direct");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listen_dir_length() {
    let dir = tempfile::Builder::new().prefix("rrb").tempdir_in("/tmp").unwrap();
    let sized = |n: usize| {
        let base = dir.path().as_os_str().len() + 1;
        dir.path().join("d".repeat(n - base))
    };
    let too_long = sized(86);
    let r = BrokerBuilder::new(dir.path().join("a.sock")).listen_dir(&too_long).start().await;
    assert!(r.is_err());
    assert!(!too_long.exists());

    // The longest allowed directory works
    let path = dir.path().join("b.sock");
    let broker = BrokerBuilder::new(&path).listen_dir(sized(85)).start().await.unwrap();
    let f = Fixture { _dir: dir, path, broker };
    let (_s, _st) = server(&f, "managed_server", opts("server")).await;
    let (c, ct) = client(&f).await;
    let _ctx = ping(&c, "managed_server").await.unwrap();
    assert_eq!(ct.connections()[0].mode, "direct");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_records_end_with_the_stream() {
    let f = broker().await;
    let (_s, st) = server(&f, "managed_server", opts("server")).await;
    let (c, ct) = client(&f).await;
    for _ in 0..3 {
        let ctx = ping(&c, "managed_server").await.unwrap();
        assert_eq!(f.broker.connection_count(), 1);
        ctx.close().await.ok();
        wait_for(|| f.broker.connection_count() == 0, "the record to end").await;
    }
    assert!(st.is_broker_connected() && ct.is_broker_connected());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocation_after_control_link_reconnect() {
    for while_down in [false, true] {
        let f = broker().await;
        let (_s, st) = server(&f, "managed_server", opts("server")).await;
        let (c, ct) = client(&f).await;
        let ctx = ping(&c, "managed_server").await.unwrap();
        let sm = f.broker.find_member_by_name("managed_server").unwrap().id;
        let ids = f.broker.member_connections(sm);
        assert_eq!(ids.len(), 1);
        for m in f.broker.members() {
            f.broker.disconnect_member(m.id);
        }
        if while_down {
            f.broker.revoke(&ids).await;
        }
        wait_for(|| f.broker.members().len() == 2, "both members to reconnect").await;
        if !while_down {
            // both sides resume the stream on their new links
            wait_for(
                || f.broker.members().iter().all(|m| f.broker.member_connections(m.id) == ids),
                "the stream to be resumed",
            )
            .await;
            assert!(!ctx.closed_token().is_cancelled());
            f.broker.revoke(&ids).await;
        }
        wait_for(
            || st.connections().is_empty() && ct.connections().is_empty(),
            "both ends to close the revoked stream",
        )
        .await;
        assert_eq!(f.broker.connection_count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_of_lost_members_expire() {
    let f = broker_with(
        DefaultPolicy::default(),
        BrokerOptions {
            resume_retention: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .await;
    let mut o = opts("server");
    o.reconnect_period = None;
    let (_s, _st) = server(&f, "managed_server", o).await;
    let (c, ct) = client(&f).await;
    let _ctx = ping(&c, "managed_server").await.unwrap();
    for m in f.broker.members() {
        f.broker.disconnect_member(m.id);
    }
    assert_eq!(f.broker.connection_count(), 1);
    // the client resumes its side, so the record stays revocable
    wait_for(|| f.broker.members().len() == 1, "the client to reconnect").await;
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(f.broker.connection_count(), 1);
    f.broker.disconnect_member(f.broker.members()[0].id);
    use robotraconteur::transport::Transport;
    ct.close();
    wait_for(|| f.broker.connection_count() == 0, "the record to expire").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocation_ignores_ids_of_an_earlier_session() {
    let f = broker().await;
    let (_s, st) = server(&f, "managed_server", opts("server")).await;
    let (c, ct) = client(&f).await;
    let old = ping(&c, "managed_server").await.unwrap();
    let old_id = ct.connections()[0].connection_id;
    f.broker.close();
    wait_for(|| !st.is_broker_connected() && !ct.is_broker_connected(), "members to notice broker loss").await;
    let b2 = BrokerBuilder::new(&f.path).start().await.unwrap();
    wait_for(|| b2.members().len() == 2, "members to reconnect").await;
    // the new broker numbers its connections from the start again
    let c2 = client(&f).await;
    let new = ping(&c2.0, "managed_server").await.unwrap();
    assert_eq!(c2.1.connections()[0].connection_id, old_id);
    b2.revoke(&[old_id]).await;
    wait_for(|| new.closed_token().is_cancelled(), "the new stream to close").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!old.closed_token().is_cancelled());
    assert_eq!(st.connections().len(), 1);
    b2.close();
}

#[tokio::test]
async fn inherited_socket_is_close_on_exec() {
    use std::os::fd::IntoRawFd;
    let (_parent, child) = std::os::unix::net::UnixStream::pair().unwrap();
    let fd = child.into_raw_fd();
    let node = RobotRaconteurNode::new();
    // SAFETY: plain fcntl calls on a descriptor this test owns, then handed to the transport
    unsafe {
        assert_eq!(libc::fcntl(fd, libc::F_SETFD, 0), 0);
        let _t = ManagedTransport::from_fd(&node, fd, &[SCHEME], opts("server")).unwrap();
        assert_ne!(libc::fcntl(fd, libc::F_GETFD) & libc::FD_CLOEXEC, 0);
        // a descriptor that is not open is an error, not a crash
        assert!(ManagedTransport::from_fd(&node, 1_000_000, &["rr+other"], opts("server")).is_err());
    }
}

/// Child side of `environment_is_all_or_nothing`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn partial_environment_child() {
    if std::env::var("RR_BROKER_TEST_CHILD").is_err() {
        return;
    }
    let node = RobotRaconteurNode::new();
    node.set_node_name("partial").unwrap();
    assert!(ManagedTransport::create_from_environment(&node).await.is_err());
    // the instance that had started is closed while this process and its node live on
    tokio::time::sleep(Duration::from_secs(1)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn environment_is_all_or_nothing() {
    let f = broker().await;
    let mut ev = f.broker.subscribe();
    let start = std::time::Instant::now();
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "partial_environment_child", "--nocapture"])
        .env("RR_BROKER_TEST_CHILD", "1")
        .env(
            proto::BROKERS_ENV_VAR,
            format!("{SCHEME}@{};rr+missing@/nonexistent/broker.sock", f.path.display()),
        )
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut seen = Vec::new();
    while seen.len() < 2 {
        match tokio::time::timeout(Duration::from_secs(10), ev.recv()).await.unwrap().unwrap() {
            BrokerEvent::MemberJoined(_) => seen.push("joined"),
            BrokerEvent::MemberLeft(_) => seen.push("left"),
            _ => {}
        }
    }
    assert_eq!(seen, ["joined", "left"]);
    assert!(child.try_wait().unwrap().is_none(), "left before the child exited ({:?})", start.elapsed());
    assert!(child.wait().await.unwrap().success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_loss_and_reconnect() {
    for close_direct in [false, true] {
        let f = broker_with(
            DefaultPolicy {
                close_direct_on_broker_loss: close_direct,
                ..Default::default()
            },
            BrokerOptions::default(),
        )
        .await;
        let (_s, st) = server(&f, "managed_server", opts("server")).await;
        let (c, ct) = client(&f).await;
        let ctx = ping(&c, "managed_server").await.unwrap();
        f.broker.close();
        wait_for(|| !st.is_broker_connected() && !ct.is_broker_connected(), "members to notice broker loss").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(ctx.closed_token().is_cancelled(), close_direct, "close_direct_on_broker_loss={close_direct}");
        if !close_direct {
            // the direct connection still works
            let r = ctx.root_object_typed::<robotraconteur_test::com__robotraconteur__testing__TestService1::testroot_stub>();
            assert!(r.is_ok());
        }
        // a new broker on the same path: members reconnect
        let b2 = BrokerBuilder::new(&f.path).start().await.unwrap();
        wait_for(|| st.is_broker_connected() && ct.is_broker_connected(), "members to reconnect").await;
        assert!(b2.find_member_by_name("managed_server").is_some());
        let ctx2 = ping(&c, "managed_server").await.unwrap();
        drop(ctx2);
        b2.close();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn member_loss_cleans_up() {
    let f = broker().await;
    let mut ev = f.broker.subscribe();
    {
        let (s, t) = server(&f, "managed_server", opts("server")).await;
        assert_eq!(f.broker.members().len(), 1);
        use robotraconteur::transport::Transport;
        t.close();
        drop(s);
    }
    let left = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(BrokerEvent::MemberLeft(i)) = ev.recv().await {
                return i;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(left.nodename, "managed_server");
    assert!(f.broker.members().is_empty());
    let (c, _) = client(&f).await;
    let e = ping(&c, "managed_server").await.unwrap_err();
    assert_eq!(e.name, "RobotRaconteur.NodeNotFound", "{e}");
}

/// A provider for `rr+mesh` that forwards each request to a local member through
/// `Broker::open_incoming`, standing in for a remote peer.
struct LoopbackMesh;

#[async_trait]
impl SchemeProvider for LoopbackMesh {
    fn schemes(&self) -> Vec<String> {
        vec!["rr+mesh".into()]
    }
    async fn resolve(&self, broker: &Broker, _requester: &MemberInfo, url: &ParsedConnectionUrl) -> RRResult<Resolution> {
        let target = broker
            .find_member_by_name(&url.nodename)
            .ok_or_else(|| RRError::node_not_found("No such mesh node"))?;
        let (tx, rx) = tokio::sync::oneshot::channel::<TakeoverStream>();
        let b = broker.clone();
        let u = format!("rr+mesh:///?nodename={}&service={}", url.nodename, url.service);
        tokio::spawn(async move {
            let Ok(a) = rx.await else { return };
            let peer = Attestation {
                verified: false,
                username: Some("remote-user".into()),
                ..Default::default()
            };
            let Ok((s, _)) = b.open_incoming(target.id, &u, &peer).await else { return };
            let (mut a, mut s) = (a.stream, s);
            let _ = tokio::io::copy_bidirectional(&mut a, &mut s).await;
        });
        Ok(Resolution::Takeover {
            peer: Attestation {
                verified: false,
                nodeid: Some(target.nodeid),
                nodename: Some(target.nodename.clone()),
                ..Default::default()
            },
            sink: tx,
        })
    }
    async fn query_nodes(&self, broker: &Broker, _r: &MemberInfo, scheme: &str) -> Vec<DirectoryEntry> {
        broker
            .members()
            .into_iter()
            .filter(|m| m.role_server)
            .map(|m| DirectoryEntry {
                nodeid: m.nodeid,
                nodename: m.nodename.clone(),
                url: format!("{scheme}://site/?nodeid={}", m.nodeid.to_string_no_braces()),
                service_nonce: m.service_nonce.clone(),
            })
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheme_provider_takeover_and_open_incoming() {
    init_tracing();
    let dir = tempfile::Builder::new().prefix("rrb").tempdir_in("/tmp").unwrap();
    let path = dir.path().join("broker.sock");
    let broker = BrokerBuilder::new(&path).provider(Arc::new(LoopbackMesh)).start().await.unwrap();
    let f = Fixture { _dir: dir, path, broker };
    let (s, st) = server_schemes(&f, "meshnode", opts("server"), &[SCHEME, "rr+mesh"]).await;
    let (c, ct) = client_schemes(&f, &["rr+mesh"]).await;
    let ctx = c
        .connect_service("rr+mesh://site/?nodename=meshnode&service=RobotRaconteurTestService")
        .await
        .unwrap();
    assert_eq!(ctx.remote_node_id(), s.node_id());
    let info = &ct.connections()[0];
    assert_eq!(info.mode, "relay");
    assert!(!info.is_verified());
    let sinfo = st.peer_info(c.node_id());
    assert_eq!(sinfo[0].peer_username, "remote-user");
    assert_eq!(sinfo[0].scheme, "rr+mesh");
    // discovery through the provider
    let n = c.find_node_by_name("meshnode", &["rr+mesh"]).await;
    assert_eq!(n.len(), 1);
    assert!(n[0].connection_url[0].starts_with("rr+mesh://site"), "{:?}", n[0].connection_url);
    assert!(n[0].connection_url[0].contains(&s.node_id().to_string_no_braces()));
    service_test_client::run_full_test(
        &c,
        "rr+mesh://site/?nodename=meshnode&service=RobotRaconteurTestService",
        "rr+mesh://site/?nodename=meshnode&service=RobotRaconteurTestService_auth",
    )
    .await
    .unwrap();
}

/// Child side of `spawn_inherited_socket`: attaches through ROBOTRACONTEUR_MANAGED_BROKERS.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn spawned_child_worker() {
    if std::env::var("RR_BROKER_TEST_CHILD").is_err() {
        return;
    }
    let node = RobotRaconteurNode::new();
    node.set_node_name("child_worker").unwrap();
    let ts = ManagedTransport::create_from_environment(&node).await.unwrap();
    assert_eq!(ts.len(), 1);
    service_test::register_test_services(&node).unwrap();
    // run until the broker link goes away
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if !ts[0].is_broker_connected() {
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawn_inherited_socket() {
    let f = broker_with(
        DefaultPolicy {
            token: Some("required-for-path-members-only".into()),
            ..Default::default()
        },
        BrokerOptions::default(),
    )
    .await;
    let mut cmd = tokio::process::Command::new(std::env::current_exe().unwrap());
    cmd.args(["--ignored", "--exact", "spawned_child_worker", "--nocapture"])
        .env("RR_BROKER_TEST_CHILD", "1")
        .kill_on_drop(true);
    let mut child = f.broker.spawn(&mut cmd, &[SCHEME.to_string()]).await.unwrap();
    wait_for(|| f.broker.find_member_by_name("child_worker").is_some(), "spawned child to attach").await;
    let m = f.broker.find_member_by_name("child_worker").unwrap();
    assert!(m.inherited);
    // a path member needs the token
    let node = RobotRaconteurNode::new();
    register_all_service_types(&node).unwrap();
    let mut o = opts("client");
    o.token = Some("required-for-path-members-only".into());
    let t = ManagedTransport::new(&node, &f.path, &[SCHEME], o).unwrap();
    node.register_transport(t.clone());
    t.start().await.unwrap();
    let ctx = ping(&node, "child_worker").await.unwrap();
    assert_eq!(ctx.remote_node_id(), m.nodeid);
    drop(ctx);
    // closing the broker ends the child
    f.broker.disconnect_member(m.id);
    let st = tokio::time::timeout(Duration::from_secs(20), child.wait()).await.unwrap().unwrap();
    assert!(st.success(), "child exit status {st:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_identity() {
    use std::os::fd::IntoRawFd;
    let f = broker().await;
    let bid = f.broker.broker_id();

    // An ordinary member may not register the broker's NodeID
    let node = RobotRaconteurNode::new();
    node.set_node_id(bid);
    let t = ManagedTransport::new(&node, &f.path, &[SCHEME], opts("server")).unwrap();
    let e = t.start().await.unwrap_err();
    assert_eq!(e.name, "RobotRaconteur.NodeIDAlreadyInUse", "{e}");

    let (c, ct) = client(&f).await;
    let u = ct.broker_service_url("RobotRaconteurTestService").unwrap();
    assert_eq!(
        u,
        format!("{SCHEME}:///?nodeid={}&service=RobotRaconteurTestService", bid.to_string_no_braces())
    );
    assert!(ct.broker_service_url("a&b").is_err());
    // No broker identity member yet
    assert!(c.connect_service(&u).await.is_err());

    // The owner's node on a trusted socketpair: registered with the broker's NodeID
    async fn designated(f: &Fixture, name: &str) -> (RobotRaconteurNode, RRResult<Arc<ManagedTransport>>) {
        let (parent, child) = std::os::unix::net::UnixStream::pair().unwrap();
        parent.set_nonblocking(true).unwrap();
        let b = f.broker.clone();
        let attach = tokio::spawn(async move {
            b.attach_broker_identity(tokio::net::UnixStream::from_std(parent).unwrap())
                .await
        });
        let node = RobotRaconteurNode::new();
        node.set_node_name(name).unwrap();
        // A Rust node always has a NodeID: the owner gives its node the broker's
        node.set_node_id(f.broker.broker_id());
        // SAFETY: a fresh socketpair end owned by nothing else
        let t = unsafe { ManagedTransport::from_fd(&node, child.into_raw_fd(), &[SCHEME], opts("server")) }.unwrap();
        node.register_transport(t.clone());
        let r = t.start().await;
        let a = attach.await.unwrap();
        assert_eq!(r.is_ok(), a.is_ok());
        (node, r.map(|_| t))
    }
    let (snode, st) = designated(&f, "broker_node").await;
    st.unwrap();
    service_test::register_test_services(&snode).unwrap();
    assert_eq!(snode.node_id(), bid);
    let bm = f.broker.broker_member().unwrap();
    assert!(bm.broker_identity);
    assert_eq!(bm.nodename, "broker_node");

    let ctx = c.connect_service(&u).await.unwrap();
    let infos = ct.peer_info(bid);
    assert_eq!(infos.len(), 1);
    assert!(infos[0].is_verified());
    assert_eq!(infos[0].peer_nodeid, Some(bid));
    ctx.close().await.ok();

    // Only one broker identity member
    let (_n2, r2) = designated(&f, "broker_node2").await;
    let e = r2.err().unwrap();
    assert_eq!(e.name, "RobotRaconteur.NodeIDAlreadyInUse", "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_identity_refuses_other_nodeid() {
    let f = broker().await;
    let (parent, child) = std::os::unix::net::UnixStream::pair().unwrap();
    parent.set_nonblocking(true).unwrap();
    let b = f.broker.clone();
    let attach = tokio::spawn(async move {
        b.attach_broker_identity(tokio::net::UnixStream::from_std(parent).unwrap())
            .await
    });
    // A designated member that keeps another NodeID is refused
    let node = RobotRaconteurNode::new();
    use std::os::fd::IntoRawFd;
    // SAFETY: a fresh socketpair end owned by nothing else
    let t = unsafe { ManagedTransport::from_fd(&node, child.into_raw_fd(), &[SCHEME], opts("server")) }.unwrap();
    let e = t.start().await.unwrap_err();
    assert_eq!(e.name, "RobotRaconteur.PermissionDenied", "{e}");
    assert!(attach.await.unwrap().is_err());
    assert!(f.broker.broker_member().is_none());
}
