//! Rust broker ⇄ Rust members (robotraconteur-managed), running the ported C++ service tests
//! over a managed scheme.

use async_trait::async_trait;
use robotraconteur::transport::ParsedConnectionUrl;
use robotraconteur::{RRError, RRResult, RobotRaconteurNode};
use robotraconteur_broker::*;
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
    assert_eq!(f.broker.proxied_bytes(), 0, "direct mode must not pass through the broker");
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
async fn full_test_broker_mode() {
    let f = broker_with(
        DefaultPolicy {
            force_broker_mode: true,
            ..Default::default()
        },
        BrokerOptions::default(),
    )
    .await;
    let (_s, _) = server(&f, "managed_server", opts("server")).await;
    let (c, ct) = client(&f).await;
    full_test(&c, "managed_server").await;
    assert!(f.broker.proxied_bytes() > 0);
    assert!(ct.connections().iter().all(|i| i.mode == "broker"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cannot_listen_uses_broker_mode() {
    let f = broker().await;
    let mut o = opts("server");
    o.can_listen = false;
    let (_s, _) = server(&f, "managed_server", o).await;
    let (c, ct) = client(&f).await;
    let ctx = ping(&c, "managed_server").await.unwrap();
    let _ = ctx;
    assert!(f.broker.proxied_bytes() > 0);
    assert_eq!(ct.connections()[0].mode, "broker");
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
    for force_broker in [false, true] {
        let f = broker_with(
            DefaultPolicy {
                force_broker_mode: force_broker,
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
            .unwrap_or_else(|_| panic!("revoked connection still open (broker mode {force_broker})"));
    }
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
    assert_eq!(info.mode, "broker");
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
