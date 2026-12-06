//! Interop helper: the ported C++ test client over a ManagedTransport member.
//!
//! `managed_test_client <broker socket> <scheme> <nodename> [full2]` runs the full service
//! test against `<scheme>:///?nodename=<nodename>`. With `full2` it also runs the
//! RobotRaconteurTestService2 test. Exit code 0 on success.

use robotraconteur::RobotRaconteurNode;
use robotraconteur_managed::{ManagedTransport, ManagedTransportOptions};
use robotraconteur_test::{register_all_service_types, service_test_client};

#[tokio::main]
async fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 4 {
        eprintln!("usage: managed_test_client <broker socket> <scheme> <nodename> [full2]");
        std::process::exit(2);
    }
    let node = RobotRaconteurNode::new();
    register_all_service_types(&node).unwrap();
    let opts = ManagedTransportOptions {
        role_server: false,
        ..Default::default()
    };
    let t = ManagedTransport::new(&node, &a[1], &[a[2].as_str()], opts).unwrap();
    node.register_transport(t.clone());
    t.start().await.expect("could not attach to broker");
    let base = format!("{}:///?nodename={}", a[2], a[3]);
    let r = async {
        // discovery through the broker must find the target
        let found = node.find_node_by_name(&a[3], &[a[2].as_str()]).await;
        if found.is_empty() {
            return Err(robotraconteur::RRError::node_not_found(format!("{} not discovered", a[3])));
        }
        service_test_client::run_full_test(
            &node,
            &format!("{base}&service=RobotRaconteurTestService"),
            &format!("{base}&service=RobotRaconteurTestService_auth"),
        )
        .await?;
        if a.get(4).map(String::as_str) == Some("full2") {
            service_test_client::run_full_test2(&node, &format!("{base}&service=RobotRaconteurTestService2")).await?;
        }
        Ok(())
    }
    .await;
    let infos = t.connections();
    node.shutdown().await;
    match r {
        Ok(()) => {
            println!("PASS (connections still open at end: {})", infos.len());
        }
        Err(e) => {
            eprintln!("FAIL: {e}");
            std::process::exit(1);
        }
    }
}
