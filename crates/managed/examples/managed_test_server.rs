//! Interop helper: the ported C++ test service on a ManagedTransport member.
//!
//! `managed_test_server <broker socket> <scheme> <nodename>`; runs until stdin closes or
//! SIGINT/SIGTERM. Prints `READY` once attached.

use robotraconteur::RobotRaconteurNode;
use robotraconteur_managed::{ManagedTransport, ManagedTransportOptions};
use tokio::io::AsyncReadExt;

#[tokio::main]
async fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 4 {
        eprintln!("usage: managed_test_server <broker socket> <scheme> <nodename>");
        std::process::exit(2);
    }
    let node = RobotRaconteurNode::new();
    node.set_node_name(&a[3]).unwrap();
    let opts = ManagedTransportOptions {
        role_client: false,
        ..Default::default()
    };
    let t = ManagedTransport::new(&node, &a[1], &[a[2].as_str()], opts).unwrap();
    node.register_transport(t.clone());
    t.start().await.expect("could not attach to broker");
    robotraconteur_test::service_test::register_test_services(&node).unwrap();
    println!("READY {}", node.node_id());
    let stdin_eof = async {
        let mut stdin = tokio::io::stdin();
        let mut buf = [0u8; 64];
        while let Ok(n) = stdin.read(&mut buf).await {
            if n == 0 {
                break;
            }
        }
    };
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    tokio::select! {
        _ = stdin_eof => {}
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    node.shutdown().await;
}
