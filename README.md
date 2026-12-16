# robotraconteur-broker

Rust implementation of the Robot Raconteur **ManagedTransport** broker and a Rust member.
The protocol is specified in `../managed_transport_spec.md` (target: `robotraconteur_standards/draft/managed_transport.md`).
The C++ reference member is `RobotRaconteur::ManagedTransport` in RobotRaconteurCore.

| Crate | Contents |
|---|---|
| `crates/managed-proto` (`robotraconteur-managed-proto`) | Wire protocol shared by broker and member: tickets, preface, `ManagedConnect` handshake, `ControlLink` (requests, heartbeats), env var parsing |
| `crates/broker` (`robotraconteur-managed-broker`) | Embeddable broker library: `BrokerBuilder` → `Broker`, `trait BrokerPolicy` (+ `DefaultPolicy`: same uid + token), `trait SchemeProvider` (takeover streams, `open_incoming`, directory entries), events, revocation, `spawn` (feature) |
| `crates/broker-cli` (`robotraconteur-managed-broker-cli`, binary `robotraconteur-managed-broker`) | Standalone broker: CLI + TOML config, `[[spawn]]` members, trailing `-- command`, `--exit-with-parent` |
| `crates/managed` (`robotraconteur-managed`) | ManagedTransport member for the Rust node. Uses only the public API of the `robotraconteur` crate; intended to move into it as `transport/managed.rs` |

Depends on `~/scratch/rr_rust/robotraconteur_rust/crates/robotraconteur` by path (read-only).

## Build and test (podman, no network)

```
./podman-cargo.sh "cargo test --workspace"
./podman-cargo.sh "cargo build --workspace --examples"
```

`podman-cargo.sh` mounts this directory and rr_rust (read-only) into `rr-rust-dev`, keeps the crate
cache in `.cargo-home` and builds with `-j2`. `NET=1 ./podman-cargo.sh "cargo fetch"` is the only
step that needs the network.

C++ interop (C++ ⇄ Rust broker ⇄ Rust members, direct and relay mode), after building the
C++ test `robotraconteur_test_managed_transport` in `../build-mt`:

```
podman run --rm --network=none -v ~/scratch/racmesh:/work:Z rr-quic-dev \
    bash /work/robotraconteur-broker/scripts/interop-cxx.sh
```

Python, Java and .NET wrappers (Python <-> Python through the broker; Python, Java and .NET
clients -> Rust test server, direct and relay mode), after a Release build of RR with
`BUILD_PYTHON3`, `BUILD_JAVA` and `BUILD_NET` in `../build-full`, using the `rr-racmesh-dev`
image (`../container/Containerfile.dev`: SWIG 4.4.1, JDK, Mono):

```
podman run --rm --network=none -v ~/scratch/racmesh:/work:Z rr-racmesh-dev \
    bash /work/robotraconteur-broker/scripts/interop-wrappers.sh
```

## Using the broker

```
robotraconteur-managed-broker --socket $XDG_RUNTIME_DIR/app/broker.sock --scheme rr+workers -- ./main
```

launches `./main` with `ROBOTRACONTEUR_MANAGED_BROKERS=rr+workers@fd:N`; a C++ program attaches with
`ManagedTransport::CreateFromEnvironment(node)`, a Rust program with
`robotraconteur_managed::ManagedTransport::create_from_environment(&node)`.
Other processes of the same user attach by path (plus `--token` if set).

Embedding:

```rust
let broker = BrokerBuilder::new(path)
    .policy(Arc::new(MyPolicy))          // impl BrokerPolicy
    .provider(Arc::new(MeshProvider))    // impl SchemeProvider, e.g. rr+mesh in racmeshd
    .start()
    .await?;
```

Broker identity (spec §4.1): `broker.attach_broker_identity(stream)` attaches the owner's own node,
which is registered with the broker's NodeID; no other member may register it. A Rust node always
has a NodeID, so set it first: `node.set_node_id(broker.broker_id())`. A policy can designate a
member with `MemberGrant::broker_identity`. Clients use `ManagedTransport::broker_service_url(svc)`
(Rust) or `GetBrokerServiceURL(svc)` (C++).

## Status

Done: protocol crate, broker library (direct and relay mode, attestation,
revocation, broker loss/reconnect, scheme providers, spawn on inherited sockets), CLI, Rust member,
Rust tests (full ported service test in both modes), C++ interop.

Not done (plan phase 5 / later): out-of-process scheme providers in the exe, `mgmt-service`,
C ABI, `fd` mode. The Rust member cannot report attested identity for *inbound* connections through
`ServerRequestInfo::secure_peer_identity` until it moves into the `robotraconteur` crate (use
`ManagedTransport::peer_info`).
