//! Embeddable Robot Raconteur **ManagedTransport** broker (spec: `managed_transport.md`).
//!
//! A broker serves one AF_UNIX control socket and one private namespace of members. Members are
//! nodes running a ManagedTransport instance (C++ `RobotRaconteur::ManagedTransport`, or the
//! Rust `robotraconteur-managed` crate). The broker routes Robot Raconteur connections between
//! them, either `direct` (member to member, broker off the data path) or `relay` (through the broker).
//!
//! ```no_run
//! # async fn f() -> robotraconteur::RRResult<()> {
//! use robotraconteur_managed_broker::{BrokerBuilder, DefaultPolicy};
//! use std::sync::Arc;
//! let broker = BrokerBuilder::new("/run/user/1000/myapp/broker.sock")
//!     .policy(Arc::new(DefaultPolicy { token: Some("secret".into()), ..Default::default() }))
//!     .start()
//!     .await?;
//! # Ok(()) }
//! ```
//!
//! Embedders customise behaviour with a [`BrokerPolicy`] (authentication, authorization, mode,
//! attestation) and [`SchemeProvider`]s (schemes whose targets live outside this broker, such as
//! `rr+mesh`).

#![allow(clippy::result_large_err)]

mod broker;
pub mod policy;
pub mod provider;

pub use broker::{Broker, BrokerBuilder, BrokerEvent, BrokerOptions};
pub use policy::{Attestation, BrokerPolicy, DefaultPolicy, MemberGrant, MemberInfo, MemberJoinInfo, Mode, PeerCred};
pub use provider::{DirectoryEntry, Resolution, SchemeProvider, TakeoverStream};
pub use robotraconteur_managed_proto as proto;
