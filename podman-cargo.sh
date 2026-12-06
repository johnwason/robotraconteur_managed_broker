#!/bin/bash
# Run cargo in the rr-rust-dev image. rr_rust is mounted read-only.
# NET=1 enables networking (only needed for `cargo fetch`).
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
RACMESH="$(dirname "$HERE")"
RRRUST="$(dirname "$RACMESH")/rr_rust/robotraconteur_rust"
NETOPT="--network=none"
[ "${NET:-0}" = "1" ] && NETOPT=""
OFFLINE="true"
[ "${NET:-0}" = "1" ] && OFFLINE="false"
exec podman run --rm $NETOPT \
  -v "$RACMESH":/s/racmesh:Z \
  -v "$RRRUST":/s/rr_rust/robotraconteur_rust:ro \
  -e CARGO_HOME=/s/racmesh/robotraconteur-broker/.cargo-home \
  -e CARGO_TARGET_DIR=/s/racmesh/robotraconteur-broker/target \
  -e CARGO_BUILD_JOBS=2 \
  -e CARGO_NET_OFFLINE=$OFFLINE \
  -e RUST_BACKTRACE=1 \
  -e RUST_LOG \
  -w /s/racmesh/robotraconteur-broker \
  rr-rust-dev bash -c "export PATH=/usr/local/cargo/bin:\$PATH; $* "
