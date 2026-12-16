#!/bin/bash
# C++ members <-> Rust broker (and Rust members), in direct and relay mode.
#
# Run inside the rr-quic-dev image with the racmesh directory mounted at /work:
#   podman run --rm --network=none -v ~/scratch/racmesh:/work:Z rr-quic-dev \
#       bash /work/robotraconteur-broker/scripts/interop-cxx.sh
# Needs: cargo build --workspace --examples (robotraconteur-broker) and the C++ test
# robotraconteur_test_managed_transport (build-mt).
set -u -o pipefail
RB=${RB:-/work/robotraconteur-broker/target/debug}
CXXTEST=${CXXTEST:-/work/build-mt/test/out_debug/bin/robotraconteur_test_managed_transport}
SCHEME=rr+workers
# Broker under test: the Rust broker by default; BROKER=/work/robotraconteur-managed-broker-py/bin/robotraconteur-managed-broker-py
# runs the same checks against the Python broker.
BROKER=${BROKER:-$RB/robotraconteur-managed-broker}
echo "broker: $BROKER"
fail=0
for MODE in direct relay; do
  D=$(mktemp -d /tmp/rri-XXXXXX)
  EXTRA=""
  [ "$MODE" = relay ] && EXTRA="--force-relay"
  RUST_LOG=info "$BROKER" --socket "$D/broker.sock" --scheme $SCHEME $EXTRA 2> "$D/broker.log" &
  BPID=$!
  for i in $(seq 100); do [ -S "$D/broker.sock" ] && break; sleep 0.05; done
  # keep the Rust server's stdin open until we close it
  mkfifo "$D/srv.in"
  "$RB/examples/managed_test_server" "$D/broker.sock" $SCHEME rust_server < "$D/srv.in" > "$D/srv.out" 2> "$D/srv.log" &
  SPID=$!
  exec 9> "$D/srv.in"
  for i in $(seq 200); do grep -q READY "$D/srv.out" 2>/dev/null && break; sleep 0.05; done
  echo "=== mode=$MODE"
  (cd /work/build-mt/test/cpp/service && \
   RR_MANAGED_INTEROP_BROKER="$D/broker.sock" RR_MANAGED_INTEROP_SCHEME=$SCHEME RR_MANAGED_INTEROP_MODE=$MODE \
   RR_MANAGED_INTEROP_RUST_SERVER=rust_server RR_MANAGED_INTEROP_RUST_CLIENT="$RB/examples/managed_test_client" \
   timeout 600 "$CXXTEST" --gtest_filter="ManagedTransportInterop.*" 2>&1 | grep -E -A4 "^\[|PASS|FAIL|Failure|error|exception" )
  rc=${PIPESTATUS[0]}
  [ $rc -ne 0 ] && fail=1
  # Rust client <-> Rust server via the same broker
  "$RB/examples/managed_test_client" "$D/broker.sock" $SCHEME rust_server full2 || fail=1
  echo "broker members seen:"; grep -c "joined" "$D/broker.log"
  exec 9>&-
  wait $SPID
  kill $BPID; wait $BPID 2>/dev/null
  if [ $fail -ne 0 ]; then echo "--- broker log"; tail -20 "$D/broker.log"; echo "--- server log"; tail -20 "$D/srv.log"; fi
  rm -rf "$D"
done
[ $fail -eq 0 ] && echo "INTEROP PASS" || echo "INTEROP FAIL"
exit $fail
