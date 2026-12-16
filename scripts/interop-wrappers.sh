#!/bin/bash
# Python, Java and .NET ManagedTransport wrappers <-> Rust broker and Rust test server,
# in direct and relay mode.
#
# Run inside the rr-racmesh-dev image with the racmesh directory mounted at /work:
#   podman run --rm --network=none -v ~/scratch/racmesh:/work:Z rr-racmesh-dev \
#       bash /work/robotraconteur-broker/scripts/interop-wrappers.sh
# Needs: cargo build --workspace --examples (robotraconteur-broker) and the full RR build with
# BUILD_PYTHON3, BUILD_JAVA and BUILD_NET in /work/build-full (Release).
set -u -o pipefail
RB=${RB:-/work/robotraconteur-broker/target/debug}
BUILD=${BUILD:-/work/build-full}
SRC=${SRC:-/work/robotraconteur}
SCHEME=rr+workers
# Broker under test: the Rust broker by default; BROKER=/work/robotraconteur-managed-broker-py/bin/robotraconteur-managed-broker-py
# runs the same checks against the Python broker.
BROKER=${BROKER:-$RB/robotraconteur-managed-broker}
echo "broker: $BROKER"
export PYTHONPATH="$BUILD/out/Python3:$SRC/test/python"
export ROBOTRACONTEUR_ROBDEF_PATH="$SRC/test/robdef"
JAVA_CMD=(java -cp "$BUILD/out/Java/RobotRaconteur.jar:$BUILD/test/out/Java/RobotRaconteurJavaTest.jar"
          -Djava.library.path="$BUILD/out/Java/" com.robotraconteur.javatest.RobotRaconteurJavaTest)
NET_CMD=(env LD_LIBRARY_PATH="$BUILD/out/NET/Native" mono "$BUILD/test/out/NET/RobotRaconteurNETTest.exe")
fail=0

run() {
  local name=$1
  shift
  echo "--- $name"
  if ! timeout 600 "$@" > /tmp/interop-step.log 2>&1; then
    echo "FAIL: $name"
    tail -40 /tmp/interop-step.log
    fail=1
  else
    grep -E "passed|failed|skipped|Managed peer|completed" /tmp/interop-step.log | tail -3
  fi
}

# Python <-> Python through the Rust broker (the test starts its own broker in both modes)
run "pytest test_managed_transport.py" env ROBOTRACONTEUR_TEST_MANAGED_BROKER="$BROKER" \
  python3 -m pytest -q -p no:cacheprovider "$SRC/test/python/RobotRaconteurTest/test_managed_transport.py"

for MODE in direct relay; do
  D=$(mktemp -d /tmp/rri-XXXXXX)
  EXTRA=""
  [ "$MODE" = relay ] && EXTRA="--force-relay"
  RUST_LOG=info "$BROKER" --socket "$D/broker.sock" --scheme $SCHEME $EXTRA 2> "$D/broker.log" &
  BPID=$!
  for i in $(seq 100); do [ -S "$D/broker.sock" ] && break; sleep 0.05; done
  mkfifo "$D/srv.in"
  "$RB/examples/managed_test_server" "$D/broker.sock" $SCHEME rust_server < "$D/srv.in" > "$D/srv.out" 2> "$D/srv.log" &
  SPID=$!
  exec 9> "$D/srv.in"
  for i in $(seq 200); do grep -q READY "$D/srv.out" 2>/dev/null && break; sleep 0.05; done
  echo "=== mode=$MODE"

  run "python client -> rust server" python3 - "$D/broker.sock" $SCHEME rust_server "$MODE" <<'EOF'
import sys
import RobotRaconteur as RR
from RobotRaconteur.Client import RRN
from RobotRaconteurTest.ServiceTestClient import ServiceTestClient
sock, scheme, server, mode = sys.argv[1:5]
t = RR.ManagedTransport(RRN, sock, [scheme], {"role": "client"})
RRN.RegisterTransport(t)
t.Start()
url = "%s:///?nodename=%s&service=RobotRaconteurTestService" % (scheme, server)
found = RRN.FindServiceByType("com.robotraconteur.testing.TestService1.testroot", [scheme])
assert any(f.NodeName == server for f in found), "discovery did not find the Rust server"
c = ServiceTestClient()
c.RunFullTest(url, url + "_auth")
o = RRN.ConnectService(url)
attrs = t.GetConnectionAttributes(o)
assert attrs["mode"] == mode, attrs
assert t.IsSecurePeerIdentityVerified(o)
print("Managed peer: " + t.GetSecurePeerIdentity(o) + " " + attrs["mode"])
RRN.DisconnectService(o)
t.Close()
print("Managed test completed")
EOF

  run "java client -> rust server" "${JAVA_CMD[@]}" managed "$D/broker.sock" $SCHEME rust_server
  run ".NET client -> rust server" "${NET_CMD[@]}" managed "$D/broker.sock" $SCHEME rust_server

  exec 9>&-
  wait $SPID
  kill $BPID; wait $BPID 2>/dev/null
  if [ $fail -ne 0 ]; then echo "--- broker log"; tail -20 "$D/broker.log"; echo "--- server log"; tail -20 "$D/srv.log"; fi
  rm -rf "$D"
done
[ $fail -eq 0 ] && echo "WRAPPER INTEROP PASS" || echo "WRAPPER INTEROP FAIL"
exit $fail
