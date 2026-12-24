#!/bin/bash
# Relay forwarding latency with a paced synthetic publisher (each Cluster's
# bytes trickle over 200ms). Use the pre-chunk-streaming binary to compare.
set -e
cd "$(dirname "$0")"
BIN=../target/release/mkviq
[ -x "$BIN" ] || (cd .. && cargo build --release)
for i in 1 2 3; do
  rm -f mkviq.cert m.txt
  $BIN serve 4433 demo > serve.log 2>&1 & SRV=$!
  sleep 0.3
  T0=$(python3 -c 'import time; print(time.time())')
  (python3 pub_paced.py | $BIN publish 127.0.0.1:4433 live demo) > pub.log 2>&1 & PUB=$!
  sleep 1.0
  ($BIN view 127.0.0.1:4433 live demo 2> view.log | python3 measure.py "$T0" > m.txt) & VP=$!
  wait $PUB
  sleep 2.0 # measure.py exits after 1s idle
  # The viewer connection exits on QUIC idle timeout after the relay dies
  # (~30s); don't wait for it or each run stalls.
  kill $SRV 2>/dev/null || true
  echo "run$i: $(cat m.txt)"
done
