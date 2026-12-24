#!/bin/bash
# End-to-end mkviq path latency: ffmpeg stdout -> tee -> publish -> relay -> view -> measure.
# Reports per-Cluster timecode arrival delay at the viewer for live Clusters.
set -e
cd "$(dirname "$0")"
BIN=../target/release/mkviq
[ -x "$BIN" ] || (cd .. && cargo build --release)
for i in 1 2 3; do
  rm -f mkviq.cert pubtimes.json viewtimes.json
  $BIN serve 4433 demo > serve.log 2>&1 & SRV=$!
  sleep 0.4
  (ffmpeg -hide_banner -loglevel error -re \
     -f lavfi -i testsrc2=size=640x360:rate=30 \
     -re -f lavfi -i sine=frequency=440 \
     -c:v libx264 -preset ultrafast -tune zerolatency -g 30 -keyint_min 30 \
     -c:a aac -f matroska -t 14 - \
   | python3 tee.py pubtimes.json | $BIN publish 127.0.0.1:4433 live demo) > pub.log 2>&1 & PUB=$!
  sleep 2
  ($BIN view 127.0.0.1:4433 live demo 2> view.log | python3 view_measure.py viewtimes.json) & VP=$!
  wait $PUB
  sleep 1.8 # viewer's measure goes idle and writes viewtimes.json
  # The viewer connection exits on QUIC idle timeout after the relay dies
  # (~30s); don't wait for it or each run stalls.
  kill $SRV 2>/dev/null || true
  echo "run$i: $(python3 compare.py)"
done
