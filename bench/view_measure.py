# Read mkviq view's stdout; log per-Cluster arrival time (tc -> wall clock).
# Exits after 1.5s of silence (the viewer connection outlives the publisher).
import sys, time, json, select, os
from ebmlpass import Parser
rec = {}
p = Parser()
join = time.time()
def on_tc(tc, t): rec.setdefault(tc, t)
while True:
    r, _, _ = select.select([0], [], [], 1.5)
    if not r:
        break
    chunk = os.read(0, 4096)
    if not chunk:
        break
    p.feed(chunk, time.time(), on_tc)
json.dump({'join': join, 'tc': rec}, open(sys.argv[1], 'w'))
