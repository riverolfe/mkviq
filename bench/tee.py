# stdin (ffmpeg mkv) -> stdout (unchanged bytes), logging cluster-timecode pass times.
import sys, time, json
from ebmlpass import Parser
log_path = sys.argv[1]
out = sys.stdout.buffer
rec = {}
p = Parser()
def on_tc(tc, t): rec[tc] = t
while True:
    chunk = sys.stdin.buffer.read(4096)
    if not chunk: break
    t = time.time()
    out.write(chunk); out.flush()
    p.feed(chunk, t, on_tc)
json.dump(rec, open(log_path, 'w'))
