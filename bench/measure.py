# Read mkviq view's stdout for the paced synthetic publisher; record arrival
# latency per Cluster relative to publisher launch (T0) and Cluster timecode.
import sys, time, statistics, select, os
t0 = float(sys.argv[1])
def readn(n):
    out = b''
    while len(out) < n:
        b = os.read(0, n - len(out))
        if not b:
            raise EOFError
        out += b
    return out
def vint(d, p, is_id=False):
    b = d[p]; n = 1
    while n <= 8 and not (b & (0x80 >> (n-1))): n += 1
    v = b if is_id else (b & ((1 << (8-n)) - 1) if n > 1 else b & 0x7f)
    for x in d[p+1:p+n]: v = (v << 8) | x
    return v, n
def hdr():
    b = readn(1); n = 1
    while not (b[0] & (0x80 >> (n-1))): n += 1
    rid = b + readn(n-1)
    idv, _ = vint(rid, 0, True)
    sb = readn(1); m = 1
    while not (sb[0] & (0x80 >> (m-1))): m += 1
    szb = sb + readn(m-1)
    sz, _ = vint(szb, 0, False)
    return idv, sz, n + m
join = time.time()  # viewer connects around now; skip catch-up (pre-join) Clusters
lats = []
try:
    idv, sz, _ = hdr(); readn(sz)   # EBML header
    idv, sz, _ = hdr()              # Segment header (unknown size)
    while True:
        r, _, _ = select.select([0], [], [], 1.0)
        if not r:
            break                   # publisher done; viewer stays connected
        idv, sz, hl = hdr()
        if idv == 0x1f43b675:
            remaining = sz
            while remaining > 0:
                cid, csz, cl = hdr()
                if cid == 0xe7:
                    d = readn(csz)
                    tc = int.from_bytes(d, 'big')
                    if t0 + tc / 1000.0 >= join - 0.05:
                        lats.append((time.time() - t0) - tc / 1000.0)
                else:
                    readn(csz)
                remaining -= cl + csz
        else:
            readn(sz)
except (BrokenPipeError, OSError, EOFError):
    pass
if lats:
    s = sorted(lats)
    print(f"clusters={len(s)} mean={statistics.mean(s)*1000:.0f}ms median={statistics.median(s)*1000:.0f}ms p90={s[int(len(s)*0.9)]*1000:.0f}ms")
