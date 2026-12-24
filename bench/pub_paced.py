# Emit a synthetic live Matroska stream paced in real time: each Cluster's
# bytes trickle over 200ms (header+timecode first, rest 100ms later).
import sys, time
out = sys.stdout.buffer
def el(idb, payload):
    assert len(payload) < 0x1FFFFF
    hdr = idb
    if len(payload) < 127: hdr += bytes([0x80 | len(payload)])
    elif len(payload) < 0x3FFF: hdr += bytes([0x40 | (len(payload) >> 8), len(payload) & 0xFF])
    else: hdr += bytes([0x20 | (len(payload) >> 16), (len(payload) >> 8) & 0xFF, len(payload) & 0xFF])
    return hdr + payload
def sb(track, kf, payload):
    return el(b'\xA3', bytes([0x80 | track, 0, 0, 0x80 if kf else 0]) + payload)
init = el(b'\x1A\x45\xDF\xA3', el(b'\x42\x82', b'matroska'))
init += b'\x18\x53\x80\x67\x01\xFF\xFF\xFF\xFF\xFF\xFF\xFF'
init += el(b'\x15\x49\xA9\x66', el(b'\x2A\xD7\xB1', bytes([0x0F, 0x42, 0x40])))
video = el(b'\xD7', b'\x01') + el(b'\x83', b'\x01')
tracks = el(b'\xAE', video)
init += el(b'\x16\x54\xAE\x6B', tracks)

t0 = time.time()
out.write(init); out.flush()
N = 30
for i in range(N):
    tc = i * 200
    body_head = el(b'\xE7', tc.to_bytes(2, 'big')) + sb(1, i % 5 == 0, b'K' + b'\x00' * 998)
    body_tail = sb(2, True, b'A' + b'\x00' * 4998) * 4
    cluster = el(b'\x1F\x43\xB6\x75', body_head + body_tail)
    # pace: cluster i starts at t0 + i*0.2; first piece (header + timecode + first block) then rest 100ms later
    start = t0 + i * 0.2
    while time.time() < start: time.sleep(0.001)
    first = len(cluster) - len(body_tail)
    out.write(cluster[:first]); out.flush()
    while time.time() < start + 0.1: time.sleep(0.001)
    out.write(cluster[first:]); out.flush()
time.sleep(0.4)
