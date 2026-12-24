# Incremental EBML parser: calls on_tc(tc, walltime) when a Cluster's
# Timecode child has fully arrived.
class Parser:
    def __init__(self):
        self.buf = bytearray(); self.pos = 0
        self.state = 'top'
        self.remaining = 0
    def _vint_len(self, b):
        n = 1
        while n <= 8 and not (b & (0x80 >> (n - 1))): n += 1
        return n
    def _decode(self, b, p, is_id):
        first = b[p]; n = self._vint_len(first)
        v = first if is_id else (first & ((1 << (8 - n)) - 1) if n > 1 else first & 0x7f)
        for x in b[p + 1:p + n]: v = (v << 8) | x
        return v, n
    def feed(self, data, t, on_tc):
        self.buf += data
        while True:
            b = self.buf; p = self.pos
            if self.state == 'top':
                if len(b) - p < 1: break
                il = self._vint_len(b[p])
                if len(b) - p < il: break
                idv, _ = self._decode(b, p, True)
                sp = p + il
                if len(b) - sp < 1: break
                sl = self._vint_len(b[sp])
                if len(b) - sp < sl: break
                sz, _ = self._decode(b, sp, False)
                hdr = il + sl
                if idv == 0x1f43b675:
                    self.state = 'cluster'; self.remaining = sz; self.pos = p + hdr
                elif idv == 0x18538067:
                    self.pos = p + hdr  # Segment: unknown size in live streams; children follow
                else:
                    self.pos = p + hdr + sz
            else:
                if self.remaining <= 0:
                    self.state = 'top'; continue
                if len(b) - p < 1: break
                il = self._vint_len(b[p])
                if len(b) - p < il: break
                idv, _ = self._decode(b, p, True)
                sp = p + il
                if len(b) - sp < 1: break
                sl = self._vint_len(b[sp])
                if len(b) - sp < sl: break
                sz, _ = self._decode(b, sp, False)
                hdr = il + sl
                if len(b) - (p + hdr) < sz: break
                if idv == 0xe7:
                    on_tc(int.from_bytes(b[p + hdr:p + hdr + sz], 'big'), t)
                self.pos = p + hdr + sz
                self.remaining -= hdr + sz
        if self.pos > 65536:
            del self.buf[:self.pos]; self.pos = 0
