# Pair publisher-side (tee.py) and viewer-side (view_measure.py) Cluster
# timestamps; report forwarding delay for live (non-catch-up) Clusters.
import sys, json, statistics
pub = {int(k): v for k, v in json.load(open('pubtimes.json')).items()}
v = json.load(open('viewtimes.json'))
join = v['join']
ds = sorted(t - pub[tc] for tc_s, t in v['tc'].items() if (tc := int(tc_s)) in pub and pub[tc] >= join - 0.05)
if not ds:
    print("no live clusters measured")
else:
    print(f"live clusters={len(ds)} min={ds[0]*1000:.1f}ms median={statistics.median(ds)*1000:.1f}ms mean={statistics.mean(ds)*1000:.1f}ms p90={ds[int(len(ds)*0.9)]*1000:.1f}ms max={ds[-1]*1000:.1f}ms")
