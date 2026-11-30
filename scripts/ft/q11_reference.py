"""q11 reference output computed directly from the bid topic (batch Flink rejects session group windows).

q11: count of bids per bidder over 10 s event-time sessions. As in Flink, each bid opens [t, t+gap) and
windows that touch are merged (TimeWindow.intersects is inclusive), so a session goes on while the next bid
has t <= last + gap; its end is last + gap. Only sessions the streaming job could close are kept:
end <= its final watermark + 1 ms (the cutoff written by window_watermark.py).
Writes <out_dir>/reference.csv in Flink's CSV format: bidder,count,"start","end".
Usage: python3 q11_reference.py <bids.jsonl> <cutoff_file> <out_dir>
"""
import datetime
import json
import os
import sys
from collections import defaultdict

GAP_MS = 10_000
EPOCH = datetime.datetime(1970, 1, 1)


def to_ms(ts):
    return round((datetime.datetime.fromisoformat(ts) - EPOCH).total_seconds() * 1000)


def to_str(ms):
    # Flink's CSV TIMESTAMP(3): fraction only when non-zero
    s = (EPOCH + datetime.timedelta(milliseconds=ms)).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return s.rstrip("0").rstrip(".") if s.endswith("000") else s


def rotl(x, r):
    return ((x << r) | (x >> (32 - r))) & 0xFFFFFFFF


def fmix(h):
    h ^= h >> 16
    h = (h * 0x85ebca6b) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * 0xc2b2ae35) & 0xFFFFFFFF
    return h ^ (h >> 16)


def subtask_of(key, parallelism, max_parallelism=128):
    # Flink SQL's key -> subtask: BinaryRowData(key).hashCode() (murmur, seed 42, 16 bytes), then
    # KeyGroupRangeAssignment (MathUtils.murmurHash % maxParallelism). Same as rowdata_long_hashcode on the NIC.
    u = key & 0xFFFFFFFFFFFFFFFF
    h = 42
    for w in (0, 0, u & 0xFFFFFFFF, u >> 32):
        k = rotl((w * 0xcc9e2d51) & 0xFFFFFFFF, 15) * 0x1b873593 & 0xFFFFFFFF
        h = (rotl(h ^ k, 13) * 5 + 0xe6546b64) & 0xFFFFFFFF
    code = fmix(h ^ 16)
    k = rotl((code * 0xcc9e2d51) & 0xFFFFFFFF, 15) * 0x1b873593 & 0xFFFFFFFF
    code = fmix(((rotl(k, 13) * 5 + 0xe6546b64) & 0xFFFFFFFF) ^ 4)
    code = code - (1 << 32) if code >= 1 << 31 else code
    code = abs(code) if code != -(1 << 31) else 0
    return (code % max_parallelism) * parallelism // max_parallelism


bids_file, cutoff_file, out_dir = sys.argv[1:4]
with open(cutoff_file) as f:
    cutoff = to_ms(f.read().strip())
# Per-subtask cutoffs (watermark + 1 ms) when the job's window subtasks have their own watermarks
subtask_cutoff = {}
if os.path.exists(cutoff_file + ".subtasks"):
    with open(cutoff_file + ".subtasks") as f:
        subtask_cutoff = {int(i): int(w) + 1 for i, w in (line.split() for line in f)}

times = defaultdict(list)
n = 0
with open(bids_file) as f:
    for line in f:
        if not line.startswith("{"):
            continue
        bid = json.loads(line)
        times[bid["bidder"]].append(to_ms(bid["dateTime"]))
        n += 1
print(f"RESULT-FT-REF-INPUT {n}")

rows = 0
with open(os.path.join(out_dir, "reference.csv"), "w") as out:
    for bidder, ts in times.items():
        key_cutoff = subtask_cutoff[subtask_of(bidder, len(subtask_cutoff))] if subtask_cutoff else cutoff
        ts.sort()
        start, last, count = ts[0], ts[0], 0
        for t in ts + [None]:
            if t is not None and t <= last + GAP_MS:
                last, count = t, count + 1
                continue
            if last + GAP_MS <= key_cutoff:
                out.write(f'{bidder},{count},"{to_str(start)}","{to_str(last + GAP_MS)}"\n')
                rows += 1
            if t is not None:
                start, last, count = t, t, 1
print(f"reference: {rows} sessions from {n} bids, {len(times)} bidders, cutoff {to_str(cutoff)}")
