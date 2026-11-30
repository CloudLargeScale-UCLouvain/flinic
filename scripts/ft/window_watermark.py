"""Final watermark and late drops of a job's event-time window operator (fault-tolerance experiment).

Prints RESULT-FT-WATERMARK (ms) and RESULT-FT-LATE-DROPPED, and writes the cutoff for the batch reference
(watermark + 1 ms as a TIMESTAMP literal: a window fires once watermark >= end - 1) to <out_file>.
No window operator (e.g. q3): prints and writes nothing.
Usage: python3 window_watermark.py <job_id> <out_file>
"""
import datetime
import sys
import time

import requests

REST = "http://localhost:8081"
jid, out_file = sys.argv[1], sys.argv[2]

vertices = requests.get(f"{REST}/jobs/{jid}", timeout=5).json()["vertices"]
window = next((v for v in vertices if "Window" in v["name"]), None)
if window is None:
    sys.exit(0)
base = f"{REST}/jobs/{jid}/vertices/{window['id']}"

# The window operator's own metric (the vertex watermark is empty when it is chained behind the source).
# The REST metric list fills lazily (metric fetcher, ~10 s), so retry until it shows up.
for _ in range(60):
    metrics = [m["id"] for m in requests.get(f"{base}/subtasks/metrics", timeout=5).json()]
    wm_metric = next((m for m in metrics if "Window" in m and m.endswith(".currentInputWatermark")), None)
    if wm_metric:
        break
    time.sleep(1)
else:
    sys.exit("window watermark metric not found")
wm = int(requests.get(f"{base}/subtasks/metrics", params={"get": wm_metric, "agg": "min"}, timeout=5).json()[0]["min"])
print(f"RESULT-FT-WATERMARK {wm}")
# Per subtask too: chained behind the source (FliNIC, no shuffle), each subtask closes windows on its own watermark.
with open(out_file + ".subtasks", "w") as f:
    for i in range(window["parallelism"]):
        for _ in range(30):
            m = requests.get(f"{base}/subtasks/{i}/metrics", params={"get": wm_metric}, timeout=5).json()
            if m:
                break
            time.sleep(1)
        f.write(f"{i} {int(float(m[0]['value']))}\n")

names = [m for m in metrics if m.endswith("numLateRecordsDropped")]
late = 0
if names:
    for m in requests.get(f"{base}/subtasks/metrics", params={"get": ",".join(names), "agg": "sum"}, timeout=5).json():
        late += int(float(m["sum"]))
print(f"RESULT-FT-LATE-DROPPED {late}")

# No watermark yet (Long.MIN_VALUE): no window could fire, so the reference keeps nothing.
cutoff = datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=max(wm + 1, 0))
with open(out_file, "w") as f:
    f.write(cutoff.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3])
print(f"window {window['name'][:60]}: watermark {wm} -> reference keeps endtime <= {cutoff}")
