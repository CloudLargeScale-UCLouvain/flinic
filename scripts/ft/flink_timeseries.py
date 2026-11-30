"""Per-second Flink time series for the fault-tolerance experiment, as NPF TLOAD results.

Scrapes the JM/TM Prometheus reporter endpoints directly (the Prometheus server only scrapes every
15 s) plus the REST API. Counters restart from 0 with a new TaskManager: a negative delta is taken
as a reset, and the new value is the delta. Runs until NPF kills it.
"""
import re
import sys
import time

import requests

PORTS = range(9250, 9271)
REST = "http://localhost:8081"
LINE = re.compile(r'^(\w+)\{(.*)\}\s+(\S+)$')
OP = re.compile(r'operator_name="([^"]*)"')


def scrape():
    src, sink, restarts = 0.0, 0.0, None
    for port in PORTS:
        try:
            text = requests.get(f"http://localhost:{port}/metrics", timeout=0.3).text
        except requests.RequestException:
            continue
        for line in text.splitlines():
            m = LINE.match(line)
            if not m:
                continue
            name, labels, value = m.groups()
            if name == "flink_jobmanager_job_numRestarts":
                restarts = float(value)
                continue
            op = OP.search(labels)
            if not op:
                continue
            op = op.group(1)
            if name == "flink_taskmanager_job_task_operator_numRecordsOut" and op.startswith("Source"):
                src += float(value)
            elif name == "flink_taskmanager_job_task_operator_numRecordsIn" and "Writer" in op:
                sink += float(value)
    return src, sink, restarts


def job_state():
    try:
        jobs = requests.get(f"{REST}/jobs/overview", timeout=0.5).json()["jobs"]
        live = [j for j in jobs if j["state"] not in ("CANCELED", "FINISHED", "FAILED")]
        if not live:
            return None, 0, 0
        job = live[0]
        running = 1 if job["state"] == "RUNNING" and job["tasks"]["running"] == job["tasks"]["total"] else 0
        ckpts = requests.get(f"{REST}/jobs/{job['jid']}/checkpoints", timeout=0.5).json()["counts"]["completed"]
        return job["jid"], running, ckpts
    except (requests.RequestException, KeyError, ValueError):
        return None, 0, 0


def delta(cur, prev):
    return cur if cur < prev else cur - prev


def main():
    t = 0
    prev_src, prev_sink, _ = scrape()
    next_tick = time.time() + 1
    while True:
        time.sleep(max(0.0, next_tick - time.time()))
        next_tick += 1
        t += 1
        src, sink, restarts = scrape()
        jid, running, ckpts = job_state()
        print(f"TLOAD-{t}-RESULT-FT-SRC-RATE {delta(src, prev_src):.0f}")
        print(f"TLOAD-{t}-RESULT-FT-SINK-RATE {delta(sink, prev_sink):.0f}")
        print(f"TLOAD-{t}-RESULT-FT-RUNNING {running}")
        print(f"TLOAD-{t}-RESULT-FT-CKPTS {ckpts}")
        if restarts is not None:
            print(f"TLOAD-{t}-RESULT-FT-RESTARTS {restarts:.0f}")
            print(f"RESULT-FT-NUM-RESTARTS {restarts:.0f}")
        sys.stdout.flush()
        prev_src, prev_sink = src, sink


if __name__ == "__main__":
    main()
