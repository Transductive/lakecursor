"""Run in a fresh Lakewatch container's PID and network namespaces, see docs/testing.md."""
import argparse
import http.client
import json
import time
from pathlib import Path

args = argparse.ArgumentParser()
args.add_argument("--readers", type=int, default=10000)
args.add_argument("--port", type=int, default=7878)
options = args.parse_args()
client = http.client.HTTPConnection("127.0.0.1", options.port, timeout=60)


def api(path, body=None):
    payload = None if body is None else json.dumps(body)
    client.request("GET" if body is None else "POST", "/api/v1/" + path, payload,
                   {"Content-Type": "application/json"})
    response = client.getresponse()
    data = json.load(response)
    if response.status != 200 or data.get("duplicate"):
        raise RuntimeError(data)
    return data


def rss():
    return next(int(s.split()[1]) for s in Path("/proc/1/status").read_text().splitlines()
                if s.startswith("VmRSS:"))


def sample(count):
    before = rss()
    start = time.monotonic()
    view = api("overview")
    elapsed = time.monotonic() - start
    assert len(view["consumers"]) == count
    after = rss()
    storage = api("storage")
    print(f'{count},{storage["reports"]},{storage["allocated_bytes"]},'
          f'{before},{after},{elapsed*1000:.1f}', flush=True)


if Path("/proc/1/comm").read_text().strip() != "lakewatch" or api("storage")["reports"]:
    raise SystemExit("Requires a fresh disposable Lakewatch PID namespace and empty store")
print("readers,reports,allocated_bytes,rss_before_kib,rss_after_kib,overview_ms")
sample(0)
base = {"dataset": "bench.orders", "format": "Iceberg"}
for i in range(1, 101):
    api("events", dict(base, event_id=f"snapshot-{i}", type="revision.observed",
                       revision=str(i), parent=str(i-1) if i > 1 else "", root=i == 1,
                       bytes=1000000, records=5000, files=10, operation="append", observed_head=True))
for i in range(1, options.readers + 1):
    rev = str(1 + i % 100)
    reader = dict(base, consumer=f"stream-{i:06d}", revision=rev)
    if i % 2:
        detail = dict(engine="Spark", spark_batch=dict(batch_id=i, revision=rev,
                      file_position=10, added_files=10, input_rows=5000, duration_ms=300))
    else:
        detail = dict(engine="Flink", split_progress=dict(revision=rev, total=10, finished=10,
                      workers=[dict(subtask=j, current="", split=0, last_finished=rev,
                                    last_split=j+1, completed=4 if j == 0 else 3) for j in range(3)]))
    api("events", dict(reader, type="consumer.processed", event_id=f"processed-{i}", **detail))
    api("events", dict(reader, type="consumer.checkpoint", engine=detail["engine"], event_id=f"ck-{i}"))
    if i in {1000, 5000, options.readers}:
        sample(i)
