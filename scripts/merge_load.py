"""Reconstruct one request timeline from all client Pods on the same kind node."""
from bisect import bisect_right
from itertools import pairwise
import heapq
import json
from pathlib import Path
import sys

if __package__:
    from .analyze_load import ALLOWED, analyze
    from .continuous_load import CLIENTS, CLIENT_RPS, RPS
else:
    from analyze_load import ALLOWED, analyze
    from continuous_load import CLIENTS, CLIENT_RPS, RPS


def merge(streams):
    if set(streams) != set(CLIENTS):
        raise ValueError(f"Expected client streams {CLIENTS}, got {tuple(streams)}")
    events = []
    boundaries = {name: [] for name in (*ALLOWED, "stop")}
    for client, stream in streams.items():
        if not stream or stream[0].get("client") != client:
            raise ValueError(f"{client}: missing or mismatched Pod identity")
        origin = stream[0].get("origin_us")
        if type(origin) is not int or origin < 0:
            raise ValueError(f"{client}: missing monotonic clock origin")
        report = analyze(stream, target_rps=CLIENT_RPS)
        if report["failures"]:
            raise ValueError(f"{client}: " + ", ".join(report["failures"]))
        for item in stream[:-1]:
            stamp = origin + item["us"]
            if item["event"] == "phase":
                boundaries[item["phase"]].append(stamp)
            else:
                events.append(dict(item, client=client, client_seq=item["seq"], us=stamp))

    # Each transition follows the preceding checks. All clients acknowledge it
    # before the next mutation. Keep the entire recording, including startup skew.
    times = [min(values) for values in boundaries.values()]
    times[-1] = max(boundaries["stop"])
    for name, following in pairwise(boundaries):
        if max(boundaries[name]) >= min(boundaries[following]):
            raise ValueError(f"{name}: client phases do not overlap")
    origin = times[0]
    markers = [dict(event="phase", phase=name, us=t - origin)
               for name, t in zip(boundaries, times)]
    markers[0].update(target_rps=RPS)
    events.sort(key=lambda x: (x["us"], x["client"], x["client_seq"]))
    for seq, row in enumerate(events):
        phase = markers[bisect_right(times, row["us"]) - 1]["phase"]
        row.update(phase=phase, seq=seq, us=row["us"] - origin)
    # Markers precede simultaneous starts, including ties at phase boundaries.
    timeline = heapq.merge(markers, events, key=lambda x: x["us"])
    return [*timeline, dict(event="end", count=len(events))]


def main(folder):
    streams = {}
    for client in CLIENTS:
        with (folder / f"{client}.jsonl").open(encoding="utf-8") as source:
            streams[client] = [json.loads(line) for line in source]
    records = merge(streams)
    with (folder / "requests.jsonl").open("w", encoding="utf-8") as target:
        for row in records:
            print(json.dumps(row, separators=(",", ":")), file=target)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
