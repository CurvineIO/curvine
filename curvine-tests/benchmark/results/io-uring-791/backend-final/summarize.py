"""Print same-binary LocalFile vs io_uring results for each six-pair dataset."""
import argparse
import csv
import json
import sys
from pathlib import Path
from statistics import median

CASES = ("client-4-read-64", "client-128-read-64", "fuse-4-read-64",
         "client-128-write-1", "guest-cold-advised", "warm")


def measurements(row):
    if "result" in row:
        result = row["result"]
        size = result["bytes"]
        if (result["errors"] or size != row["worker_bytes"]
                or row["ring_bytes"] + row.get("cached_bytes", 0) != size * row["enabled"]
                or row["rings"] != 2 * row["enabled"]):
            raise ValueError("incomplete or incorrectly routed file operation")
        case, rate = row["cell"], result["value"]
        p95, p99 = result["latency_p95_ms"], result["latency_p99_ms"]
        requests = row["data_requests"]
    else:
        size = row["application_bytes"]
        if (size != 4096 * row["verified_pages"] or row["verified_pages"] != 256
                or row["read_bytes"] != row["read_count"] * 4096
                or (row["worker_io_uring_read_bytes"]
                    + row.get("worker_io_uring_cached_read_bytes", 0)) != row["read_bytes"] * row["enabled"]):
            raise ValueError("incomplete or incorrectly routed random read")
        case, rate = row["cache"], row["iops"]
        p95, p99 = row["p95_us"] / 1000, row["p99_us"] / 1000
        requests = row["read_count"]
    return case, (rate, p95, p99, row["cpu_seconds"] * 2**30 / size, requests * 2**30 / size)


def summarize(folder, cases):
    samples = {case: {} for case in cases}
    files = []
    if any(case in CASES[:4] for case in cases):
        files.append("stream.jsonl")
    if any(case in CASES[4:] for case in cases):
        files.append("mounted-open.jsonl")
    for filename in files:
        for line in (folder / filename).read_text().splitlines():
            row = json.loads(line)
            # The old server is a separate ablation in the three-arm runs.
            if row.get("arm") == "old":
                continue
            case, values = measurements(row)
            if case not in samples:
                continue
            key = row["pair"], row["enabled"]
            if key in samples[case]:
                raise ValueError(f"duplicate observation for {case}, {key}")
            samples[case][key] = values
    for case, observations in samples.items():
        pairs = range(1, 7)
        if set(observations) != {(i, on) for i in pairs for on in (False, True)}:
            raise ValueError(f"incomplete pairs for {case}")
        changes = [100 * (observations[i, True][0] / observations[i, False][0] - 1) for i in pairs]
        unit = "IOPS" if case in ("guest-cold-advised", "warm") else "MiB/s"
        stats = [median(changes), min(changes), max(changes)]
        for metric in range(len(observations[1, False])):
            stats.extend(median(observations[i, on][metric] for i in pairs) for on in (False, True))
        yield [folder.name, case, unit, len(changes), sum(c > 0 for c in changes), *[round(x, 6) for x in stats]]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folders", nargs="+", type=Path)
    parser.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    args = parser.parse_args()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["run", "case", "unit", "pairs", "ring_wins", "paired_change_pct", "median_ci_low_pct",
                     "median_ci_high_pct", "local_rate", "ring_rate", "local_p95_ms", "ring_p95_ms",
                     "local_p99_ms", "ring_p99_ms", "local_cpu_s_per_gib", "ring_cpu_s_per_gib",
                     "local_requests_per_gib", "ring_requests_per_gib"])
    for folder in args.folders:
        writer.writerows(summarize(folder, args.cases))
