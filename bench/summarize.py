"""Summarize complete synchronized Docker samples from the benchmark JSON."""

import argparse
import gzip
import json
from pathlib import Path
import re

MEM_SCALE = {"B": 2**-20, "KiB": 2**-10, "MiB": 1, "GiB": 1024, "TiB": 1024**2}


def usable_cycles(samples):
    containers = {row["Name"] for row in samples}
    cycle = {}
    for sample in samples:
        name = sample["Name"]
        if name in cycle:
            if cycle.keys() == containers:
                yield cycle
            cycle = {}
        cycle[name] = sample
    if cycle and cycle.keys() == containers:
        yield cycle


def footprint(samples, queue_suffix):
    totals, scheduler = [], []
    for cycle in usable_cycles(samples):
        service = []
        for name, record in cycle.items():
            value = re.match(r"([\d.]+)(\w+)", record["MemUsage"])
            cpu = record["CPUPerc"].rstrip("%")
            if not value or value[2] not in MEM_SCALE or not cpu.replace(".", "", 1).isdigit():
                break
            service.append((name, float(cpu), float(value[1]) * MEM_SCALE[value[2]]))
        else:
            totals.append((sum(cpu for _, cpu, _ in service), sum(mem for _, _, mem in service)))
            filtered = [(cpu, mem) for name, cpu, mem in service if not queue_suffix or not name.endswith(queue_suffix)]
            if filtered:
                scheduler.append(tuple(map(sum, zip(*filtered))))

    def peak(points):
        if not points:
            return None
        return {"cpu_percent": round(max(cpu for cpu, _ in points), 2),
                "memory_mib": round(max(mem for _, mem in points), 2)}

    return {"deployment_peak": peak(totals), "scheduler_peak": peak(scheduler),
            "complete_samples": len(totals)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--queue-suffix", help="exclude a separately measured Queue container from scheduler-only peaks")
    args = parser.parse_args()
    for file in args.files:
        if file.suffix == ".gz":
            with gzip.open(file, "rt") as stream:
                reports = json.load(stream)
        else:
            reports = {file.stem: json.loads(file.read_text())}
        for name, report in reports.items():
            fields = {k: report.get(k) for k in ("offered", "accepted_unique", "p99_scheduled_to_accepted_ms",
                                                 "fault_to_last_accept_ms", "recovery_to_last_accept_ms")}
            if fields["accepted_unique"] != fields["offered"]:
                fields["p99_scheduled_to_accepted_ms"] = None
            print(json.dumps({"run": name, **fields, **footprint(report["docker_stats"], args.queue_suffix)}))


if __name__ == "__main__":
    main()
