#!/usr/bin/env python3
"""Federated query benchmark for the local stack of docker/cdata.

Runs each query of queries.json through the Trino client protocol, reads the statistics of the
finished query from /v1/query/{id} and writes one JSON file with a summary per query:
latency percentiles, CPU, peak memory, rows and bytes read from the sources, time spent waiting
for the sources, the number of remote queries (splits of table scans) and a checksum of the result.

    bench.py --url http://localhost:8080 --label before --runs 5 --out results/before.json
    bench.py --url http://localhost:8080 --label before-c4 --runs 3 --concurrency 4 --only x_ --out ...
    bench.py compare results/before.json results/after.json

Only the Python standard library is used. The queries are read-only.
"""
import argparse
import hashlib
import json
import math
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).parent
UNITS = {"ns": 1e-6, "us": 1e-3, "ms": 1, "s": 1e3, "m": 6e4, "h": 3.6e6, "d": 8.64e7}
SIZES = {"B": 1, "kB": 2**10, "MB": 2**20, "GB": 2**30, "TB": 2**40}


def millis(text):
    number, unit = re.fullmatch(r"([\d.]+)([a-z]+)", text).groups()
    return float(number) * UNITS[unit]


def size(text):
    number, unit = re.fullmatch(r"([\d.]+)([a-zA-Z]+)", text).groups()
    return float(number) * SIZES[unit]


def request(url, method="GET", body=None, headers=None):
    call = urllib.request.Request(url, data=body, method=method, headers={"X-Trino-User": "bench", "X-Trino-Source": "query-performance-bench", **(headers or {})})
    with urllib.request.urlopen(call, timeout=600) as response:
        return json.load(response)


def run(url, sql, session=None):
    """Runs one statement to the end. Returns its statistics, or raises with the server's error message."""
    headers = {"X-Trino-Session": ",".join(f"{key}={value}" for key, value in session.items())} if session else {}
    started = time.perf_counter()
    page = request(f"{url}/v1/statement", "POST", sql.encode(), headers)
    rows = []
    first_row_millis = None
    while True:
        if "error" in page:
            raise RuntimeError(page["error"]["message"])
        if first_row_millis is None and page.get("data"):
            first_row_millis = (time.perf_counter() - started) * 1000
        rows.extend(page.get("data", []))
        if "nextUri" not in page:
            break
        page = request(page["nextUri"])
    client_millis = (time.perf_counter() - started) * 1000
    info = request(f"{url}/v1/query/{page['id']}")
    stats = info["queryStats"]
    scans = [operator for operator in stats["operatorSummaries"] if operator["operatorType"] in ("TableScanOperator", "ScanFilterAndProjectOperator")]
    # the order of rows is not part of the result unless the query sorts, so the checksum ignores it
    checksum = hashlib.sha256("\n".join(sorted(json.dumps(row) for row in rows)).encode()).hexdigest()[:12]
    return {
        "queryId": page["id"],
        "clientMillis": client_millis,
        "firstRowMillis": first_row_millis if first_row_millis is not None else client_millis,
        "queuedMillis": millis(stats["queuedTime"]),
        "blockedMillis": millis(stats["totalBlockedTime"]),
        "scheduledMillis": millis(stats["totalScheduledTime"]),
        "elapsedMillis": millis(stats["elapsedTime"]),
        "planningMillis": millis(stats["planningTime"]) + millis(stats["analysisTime"]),
        "executionMillis": millis(stats["executionTime"]),
        "cpuMillis": millis(stats["totalCpuTime"]),
        "peakMemoryBytes": size(stats["peakUserMemoryReservation"]),
        "sourceRows": stats["physicalInputPositions"],
        "sourceBytes": size(stats["processedInputDataSize"]),
        "physicalBytes": size(stats["physicalInputDataSize"]),
        "sourceReadMillis": millis(stats["physicalInputReadTime"]),
        "exchangeBytes": size(stats["internalNetworkInputDataSize"]),
        "remoteQueries": sum(operator["totalDrivers"] for operator in scans),
        "resultRows": len(rows),
        "checksum": checksum,
    }


def short(message):
    # a driver error carries the stack trace of the source
    return message.splitlines()[0][:160]


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, math.ceil(fraction * len(ordered)) - 1)]


def summarize(name, cold, warm):
    last = warm[-1]
    return {
        "name": name,
        "coldMillis": cold["elapsedMillis"] if cold else None,
        "coldPlanningMillis": cold["planningMillis"] if cold else None,
        "p50Millis": percentile([item["elapsedMillis"] for item in warm], 0.5),
        "p95Millis": percentile([item["elapsedMillis"] for item in warm], 0.95),
        "planningMillis": percentile([item["planningMillis"] for item in warm], 0.5),
        "cpuMillis": percentile([item["cpuMillis"] for item in warm], 0.5),
        "peakMemoryBytes": max(item["peakMemoryBytes"] for item in warm),
        "sourceReadMillis": percentile([item["sourceReadMillis"] for item in warm], 0.5),
        "p99Millis": percentile([item["elapsedMillis"] for item in warm], 0.99),
        **{key: percentile([item[key] for item in warm], 0.5) for key in ("clientMillis", "firstRowMillis", "queuedMillis", "blockedMillis", "executionMillis")},
        **{key: last[key] for key in ("sourceRows", "sourceBytes", "physicalBytes", "exchangeBytes", "remoteQueries", "resultRows", "checksum", "queryId")},
        # a result that changes between runs of the same query cannot be compared across builds
        "stable": len({item["checksum"] for item in warm}) == 1,
        "runs": len(warm),
    }


def benchmark(arguments):
    queries = [query for query in json.loads(Path(arguments.queries).read_text()) if not arguments.only or any(query["name"].startswith(prefix) for prefix in arguments.only.split(","))]
    session = dict(item.split("=", 1) for item in arguments.session)
    results = []
    for query in queries:
        try:
            cold = None
            if arguments.concurrency == 1:
                # cold: metadata and statistics are read from the source again
                for catalog in query.get("catalogs", []):
                    try:
                        run(arguments.url, f"CALL {catalog}.system.flush_metadata_cache()")
                    except RuntimeError:
                        # read-only catalogs refuse the procedure: their cold run is only cold on a freshly started server
                        pass
                cold = run(arguments.url, query["sql"], session)
                warm = [run(arguments.url, query["sql"], session) for _ in range(arguments.runs)]
            else:
                with ThreadPoolExecutor(arguments.concurrency) as pool:
                    warm = list(pool.map(lambda _: run(arguments.url, query["sql"], session), range(arguments.runs * arguments.concurrency)))
            summary = summarize(query["name"], cold, warm)
        except Exception as error:  # a failed query is reported, the others still run
            summary = {"name": query["name"], "error": short(str(error))}
        results.append(summary)
        print(json.dumps(summary), file=sys.stderr)
    Path(arguments.out).parent.mkdir(parents=True, exist_ok=True)
    Path(arguments.out).write_text(json.dumps({"label": arguments.label, "concurrency": arguments.concurrency, "session": session, "results": results}, indent=1) + "\n")


def human(value, unit):
    if value is None:
        return "-"
    if unit == "ms":
        return f"{value / 1000:.2f} s" if value >= 1000 else f"{value:.0f} ms"
    if unit == "B":
        for name in ("B", "kB", "MB", "GB"):
            if value < 1024 or name == "GB":
                return f"{value:.0f} {name}" if name == "B" else f"{value:.1f} {name}"
            value /= 1024
    return f"{value:,.0f}"


def compare(arguments):
    before, after = (json.loads(Path(path).read_text()) for path in (arguments.before, arguments.after))
    later = {result["name"]: result for result in after["results"]}
    print(f"| Query | P50 {before['label']} | P50 {after['label']} | Change | P95 {before['label']} | P95 {after['label']} | Source rows | Source bytes | CPU | Peak memory | Same result |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for old in before["results"]:
        new = later.get(old["name"])
        if not new or "error" in old or "error" in new:
            print(f"| {old['name']} | {short(old.get('error', ''))} | {short((new or {}).get('error', 'not run'))} | | | | | | | | |")
            continue
        pair = lambda key, unit: f"{human(old[key], unit)} → {human(new[key], unit)}"
        change = (new["p50Millis"] - old["p50Millis"]) / old["p50Millis"] * 100
        same = "yes" if old["checksum"] == new["checksum"] else ("unstable" if not (old["stable"] and new["stable"]) else "NO")
        print(f"| {old['name']} | {human(old['p50Millis'], 'ms')} | {human(new['p50Millis'], 'ms')} | {change:+.0f}% | {human(old['p95Millis'], 'ms')} | {human(new['p95Millis'], 'ms')} | {pair('sourceRows', '')} | {pair('sourceBytes', 'B')} | {pair('cpuMillis', 'ms')} | {pair('peakMemoryBytes', 'B')} | {same} |")


def table(arguments):
    data = json.loads(Path(arguments.file).read_text())
    print("| Query | Cold | P50 | P95 | Planning | Source wait | CPU | Peak memory | Source rows | Source bytes | Physical bytes | Remote queries | Result rows |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for result in data["results"]:
        if "error" in result:
            print(f"| {result['name']} | {short(result['error'])} | | | | | | | | | | | |")
            continue
        cells = [human(result[key], unit) for key, unit in (("coldMillis", "ms"), ("p50Millis", "ms"), ("p95Millis", "ms"), ("planningMillis", "ms"), ("sourceReadMillis", "ms"), ("cpuMillis", "ms"), ("peakMemoryBytes", "B"), ("sourceRows", ""), ("sourceBytes", "B"), ("physicalBytes", "B"), ("remoteQueries", ""), ("resultRows", ""))]
        print(f"| {result['name']} | " + " | ".join(cells) + " |")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    if len(sys.argv) > 1 and sys.argv[1] == "compare":
        parser.add_argument("command")
        parser.add_argument("before")
        parser.add_argument("after")
        return compare(parser.parse_args())
    if len(sys.argv) > 1 and sys.argv[1] == "table":
        parser.add_argument("command")
        parser.add_argument("file")
        return table(parser.parse_args())
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--label", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--runs", type=int, default=5, help="warm runs per query (per client when concurrent)")
    parser.add_argument("--concurrency", type=int, default=1, help="clients running the same query at once")
    parser.add_argument("--queries", default=str(HERE / "queries.json"), help="file with the queries to run")
    parser.add_argument("--only", help="comma separated prefixes of query names")
    parser.add_argument("--session", action="append", default=[], help="session property as name=value, repeatable")
    benchmark(parser.parse_args())


if __name__ == "__main__":
    main()
