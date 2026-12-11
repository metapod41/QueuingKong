"""Concurrency benchmark: the gateway and an upstream as real processes, over real sockets.

    python scripts/benchmark.py                 # all scenarios, writes docs/benchmarks/
    python scripts/benchmark.py --duration 5

Each scenario runs a closed-loop load: ``concurrency`` workers each send a
request, wait for the answer, and immediately send the next, for
``duration`` seconds. Reported: throughput, latency percentiles, status codes.

To isolate the proxy path, Redis-backed features (rate limiting, caching,
abuse detection), health checks and usage recording are switched off, and
logging is at WARNING (no access log). The load generator runs on the same
machine, in one Python process: at high request rates it is itself a
bottleneck, so absolute numbers are a floor, not a ceiling. Relative
comparisons between scenarios are what this measures.
"""

import argparse
import asyncio
import importlib.util
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
UPSTREAM_PORT, GATEWAY_PORT = 9300, 9301


def wait_for(port: int, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket() as sock:
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.2)
    raise RuntimeError(f"nothing listening on {port}")


def start_upstream() -> subprocess.Popen:
    process = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "scripts.bench_upstream:app", "--port", str(UPSTREAM_PORT),
         "--log-level", "warning", "--no-access-log"],
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    wait_for(UPSTREAM_PORT)
    return process


def start_gateway(**settings: str) -> subprocess.Popen:
    route = {"name": "bench", "prefix": "/api/bench", "upstream_url": f"http://127.0.0.1:{UPSTREAM_PORT}",
             "public": True, "retry": {"attempts": 1}, "circuit_breaker": {"enabled": False}}
    env = {
        **os.environ,
        "GATEWAY_PORT": str(GATEWAY_PORT),
        "GATEWAY_LOG_LEVEL": "WARNING",
        "GATEWAY_SERVICES": json.dumps([route]),
        "GATEWAY_RATE_LIMIT_ENABLED": "false",
        "GATEWAY_CACHE_ENABLED": "false",
        "GATEWAY_ABUSE_DETECTION_ENABLED": "false",
        "GATEWAY_HEALTH_CHECK_ENABLED": "false",
        "GATEWAY_USAGE_RECORDING_ENABLED": "false",
        "GATEWAY_REDIS_CIRCUIT_BREAKER_ENABLED": "false",
        "GATEWAY_UPSTREAM_MAX_CONNECTIONS": "1000",
        "GATEWAY_UPSTREAM_MAX_KEEPALIVE_CONNECTIONS": "1000",
        **{f"GATEWAY_{key.upper()}": value for key, value in settings.items()},
    }
    env.pop("GATEWAY_DATABASE_URL", None)
    process = subprocess.Popen([sys.executable, "-m", "gateway.main"], cwd=ROOT, env=env,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_for(GATEWAY_PORT)
    time.sleep(1.0)  # let startup finish
    return process


def stop(process: subprocess.Popen) -> None:
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()


async def _http_get(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, request: bytes) -> int:
    """One keep-alive HTTP/1.1 GET on an open connection; returns the status code."""
    writer.write(request)
    await writer.drain()
    head = await reader.readuntil(b"\r\n\r\n")
    status = int(head.split(b" ", 2)[1])
    length = 0
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"content-length":
            length = int(value)
    await reader.readexactly(length)
    return status


async def load(url: str, concurrency: int, duration: float) -> dict:
    """Closed-loop load with a minimal raw-socket client.

    A general-purpose client (httpx) was tried first and turned out to be the
    bottleneck at high concurrency in one process: it reported ~70 req/s
    against an async server that should do ~1000. A bare HTTP/1.1 keep-alive
    loop over asyncio streams adds almost no overhead of its own.
    """
    parsed = httpx.URL(url)
    target = parsed.raw_path.decode()
    request = f"GET {target} HTTP/1.1\r\nHost: {parsed.host}:{parsed.port}\r\n\r\n".encode()
    latencies: list[float] = []
    statuses: Counter = Counter()
    stop_at = 0.0

    async def worker() -> None:
        reader, writer = await asyncio.open_connection(parsed.host, parsed.port)
        try:
            await _http_get(reader, writer, request)  # warm-up
            await ready.wait()
            while time.perf_counter() < stop_at:
                started = time.perf_counter()
                try:
                    status = await _http_get(reader, writer, request)
                except (OSError, asyncio.IncompleteReadError) as exc:
                    statuses[type(exc).__name__] += 1
                    reader, writer = await asyncio.open_connection(parsed.host, parsed.port)
                    continue
                latencies.append(time.perf_counter() - started)
                statuses[status] += 1
        finally:
            writer.close()

    ready = asyncio.Event()
    tasks = [asyncio.create_task(worker()) for _ in range(concurrency)]
    await asyncio.sleep(0.5)  # all connections open and warmed up
    started = time.perf_counter()
    stop_at = started + duration
    ready.set()
    await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - started

    ordered = sorted(latencies)

    def pct(p: float) -> float:
        return ordered[min(len(ordered) - 1, int(p * len(ordered)))] * 1000

    return {
        "requests": len(latencies),
        "rps": round(len(latencies) / elapsed, 1),
        "mean_ms": round(statistics.fmean(latencies) * 1000, 1),
        "p50_ms": round(pct(0.50), 1),
        "p95_ms": round(pct(0.95), 1),
        "p99_ms": round(pct(0.99), 1),
        "statuses": dict(sorted((str(k), v) for k, v in statuses.items())),
    }


def scenario(name: str, url: str, concurrency: int, duration: float) -> dict:
    result = asyncio.run(load(url, concurrency, duration))
    row = {"scenario": name, "concurrency": concurrency, **result}
    print(f"{name:<55} c={concurrency:<4} {result['rps']:>8} rps  p50 {result['p50_ms']:>7} ms  "
          f"p95 {result['p95_ms']:>7} ms  p99 {result['p99_ms']:>7} ms  {result['statuses']}")
    return row


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=8.0)
    args = parser.parse_args()
    d = args.duration
    up, gw = f"http://127.0.0.1:{UPSTREAM_PORT}", f"http://127.0.0.1:{GATEWAY_PORT}/api/bench"
    rows: list[dict] = []

    upstream = start_upstream()
    try:
        # 1. Async concurrency: a 50 ms upstream, directly and through the gateway.
        for c in (1, 10, 50):
            rows.append(scenario("direct to upstream, 50 ms async work", f"{up}/work?ms=50", c, d))
        gateway = start_gateway(upstream_client_shards="1")
        try:
            for c in (10, 50):
                rows.append(scenario("through gateway, ONE upstream client, 50 ms work", f"{gw}/work?ms=50", c, d))
        finally:
            stop(gateway)
        gateway = start_gateway()
        try:
            for c in (1, 10, 50, 200):
                rows.append(scenario("through gateway, 50 ms async work", f"{gw}/work?ms=50", c, d))
            for c in (1, 50):
                rows.append(scenario("through gateway, 0 ms work (gateway overhead)", f"{gw}/work?ms=0", c, d))
            # 2. One blocking call serialises an async server (the upstream here).
            rows.append(scenario("through gateway, 50 ms BLOCKING upstream", f"{gw}/block?ms=50", 10, d))
        finally:
            stop(gateway)

        # 3. Admission control: more load than allowed in flight.
        gateway = start_gateway(max_in_flight_requests="50", admission_queue_size="0")
        try:
            rows.append(scenario("gateway limit 50 in flight, no queue, 100 ms work", f"{gw}/work?ms=100", 200, d))
        finally:
            stop(gateway)
        gateway = start_gateway(max_in_flight_requests="50", admission_queue_size="1000",
                                admission_queue_timeout_ms="10000")
        try:
            rows.append(scenario("gateway limit 50 in flight, queue, 100 ms work", f"{gw}/work?ms=100", 200, d))
        finally:
            stop(gateway)
    finally:
        stop(upstream)

    write_report(rows, d)


def write_report(rows: list[dict], duration: float) -> None:
    out = ROOT / "docs" / "benchmarks"
    out.mkdir(parents=True, exist_ok=True)
    lines = [
        "# Brick 8 concurrency benchmark",
        "",
        f"Generated by `scripts/benchmark.py` on {datetime.now(UTC):%Y-%m-%d %H:%M} UTC. **Measured, not estimated.**",
        "",
        "## Environment",
        "",
        f"- OS: {platform.platform()}",
        f"- CPU: {platform.processor()} ({os.cpu_count()} logical cores)",
        f"- Python {platform.python_version()}; one Uvicorn worker each for gateway and upstream",
        "- Gateway, upstream and load generator on the same machine, over loopback TCP",
        "- Gateway: rate limiting, cache, abuse detection, health checks, usage recording and the Redis breaker off;"
        " logging at WARNING; retries and circuit breaker off for the route",
        f"- Closed-loop load: N workers each sending requests back to back for {duration:g} s; HTTP/1.1 keep-alive",
        f"- sniffio installed: {'yes' if importlib.util.find_spec('sniffio') else 'NO'}"
        " (without it httpcore searches sys.path on every lock it creates; cProfile put this at about 40% of"
        " gateway CPU, and short-circuiting it raised profiled throughput about 2.5x)",
        "",
        "## Reading the results",
        "",
        "- *Direct* rows are the ceiling: the upstream plus load generator alone.",
        "- *ONE upstream client* against the default rows shows what sharding the httpx client changed.",
        "- *0 ms work* isolates the gateway's own per-request cost; c=1 latency is its overhead per hop.",
        "- *BLOCKING upstream* runs `time.sleep` in the upstream's event loop: requests are serialised, however"
        " many are sent concurrently. This is what one blocking call does to an async server.",
        "- *Limit 50, no queue* sheds the excess at once (fast 503s); *with queue* trades the 503s for latency.",
        "- All processes share one machine, so the load generator competes with what it measures."
        " Compare rows with each other, not with other systems.",
        "",
        "## Results",
        "",
        "| Scenario | Concurrency | Requests/s | p50 ms | p95 ms | p99 ms | Status codes |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        statuses = ", ".join(f"{k}: {v}" for k, v in r["statuses"].items())
        lines.append(f"| {r['scenario']} | {r['concurrency']} | {r['rps']} | {r['p50_ms']} | {r['p95_ms']} | "
                     f"{r['p99_ms']} | {statuses} |")
    (out / "brick-08-concurrency.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out / "brick-08-concurrency.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")
    print(f"\nWrote {out / 'brick-08-concurrency.md'}")


if __name__ == "__main__":
    main()
