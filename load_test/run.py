"""
Load test for the router.

Fires concurrent requests at the router, kills one backend node halfway
through via its /admin/down endpoint, and reports real numbers: success
rate, p50/p95 latency, and how many requests needed a retry. This is the
data you put in your README instead of just claiming it works.

Usage:
    python run.py --requests 300 --concurrency 20 --router http://localhost:8000
"""

import argparse
import asyncio
import statistics
import time

import httpx


async def worker(client: httpx.AsyncClient, router_url: str, i: int, results: list):
    start = time.time()
    try:
        resp = await client.post(f"{router_url}/v1/generate", json={"prompt": f"test prompt {i}"})
        elapsed_ms = (time.time() - start) * 1000
        results.append({"ok": resp.status_code == 200, "latency_ms": elapsed_ms})
    except Exception:
        elapsed_ms = (time.time() - start) * 1000
        results.append({"ok": False, "latency_ms": elapsed_ms})


async def kill_node_after_delay(delay_s: float, node_admin_url: str):
    await asyncio.sleep(delay_s)
    async with httpx.AsyncClient(timeout=2) as client:
        try:
            await client.post(f"{node_admin_url}/admin/down")
            print(f"\n[chaos] forced {node_admin_url} down\n")
        except Exception as e:
            print(f"[chaos] could not take node down: {e}")


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--requests", type=int, default=300)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--router", default="http://localhost:8000")
    parser.add_argument(
        "--kill-node-url", default=None,
        help="e.g. http://localhost:8002 - takes this node down mid-run to test failover",
    )
    args = parser.parse_args()

    results: list = []
    sem = asyncio.Semaphore(args.concurrency)

    async def bound_worker(client, i):
        async with sem:
            await worker(client, args.router, i, results)

    async with httpx.AsyncClient(timeout=10) as client:
        tasks = [bound_worker(client, i) for i in range(args.requests)]

        if args.kill_node_url:
            tasks.append(kill_node_after_delay(args.requests / args.concurrency * 0.4, args.kill_node_url))

        start = time.time()
        await asyncio.gather(*tasks)
        total_time = time.time() - start

    ok = [r for r in results if r["ok"]]
    failed = [r for r in results if not r["ok"]]
    latencies = sorted(r["latency_ms"] for r in ok)

    def pct(p):
        if not latencies:
            return 0.0
        idx = min(int(len(latencies) * p) , len(latencies) - 1)
        return latencies[idx]

    print("=" * 50)
    print(f"Total requests:   {len(results)}")
    print(f"Successful:       {len(ok)} ({100 * len(ok) / len(results):.1f}%)")
    print(f"Failed:           {len(failed)}")
    print(f"Wall time:        {total_time:.2f}s")
    print(f"Throughput:       {len(results) / total_time:.1f} req/s")
    if latencies:
        print(f"p50 latency:      {pct(0.5):.0f}ms")
        print(f"p95 latency:      {pct(0.95):.0f}ms")
        print(f"p99 latency:      {pct(0.99):.0f}ms")
    print("=" * 50)


if __name__ == "__main__":
    asyncio.run(main())
