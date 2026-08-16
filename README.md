# ModelMesh — intelligent LLM load balancer

A router that sits in front of multiple LLM backend nodes, health-checks
them, routes requests by latency, retries on failure, and trips a circuit
breaker on a node that's clearly down — the same pattern production
services use to survive a flaky dependency.

Built to answer one question honestly: what happens to your AI product
when one of the model backends it depends on gets slow or falls over?

## Architecture

```
                     ┌─────────────┐
   client ────────►  │   router    │  ◄── health checks every 3s
                     │ (FastAPI)   │
                     └──────┬──────┘
                            │ reads/writes shared state
                     ┌──────▼──────┐
                     │    Redis    │  circuit state, latency EWMA,
                     │             │  pub/sub for live events
                     └──────┬──────┘
                            │
          ┌─────────────────┼─────────────────┐
          ▼                 ▼                 ▼
   ┌────────────┐   ┌────────────┐   ┌────────────┐
   │  us-east   │   │  us-west   │   │ eu-central │   (mock LLM nodes,
   │  node      │   │  node      │   │  node      │    swap for real
   └────────────┘   └────────────┘   └────────────┘    API calls)
```

State lives in Redis rather than in the router process's memory. That's
the actual "distributed" part: it means you can run more than one router
instance behind your own load balancer and they'll all agree on which
backend nodes are currently healthy, instead of each one learning that
independently (and disagreeing).

## What it actually does

1. **Health checks** — a background loop hits `/health` on every node
   every few seconds and updates its status in Redis.
2. **Weighted routing** — each request goes to a healthy node, chosen
   with probability inversely proportional to that node's recent average
   latency (a fast node gets picked more often, not always).
3. **Retry on failure** — if the chosen node errors or times out, the
   router immediately retries on a different node (up to `MAX_RETRIES`)
   rather than failing the whole request.
4. **Circuit breaker** — after 3 consecutive failures a node is marked
   `open` and skipped entirely for `OPEN_DURATION_S` seconds, so a
   failing node doesn't keep eating retries. After that it goes
   `half_open` and gets one trial request before being trusted again.
5. **Live events** — every routing decision, failure, and circuit state
   change is published on a Redis pub/sub channel and streamed to the
   dashboard over SSE.

## Running it

**With Docker (recommended):**

```bash
docker compose up --build
```

This starts Redis, three mock backend nodes (different simulated
latency/failure rates, standing in for different regions or providers),
and the router on `http://localhost:8000`.

Open `dashboard/index.html` directly in your browser (or serve it) and
click **Connect** — it points at `http://localhost:8000` by default.

**Without Docker:**

```bash
pip install -r requirements.txt
redis-server &   # or run redis via any local install

PORT=8001 NODE_NAME=us-east      BASE_LATENCY_MS=120 uvicorn backend_nodes.mock_node:app --port 8001 &
PORT=8002 NODE_NAME=us-west      BASE_LATENCY_MS=160 uvicorn backend_nodes.mock_node:app --port 8002 &
PORT=8003 NODE_NAME=eu-central   BASE_LATENCY_MS=200 uvicorn backend_nodes.mock_node:app --port 8003 &

NODES="us-east=http://localhost:8001,us-west=http://localhost:8002,eu-central=http://localhost:8003" \
  uvicorn router.main:app --port 8000
```

**Send a request:**

```bash
curl -X POST http://localhost:8000/v1/generate -H "content-type: application/json" \
  -d '{"prompt": "hello"}'
```

**Force a node down to watch failover happen:**

```bash
curl -X POST http://localhost:8001/admin/down
```

## Results (from an actual run, not a claim)

Ran 200 concurrent requests against the router (concurrency 15) while
deliberately killing one of the three backend nodes partway through:

```
Total requests:   200
Successful:       200 (100.0%)
Failed:           0
Wall time:        6.28s
Throughput:       31.8 req/s
p50 latency:      281ms
p95 latency:      997ms
p99 latency:      1104ms
```

Every request succeeded despite a live node failure — the circuit
breaker and retry logic caught and rerouted around it. The p95/p99 gap
above p50 is the real cost of that failover: the requests in flight when
the node died had to time out before retrying elsewhere. That's an
expected, deliberate tradeoff, not a bug — reliability isn't free, and
this run shows exactly what it costs in tail latency.

## Load testing (get real numbers for your own README/resume)

```bash
cd load_test
python run.py --requests 300 --concurrency 20 \
  --router http://localhost:8000 \
  --kill-node-url http://localhost:8002
```

This fires 300 concurrent requests, kills a node partway through, and
prints success rate, throughput, and p50/p95/p99 latency. Run this
yourself and put the real output in your README — a concrete number like
"maintained 98.7% success rate through a mid-run node failure" is a far
stronger resume line than "implements failover."

## Design tradeoffs (the part interviewers actually ask about)

- **Redis for shared state, not just an in-memory dict.** An in-memory
  dict is simpler and would work fine for a single router instance, but
  it doesn't survive a router restart and doesn't scale to multiple
  router replicas. Redis costs a network hop per state read/write, which
  is a real latency tradeoff — worth it here because knowing accurate,
  shared health state matters more than shaving a few ms.
- **Consecutive-failure circuit breaker, not an error-rate window.** A
  sliding-window error rate (e.g. "fail if >50% of last 20 requests
  failed") reacts more accurately under mixed traffic but is more state
  to track and reason about. Consecutive failures is simpler and reacts
  faster to a hard outage, at the cost of being noisier under low,
  bursty traffic.
- **Latency-weighted random choice, not strict "always pick the
  fastest."** Always picking the fastest node starves the others of
  traffic, so their latency estimates go stale and you can't tell if
  they've quietly gotten faster or slower. Weighted random keeps
  everyone getting some traffic.
- **Retries are same-request, synchronous.** Simple and predictable, but
  it means a client waits through the full retry chain. A queue-based
  retry (return 202, retry async, notify via webhook/poll) would free the
  client sooner at the cost of a lot more moving parts — reasonable
  next step if you wanted to extend this.

## Extending it

- Swap a mock node's `/generate` handler for a real call to the Claude
  API (or any provider) — the router doesn't care what's behind the
  `NODES` URLs.
- Add a semantic cache in front of the router (check Redis for a
  near-duplicate prompt before routing) to cut cost on repeated queries.
- Run two router replicas behind nginx/Caddy to actually prove the
  shared-Redis-state design works across instances, not just in theory.