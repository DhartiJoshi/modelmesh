"""
LLM load balancer / router.

Sits in front of N backend nodes (real or mock LLM APIs) and:
  - health-checks each node on a timer
  - tracks a circuit breaker per node (closed / open / half_open)
  - routes each request to the best healthy node (weighted by latency)
  - retries on a different node if the first choice fails
  - publishes routing events to Redis pub/sub so any number of router
    replicas can share state and a dashboard can watch live

Why Redis and not just an in-memory dict: if you run more than one
instance of this router behind your own load balancer (which you would,
for real traffic), each instance needs to see the same view of "is node
X healthy right now". Redis is the shared source of truth so scaling the
router itself doesn't lose that state.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

try:
    import redis.asyncio as aioredis
except ImportError:
    aioredis = None

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# NODES format: "name1=http://host1:port1,name2=http://host2:port2"
_raw_nodes = os.getenv(
    "NODES",
    "us-east=http://localhost:8001,us-west=http://localhost:8002,eu-central=http://localhost:8003",
)
NODES = dict(pair.split("=") for pair in _raw_nodes.split(",") if pair)

HEALTH_CHECK_INTERVAL_S = float(os.getenv("HEALTH_CHECK_INTERVAL_S", "3"))
REQUEST_TIMEOUT_S = float(os.getenv("REQUEST_TIMEOUT_S", "2"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "2"))

# Circuit breaker tuning
FAILURE_THRESHOLD = int(os.getenv("FAILURE_THRESHOLD", "3"))  # consecutive fails to open
OPEN_DURATION_S = float(os.getenv("OPEN_DURATION_S", "10"))    # how long to stay open

EVENTS_CHANNEL = "router:events"

# ---------------------------------------------------------------------------
# In-memory fallback store (used when Redis isn't installed/running)
#
# Implements just enough of the redis.asyncio interface (hgetall, hset,
# publish, pubsub) for this app to run identically. This is the "single
# process, in-memory dict" tradeoff called out in the README: fine for
# running one router instance locally, but it won't share state across
# multiple router replicas the way real Redis does.
# ---------------------------------------------------------------------------


class InMemoryPubSub:
    def __init__(self, store: "InMemoryStore"):
        self._store = store
        self._queue: asyncio.Queue = asyncio.Queue()
        self._channel = None

    async def subscribe(self, channel: str):
        self._channel = channel
        self._store._subscribers.setdefault(channel, []).append(self._queue)

    async def unsubscribe(self, channel: str):
        subs = self._store._subscribers.get(channel, [])
        if self._queue in subs:
            subs.remove(self._queue)

    async def listen(self):
        while True:
            data = await self._queue.get()
            yield {"type": "message", "data": data}


class InMemoryStore:
    """Drop-in stand-in for redis.asyncio.Redis, backed by a plain dict."""

    def __init__(self):
        self._hashes: dict[str, dict[str, str]] = {}
        self._subscribers: dict[str, list] = {}

    async def hgetall(self, key: str) -> dict:
        return dict(self._hashes.get(key, {}))

    async def hset(self, key: str, mapping: dict):
        self._hashes.setdefault(key, {}).update(mapping)

    async def publish(self, channel: str, message: str):
        for queue in self._subscribers.get(channel, []):
            queue.put_nowait(message)

    def pubsub(self):
        return InMemoryPubSub(self)

    async def aclose(self):
        pass


async def make_store():
    """Try real Redis first; fall back to the in-memory store if it's not
    reachable. This is what lets the project run with zero extra installs."""
    if aioredis is not None:
        try:
            client = aioredis.from_url(REDIS_URL, decode_responses=True)
            await client.ping()
            print(f"[router] connected to Redis at {REDIS_URL}")
            return client
        except Exception as e:
            print(f"[router] Redis unavailable ({e}); using in-memory store instead")
    else:
        print("[router] redis package not installed; using in-memory store instead")
    return InMemoryStore()


# ---------------------------------------------------------------------------
# Shared node state (works against either store above)
# ---------------------------------------------------------------------------

def node_key(name: str) -> str:
    return f"node:{name}"


async def get_node_state(redis: aioredis.Redis, name: str) -> dict:
    raw = await redis.hgetall(node_key(name))
    if not raw:
        return {
            "circuit": "closed",
            "consecutive_failures": 0,
            "avg_latency_ms": 200.0,
            "opened_at": 0.0,
            "healthy": True,
        }
    return {
        "circuit": raw.get("circuit", "closed"),
        "consecutive_failures": int(raw.get("consecutive_failures", 0)),
        "avg_latency_ms": float(raw.get("avg_latency_ms", 200.0)),
        "opened_at": float(raw.get("opened_at", 0.0)),
        "healthy": raw.get("healthy", "1") == "1",
    }


async def set_node_state(redis: aioredis.Redis, name: str, **fields):
    mapped = {k: (str(int(v)) if isinstance(v, bool) else str(v)) for k, v in fields.items()}
    await redis.hset(node_key(name), mapping=mapped)


async def publish_event(redis: aioredis.Redis, event: dict):
    event["ts"] = time.time()
    await redis.publish(EVENTS_CHANNEL, json.dumps(event))


# ---------------------------------------------------------------------------
# Circuit breaker transitions
# ---------------------------------------------------------------------------

async def record_success(redis: aioredis.Redis, name: str, latency_ms: float):
    state = await get_node_state(redis, name)
    new_avg = state["avg_latency_ms"] * 0.7 + latency_ms * 0.3
    await set_node_state(
        redis, name,
        circuit="closed",
        consecutive_failures=0,
        avg_latency_ms=round(new_avg, 1),
        healthy=True,
    )


async def record_failure(redis: aioredis.Redis, name: str):
    state = await get_node_state(redis, name)
    failures = state["consecutive_failures"] + 1
    if failures >= FAILURE_THRESHOLD and state["circuit"] != "open":
        await set_node_state(
            redis, name,
            circuit="open",
            consecutive_failures=failures,
            opened_at=time.time(),
            healthy=False,
        )
        await publish_event(redis, {"type": "circuit_open", "node": name})
    else:
        await set_node_state(redis, name, consecutive_failures=failures)


async def eligible_for_request(redis: aioredis.Redis, name: str) -> bool:
    """Closed nodes are always eligible. Open nodes become half-open (one
    trial request allowed) after OPEN_DURATION_S has passed."""
    state = await get_node_state(redis, name)
    if state["circuit"] == "closed":
        return True
    if state["circuit"] == "open":
        if time.time() - state["opened_at"] >= OPEN_DURATION_S:
            await set_node_state(redis, name, circuit="half_open")
            return True
        return False
    if state["circuit"] == "half_open":
        return True
    return False


# ---------------------------------------------------------------------------
# Routing
# ---------------------------------------------------------------------------

async def pick_node(redis: aioredis.Redis, exclude: set[str]) -> str | None:
    candidates = []
    for name in NODES:
        if name in exclude:
            continue
        if not await eligible_for_request(redis, name):
            continue
        state = await get_node_state(redis, name)
        candidates.append((name, state["avg_latency_ms"]))

    if not candidates:
        return None

    # Weighted choice: lower latency = higher weight (inverse latency).
    weights = [1.0 / max(lat, 1.0) for _, lat in candidates]
    total = sum(weights)
    r = __import__("random").uniform(0, total)
    upto = 0.0
    for (name, _), w in zip(candidates, weights):
        upto += w
        if upto >= r:
            return name
    return candidates[-1][0]


# ---------------------------------------------------------------------------
# Background health checker
# ---------------------------------------------------------------------------

async def health_check_loop(redis: aioredis.Redis):
    async with httpx.AsyncClient(timeout=1.5) as client:
        while True:
            for name, base_url in NODES.items():
                try:
                    resp = await client.get(f"{base_url}/health")
                    if resp.status_code == 200:
                        # A passing health check on a half-open node closes
                        # the circuit; on an already-closed node it's a no-op
                        # latency-wise (real latency comes from /generate).
                        state = await get_node_state(redis, name)
                        if state["circuit"] in ("half_open", "open"):
                            await set_node_state(
                                redis, name, circuit="closed",
                                consecutive_failures=0, healthy=True,
                            )
                            await publish_event(redis, {"type": "circuit_closed", "node": name})
                    else:
                        await record_failure(redis, name)
                except (httpx.ConnectError, httpx.TimeoutException):
                    await record_failure(redis, name)
            await asyncio.sleep(HEALTH_CHECK_INTERVAL_S)


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = await make_store()
    app.state.http = httpx.AsyncClient(timeout=REQUEST_TIMEOUT_S)
    task = asyncio.create_task(health_check_loop(app.state.redis))
    yield
    task.cancel()
    await app.state.http.aclose()
    await app.state.redis.aclose()


app = FastAPI(title="llm-load-balancer", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
)


class GenerateRequest(BaseModel):
    prompt: str


@app.post("/v1/generate")
async def generate(req: GenerateRequest, request: Request):
    redis: aioredis.Redis = request.app.state.redis
    http: httpx.AsyncClient = request.app.state.http

    tried: set[str] = set()
    last_error = None

    for attempt in range(MAX_RETRIES + 1):
        node_name = await pick_node(redis, tried)
        if node_name is None:
            raise HTTPException(status_code=503, detail="no healthy backend nodes available")

        tried.add(node_name)
        base_url = NODES[node_name]
        start = time.time()
        try:
            resp = await http.post(f"{base_url}/generate", json={"prompt": req.prompt})
            latency_ms = (time.time() - start) * 1000
            if resp.status_code == 200:
                await record_success(redis, node_name, latency_ms)
                await publish_event(redis, {
                    "type": "routed", "node": node_name,
                    "latency_ms": round(latency_ms, 1), "attempt": attempt,
                })
                return resp.json()
            else:
                await record_failure(redis, node_name)
                await publish_event(redis, {"type": "failed", "node": node_name, "attempt": attempt})
                last_error = f"{node_name} returned {resp.status_code}"
        except (httpx.ConnectError, httpx.TimeoutException) as e:
            await record_failure(redis, node_name)
            await publish_event(redis, {"type": "failed", "node": node_name, "attempt": attempt})
            last_error = f"{node_name} unreachable: {e}"

    raise HTTPException(status_code=502, detail=f"all retries exhausted: {last_error}")


@app.get("/v1/stats")
async def stats(request: Request):
    redis: aioredis.Redis = request.app.state.redis
    out = {}
    for name in NODES:
        out[name] = await get_node_state(redis, name)
    return out


@app.get("/v1/events")
async def events(request: Request):
    """Server-sent events stream of routing decisions, for the dashboard."""
    redis: aioredis.Redis = request.app.state.redis

    async def event_source():
        pubsub = redis.pubsub()
        await pubsub.subscribe(EVENTS_CHANNEL)
        try:
            async for message in pubsub.listen():
                if message["type"] != "message":
                    continue
                yield f"data: {message['data']}\n\n"
        finally:
            await pubsub.unsubscribe(EVENTS_CHANNEL)

    return StreamingResponse(event_source(), media_type="text/event-stream")


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}
