"""
Mock LLM backend node.

Simulates a real LLM API endpoint (like a Claude/OpenAI-compatible server)
with configurable latency and failure rate, so the router can be tested
against realistic conditions without burning real API credits.

Env vars:
    NODE_NAME        - identifier shown in logs/dashboard (default: "node")
    BASE_LATENCY_MS   - typical response latency in ms (default: 150)
    JITTER_MS         - random +/- jitter added to latency (default: 40)
    FAILURE_RATE      - probability (0-1) a request fails (default: 0.05)
    PORT              - port to listen on (default: 8001)
"""

import asyncio
import os
import random
import time

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

NODE_NAME = os.getenv("NODE_NAME", "node")
BASE_LATENCY_MS = float(os.getenv("BASE_LATENCY_MS", "150"))
JITTER_MS = float(os.getenv("JITTER_MS", "40"))
FAILURE_RATE = float(os.getenv("FAILURE_RATE", "0.05"))

app = FastAPI(title=f"mock-llm-node-{NODE_NAME}")

# Toggled by the /admin/down and /admin/up endpoints so we can simulate
# an outage on demand during a live demo or load test.
_forced_down = False

# Simple in-memory counters, exposed via /health for the router to read.
_stats = {"requests": 0, "failures": 0}


class GenerateRequest(BaseModel):
    prompt: str


@app.get("/health")
async def health():
    if _forced_down:
        raise HTTPException(status_code=503, detail="node forced down")
    return {
        "node": NODE_NAME,
        "status": "healthy",
        "requests_served": _stats["requests"],
        "failures": _stats["failures"],
    }


@app.post("/admin/down")
async def force_down():
    global _forced_down
    _forced_down = True
    return {"node": NODE_NAME, "forced_down": True}


@app.post("/admin/up")
async def force_up():
    global _forced_down
    _forced_down = False
    return {"node": NODE_NAME, "forced_down": False}


@app.post("/generate")
async def generate(req: GenerateRequest):
    if _forced_down:
        raise HTTPException(status_code=503, detail="node is down")

    _stats["requests"] += 1

    # Simulate network + inference latency.
    latency_ms = max(10.0, BASE_LATENCY_MS + random.uniform(-JITTER_MS, JITTER_MS))
    await asyncio.sleep(latency_ms / 1000)

    # Simulate random transient failures (timeouts, rate limits, etc).
    if random.random() < FAILURE_RATE:
        _stats["failures"] += 1
        raise HTTPException(status_code=503, detail="upstream error (simulated)")

    return {
        "node": NODE_NAME,
        "latency_ms": round(latency_ms, 1),
        "completion": f"[{NODE_NAME}] response to: {req.prompt[:60]}",
    }


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8001"))
    uvicorn.run(app, host="0.0.0.0", port=port)
