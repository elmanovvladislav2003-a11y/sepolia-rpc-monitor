import asyncio
import logging
import math
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import mean
from time import perf_counter

import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse
from sqlalchemy import URL, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config import CHAIN_ID, ENDPOINTS, POLL_INTERVAL, RPC_TIMEOUT
from models import Base, Metric

ROOT = Path(__file__).resolve().parent
engine = create_async_engine(URL.create("sqlite+aiosqlite", database=str(ROOT / "metrics.db")))
sessions = async_sessionmaker(engine)
logger = logging.getLogger(__name__)


def utc_now():
    # SQLite stores these timestamps without a timezone. All values are UTC.
    return datetime.now(UTC).replace(tzinfo=None)


async def rpc(client, url, method):
    response = await client.post(
        url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": []}
    )
    response.raise_for_status()
    data = response.json()
    if (
        response.status_code != 200
        or not isinstance(data, dict)
        or data.get("id") != 1
        or data.get("jsonrpc") != "2.0"
        or "error" in data
    ):
        raise ValueError("Invalid JSON-RPC response")
    result = data.get("result")
    if not isinstance(result, str) or not result.startswith("0x"):
        raise ValueError("Missing hexadecimal JSON-RPC result")
    value = int(result, 16)
    if not 0 <= value <= 2**63 - 1:
        raise ValueError("JSON-RPC quantity outside SQLite integer range")
    return value


async def check_endpoint(endpoint_url: str, endpoint_name: str, client: httpx.AsyncClient):
    metric = {
        "endpoint_name": endpoint_name,
        "timestamp": utc_now(),
        "latency_ms": None,
        "success": False,
        "block_number": None,
        "chain_id": None,
    }
    try:
        started = perf_counter()
        async with asyncio.timeout(RPC_TIMEOUT):
            block = await rpc(client, endpoint_url, "eth_blockNumber")
        latency = (perf_counter() - started) * 1000
        async with asyncio.timeout(RPC_TIMEOUT):
            chain = await rpc(client, endpoint_url, "eth_chainId")
        metric["chain_id"] = chain
        if chain == CHAIN_ID:
            metric.update(latency_ms=latency, success=True, block_number=block)
    except (TimeoutError, httpx.HTTPError, ValueError):
        pass
    return metric


async def poll(client):
    while True:
        started = perf_counter()
        try:
            results = await asyncio.gather(
                *(check_endpoint(url, name, client) for name, url in ENDPOINTS.items())
            )
            async with sessions.begin() as session:
                session.add_all(Metric(**result) for result in results)
        except Exception:
            logger.exception("Could not complete monitoring round")
        await asyncio.sleep(max(0, POLL_INTERVAL - (perf_counter() - started)))


@asynccontextmanager
async def lifespan(app):
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    try:
        async with httpx.AsyncClient(timeout=RPC_TIMEOUT) as client:
            task = asyncio.create_task(poll(client))
            try:
                yield
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
    finally:
        await engine.dispose()


app = FastAPI(title="Sepolia RPC Monitor", lifespan=lifespan)


@app.get("/", include_in_schema=False)
async def dashboard():
    return FileResponse(ROOT / "templates" / "index.html")


@app.get("/stats")
async def stats():
    cutoff = utc_now() - timedelta(hours=1)
    rows_by_name = {name: [] for name in ENDPOINTS}
    async with sessions() as session:
        rows = await session.scalars(
            select(Metric)
            .where(Metric.timestamp >= cutoff, Metric.endpoint_name.in_(ENDPOINTS))
            .order_by(Metric.timestamp, Metric.id)
        )
        for row in rows:
            rows_by_name[row.endpoint_name].append(row)

    endpoints = []
    for name, rows in rows_by_name.items():
        successful = [row for row in rows if row.success]
        latencies = sorted(row.latency_ms for row in successful if row.latency_ms is not None)
        latest = successful[-1] if successful else None
        endpoints.append({
            "endpoint": name,
            "samples": len(rows),
            "avg_latency_ms": round(mean(latencies), 1) if latencies else None,
            "p95_latency_ms": round(latencies[math.ceil(0.95 * len(latencies)) - 1], 1) if latencies else None,
            "success_rate": round(100 * len(successful) / len(rows), 1) if rows else None,
            "block_number": latest.block_number if latest else None,
            "online": rows[-1].success if rows else None,
            "history": [
                {
                    "timestamp": row.timestamp.replace(tzinfo=UTC).isoformat(),
                    "latency_ms": round(row.latency_ms, 1) if row.success and row.latency_ms is not None else None,
                }
                for row in rows
            ],
        })
    current_blocks = [
        item["block_number"] for item in endpoints
        if item["online"] and item["block_number"] is not None
    ]
    head = max(current_blocks, default=None)
    for item in endpoints:
        block = item["block_number"]
        item["block_lag"] = max(0, head - block) if head is not None and block is not None else None
    return {"window_minutes": 60, "chain_id": CHAIN_ID, "endpoints": endpoints}
