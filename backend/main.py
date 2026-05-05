"""
main.py — FastAPI Application Entry Point

Exposes:
  GET  /health                      — liveness probe
  GET  /api/summary                 — 24-h rolling stats
  GET  /api/metrics/timeseries      — per-minute chart data
  GET  /api/metrics/categories      — category breakdown
  GET  /api/metrics/countries       — country breakdown
  GET  /api/transactions            — paginated transaction list
  GET  /api/alerts                  — recent fraud alerts
  WS   /ws/live                     — WebSocket stream of new transactions
"""
import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import asyncpg
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from db.connection import init_pool, close_pool, get_db
from routes.analytics import router as analytics_router

# ── Logging ────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("backend")

ALLOWED_ORIGINS = os.getenv(
    "ALLOWED_ORIGINS",
    "http://localhost:3000,http://frontend:3000",
).split(",")


# ── Application lifespan ───────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup: open DB pool. Shutdown: drain pool."""
    logger.info("🚀 Backend starting — connecting to database...")
    await init_pool()
    logger.info("✅ Database pool ready")
    yield
    logger.info("🛑 Backend shutting down — closing database pool...")
    await close_pool()


# ── App ────────────────────────────────────────────────────────
app = FastAPI(
    title="Real-Time Financial Analytics API",
    version="1.0.0",
    description="Kafka-powered streaming analytics for transaction data",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS, 
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(analytics_router)


# ── Health ────────────────────────────────────────────────────
@app.get("/health", tags=["ops"])
async def health():
    return {"status": "ok"}


# ── WebSocket: live transaction feed ──────────────────────────
class ConnectionManager:
    """Manages active WebSocket connections and broadcasts to all."""

    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)
        logger.info("🔌 WS client connected | total=%d", len(self.active))

    def disconnect(self, ws: WebSocket):
        self.active.remove(ws)
        logger.info("🔌 WS client disconnected | total=%d", len(self.active))

    async def broadcast(self, data: dict):
        payload = json.dumps(data, default=str)
        dead = []
        for ws in self.active:
            try:
                await ws.send_text(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.active.remove(ws)


manager = ConnectionManager()


@app.websocket("/ws/live")
async def websocket_live(websocket: WebSocket):
    """
    Streams the last 10 transactions every 2 seconds to all connected clients.
    This gives the dashboard a live feed without needing Kafka consumer logic
    in the frontend layer.
    """
    await manager.connect(websocket)
    try:
        while True:
            # Pull latest records directly from DB
            async with asyncpg.create_pool(
                dsn=os.getenv("DATABASE_URL"),
                min_size=1,
                max_size=2,
            ) as pool:
                async with pool.acquire() as conn:
                    rows = await conn.fetch("""
                        SELECT transaction_id, user_id, merchant_category,
                               amount, currency, country, is_fraud, fraud_score, fraud_reasons,
                               original_ts
                        FROM   transactions
                        ORDER  BY original_ts DESC
                        LIMIT  10
                    """)
                    summary = await conn.fetchrow("SELECT * FROM live_summary")

            payload = {
                "type":         "live_update",
                "transactions": [dict(r) for r in rows],
                "summary":      dict(summary) if summary else {},
            }
            await manager.broadcast(payload)
            await asyncio.sleep(2)

    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as exc:
        logger.error("❌ WebSocket error: %s", exc)
        manager.disconnect(websocket)
