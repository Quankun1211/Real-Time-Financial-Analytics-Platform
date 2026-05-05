"""
routes/analytics.py — Analytics API endpoints
All queries are parameterised to prevent SQL injection.
asyncpg returns asyncpg.Record objects which we convert to dicts.
"""
from lark import logger

import asyncpg
from fastapi import APIRouter, Depends, Query
from typing import List
from datetime import datetime, timezone, timedelta

from db.connection import get_db
from models.schemas import (
    LiveSummary, MinuteMetric, CategoryStat,
    CountryStat, Transaction, FraudAlert,
)

router = APIRouter(prefix="/api", tags=["analytics"])


def _record_to_dict(record) -> dict:
    """Convert asyncpg Record to a plain dict."""
    return dict(record)


# ── GET /api/summary ──────────────────────────────────────────────
@router.get("/summary", response_model=LiveSummary)
async def get_summary(db: asyncpg.Connection = Depends(get_db)):
    try:
        """24-hour rolling summary from the live_summary view."""
        row = await db.fetchrow("SELECT * FROM live_summary")
        if row is None:
            return LiveSummary(
                total_transactions=0, total_volume=0, avg_transaction=0,
                max_transaction=0, fraud_count=0, fraud_rate_pct=0,
                unique_users=0, unique_merchants=0,
            )
        return LiveSummary(**_record_to_dict(row))
    except Exception as e:
        logger.error(f"API Error: {e}")
        return {"error": "Internal Server Error"}, 500


# ── GET /api/metrics/timeseries ───────────────────────────────────
@router.get("/metrics/timeseries", response_model=List[MinuteMetric])
async def get_timeseries(
    minutes: int = Query(60, ge=1, le=1440, description="Look-back window in minutes"),
    db: asyncpg.Connection = Depends(get_db),
):
    """Per-minute volume/fraud/count data for the time-series chart."""
    since = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    rows = await db.fetch("""
        SELECT bucket, total_volume, tx_count, fraud_count,
               COALESCE(avg_amount, 0) AS avg_amount,
               COALESCE(max_amount, 0) AS max_amount,
               unique_users
        FROM   metrics_minutely
        WHERE  bucket >= $1
        ORDER  BY bucket ASC
    """, since)
    return [MinuteMetric(**_record_to_dict(r)) for r in rows]


# ── GET /api/metrics/categories ───────────────────────────────────
@router.get("/metrics/categories", response_model=List[CategoryStat])
async def get_categories(db: asyncpg.Connection = Depends(get_db)):
    """Cumulative volume and fraud count per merchant category."""
    rows = await db.fetch("""
        SELECT category, total_volume, tx_count, fraud_count
        FROM   category_stats
        ORDER  BY total_volume DESC
    """)
    return [CategoryStat(**_record_to_dict(r)) for r in rows]


# ── GET /api/metrics/countries ────────────────────────────────────
@router.get("/metrics/countries", response_model=List[CountryStat])
async def get_countries(db: asyncpg.Connection = Depends(get_db)):
    """Cumulative volume and fraud count per country."""
    rows = await db.fetch("""
        SELECT country, total_volume, tx_count, fraud_count
        FROM   country_stats
        ORDER  BY total_volume DESC
    """)
    return [CountryStat(**_record_to_dict(r)) for r in rows]


# ── GET /api/transactions ─────────────────────────────────────────
@router.get("/transactions", response_model=List[Transaction])
async def get_transactions(
    limit: int  = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    fraud_only: bool = Query(False),
    db: asyncpg.Connection = Depends(get_db),
):
    """Paginated recent transactions; optionally filter to fraud only."""
    where = "WHERE is_fraud = TRUE" if fraud_only else ""
    rows = await db.fetch(f"""
        SELECT transaction_id, user_id, merchant_id, merchant_category,
               amount, currency, country, payment_method, status,
               is_fraud, fraud_score, fraud_reasons, original_ts, processed_at
        FROM   transactions
        {where}
        ORDER  BY original_ts DESC
        LIMIT  $1 OFFSET $2
    """, limit, offset)
    return [Transaction(**_record_to_dict(r)) for r in rows]


# ── GET /api/alerts ───────────────────────────────────────────────
@router.get("/alerts", response_model=List[FraudAlert])
async def get_alerts(
    limit: int = Query(20, ge=1, le=200),
    db: asyncpg.Connection = Depends(get_db),
):
    """Most recent fraud alerts."""
    rows = await db.fetch("""
        SELECT id::text, transaction_id, user_id, alert_type,
               fraud_score, amount, alerted_at
        FROM   fraud_alerts
        ORDER  BY alerted_at DESC
        LIMIT  $1
    """, limit)
    return [FraudAlert(**_record_to_dict(r)) for r in rows]