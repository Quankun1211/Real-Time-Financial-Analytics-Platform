"""
models/schemas.py — Pydantic response schemas for the FastAPI layer.
These are the shapes the frontend consumes; they decouple the DB schema
from the API contract.
"""
from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    merchant_id: str
    merchant_category: str
    amount: float
    currency: str
    country: str
    payment_method: str
    status: str
    is_fraud: bool
    fraud_score: float
    fraud_reasons: Optional[List[str]] = []
    original_ts: datetime
    processed_at: datetime


class FraudAlert(BaseModel):
    id: str
    transaction_id: Optional[str]
    user_id: str
    alert_type: str
    fraud_score: float
    amount: float
    alerted_at: datetime


class LiveSummary(BaseModel):
    total_transactions: int
    total_volume: float
    avg_transaction: float
    max_transaction: float
    fraud_count: int
    fraud_rate_pct: float
    unique_users: int
    unique_merchants: int


class MinuteMetric(BaseModel):
    bucket: datetime
    total_volume: float
    tx_count: int
    fraud_count: int
    avg_amount: float
    max_amount: float
    unique_users: int


class CategoryStat(BaseModel):
    category: str
    total_volume: float
    tx_count: int
    fraud_count: int


class CountryStat(BaseModel):
    country: str
    total_volume: float
    tx_count: int
    fraud_count: int
