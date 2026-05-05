// utils/api.js — Centralised API client
import axios from 'axios';

const BASE_URL = process.env.REACT_APP_API_URL || 'http://localhost:8000';

export const api = axios.create({
  baseURL: BASE_URL,
  timeout: 10000,
});

// ── REST helpers ───────────────────────────────────────────────
export const fetchSummary         = ()           => api.get('/api/summary').then(r => r.data);
export const fetchTimeseries      = (minutes=60) => api.get(`/api/metrics/timeseries?minutes=${minutes}`).then(r => r.data);
export const fetchCategories      = ()           => api.get('/api/metrics/categories').then(r => r.data);
export const fetchCountries       = ()           => api.get('/api/metrics/countries').then(r => r.data);
export const fetchTransactions    = (limit=50, fraudOnly=false) =>
  api.get(`/api/transactions?limit=${limit}&fraud_only=${fraudOnly}`).then(r => r.data);
export const fetchAlerts          = (limit=20)  => api.get(`/api/alerts?limit=${limit}`).then(r => r.data);

// ── WebSocket ─────────────────────────────────────────────────
export const WS_URL = BASE_URL.replace(/^http/, 'ws') + '/ws/live';
