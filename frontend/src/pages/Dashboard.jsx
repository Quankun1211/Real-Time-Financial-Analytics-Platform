// pages/Dashboard.jsx
// Main analytics dashboard — real-time metrics, charts, fraud feed
import React, { useState, useEffect } from 'react';
import {
  AreaChart, Area, BarChart, Bar, PieChart, Pie, Cell,
  XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, Legend,
} from 'recharts';
import { format, parseISO } from 'date-fns';

import { useWebSocket }  from '../hooks/useWebSocket';
import { usePolling }    from '../hooks/usePolling';
import { KpiCard }       from '../components/KpiCard';
import { LiveFeed }      from '../components/LiveFeed';
import { Card }          from '../components/Card';
import {
  fetchSummary, fetchTimeseries, fetchCategories, fetchCountries, fetchAlerts, fetchTransactions
} from '../utils/api';

// ── Colour palette ─────────────────────────────────────────────
const COLORS = ['#6366f1', '#22d3ee', '#f59e0b', '#22c55e', '#f43f5e', '#a78bfa', '#34d399', '#fb923c'];
const CHART_GRID  = 'rgba(255,255,255,0.06)';
const CHART_TEXT  = '#8892a4';

const fmt$ = (v) => {
  const num = Number(v) || 0; 
  
  if (num >= 1_000_000) return `$${(num / 1_000_000).toFixed(1)}M`;
  if (num >= 1_000) return `$${(num / 1_000).toFixed(1)}K`;
  return `$${num.toFixed(0)}`;
};
const CustomTooltip = ({ active, payload, label }) => {
  if (!active || !payload?.length) return null;
  return (
    <div style={{ background: '#13192b', border: '1px solid rgba(255,255,255,0.12)', borderRadius: '10px', padding: '10px 14px', fontSize: '12px' }}>
      <p style={{ margin: '0 0 6px', color: '#8892a4', fontFamily: 'Space Mono, monospace' }}>{label}</p>
      {payload.map((p, i) => (
        <p key={i} style={{ margin: '2px 0', color: p.color }}>
          {p.name}: <strong>{p.name?.includes('Volume') || p.name?.includes('Amount') ? fmt$(p.value) : p.value?.toLocaleString()}</strong>
        </p>
      ))}
    </div>
  );
};

export function Dashboard() {
  const { connected, lastPayload } = useWebSocket();
  const [liveTransactions, setLiveTransactions] = useState([]);
  const [liveSummary, setLiveSummary] = useState(null);
  const [timeWindow, setTimeWindow] = useState(60);

  // REST polled data
  const { data: timeseries  } = usePolling(() => fetchTimeseries(timeWindow), 10000, []);
  const { data: categories  } = usePolling(fetchCategories,  15000, []);
  const { data: countries   } = usePolling(fetchCountries,   15000, []);
  const { data: alerts      } = usePolling(fetchAlerts,      8000,  []);
  // WebSocket live feed override
  useEffect(() => {
    if (!lastPayload) return;
    if (lastPayload.transactions) setLiveTransactions(lastPayload.transactions);
    console.log("Last payload: ",lastPayload);
    
    if (lastPayload.summary)      setLiveSummary(lastPayload.summary);
  }, [lastPayload]);

  // Fallback — poll summary if WS hasn't delivered yet
  const { data: restSummary } = usePolling(fetchSummary, 5000, null);
  const summary = liveSummary || restSummary;

  // Format timeseries x-axis label
  const tsData = (timeseries || []).map(d => ({
    ...d,
    label: format(parseISO(d.bucket), 'HH:mm'),
  }));

  return (
    <div style={{ maxWidth: '1440px', margin: '0 auto', padding: '28px 24px' }}>

      {/* ── Header ───────────────────────────────────────────── */}
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '32px' }}>
        <div>
          <h1 style={{ margin: 0, fontSize: '22px', fontWeight: 700, letterSpacing: '-0.03em', color: 'var(--text)' }}>
            <span style={{ color: 'var(--accent)' }}>⬡</span> Kafka Analytics
          </h1>
          <p style={{ margin: '4px 0 0', fontSize: '13px', color: 'var(--muted)' }}>
            Real-time financial transaction monitoring
          </p>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
          <span style={{ width: '8px', height: '8px', borderRadius: '50%', background: connected ? '#22c55e' : '#f43f5e', display: 'inline-block', boxShadow: connected ? '0 0 8px #22c55e' : 'none', animation: connected ? 'pulse 2s infinite' : 'none' }} />
          <span style={{ fontSize: '12px', color: 'var(--muted)', fontFamily: 'Space Mono, monospace' }}>
            {connected ? 'LIVE' : 'RECONNECTING…'}
          </span>
        </div>
      </div>

      {/* ── KPI Row ──────────────────────────────────────────── */}
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '12px', marginBottom: '24px' }}>
        <KpiCard label="Total Transactions" value={(summary?.total_transactions || 0).toLocaleString()} />
        <KpiCard label="24h Volume"         value={fmt$(summary?.total_volume || 0)}   accent />
        <KpiCard label="Avg Transaction"    value={fmt$(summary?.avg_transaction || 0)} />
        <KpiCard label="Unique Users"       value={(summary?.unique_users || 0).toLocaleString()} />
        <KpiCard label="Fraud Detected"     value={(summary?.fraud_count || 0).toLocaleString()}  alert />
        <KpiCard 
          label="Fraud Rate" 
          value={`${Number(summary?.fraud_rate_pct || 0).toFixed(2)}%`} 
          alert 
          sub="of all transactions" 
        />
      </div>

      {/* ── Time-window selector ─────────────────────────────── */}
      <div style={{ display: 'flex', gap: '8px', marginBottom: '20px', alignItems: 'center' }}>
        <span style={{ fontSize: '12px', color: 'var(--muted)' }}>Time window:</span>
        {[15, 60, 360, 1440].map(m => (
          <button key={m} onClick={() => setTimeWindow(m)} style={{
            padding:      '4px 12px',
            borderRadius: '6px',
            border:       `1px solid ${timeWindow === m ? 'var(--accent)' : 'var(--border)'}`,
            background:   timeWindow === m ? 'rgba(99,102,241,0.15)' : 'transparent',
            color:        timeWindow === m ? 'var(--accent)' : 'var(--muted)',
            cursor:       'pointer',
            fontSize:     '12px',
            fontFamily:   'Space Mono, monospace',
          }}>
            {m >= 60 ? `${m/60}h` : `${m}m`}
          </button>
        ))}
      </div>

      {/* ── Charts Row 1 ─────────────────────────────────────── */}
      <div style={{ display: 'grid', gridTemplateColumns: '2fr 1fr', gap: '16px', marginBottom: '16px' }}>

        {/* Volume area chart */}
        <Card title="Transaction Volume" subtitle="Rolling volume over selected window">
          <ResponsiveContainer width="100%" height={220}>
            <AreaChart data={tsData} margin={{ top: 5, right: 10, bottom: 0, left: 0 }}>
              <defs>
                <linearGradient id="gradVol" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="0%"   stopColor="#6366f1" stopOpacity={0.4} />
                  <stop offset="100%" stopColor="#6366f1" stopOpacity={0}   />
                </linearGradient>
              </defs>
              <CartesianGrid stroke={CHART_GRID} vertical={false} />
              <XAxis dataKey="label" tick={{ fill: CHART_TEXT, fontSize: 11 }} axisLine={false} tickLine={false} interval="preserveStartEnd" />
              <YAxis tickFormatter={fmt$} tick={{ fill: CHART_TEXT, fontSize: 11 }} axisLine={false} tickLine={false} width={55} />
              <Tooltip content={<CustomTooltip />} />
              <Area type="monotone" dataKey="total_volume" name="Volume" stroke="#6366f1" fill="url(#gradVol)" strokeWidth={2} dot={false} />
            </AreaChart>
          </ResponsiveContainer>
        </Card>

        {/* Category pie */}
        <Card title="Spend by Category" subtitle="Cumulative volume share">
          <ResponsiveContainer width="100%" height={220}>
            <PieChart>
              <Pie
                data={categories || []}
                dataKey="total_volume"
                nameKey="category"
                cx="50%"
                cy="50%"
                outerRadius={80}
                innerRadius={45}
                paddingAngle={3}
                strokeWidth={0}
              >
                {(categories || []).map((_, i) => (
                  <Cell key={i} fill={COLORS[i % COLORS.length]} />
                ))}
              </Pie>
              <Tooltip formatter={(v) => fmt$(v)} contentStyle={{ background: '#13192b', border: '1px solid rgba(255,255,255,0.12)', borderRadius: '10px', fontSize: '12px' }} />
              <Legend iconType="circle" iconSize={8} formatter={(v) => <span style={{ fontSize: '11px', color: CHART_TEXT }}>{v}</span>} />
            </PieChart>
          </ResponsiveContainer>
        </Card>
      </div>

      {/* ── Charts Row 2 ─────────────────────────────────────── */}
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '16px', marginBottom: '16px' }}>

        {/* Fraud bar chart */}
        <Card title="Fraud vs Legitimate Transactions" subtitle="Per-minute count">
          <ResponsiveContainer width="100%" height={200}>
            <BarChart data={tsData} margin={{ top: 5, right: 10, bottom: 0, left: 0 }}>
              <CartesianGrid stroke={CHART_GRID} vertical={false} />
              <XAxis dataKey="label" tick={{ fill: CHART_TEXT, fontSize: 11 }} axisLine={false} tickLine={false} interval="preserveStartEnd" />
              <YAxis tick={{ fill: CHART_TEXT, fontSize: 11 }} axisLine={false} tickLine={false} />
              <Tooltip content={<CustomTooltip />} />
              <Bar dataKey="tx_count"    name="Legitimate" fill="#6366f1" radius={[4,4,0,0]} stackId="a" />
              <Bar dataKey="fraud_count" name="Fraud"      fill="#f43f5e" radius={[4,4,0,0]} stackId="a" />
            </BarChart>
          </ResponsiveContainer>
        </Card>

        {/* Country bar */}
        <Card title="Volume by Country" subtitle="Top countries by transaction value">
          <ResponsiveContainer width="100%" height={200}>
            <BarChart data={(countries || []).slice(0, 8)} layout="vertical" margin={{ top: 5, right: 20, bottom: 0, left: 10 }}>
              <CartesianGrid stroke={CHART_GRID} horizontal={false} />
              <XAxis type="number" tickFormatter={fmt$} tick={{ fill: CHART_TEXT, fontSize: 11 }} axisLine={false} tickLine={false} />
              <YAxis type="category" dataKey="country" tick={{ fill: CHART_TEXT, fontSize: 11, fontFamily: 'Space Mono' }} axisLine={false} tickLine={false} width={28} />
              <Tooltip content={<CustomTooltip />} />
              <Bar dataKey="total_volume" name="Volume" fill="#22d3ee" radius={[0,4,4,0]} />
            </BarChart>
          </ResponsiveContainer>
        </Card>
      </div>

      {/* ── Live Feed + Alerts ───────────────────────────────── */}
      <div style={{ display: 'grid', gridTemplateColumns: '2fr 1fr', gap: '16px' }}>

        <Card title="Live Transaction Feed" subtitle="WebSocket — updated every 2 seconds">
          <LiveFeed transactions={liveTransactions} />
        </Card>

        <Card title="⚠ Fraud Alerts" subtitle="Most recent anomalies detected">
          <div style={{ display: 'flex', flexDirection: 'column', gap: '8px', maxHeight: '380px', overflowY: 'auto' }}>
            {(alerts || []).length === 0 ? (
              <p style={{ color: 'var(--muted)', fontSize: '13px' }}>No alerts yet…</p>
            ) : (alerts || []).map((a, i) => (
              <div key={i} style={{ background: 'rgba(244,63,94,0.08)', border: '1px solid rgba(244,63,94,0.2)', borderRadius: '10px', padding: '12px' }}>
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start' }}>
                  <span style={{ fontSize: '12px', fontFamily: 'Space Mono, monospace', color: '#f43f5e', fontWeight: 700 }}>{a.user_id}</span>
                  <span style={{ fontSize: '11px', color: 'var(--muted)' }}>{format(parseISO(a.alerted_at), 'HH:mm:ss')}</span>
                </div>
                <p style={{ margin: '4px 0 0', fontSize: '13px', color: 'var(--text)' }}>
                  <strong>${Number(a.amount).toLocaleString('en-US', { minimumFractionDigits: 2 })}</strong>
                  <span style={{ color: 'var(--muted)', marginLeft: '8px', fontSize: '11px' }}>{a.alert_type}</span>
                </p>
                <span style={{ fontSize: '11px', background: 'rgba(244,63,94,0.2)', color: '#f43f5e', padding: '2px 8px', borderRadius: '4px', marginTop: '4px', display: 'inline-block' }}>
                  score: {(a.fraud_score * 100).toFixed(0)}%
                </span>
              </div>
            ))}
          </div>
        </Card>
      </div>
    </div>
  );
}
