// components/KpiCard.jsx — Single metric card with animated value
import React from 'react';

export function KpiCard({ label, value, sub, accent = false, alert = false }) {
  return (
    <div style={{
      background:   alert ? 'rgba(255,60,80,0.08)' : 'var(--card)',
      border:       `1px solid ${alert ? 'rgba(255,60,80,0.35)' : 'var(--border)'}`,
      borderRadius: '12px',
      padding:      '20px 24px',
      display:      'flex',
      flexDirection:'column',
      gap:          '6px',
      minWidth:     '160px',
      flex:         '1 1 160px',
    }}>
      <span style={{ fontSize: '11px', letterSpacing: '0.12em', textTransform: 'uppercase', color: 'var(--muted)', fontFamily: 'Space Mono, monospace' }}>
        {label}
      </span>
      <span style={{ fontSize: '28px', fontWeight: 700, color: alert ? '#ff3c50' : accent ? 'var(--accent)' : 'var(--text)', fontFamily: 'Space Mono, monospace', letterSpacing: '-0.02em' }}>
        {value ?? '—'}
      </span>
      {sub && (
        <span style={{ fontSize: '12px', color: 'var(--muted)' }}>{sub}</span>
      )}
    </div>
  );
}
