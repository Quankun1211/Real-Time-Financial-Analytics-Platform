// components/LiveFeed.jsx — Scrolling table of recent transactions
import React from 'react';

const RISK_COLOR = (score) => {
  if (score >= 0.7) return '#ff3c50';
  if (score >= 0.4) return '#f59e0b';
  return '#22c55e';
};

const fmt = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 });

export function LiveFeed({ transactions = [] }) {
  return (
    <div style={{ overflowX: 'auto' }}>
      <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: '13px' }}>
        <thead>
          <tr style={{ borderBottom: '1px solid var(--border)' }}>
            {['User', 'Category', 'Amount', 'Country', 'Method', 'Risk', 'Status'].map(h => (
              <th key={h} style={{ padding: '8px 12px', textAlign: 'left', color: 'var(--muted)', fontWeight: 500, fontFamily: 'Space Mono, monospace', fontSize: '11px', letterSpacing: '0.08em', textTransform: 'uppercase', whiteSpace: 'nowrap' }}>
                {h}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {transactions.length === 0 ? (
            <tr><td colSpan={7} style={{ padding: '24px', textAlign: 'center', color: 'var(--muted)' }}>Waiting for data…</td></tr>
          ) : transactions.map((tx, i) => (
            <tr key={tx.transaction_id || i} style={{
              borderBottom:  '1px solid var(--border)',
              background:    tx.is_fraud ? 'rgba(255,60,80,0.04)' : 'transparent',
              transition:    'background 0.2s',
            }}>
              <td style={{ padding: '10px 12px', fontFamily: 'Space Mono, monospace', fontSize: '12px' }}>{tx.user_id}</td>
              <td style={{ padding: '10px 12px' }}>
                <span style={{ background: 'var(--chip)', borderRadius: '6px', padding: '2px 8px', fontSize: '12px' }}>
                  {tx.merchant_category}
                </span>
              </td>
              <td style={{ padding: '10px 12px', fontWeight: 600 }}>
                {fmt.format(tx.amount)}
              </td>
              <td style={{ padding: '10px 12px', fontFamily: 'Space Mono, monospace', fontSize: '12px' }}>{tx.country}</td>
              <td style={{ padding: '10px 12px', color: 'var(--muted)', fontSize: '12px' }}>{tx.payment_method}</td>
              <td style={{ padding: '10px 12px' }}>
                <span style={{
                  display:      'inline-flex',
                  alignItems:   'center',
                  gap:          '5px',
                  color:        RISK_COLOR(tx.fraud_score),
                  fontFamily:   'Space Mono, monospace',
                  fontSize:     '12px',
                  fontWeight:   700,
                }}>
                  <span style={{ width: '6px', height: '6px', borderRadius: '50%', background: RISK_COLOR(tx.fraud_score), display: 'inline-block' }} />
                  {(tx.fraud_score * 100).toFixed(0)}%
                </span>
              </td>
              <td style={{ padding: '10px 12px' }}>
                {tx.is_fraud
                  ? <span style={{ color: '#ff3c50', fontWeight: 600, fontSize: '12px' }}>⚠ FRAUD</span>
                  : <span style={{ color: '#22c55e', fontSize: '12px' }}>✓ OK</span>
                }
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
