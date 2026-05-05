// components/Card.jsx — Reusable section card
import React from 'react';

export function Card({ title, subtitle, children, style = {} }) {
  return (
    <div style={{
      background:   'var(--card)',
      border:       '1px solid var(--border)',
      borderRadius: '16px',
      padding:      '24px',
      ...style,
    }}>
      {title && (
        <div style={{ marginBottom: '20px' }}>
          <h3 style={{ margin: 0, fontSize: '14px', fontWeight: 600, color: 'var(--text)', letterSpacing: '-0.01em' }}>{title}</h3>
          {subtitle && <p style={{ margin: '4px 0 0', fontSize: '12px', color: 'var(--muted)' }}>{subtitle}</p>}
        </div>
      )}
      {children}
    </div>
  );
}
