// App.js — Root component and global CSS variables
import React from 'react';
import { Dashboard } from './pages/Dashboard';

const globalStyles = `
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

  :root {
    --bg:     #090d1a;
    --card:   #0f1424;
    --border: rgba(255, 255, 255, 0.07);
    --text:   #e8eaf0;
    --muted:  #5a6278;
    --accent: #6366f1;
    --chip:   rgba(99, 102, 241, 0.12);
  }

  body {
    background: var(--bg);
    color:      var(--text);
    font-family: 'DM Sans', sans-serif;
    min-height: 100vh;
    -webkit-font-smoothing: antialiased;
  }

  /* Background grid texture */
  body::before {
    content: '';
    position: fixed;
    inset: 0;
    background-image:
      linear-gradient(rgba(99,102,241,0.03) 1px, transparent 1px),
      linear-gradient(90deg, rgba(99,102,241,0.03) 1px, transparent 1px);
    background-size: 40px 40px;
    pointer-events: none;
    z-index: 0;
  }

  #root { position: relative; z-index: 1; }

  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-track { background: transparent; }
  ::-webkit-scrollbar-thumb { background: var(--border); border-radius: 3px; }

  @keyframes pulse {
    0%, 100% { opacity: 1; }
    50%       { opacity: 0.4; }
  }
`;

export default function App() {
  return (
    <>
      <style>{globalStyles}</style>
      <Dashboard />
    </>
  );
}
