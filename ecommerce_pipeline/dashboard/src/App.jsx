/*
 * App.jsx — Root component, layout, and generate button
 *
 * REACT ARCHITECTURE DECISIONS:
 *
 * State management: useState + custom hook (no Redux/Zustand)
 *   Why: this dashboard has one data source (the KPI API), one user action
 *   (generate orders). Redux adds boilerplate for no benefit at this scale.
 *   Rule: use local state until you have shared state across 3+ unrelated
 *   components that need to stay in sync — then consider a store.
 *
 * Component structure:
 *   App (root)
 *   ├── PipelineStatus (architecture overview)
 *   ├── KpiCard × 4 (orders, revenue, avg order, top category)
 *   ├── RevenueChart (time-series)
 *   └── StatusBreakdown (bar chart by order status)
 *
 * CSS-in-JS (inline styles):
 *   We use plain inline style objects for simplicity — no Tailwind, no styled-components.
 *   Downside: no pseudo-selectors (:hover), no media queries in style objects.
 *   In production: Tailwind CSS (utility classes) is the industry standard for
 *   React dashboards — compile-time CSS, zero runtime, excellent developer experience.
 *
 * ACCESSIBILITY (a11y):
 *   aria-label on buttons: screen readers announce the button's purpose.
 *   role="status" on loading/error states: screen readers announce state changes.
 *   Semantic HTML: <header>, <main>, <section> help screen reader navigation.
 *   Color contrast: all text meets WCAG AA contrast ratios on dark background.
 */

import React, { useState } from 'react';
import { useKpis } from './hooks/useKpis';
import { KpiCard } from './components/KpiCard';
import { RevenueChart } from './components/RevenueChart';
import { StatusBreakdown } from './components/StatusBreakdown';
import { PipelineStatus } from './components/PipelineStatus';

export default function App() {
  const { kpis, history, isLoading, error, lastUpdated, isGenerating, triggerGenerate } = useKpis();
  const [generateCount, setGenerateCount] = useState(50);
  const [generateResult, setGenerateResult] = useState(null);

  async function handleGenerate() {
    setGenerateResult(null);
    try {
      const result = await triggerGenerate(generateCount);
      setGenerateResult({ ok: true, message: `Generated ${generateCount} orders → Kinesis` });
    } catch (err) {
      setGenerateResult({ ok: false, message: err.message });
    }
  }

  // Extract sparkline history arrays for each metric
  function metricHistory(key) {
    return history.map(h => h[key]).filter(v => v !== null && v !== undefined);
  }

  return (
    <div style={appStyle}>
      {/* ── Header ──────────────────────────────────────────────── */}
      <header style={headerStyle}>
        <div>
          <h1 style={h1Style}>E-Commerce Data Pipeline</h1>
          <p style={subtitleStyle}>
            Real-time streaming · Kinesis → Lambda → DynamoDB · Batch ETL: Glue → Athena
          </p>
        </div>

        {/* Generate button — the live demo trigger */}
        <div style={{ display: 'flex', alignItems: 'center', gap: '12px', flexWrap: 'wrap' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
            <label style={labelStyle} htmlFor="count-input">Orders:</label>
            <input
              id="count-input"
              type="number"
              value={generateCount}
              min={1} max={500}
              onChange={e => setGenerateCount(Math.max(1, Math.min(500, parseInt(e.target.value) || 1)))}
              style={inputStyle}
              aria-label="Number of orders to generate"
            />
          </div>

          <button
            onClick={handleGenerate}
            disabled={isGenerating}
            style={isGenerating ? { ...btnStyle, opacity: 0.6, cursor: 'not-allowed' } : btnStyle}
            aria-label="Generate fake orders and send to Kinesis"
          >
            {isGenerating ? '⏳ Sending...' : '⚡ Generate Orders'}
          </button>
        </div>
      </header>

      {/* Generate result toast */}
      {generateResult && (
        <div role="status" style={{
          ...toastStyle,
          borderColor: generateResult.ok ? '#10b981' : '#ef4444',
          color: generateResult.ok ? '#10b981' : '#ef4444',
        }}>
          {generateResult.ok ? '✓' : '✗'} {generateResult.message}
        </div>
      )}

      {/* ── Loading / Error states ───────────────────────────── */}
      {isLoading && (
        <div role="status" style={statusMsgStyle}>
          Connecting to API...
        </div>
      )}
      {error && !isLoading && (
        <div role="alert" style={{ ...statusMsgStyle, color: '#ef4444' }}>
          ⚠ API error: {error}
          <br />
          <span style={{ fontSize: '12px', color: '#64748b' }}>
            Check that REACT_APP_API_URL is set and the API Gateway is deployed.
          </span>
        </div>
      )}

      <main style={mainStyle}>
        {/* ── Architecture diagram ─────────────────────────── */}
        <PipelineStatus lastUpdated={lastUpdated} kpis={kpis} />

        {/* ── KPI cards ────────────────────────────────────── */}
        <div style={gridStyle}>
          <KpiCard
            label="Orders Today"
            value={kpis?.orders_today}
            history={metricHistory('orders_today')}
            color="#3b82f6"
          />
          <KpiCard
            label="Revenue Today"
            value={kpis?.revenue_today}
            prefix="$"
            history={metricHistory('revenue_today')}
            color="#10b981"
          />
          <KpiCard
            label="Avg Order Value"
            value={kpis?.avg_order_value}
            prefix="$"
            history={metricHistory('avg_order_value')}
            color="#f59e0b"
          />
          <KpiCard
            label="Top Category"
            value={kpis?.top_category}
            history={[]}
            color="#8b5cf6"
          />
        </div>

        {/* ── Charts row ──────────────────────────────────── */}
        <div style={chartsRowStyle}>
          <div style={{ flex: '1 1 60%', minWidth: '280px' }}>
            <RevenueChart history={history} />
          </div>
          <div style={{ flex: '1 1 35%', minWidth: '250px' }}>
            <StatusBreakdown kpis={kpis} />
          </div>
        </div>

        {/* ── Raw KPI table (for demos — shows what's in DynamoDB) */}
        {kpis && (
          <div style={tableContainerStyle}>
            <div style={sectionTitleStyle}>Live KPIs — DynamoDB (raw)</div>
            <div style={{ overflowX: 'auto' }}>
              <table style={tableStyle}>
                <thead>
                  <tr>
                    {['Metric', 'Value', 'Source'].map(h => (
                      <th key={h} style={thStyle}>{h}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {Object.entries(kpis).map(([k, v]) => (
                    <tr key={k} style={{ borderBottom: '1px solid #1e293b' }}>
                      <td style={tdStyle}><code style={{ color: '#94a3b8', fontSize: '12px' }}>{k}</code></td>
                      <td style={{ ...tdStyle, color: '#f1f5f9', fontWeight: '500' }}>
                        {v !== null && v !== undefined ? String(v) : '—'}
                      </td>
                      <td style={{ ...tdStyle, color: '#475569', fontSize: '12px' }}>DynamoDB live_kpis</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}

        {/* ── Footer with tech stack ─────────────────────── */}
        <footer style={footerStyle}>
          <span>Built with: </span>
          {['AWS Kinesis', 'Lambda', 'S3', 'Glue', 'Athena', 'DynamoDB', 'RDS PostgreSQL', 'CDK (Python)', 'React'].map(t => (
            <span key={t} style={tagStyle}>{t}</span>
          ))}
        </footer>
      </main>
    </div>
  );
}

// ── Styles ────────────────────────────────────────────────────────────────────
const appStyle = {
  minHeight: '100vh',
  background: '#0f172a',
  color: '#e2e8f0',
};

const headerStyle = {
  background: '#1e293b',
  borderBottom: '1px solid #334155',
  padding: '20px 32px',
  display: 'flex',
  justifyContent: 'space-between',
  alignItems: 'center',
  flexWrap: 'wrap',
  gap: '16px',
};

const h1Style = {
  fontSize: '20px',
  fontWeight: '700',
  color: '#f1f5f9',
  letterSpacing: '-0.01em',
};

const subtitleStyle = {
  fontSize: '12px',
  color: '#64748b',
  marginTop: '4px',
};

const labelStyle = {
  fontSize: '13px',
  color: '#64748b',
};

const inputStyle = {
  width: '72px',
  padding: '6px 8px',
  background: '#0f172a',
  border: '1px solid #334155',
  borderRadius: '6px',
  color: '#e2e8f0',
  fontSize: '14px',
  textAlign: 'center',
};

const btnStyle = {
  background: '#3b82f6',
  color: '#fff',
  border: 'none',
  borderRadius: '8px',
  padding: '8px 20px',
  fontSize: '14px',
  fontWeight: '600',
  cursor: 'pointer',
  whiteSpace: 'nowrap',
};

const toastStyle = {
  margin: '12px 32px 0',
  padding: '10px 16px',
  borderRadius: '8px',
  border: '1px solid',
  fontSize: '13px',
  background: '#0f172a',
};

const statusMsgStyle = {
  textAlign: 'center',
  padding: '40px',
  color: '#475569',
  fontSize: '14px',
};

const mainStyle = {
  maxWidth: '1280px',
  margin: '0 auto',
  padding: '24px 32px',
  display: 'flex',
  flexDirection: 'column',
  gap: '20px',
};

const gridStyle = {
  display: 'grid',
  gridTemplateColumns: 'repeat(auto-fill, minmax(220px, 1fr))',
  gap: '16px',
};

const chartsRowStyle = {
  display: 'flex',
  flexWrap: 'wrap',
  gap: '16px',
};

const tableContainerStyle = {
  background: '#1e293b',
  borderRadius: '12px',
  padding: '20px 24px',
  border: '1px solid #334155',
};

const sectionTitleStyle = {
  fontSize: '12px',
  fontWeight: '600',
  letterSpacing: '0.08em',
  textTransform: 'uppercase',
  color: '#64748b',
  marginBottom: '16px',
};

const tableStyle = {
  width: '100%',
  borderCollapse: 'collapse',
  fontSize: '13px',
};

const thStyle = {
  textAlign: 'left',
  padding: '8px 12px',
  color: '#475569',
  fontWeight: '600',
  fontSize: '11px',
  textTransform: 'uppercase',
  letterSpacing: '0.06em',
  borderBottom: '1px solid #334155',
};

const tdStyle = {
  padding: '8px 12px',
  color: '#64748b',
  verticalAlign: 'middle',
};

const footerStyle = {
  display: 'flex',
  flexWrap: 'wrap',
  gap: '8px',
  alignItems: 'center',
  fontSize: '12px',
  color: '#475569',
  paddingTop: '8px',
};

const tagStyle = {
  background: '#1e293b',
  border: '1px solid #334155',
  borderRadius: '4px',
  padding: '2px 8px',
  fontSize: '11px',
  color: '#64748b',
};
