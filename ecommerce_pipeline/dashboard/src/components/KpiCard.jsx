/*
 * KpiCard.jsx — Single metric display card with sparkline
 *
 * COMPONENT DESIGN:
 *   Accepts: label, value, prefix, suffix, history (array of numbers), color
 *   Renders: styled card with formatted value + small sparkline trend chart
 *
 * WHY RECHARTS?
 *   Recharts is a React-native charting library built on D3.
 *   Alternatives:
 *     Chart.js:  mature, but imperative API (setData, update()) — fights React's
 *                declarative model. Needs useRef + useEffect workarounds.
 *     D3:        powerful but low-level. Write SVG paths manually. ~2000 lines
 *                of code for what Recharts does in 20.
 *     Recharts:  declarative JSX, React-idiomatic, good for dashboards.
 *                Limitation: complex custom interactions need D3 escape hatches.
 *
 * RESPONSIVE CONTAINER:
 *   ResponsiveContainer width="100%" height={60} → chart fills its parent.
 *   Without it: you'd hardcode width={300} height={60} — breaks on mobile.
 *   Recharts calculates the actual pixel dimensions from the container's CSS width.
 */

import React from 'react';
import { ResponsiveContainer, AreaChart, Area, Tooltip } from 'recharts';

const styles = {
  card: {
    background: '#1e293b',
    borderRadius: '12px',
    padding: '20px 24px',
    border: '1px solid #334155',
    display: 'flex',
    flexDirection: 'column',
    gap: '8px',
    transition: 'border-color 0.2s',
  },
  label: {
    fontSize: '12px',
    fontWeight: '600',
    letterSpacing: '0.08em',
    textTransform: 'uppercase',
    color: '#64748b',
  },
  value: {
    fontSize: '32px',
    fontWeight: '700',
    letterSpacing: '-0.02em',
    lineHeight: 1,
    color: '#f1f5f9',
  },
  prefix: {
    fontSize: '18px',
    fontWeight: '500',
    color: '#94a3b8',
    marginRight: '2px',
  },
  suffix: {
    fontSize: '14px',
    color: '#64748b',
    marginLeft: '4px',
  },
};

function formatValue(value, prefix, suffix) {
  if (value === null || value === undefined) return '—';
  if (typeof value === 'string') return value;

  // Format large numbers with commas
  const num = parseFloat(value);
  if (isNaN(num)) return String(value);

  const formatted = num >= 1000
    ? num.toLocaleString('en-US', { maximumFractionDigits: 0 })
    : num.toLocaleString('en-US', { minimumFractionDigits: prefix === '$' ? 2 : 0, maximumFractionDigits: 2 });

  return formatted;
}

export function KpiCard({ label, value, prefix = '', suffix = '', history = [], color = '#3b82f6' }) {
  const sparkData = history.map((v, i) => ({ i, v: parseFloat(v) || 0 }));

  return (
    <div style={styles.card}>
      <div style={styles.label}>{label}</div>

      <div style={styles.value}>
        {prefix && <span style={styles.prefix}>{prefix}</span>}
        {formatValue(value, prefix, suffix)}
        {suffix && <span style={styles.suffix}>{suffix}</span>}
      </div>

      {sparkData.length > 1 && (
        <ResponsiveContainer width="100%" height={48}>
          <AreaChart data={sparkData} margin={{ top: 4, right: 0, bottom: 0, left: 0 }}>
            {/*
              No axes, no grid — pure sparkline.
              The shape of the line communicates the trend.
              Adding axis labels here would clutter the card.
              Full axes belong in the detail chart (see RevenueChart.jsx).
            */}
            <defs>
              <linearGradient id={`grad-${label}`} x1="0" y1="0" x2="0" y2="1">
                <stop offset="5%" stopColor={color} stopOpacity={0.3} />
                <stop offset="95%" stopColor={color} stopOpacity={0} />
              </linearGradient>
            </defs>
            <Tooltip
              contentStyle={{ background: '#0f172a', border: `1px solid ${color}`, borderRadius: '6px', fontSize: '12px' }}
              formatter={(v) => [prefix + v.toFixed(2) + suffix, label]}
              labelFormatter={() => ''}
            />
            <Area
              type="monotone"
              dataKey="v"
              stroke={color}
              strokeWidth={2}
              fill={`url(#grad-${label})`}
              dot={false}
              isAnimationActive={false}
              // isAnimationActive=false: re-renders every 5s.
              // With animation on: chart "resets" to 0 and grows each poll — jarring.
              // Turn off animation for high-frequency updates.
            />
          </AreaChart>
        </ResponsiveContainer>
      )}
    </div>
  );
}
