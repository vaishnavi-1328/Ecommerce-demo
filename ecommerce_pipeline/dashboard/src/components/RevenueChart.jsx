/*
 * RevenueChart.jsx — Revenue time-series area chart
 *
 * Shows revenue_today trend over the last N polling intervals.
 * Data comes from the history array maintained in useKpis.js.
 *
 * CHART DESIGN CHOICES:
 *   AreaChart: shows trend + magnitude (filled area = cumulative sense of volume).
 *   Use BarChart when: comparing discrete categories (revenue by category).
 *   Use LineChart when: multiple overlapping metrics (revenue vs target).
 *   Use AreaChart when: single metric trend over time (revenue flow).
 *
 * RECHARTS COMPOSITION MODEL:
 *   Recharts uses composition — you build charts by assembling child components:
 *     <AreaChart>
 *       <CartesianGrid />   ← background grid lines
 *       <XAxis />           ← horizontal axis with tick labels
 *       <YAxis />           ← vertical axis with labels
 *       <Tooltip />         ← hover popup
 *       <Legend />          ← color legend (not used here)
 *       <Area />            ← the actual data series
 *     </AreaChart>
 *
 *   Each child is a React component. Recharts passes context (scales, dimensions)
 *   to children via React context, not props — this is why children don't need
 *   explicit width/height/scale props.
 */

import React from 'react';
import {
  ResponsiveContainer, AreaChart, Area,
  XAxis, YAxis, CartesianGrid, Tooltip,
} from 'recharts';

const BLUE = '#3b82f6';

function formatTime(timestamp) {
  return new Date(timestamp).toLocaleTimeString('en-US', {
    hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
  });
}

function CustomTooltip({ active, payload, label }) {
  // active: true when hovering over a data point
  // payload: array of { name, value, color } for each Area series
  // Returning null hides the tooltip; React renders it only when active=true.
  if (!active || !payload?.length) return null;
  return (
    <div style={{
      background: '#0f172a', border: '1px solid #3b82f6',
      borderRadius: '8px', padding: '10px 14px', fontSize: '13px',
    }}>
      <div style={{ color: '#64748b', marginBottom: '4px' }}>{formatTime(label)}</div>
      <div style={{ color: BLUE, fontWeight: '600' }}>
        ${parseFloat(payload[0]?.value || 0).toFixed(2)} revenue
      </div>
    </div>
  );
}

export function RevenueChart({ history }) {
  // Transform history snapshots into chart data points
  const data = history
    .filter(h => h.revenue_today !== null && h.revenue_today !== undefined)
    .map(h => ({
      timestamp: h.timestamp,
      revenue: parseFloat(h.revenue_today) || 0,
      orders: parseFloat(h.orders_today) || 0,
    }));

  if (data.length < 2) {
    return (
      <div style={emptyStyle}>
        Waiting for data... (polling every 5s)
      </div>
    );
  }

  return (
    <div style={containerStyle}>
      <div style={titleStyle}>Revenue — Live (last {data.length} readings)</div>
      <ResponsiveContainer width="100%" height={200}>
        <AreaChart data={data} margin={{ top: 8, right: 16, bottom: 0, left: 8 }}>
          <defs>
            <linearGradient id="revenueGrad" x1="0" y1="0" x2="0" y2="1">
              <stop offset="5%" stopColor={BLUE} stopOpacity={0.25} />
              <stop offset="95%" stopColor={BLUE} stopOpacity={0} />
            </linearGradient>
          </defs>

          {/*
            CartesianGrid: background lines. strokeDasharray="3 3" = dashed.
            Use subtle color — grid should guide the eye, not dominate.
          */}
          <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />

          {/*
            XAxis dataKey="timestamp": uses epoch ms as tick value.
            tickFormatter: converts raw value to display string.
            interval="preserveStartEnd": show first + last tick + auto-selected middle ticks.
            Without interval: Recharts shows every data point → overlapping labels.
          */}
          <XAxis
            dataKey="timestamp"
            tickFormatter={formatTime}
            tick={{ fill: '#475569', fontSize: 11 }}
            axisLine={{ stroke: '#1e293b' }}
            tickLine={false}
            interval="preserveStartEnd"
          />

          {/*
            YAxis: auto-scales to data range.
            tickFormatter: format as $N
            width=60: reserves horizontal space for the label text.
          */}
          <YAxis
            tickFormatter={v => `$${v.toFixed(0)}`}
            tick={{ fill: '#475569', fontSize: 11 }}
            axisLine={false}
            tickLine={false}
            width={55}
          />

          <Tooltip content={<CustomTooltip />} />

          <Area
            type="monotone"
            dataKey="revenue"
            stroke={BLUE}
            strokeWidth={2}
            fill="url(#revenueGrad)"
            dot={false}
            isAnimationActive={false}
          />
        </AreaChart>
      </ResponsiveContainer>
    </div>
  );
}

const containerStyle = {
  background: '#1e293b',
  borderRadius: '12px',
  padding: '20px 24px',
  border: '1px solid #334155',
};

const titleStyle = {
  fontSize: '12px',
  fontWeight: '600',
  letterSpacing: '0.08em',
  textTransform: 'uppercase',
  color: '#64748b',
  marginBottom: '16px',
};

const emptyStyle = {
  ...containerStyle,
  color: '#475569',
  fontSize: '14px',
  textAlign: 'center',
  padding: '40px',
};
