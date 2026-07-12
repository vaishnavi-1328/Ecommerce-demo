/*
 * StatusBreakdown.jsx — Order status breakdown bar chart
 *
 * RECHARTS BAR CHART:
 *   BarChart: good for comparing discrete categories side-by-side.
 *   Each bar = one order status. Height = count of orders with that status.
 *
 * CELL COMPONENT:
 *   <Cell> inside <Bar> lets you set a different fill color per bar.
 *   Without Cell: all bars are the same color.
 *   With Cell: pending=yellow, confirmed=blue, delivered=green, cancelled=red.
 *   This uses the "semantic color" pattern — colors carry meaning, not just aesthetics.
 */

import React from 'react';
import {
  ResponsiveContainer, BarChart, Bar, Cell,
  XAxis, YAxis, Tooltip, CartesianGrid,
} from 'recharts';

const STATUS_COLORS = {
  pending:    '#f59e0b',
  confirmed:  '#3b82f6',
  processing: '#8b5cf6',
  shipped:    '#06b6d4',
  delivered:  '#10b981',
  cancelled:  '#ef4444',
  refunded:   '#6b7280',
};

function CustomTooltip({ active, payload }) {
  if (!active || !payload?.length) return null;
  const { name, value } = payload[0];
  return (
    <div style={{
      background: '#0f172a', border: `1px solid ${STATUS_COLORS[name] || '#334155'}`,
      borderRadius: '8px', padding: '8px 12px', fontSize: '13px',
    }}>
      <span style={{ color: STATUS_COLORS[name] || '#94a3b8', fontWeight: 600 }}>
        {name}
      </span>
      <span style={{ color: '#e2e8f0', marginLeft: '8px' }}>{value} orders</span>
    </div>
  );
}

export function StatusBreakdown({ kpis }) {
  // Extract status_* keys from kpis object
  const data = Object.entries(kpis || {})
    .filter(([k]) => k.startsWith('status_'))
    .map(([k, v]) => ({
      name: k.replace('status_', ''),
      count: parseFloat(v) || 0,
    }))
    .filter(d => d.count > 0)
    .sort((a, b) => {
      // Sort by logical funnel order
      const ORDER = ['pending','confirmed','processing','shipped','delivered','cancelled','refunded'];
      return ORDER.indexOf(a.name) - ORDER.indexOf(b.name);
    });

  if (!data.length) {
    return (
      <div style={containerStyle}>
        <div style={titleStyle}>Order Status Breakdown</div>
        <div style={{ color: '#475569', fontSize: '14px', padding: '24px 0', textAlign: 'center' }}>
          No status data yet
        </div>
      </div>
    );
  }

  return (
    <div style={containerStyle}>
      <div style={titleStyle}>Order Status Breakdown</div>
      <ResponsiveContainer width="100%" height={180}>
        <BarChart data={data} margin={{ top: 4, right: 8, bottom: 0, left: 0 }}>
          <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" vertical={false} />
          <XAxis
            dataKey="name"
            tick={{ fill: '#64748b', fontSize: 11 }}
            axisLine={false}
            tickLine={false}
          />
          <YAxis
            tick={{ fill: '#475569', fontSize: 11 }}
            axisLine={false}
            tickLine={false}
            width={30}
          />
          <Tooltip content={<CustomTooltip />} cursor={{ fill: '#1e293b' }} />
          <Bar dataKey="count" radius={[4, 4, 0, 0]} maxBarSize={48}>
            {data.map((entry) => (
              <Cell
                key={entry.name}
                fill={STATUS_COLORS[entry.name] || '#475569'}
              />
            ))}
          </Bar>
        </BarChart>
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
