/*
 * PipelineStatus.jsx — Architecture diagram + live data flow status
 *
 * This component shows WHERE in the pipeline the data is flowing.
 * Purpose: during a live demo, interviewers can see the full architecture
 * at a glance without needing to explain each service separately.
 *
 * Each step glows green when data is flowing through it (based on last_updated
 * recency) and grey when idle.
 */

import React from 'react';

const STEPS = [
  { id: 'generator', label: 'Lambda\nGenerator', icon: 'λ', color: '#f59e0b' },
  { id: 'kinesis',   label: 'Kinesis\nStream',   icon: '≋', color: '#8b5cf6' },
  { id: 'processor', label: 'Lambda\nProcessor', icon: 'λ', color: '#3b82f6' },
  { id: 's3',        label: 'S3\nData Lake',     icon: '🪣', color: '#06b6d4' },
  { id: 'dynamodb',  label: 'DynamoDB\nKPIs',    icon: '⚡', color: '#10b981' },
  { id: 'rds',       label: 'RDS\nPostgreSQL',   icon: '🗄', color: '#ec4899' },
];

function Arrow() {
  return (
    <div style={{
      color: '#334155', fontSize: '20px', alignSelf: 'center',
      marginTop: '-12px', userSelect: 'none',
    }}>→</div>
  );
}

function StepNode({ step, active }) {
  return (
    <div style={{
      display: 'flex', flexDirection: 'column', alignItems: 'center', gap: '6px',
    }}>
      <div style={{
        width: '52px', height: '52px', borderRadius: '12px',
        border: `2px solid ${active ? step.color : '#1e293b'}`,
        background: active ? `${step.color}18` : '#0f172a',
        display: 'flex', alignItems: 'center', justifyContent: 'center',
        fontSize: '20px',
        boxShadow: active ? `0 0 12px ${step.color}44` : 'none',
        transition: 'all 0.4s ease',
      }}>
        {step.icon}
      </div>
      <div style={{
        fontSize: '10px', color: active ? '#94a3b8' : '#334155',
        textAlign: 'center', lineHeight: 1.4, whiteSpace: 'pre-line',
        transition: 'color 0.4s',
      }}>
        {step.label}
      </div>
    </div>
  );
}

export function PipelineStatus({ lastUpdated, kpis }) {
  // Consider the pipeline "active" if we got KPI data in the last 30 seconds
  const isActive = lastUpdated && (Date.now() - lastUpdated.getTime()) < 30_000;
  const hasOrders = isActive && (parseFloat(kpis?.orders_today) || 0) > 0;

  return (
    <div style={containerStyle}>
      <div style={titleStyle}>Pipeline Architecture</div>

      <div style={{ display: 'flex', alignItems: 'flex-start', gap: '8px', overflowX: 'auto', paddingBottom: '4px' }}>
        {STEPS.map((step, i) => (
          <React.Fragment key={step.id}>
            <StepNode step={step} active={hasOrders} />
            {i < STEPS.length - 1 && <Arrow />}
          </React.Fragment>
        ))}
      </div>

      <div style={{
        marginTop: '12px', fontSize: '11px', color: '#475569',
        display: 'flex', alignItems: 'center', gap: '6px',
      }}>
        <span style={{
          width: '8px', height: '8px', borderRadius: '50%',
          background: isActive ? '#10b981' : '#334155',
          display: 'inline-block',
          boxShadow: isActive ? '0 0 6px #10b981' : 'none',
        }} />
        {isActive
          ? `Live — last update ${lastUpdated?.toLocaleTimeString()}`
          : 'Idle — click Generate Orders to start the pipeline'
        }
      </div>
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
