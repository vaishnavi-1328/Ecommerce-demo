/*
 * useKpis.js — Custom React hook for polling KPIs from API Gateway
 *
 * WHAT IS A CUSTOM HOOK?
 *   A function starting with "use" that uses React's built-in hooks.
 *   Purpose: extract stateful logic out of components so it can be
 *   reused and tested independently.
 *
 *   Without custom hook: KPI fetching logic lives inside App.jsx — mixed
 *   with rendering code, hard to test, can't reuse in other components.
 *   With custom hook: fetching is isolated here, App.jsx just calls
 *   useKpis() and gets {kpis, history, isLoading, error, triggerGenerate}.
 *
 * POLLING vs WEBSOCKET vs SSE:
 *   Polling: client asks server "any updates?" every N seconds.
 *     Simple, works everywhere, firewall-friendly.
 *     Inefficiency: requests happen even when data hasn't changed.
 *     Our choice: simple, low request volume, DynamoDB cost is negligible.
 *
 *   WebSocket: bidirectional, persistent connection. Server pushes updates.
 *     Efficient: zero requests when no updates. Real-time (<100ms latency).
 *     Complex: need to manage connection lifecycle, reconnects, AWS API GW
 *     WebSocket adds cost ($1/million connection-minutes).
 *     Use when: chat apps, live gaming, stock tickers.
 *
 *   Server-Sent Events (SSE): server pushes, client listens. Unidirectional.
 *     Simpler than WebSocket. Works over standard HTTP.
 *     Use when: one-way server→client push (notifications, progress bars).
 *
 *   For a demo dashboard polled every 5s: polling is perfect.
 *   In production with 10,000 concurrent viewers: consider SSE or WebSocket.
 *
 * ABORT CONTROLLER:
 *   Without cleanup: if the component unmounts while a fetch is in-flight,
 *   the fetch completes and tries to call setState on an unmounted component
 *   → React warning: "Can't perform a React state update on an unmounted component"
 *   → Potential memory leak (closure holds reference to stale component).
 *
 *   AbortController: cancel the in-flight fetch when the component unmounts.
 *   The cleanup function in useEffect runs on unmount.
 *   fetch(url, { signal: controller.signal }) — fetch respects the signal.
 */

import { useState, useEffect, useRef, useCallback } from 'react';
import { API_URL, POLL_INTERVAL_MS, MAX_HISTORY_POINTS } from '../config';

export function useKpis() {
  const [kpis, setKpis] = useState(null);
  const [history, setHistory] = useState([]);  // array of {timestamp, ...kpis}
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState(null);
  const [lastUpdated, setLastUpdated] = useState(null);
  const [isGenerating, setIsGenerating] = useState(false);

  // useRef for the interval ID so we can clear it in cleanup
  // useRef: mutable container that survives re-renders without causing re-renders.
  // Don't use useState for the intervalId — setState triggers a re-render.
  const intervalRef = useRef(null);

  const fetchKpis = useCallback(async (signal) => {
    try {
      const response = await fetch(`${API_URL}/kpis`, {
        signal,
        headers: { 'Accept': 'application/json' },
      });

      if (!response.ok) {
        throw new Error(`API error: ${response.status} ${response.statusText}`);
      }

      const data = await response.json();
      const snapshot = data.kpis || {};

      setKpis(snapshot);
      setLastUpdated(new Date());
      setError(null);

      // Append to history for sparkline charts.
      // Keep only the last MAX_HISTORY_POINTS entries.
      // functional update form: setHistory(prev => ...) is safe from stale closure.
      setHistory(prev => {
        const point = { timestamp: Date.now(), ...snapshot };
        const updated = [...prev, point];
        return updated.slice(-MAX_HISTORY_POINTS);
      });

    } catch (err) {
      // AbortError is expected on unmount — not a real error
      if (err.name !== 'AbortError') {
        setError(err.message);
        console.error('KPI fetch failed:', err);
      }
    } finally {
      setIsLoading(false);
    }
  }, []);  // empty deps: this function never changes identity

  useEffect(() => {
    // Start polling immediately, then every POLL_INTERVAL_MS
    const controller = new AbortController();

    fetchKpis(controller.signal);

    intervalRef.current = setInterval(() => {
      fetchKpis(controller.signal);
    }, POLL_INTERVAL_MS);

    // Cleanup: runs when component unmounts or deps change
    return () => {
      controller.abort();
      clearInterval(intervalRef.current);
    };
  }, [fetchKpis]);

  // triggerGenerate: call the data generator API to produce new orders
  // Used by the "Generate Orders" button in the UI for live demos.
  const triggerGenerate = useCallback(async (count = 50) => {
    setIsGenerating(true);
    try {
      const response = await fetch(`${API_URL}/generate`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ count }),
      });
      const data = await response.json();
      return data;
    } catch (err) {
      console.error('Generate failed:', err);
      throw err;
    } finally {
      setIsGenerating(false);
    }
  }, []);

  return { kpis, history, isLoading, error, lastUpdated, isGenerating, triggerGenerate };
}
