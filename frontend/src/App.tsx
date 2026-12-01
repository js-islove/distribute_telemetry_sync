import { useEffect, useState } from "react";
import type { ConflictRecord, DashboardSummary } from "./types";

const API_BASE = "http://localhost:8000";
const POLL_INTERVAL_MS = 2000;

function formatTime(iso: string | null): string {
  if (!iso) return "-";
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? iso : date.toLocaleString();
}

export default function App() {
  const [summary, setSummary] = useState<DashboardSummary | null>(null);
  const [conflicts, setConflicts] = useState<ConflictRecord[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [lastUpdated, setLastUpdated] = useState<string>("-");

  useEffect(() => {
    let active = true;

    const fetchData = async () => {
      try {
        const [summaryRes, conflictsRes] = await Promise.all([
          fetch(`${API_BASE}/api/v1/dashboard/summary`),
          fetch(`${API_BASE}/api/v1/conflicts?limit=50`),
        ]);

        if (!summaryRes.ok || !conflictsRes.ok) {
          throw new Error(`HTTP error (${summaryRes.status} / ${conflictsRes.status})`);
        }

        const summaryData: DashboardSummary = await summaryRes.json();
        const conflictsData = await conflictsRes.json();

        if (!active) return;
        setSummary(summaryData);
        setConflicts(conflictsData.conflicts ?? []);
        setError(null);
        setLastUpdated(new Date().toLocaleTimeString());
      } catch {
        if (!active) return;
        setError("Central server unreachable. Retrying every 2s...");
      }
    };

    fetchData();
    const timer = setInterval(fetchData, POLL_INTERVAL_MS);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, []);

  return (
    <main className="container">
      <header className="header">
        <h1>Telemetry Sync Monitor</h1>
        <span className="meta">Last polled: {lastUpdated}</span>
      </header>

      {error && <div className="banner-error">{error}</div>}

      {!summary ? (
        <p>Waiting for data from {API_BASE}...</p>
      ) : (
        <>
          <section className="stats-grid">
            <div className="stat-box">
              <div className="stat-label">Registered Devices</div>
              <div className="stat-value">{summary.totals.devices}</div>
            </div>
            <div className="stat-box">
              <div className="stat-label">Total Accepted</div>
              <div className="stat-value">{summary.totals.accepted}</div>
            </div>
            <div className="stat-box">
              <div className="stat-label">Duplicates</div>
              <div className="stat-value">{summary.totals.duplicates}</div>
            </div>
            <div className="stat-box">
              <div className="stat-label">Conflicts</div>
              <div className="stat-value">{summary.totals.conflicts}</div>
            </div>
            <div className="stat-box">
              <div className="stat-label">Pending Sync</div>
              <div className="stat-value">{summary.totals.pending}</div>
            </div>
          </section>

          <section>
            <h2>Devices &amp; Latest Known State</h2>
            {summary.devices.length === 0 ? (
              <p>No devices registered yet. Start the simulator to see live data.</p>
            ) : (
              <table>
                <thead>
                  <tr>
                    <th>Device ID</th>
                    <th>Latest Seq</th>
                    <th>Temp (°C)</th>
                    <th>Battery (%)</th>
                    <th>Status</th>
                    <th>Accepted</th>
                    <th>Duplicates</th>
                    <th>Conflicts</th>
                    <th>Pending</th>
                    <th>Last Successful Sync</th>
                  </tr>
                </thead>
                <tbody>
                  {summary.devices.map((d) => (
                    <tr key={d.device_id}>
                      <td><strong>{d.device_id}</strong></td>
                      <td>{d.latest_seq_num >= 0 ? d.latest_seq_num : "-"}</td>
                      <td>{d.temperature !== null ? d.temperature.toFixed(2) : "-"}</td>
                      <td>{d.battery_pct !== null ? d.battery_pct.toFixed(1) : "-"}</td>
                      <td>{d.status ?? "-"}</td>
                      <td>{d.accepted_count}</td>
                      <td>{d.duplicate_count}</td>
                      <td>{d.conflict_count}</td>
                      <td>{d.pending_count}</td>
                      <td>{formatTime(d.last_sync_at)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </section>

          <section>
            <h2>Conflicting Records ({conflicts.length})</h2>
            {conflicts.length === 0 ? (
              <p>No conflicts detected.</p>
            ) : (
              <table>
                <thead>
                  <tr>
                    <th>ID</th>
                    <th>Device ID</th>
                    <th>Seq</th>
                    <th>Incoming Payload</th>
                    <th>Detected At</th>
                  </tr>
                </thead>
                <tbody>
                  {conflicts.map((c) => (
                    <tr key={c.id}>
                      <td>{c.id}</td>
                      <td>{c.device_id}</td>
                      <td>{c.seq_num}</td>
                      <td>
                        <code>{JSON.stringify(c.incoming_payload)}</code>
                      </td>
                      <td>{formatTime(c.detected_at)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </section>
        </>
      )}
    </main>
  );
}