import { useEffect, useState } from "react";
import { api, type SummaryStats, type TransactionRow } from "../api";
import { formatAmount } from "../format";
import { useReload } from "../useReload";
import { LinkButton } from "./LinkButton";
import { RiskPill } from "./RiskPill";

export function Overview() {
  const [stats, setStats] = useState<SummaryStats | null>(null);
  const [rows, setRows] = useState<TransactionRow[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [version, reload] = useReload();

  useEffect(() => {
    Promise.all([api.summary(), api.transactions(8)])
      .then(([s, t]) => {
        setStats(s);
        setRows(t);
        setError(null); // an earlier failed load is over
      })
      .catch((e) => setError(String(e)));
  }, [version]);

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Overview</h1>
        <LinkButton onLinked={reload} />
      </div>
      {error && <p className="error-text">Couldn't reach the backend: {error}</p>}
      {!stats && !error && <p className="muted">Loading…</p>}

      {stats && (
        <div className="stat-grid">
          <div className="stat-card">
            <p className="stat-label">Linked accounts</p>
            <p className="stat-value">{stats.account_count}</p>
          </div>
          <div className="stat-card">
            <p className="stat-label">Flagged, 7 days</p>
            <p className="stat-value">
              {stats.flagged_high_7d > 0 ? (
                <span style={{ color: "var(--danger)" }}>{stats.flagged_high_7d} high</span>
              ) : stats.flagged_medium_7d > 0 ? (
                <span style={{ color: "var(--warning)" }}>{stats.flagged_medium_7d} medium</span>
              ) : (
                "0"
              )}
            </p>
          </div>
          <div className="stat-card">
            <p className="stat-label">Spend, 30 days</p>
            <p className="stat-value">{formatAmount(stats.spend_30d)}</p>
          </div>
        </div>
      )}

      <p className="section-label">Recent transactions</p>
      <table className="data-table">
        <thead>
          <tr>
            <th>Merchant</th>
            <th>Category</th>
            <th>Date</th>
            <th>Amount</th>
            <th>Risk</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={r.plaid_transaction_id}>
              <td>{r.merchant_name ?? "—"}</td>
              <td className="muted">{r.category ?? "—"}</td>
              <td className="mono muted">{r.transaction_date}</td>
              <td className="mono">{formatAmount(r.amount)}</td>
              <td>
                <RiskPill level={r.risk_level} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
