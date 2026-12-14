import { useEffect, useState } from "react";
import { api, type RiskFilter, type TransactionRow } from "../api";
import { formatAmount } from "../format";
import { RiskPill } from "./RiskPill";

// The filters, and what each shows. Flagged rows can be months old, so
// "Flagged" and "High" ask the API for them rather than filtering the latest
// 50 here, which are often all LOW.
const FILTERS: { label: string; risk: RiskFilter | undefined }[] = [
  { label: "All", risk: undefined },
  { label: "Flagged", risk: "flagged" },
  { label: "High", risk: "high" },
];

export function TransactionsView() {
  const [rows, setRows] = useState<TransactionRow[] | null>(null);
  const [risk, setRisk] = useState<RiskFilter | undefined>(undefined);
  const [selected, setSelected] = useState<TransactionRow | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let current = true; // ignore a slow reply once another filter is chosen
    api
      .transactions(50, risk)
      .then((r) => current && setRows(r))
      .catch((e) => current && setError(String(e)));
    return () => {
      current = false;
    };
  }, [risk]);

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Transactions</h1>
        <div style={{ display: "flex", gap: 6 }} role="group" aria-label="Filter by risk">
          {FILTERS.map((f) => (
            <button
              key={f.label}
              className={f.risk === risk ? "btn btn-primary" : "btn"}
              aria-pressed={f.risk === risk}
              onClick={() => {
                if (f.risk === risk) return;
                setRows(null);
                setError(null);
                setRisk(f.risk);
              }}
            >
              {f.label}
            </button>
          ))}
        </div>
      </div>

      {error && <p className="error-text">Couldn't reach the backend: {error}</p>}
      {rows === null && !error && <p className="muted">Loading…</p>}
      {rows?.length === 0 && (
        <p className="muted">
          {risk === undefined ? "No transactions yet. Link an account to start." : "Nothing flagged at this level."}
        </p>
      )}

      {rows !== null && rows.length > 0 && (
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
              <tr
                key={r.plaid_transaction_id}
                onClick={() => setSelected(r)}
                style={{ cursor: "pointer" }}
              >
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
      )}

      {/* Fixed side panel, not an inline layout column — stays visible
          regardless of table length or window width, instead of getting
          pushed below 50 rows of table on a narrower screen. */}
      {selected && (
        <>
          <div
            onClick={() => setSelected(null)}
            style={{ position: "fixed", inset: 0, background: "rgba(0,0,0,0.15)", zIndex: 10 }}
          />
          <div
            className="card"
            style={{
              position: "fixed",
              top: 16,
              right: 16,
              bottom: 16,
              width: 320,
              zIndex: 11,
              overflowY: "auto",
              boxShadow: "0 4px 20px rgba(0,0,0,0.12)",
            }}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 10 }}>
              <p className="section-label" style={{ margin: 0 }}>Transaction detail</p>
              <button className="btn" style={{ padding: "2px 8px" }} onClick={() => setSelected(null)}>
                Close
              </button>
            </div>
            <p className="mono" style={{ fontSize: 11, color: "var(--ink-3)", wordBreak: "break-all", marginBottom: 10 }}>
              {selected.plaid_transaction_id}
            </p>
            <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6 }}>
              <span className="muted">Merchant</span>
              <span>{selected.merchant_name ?? "—"}</span>
            </div>
            <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6 }}>
              <span className="muted">Amount</span>
              <span className="mono">{formatAmount(selected.amount)}</span>
            </div>
            <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6 }}>
              <span className="muted">Risk level</span>
              <RiskPill level={selected.risk_level} />
            </div>
            {selected.ratio_to_average && (
              <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6 }}>
                <span className="muted">Vs. account average</span>
                <span className="mono">{selected.ratio_to_average}x</span>
              </div>
            )}
            <div style={{ borderTop: "1px solid var(--border)", marginTop: 10, paddingTop: 10 }}>
              <p className="section-label" style={{ margin: "0 0 6px" }}>Claude's summary</p>
              <p className="muted" style={{ margin: 0, fontSize: 12 }}>
                {selected.risk_summary ?? "No Claude summary yet for this transaction."}
              </p>
            </div>
            {/* What the summary was written from, so a reviewer can check it
                says no more than the rules found (decision 66). */}
            <div style={{ borderTop: "1px solid var(--border)", marginTop: 10, paddingTop: 10 }}>
              <p className="section-label" style={{ margin: "0 0 6px" }}>Rules that fired</p>
              {selected.risk_level === null ? (
                <p className="muted" style={{ margin: 0, fontSize: 12 }}>Not scored yet.</p>
              ) : selected.reasons.length === 0 ? (
                <p className="muted" style={{ margin: 0, fontSize: 12 }}>None: nothing unusual found.</p>
              ) : (
                <ul style={{ margin: 0, paddingLeft: 16, fontSize: 12 }}>
                  {selected.reasons.map((reason) => (
                    <li key={reason} style={{ marginBottom: 4 }}>{reason}</li>
                  ))}
                </ul>
              )}
            </div>
          </div>
        </>
      )}
    </div>
  );
}
