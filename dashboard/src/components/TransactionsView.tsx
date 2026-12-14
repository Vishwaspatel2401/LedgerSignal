import { useEffect, useState } from "react";
import { api, type RiskFilter, type TransactionRow } from "../api";
import { TransactionPanel } from "./TransactionPanel";
import { TransactionsTable } from "./TransactionsTable";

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
        <div className="btn-group" role="group" aria-label="Filter by risk">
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

      {rows !== null && rows.length > 0 && <TransactionsTable rows={rows} onOpen={setSelected} />}
      {selected && <TransactionPanel transaction={selected} onClose={() => setSelected(null)} />}
    </div>
  );
}
