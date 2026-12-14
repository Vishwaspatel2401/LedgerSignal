import type { TransactionRow } from "../api";
import { formatAmount } from "../format";
import { RiskPill } from "./RiskPill";

// With onOpen, a click anywhere on a row opens it. The merchant is a real
// button so the keyboard can do the same; it needs no handler of its own,
// because its click reaches the row.
export function TransactionsTable({ rows, onOpen }: { rows: TransactionRow[]; onOpen?: (row: TransactionRow) => void }) {
  return (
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
          <tr key={r.plaid_transaction_id} className={onOpen && "clickable"} onClick={onOpen && (() => onOpen(r))}>
            <td>
              {onOpen ? (
                <button className="row-button" aria-haspopup="dialog">{r.merchant_name ?? "—"}</button>
              ) : (
                (r.merchant_name ?? "—")
              )}
            </td>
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
  );
}
