import { useEffect, useState } from "react";
import { api, type AccountRow } from "../api";
import { useReload } from "../useReload";
import { LinkButton } from "./LinkButton";

export function Accounts() {
  const [rows, setRows] = useState<AccountRow[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [version, reload] = useReload();

  useEffect(() => {
    api
      .accounts()
      .then((r) => {
        setRows(r);
        setError(null); // an earlier failed load is over
      })
      .catch((e) => setError(String(e)));
  }, [version]);

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Accounts</h1>
        <LinkButton onLinked={reload} />
      </div>
      {error && <p className="error-text">Couldn't reach the backend: {error}</p>}
      <table className="data-table">
        <thead>
          <tr>
            <th>Item ID</th>
            <th>Linked</th>
            <th>Transactions</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((a) => (
            <tr key={a.item_id}>
              <td className="mono" style={{ fontSize: 12 }}>{a.item_id}</td>
              <td className="muted">{new Date(a.created_at).toLocaleDateString()}</td>
              <td className="mono">{a.transaction_count}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
