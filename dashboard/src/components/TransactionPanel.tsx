import { useEffect, useRef, type ReactNode } from "react";
import type { TransactionRow } from "../api";
import { formatAmount } from "../format";
import { RiskPill } from "./RiskPill";

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="panel-field">
      <span className="muted">{label}</span>
      {children}
    </div>
  );
}

// One transaction's details, over the right side of the page. A modal
// <dialog>, so the browser handles Escape, keeps Tab inside, and puts the
// focus back on the row afterwards. Always close it with close(), which is
// what returns the focus.
export function TransactionPanel({ transaction: t, onClose }: { transaction: TransactionRow; onClose: () => void }) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    if (!ref.current?.open) ref.current?.showModal();
  }, []);

  return (
    <dialog
      ref={ref}
      className="panel"
      aria-labelledby="panel-title"
      onClose={onClose}
      onClick={(e) => e.target === ref.current && ref.current.close()} // the backdrop
    >
      <div className="panel-body">
        <div className="panel-header">
          <h2 id="panel-title" className="section-label">Transaction detail</h2>
          <button className="btn" onClick={() => ref.current?.close()}>
            Close
          </button>
        </div>
        <p className="mono muted panel-id">{t.plaid_transaction_id}</p>
        <Field label="Merchant">
          <span>{t.merchant_name ?? "—"}</span>
        </Field>
        <Field label="Amount">
          <span className="mono">{formatAmount(t.amount)}</span>
        </Field>
        <Field label="Risk level">
          <RiskPill level={t.risk_level} />
        </Field>
        {t.ratio_to_average !== null && (
          <Field label="Vs. account average">
            <span className="mono">{t.ratio_to_average}x</span>
          </Field>
        )}
        <section className="panel-section">
          <h3 className="section-label">Claude's summary</h3>
          <p className="muted">{t.risk_summary ?? "No Claude summary yet for this transaction."}</p>
        </section>
        {/* What the summary was written from, so a reviewer can check it says
            no more than the rules found (decision 66). */}
        <section className="panel-section">
          <h3 className="section-label">Rules that fired</h3>
          {t.risk_level === null ? (
            <p className="muted">Not scored yet.</p>
          ) : t.reasons.length === 0 ? (
            <p className="muted">None: nothing unusual found.</p>
          ) : (
            <ul>
              {t.reasons.map((reason) => (
                <li key={reason}>{reason}</li>
              ))}
            </ul>
          )}
        </section>
      </div>
    </dialog>
  );
}
