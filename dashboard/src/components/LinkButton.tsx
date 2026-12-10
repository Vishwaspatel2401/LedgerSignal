import { useState } from "react";
import { api } from "../api";
import { openLink } from "../plaidLink";

type Status =
  | { kind: "idle" }
  | { kind: "busy"; label: string }
  | { kind: "linked"; syncQueued: boolean }
  | { kind: "error"; message: string };

// LinkButton links a bank account: the ingestion service makes a link
// token, Plaid Link takes the customer through their bank's login, and the
// public token it returns goes back to the ingestion service to exchange.
// onLinked runs once the account is stored, so the page can reload.
export function LinkButton({ onLinked }: { onLinked: () => void }) {
  const [status, setStatus] = useState<Status>({ kind: "idle" });

  async function link() {
    try {
      setStatus({ kind: "busy", label: "Linking…" });
      const publicToken = await openLink(await api.linkToken());
      if (publicToken === null) {
        setStatus({ kind: "idle" }); // closed without linking
        return;
      }
      setStatus({ kind: "busy", label: "Saving…" });
      const result = await api.exchange(publicToken);
      setStatus({ kind: "linked", syncQueued: result.sync_queued });
      onLinked();
    } catch (e) {
      setStatus({ kind: "error", message: e instanceof Error ? e.message : String(e) });
    }
  }

  return (
    <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
      {status.kind === "linked" && (
        <span className="muted" style={{ fontSize: 12 }}>
          {status.syncQueued
            ? "Linked. Its transactions appear once the first sync finishes."
            : "Linked, but the first sync couldn't be queued; it'll run on Plaid's next webhook."}
        </span>
      )}
      {status.kind === "error" && (
        <span className="error-text" style={{ fontSize: 12, margin: 0 }}>
          Couldn't link: {status.message}
        </span>
      )}
      <button className="btn btn-primary" onClick={link} disabled={status.kind === "busy"}>
        {status.kind === "busy" ? status.label : "Link account"}
      </button>
    </div>
  );
}
