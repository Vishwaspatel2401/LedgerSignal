export type View = "overview" | "transactions" | "risk" | "ask" | "accounts";

const ITEMS: { id: View; label: string }[] = [
  { id: "overview", label: "Overview" },
  { id: "transactions", label: "Transactions" },
  { id: "risk", label: "Risk trends" },
  { id: "ask", label: "Ask" },
  { id: "accounts", label: "Accounts" },
];

export function Sidebar({ active, onChange }: { active: View; onChange: (v: View) => void }) {
  return (
    <div className="sidebar">
      <div className="sidebar-logo">LedgerSignal</div>
      {ITEMS.map((item) => (
        <button
          key={item.id}
          className={`nav-item ${active === item.id ? "active" : ""}`}
          onClick={() => onChange(item.id)}
        >
          {item.label}
        </button>
      ))}
    </div>
  );
}
