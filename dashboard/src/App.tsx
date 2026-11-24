import { useState } from "react";
import { Sidebar, type View } from "./components/Sidebar";
import { Overview } from "./components/Overview";
import { TransactionsView } from "./components/TransactionsView";
import { RiskTrends } from "./components/RiskTrends";
import { Ask } from "./components/Ask";
import { Accounts } from "./components/Accounts";

export default function App() {
  const [view, setView] = useState<View>("overview");

  return (
    <div className="app-shell">
      <Sidebar active={view} onChange={setView} />
      <div className="main">
        {view === "overview" && <Overview />}
        {view === "transactions" && <TransactionsView />}
        {view === "risk" && <RiskTrends />}
        {view === "ask" && <Ask />}
        {view === "accounts" && <Accounts />}
      </div>
    </div>
  );
}
