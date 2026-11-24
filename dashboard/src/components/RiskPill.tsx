export function RiskPill({ level }: { level: string | null }) {
  if (!level) {
    return <span className="pill pill-none">unscored</span>;
  }
  const cls =
    level === "HIGH" ? "pill-high" : level === "MEDIUM" ? "pill-medium" : "pill-low";
  return <span className={`pill ${cls}`}>{level.toLowerCase()}</span>;
}

export function formatAmount(amount: number): string {
  const sign = amount < 0 ? "-" : "";
  return `${sign}$${Math.abs(amount).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}
