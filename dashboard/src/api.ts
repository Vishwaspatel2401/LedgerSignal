// The intelligence service (scores, summaries, questions) and the ingestion
// service (Plaid). Set at build time; see .env.example.
const BASE_URL = import.meta.env.VITE_API_URL ?? "http://localhost:8000";
const INGESTION_URL = import.meta.env.VITE_INGESTION_URL ?? "http://localhost:8080";

export interface TransactionRow {
  plaid_transaction_id: string;
  merchant_name: string | null;
  amount: number;
  category: string | null;
  transaction_date: string;
  risk_level: "LOW" | "MEDIUM" | "HIGH" | null;
  risk_score: number | null;
  risk_summary: string | null;
  ratio_to_average: number | null;
  reasons: string[]; // the rules that fired, in their own words
}

export interface AccountRow {
  item_id: string;
  created_at: string;
  transaction_count: number;
}

export interface SummaryStats {
  account_count: number;
  flagged_medium_7d: number;
  flagged_high_7d: number;
  spend_30d: number;
}

export type RiskFilter = "flagged" | "high";

export interface LinkResult {
  item_id: string;
  sync_queued: boolean; // false: linked, but the first sync wasn't queued
}

// FastAPI explains a refusal as {"detail": "..."}; the Go service in plain text.
function reason(body: string): string {
  try {
    const { detail } = JSON.parse(body);
    if (typeof detail === "string") return detail;
  } catch {
    // not JSON
  }
  return body.trim();
}

async function postJSON<T>(baseURL: string, path: string, body: unknown): Promise<T> {
  const res = await fetch(`${baseURL}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    throw new Error(`${path} failed: ${res.status} ${reason(await res.text())}`);
  }
  return res.json();
}

async function getJSON<T>(path: string): Promise<T> {
  const res = await fetch(`${BASE_URL}${path}`);
  if (!res.ok) {
    throw new Error(`${path} failed: ${res.status}`);
  }
  return res.json();
}

export const api = {
  summary: () => getJSON<SummaryStats>("/summary"),
  accounts: () => getJSON<AccountRow[]>("/accounts"),
  // risk: "flagged" is MEDIUM and HIGH, "high" only HIGH; both reach back past the latest rows.
  transactions: (limit = 50, risk?: RiskFilter) =>
    getJSON<TransactionRow[]>(`/transactions?limit=${limit}${risk ? `&risk=${risk}` : ""}`),
  ask: async (question: string): Promise<string> =>
    (await postJSON<{ answer: string }>(BASE_URL, "/query", { question })).answer,
  linkToken: async (): Promise<string> =>
    (await postJSON<{ link_token: string }>(INGESTION_URL, "/link/token", {})).link_token,
  exchange: (publicToken: string) =>
    postJSON<LinkResult>(INGESTION_URL, "/link/exchange", { public_token: publicToken }),
};
