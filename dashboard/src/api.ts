const BASE_URL = "http://localhost:8000";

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
  transactions: (limit = 50) => getJSON<TransactionRow[]>(`/transactions?limit=${limit}`),
  ask: async (question: string): Promise<string> => {
    const res = await fetch(`${BASE_URL}/query`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ question }),
    });
    if (!res.ok) {
      throw new Error(`query failed: ${res.status}`);
    }
    const data = await res.json();
    return data.answer;
  },
};
