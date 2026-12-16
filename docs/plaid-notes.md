# What Plaid's docs say, and what changed here because of it

I read Plaid's current docs while working on the risk rules and checked each idea against the
transactions this project has stored. Last read: **2026-12-15**.

| What Plaid does | What I found here | What I did | Status |
|---|---|---|---|
| [Signal Rules](https://plaid.com/docs/signal/signal-rules/) shows the backtested effect of a rule edit before it's published | 229 of 2,756 stored scores no longer matched the current rules, and nothing said so | Every score records its rule version, and a [before/after report](results/rules.md) runs before any change is applied ([decision 73](decisions.md)) | Done |
| Each category has a [confidence level](https://plaid.com/docs/api/products/transactions/). LOW means another category may fit better | 70 of 374 "new category" results rest on a LOW category | A new category adds no points when Plaid isn't sure of it ([decision 74](decisions.md)) | Done |
| `merchant_entity_id` is a stable ID for a merchant | 74% of stored transactions have one. Rent is the most flagged merchant, with 68 flags | A repeat payment at least 20 days after a similar one adds no amount points. Rent flags went from 68 to 34 ([decision 74](decisions.md)) | Done |
| Asking for at least 180 days of history is recommended for [recurring transactions](https://plaid.com/docs/api/products/transactions/) | Link tokens here didn't ask for a length of history | Set `days_requested` to 180 for new connections | Done |
| Signal customers [report their decisions and returns](https://plaid.com/docs/api/products/signal/), which is what rules are tuned on | There's no way to say a flag was wrong | A "Suspicious" or "Looks fine" button on each flag | Planned |

## Considered and left out

- **Plaid's recurring transactions product.** It's a paid add-on that needs an access request, and
  this project runs at no cost. The merchant check above covers the part the rules need.
- **Time of day.** Plaid only has `datetime` for some institutions. None of the 2,757 stored
  transactions have one.
- **Duplicate charges.** The pages I read give no guidance on them, and two equal purchases on one
  day are often genuine.

## Worth knowing

Plaid released version 2 of its categories in [December 2025](https://plaid.com/docs/transactions/pfc-migration/),
the only version for accounts enabled since then. Every transaction stored here already uses it.
