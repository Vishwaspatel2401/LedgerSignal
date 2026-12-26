# LedgerSignal dashboard

The screen for LedgerSignal: link a bank account through Plaid Link, see its transactions with
their risk level, open one to read Claude's summary next to the rules it was written from, and
ask questions in plain English. React, TypeScript and Vite; charts with d3.

## Run it

The two services must be running first (see the [main README](../Readme.md)): ingestion on
port 8080 and intelligence on port 8000.

```bash
npm install
npm run dev        # http://localhost:5173
```

`npm run lint` and `npm run build` are what CI runs.

## Settings

Set at build time, from the environment or a `.env.local` file ([.env.example](.env.example)):

| Variable | Default | What it is |
|---|---|---|
| `VITE_API_URL` | `http://localhost:8000` | The intelligence service: transactions, scores, questions |
| `VITE_INGESTION_URL` | `http://localhost:8080` | The ingestion service: Plaid Link tokens and the exchange |

The live demo serves the dashboard and both services from one address, so it's built with `/api` and
an empty string ([Dockerfile](Dockerfile)).

If the dashboard runs anywhere other than `http://localhost:5173`, set `DASHBOARD_ORIGIN` on the
ingestion service and the intelligence service to its address too: each answers a browser only from
that one origin.

## Linking an account

**Link account** asks the ingestion service for a link token, opens Plaid Link (loaded from
Plaid's CDN, as Plaid requires), and sends the one-time public token it returns back to the
ingestion service. That service exchanges it for the access token, stores it encrypted and queues
the item's first sync; the access token never reaches the browser. In Sandbox, sign in to any
bank with Plaid's test login, `user_good` / `pass_good`.

The transactions follow a few seconds later, once they're synced, sent through Kafka and scored;
the page reloads itself once more after 10 seconds.

## Pages

| Page | What it shows |
|---|---|
| Overview | Linked accounts, flags in the last 7 days, 30-day spend, latest transactions |
| Transactions | The latest 50, or with **Flagged** / **High** the latest 50 at those levels however old; click one for its score, Claude's summary and the rules that fired |
| Risk trends | How many times the account's average each flagged amount was, over time |
| Ask | Questions answered by Claude from the database |
| Accounts | Linked items and how many transactions each has |
