# 🛰️ Studio Scout Service
> **Lead Ingestion, Apify Scraper Orchestrator & Deduplication Engine**  
> GitHub Repository: [github.com/johnpuri/studio-scout-service](https://github.com/johnpuri/studio-scout-service)

---

## 🎯 Role in Microservices Topology
The **Scout Service** is the top-of-funnel intake service. It is responsible for:
1. Receiving Google Maps scraping webhooks from Apify.
2. Enforcing the strict **$85/month Apify Creator budget** ($75 hard circuit breaker).
3. Normalizing phone numbers (E.164) and domain canonicalization.
4. Deduplicating against the PostgreSQL `suppression_ledger` (global opt-outs & previous pitches).
5. Enqueueing qualified leads into `pg-boss` queue `audit-queue`.

---

## ⚙️ Environment Variables
| Variable | Description | Default |
|---|---|---|
| `DATABASE_URL` | PostgreSQL 17 connection string | `postgres://outreach_app@db:5432/outreach_prod` |
| `APIFY_TOKEN_FILE` | Path to secret containing Apify API token | `/run/secrets/apify_token` |
| `APIFY_WEBHOOK_SECRET_FILE` | Path to secret containing webhook HMAC secret | `/run/secrets/apify_webhook_secret` |
| `MONTHLY_BUDGET_LIMIT_USD` | Hard circuit breaker for Apify | `75.0` |

---

## 🚀 API Endpoints
- `GET /health` — Service health check.
- `POST /webhooks/apify` — Ingests finished Google Maps run dataset from Apify.
- `GET /budget/status` — Checks current Apify billing cycle spend against the $75 cap.
