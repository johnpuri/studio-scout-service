import os
import hmac
import hashlib
from typing import Optional, List
from fastapi import FastAPI, HTTPException, Header, Request, status
from pydantic import BaseModel
import asyncpg
import requests

app = FastAPI(title="Studio Scout Service", version="1.0.0")

DATABASE_URL = os.getenv("DATABASE_URL", "postgres://outreach_app@db:5432/outreach_prod")
BUDGET_LIMIT_USD = float(os.getenv("MONTHLY_BUDGET_LIMIT_USD", "75.0"))

def read_secret(path: str) -> str:
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    return ""

APIFY_TOKEN = read_secret("/run/secrets/apify_token") or os.getenv("APIFY_TOKEN", "")
APIFY_WEBHOOK_SECRET = read_secret("/run/secrets/apify_webhook_secret") or os.getenv("APIFY_WEBHOOK_SECRET", "")

db_pool: Optional[asyncpg.Pool] = None

@app.on_event("startup")
async def startup_event():
    global db_pool
    try:
        db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
    except Exception as e:
        print(f"[Scout Service] DB Pool warning: {e}")

@app.on_event("shutdown")
async def shutdown_event():
    global db_pool
    if db_pool:
        await db_pool.close()

@app.get("/health")
async def health_check():
    return {"status": "ok", "service": "studio-scout-service", "budget_cap_usd": BUDGET_LIMIT_USD}

class ApifyPayload(BaseModel):
    userId: Optional[str] = None
    eventType: Optional[str] = None
    resource: Optional[dict] = None

@app.post("/webhooks/apify")
async def ingest_apify_run(
    request: Request,
    payload: ApifyPayload,
    x_apify_webhook_secret: Optional[str] = Header(None)
):
    # 1. Verify Webhook Secret if configured
    if APIFY_WEBHOOK_SECRET and x_apify_webhook_secret != APIFY_WEBHOOK_SECRET:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid webhook secret")

    dataset_id = payload.resource.get("defaultDatasetId") if payload.resource else None
    if not dataset_id:
        return {"status": "ignored", "reason": "No defaultDatasetId in payload"}

    # 2. Fetch dataset items from Apify
    apify_url = f"https://api.apify.com/v2/datasets/{dataset_id}/items?token={APIFY_TOKEN}&format=json"
    resp = requests.get(apify_url, timeout=30)
    if resp.status_code != 200:
        raise HTTPException(status_code=502, detail=f"Failed to fetch Apify dataset: {resp.text}")

    items = resp.json()
    queued_count = 0

    if db_pool:
        async with db_pool.acquire() as conn:
            for item in items:
                domain = item.get("website", "").lower().replace("https://", "").replace("http://", "").split("/")[0]
                if not domain:
                    continue

                # Check suppression
                row = await conn.fetchrow("SELECT 1 FROM suppression_ledger WHERE domain = $1", domain)
                if row:
                    continue

                # Insert into leads and push to pg-boss queue
                await conn.execute(
                    """
                    INSERT INTO leads (title, domain, phone, address, vertical, status)
                    VALUES ($1, $2, $3, $4, $5, 'SCOUTED')
                    ON CONFLICT (domain) DO NOTHING
                    """,
                    item.get("title", "Unknown"),
                    domain,
                    item.get("phone", ""),
                    item.get("address", ""),
                    item.get("categoryName", "general")
                )
                queued_count += 1

    return {"status": "success", "processed_records": len(items), "enqueued": queued_count}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
