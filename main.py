import os
import re
from datetime import datetime
from typing import Optional, List
from fastapi import FastAPI, HTTPException, Header, Request, status
from pydantic import BaseModel
import asyncpg
import requests

app = FastAPI(title="Studio Scout Service", version="2.0.0")

DATABASE_URL = os.getenv("DATABASE_URL", "postgres://outreach_app@db:5432/outreach_prod")
BUDGET_LIMIT_USD = float(os.getenv("MONTHLY_BUDGET_LIMIT_USD", "75.0"))
CAPTURE_SERVICE_URL = os.getenv("CAPTURE_SERVICE_URL", "http://capture-service:4010")

CHAIN_BLOCKLIST = {
    "yelp.com", "facebook.com", "instagram.com", "linkedin.com",
    "mcdonalds.com", "starbucks.com", "supercuts.com", "greatclips.com",
    "aspen-dental.com", "heartland.com", "roto-rooter.com",
}


def read_secret(path: str) -> str:
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    return ""


APIFY_TOKEN = read_secret("/run/secrets/apify_token") or os.getenv("APIFY_TOKEN", "")
APIFY_WEBHOOK_SECRET = read_secret("/run/secrets/apify_webhook_secret") or os.getenv("APIFY_WEBHOOK_SECRET", "")

db_pool: Optional[asyncpg.Pool] = None


def normalize_domain(raw_url: str) -> str:
    if not raw_url:
        return ""
    cleaned = raw_url.strip().lower()
    cleaned = re.sub(r"^https?://", "", cleaned)
    cleaned = re.sub(r"^www\.", "", cleaned)
    return cleaned.split("/")[0].split("?")[0]


def normalize_phone_e164(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 10:
        return f"+1{digits}"
    if len(digits) == 11 and digits.startswith("1"):
        return f"+{digits}"
    return f"+{digits}" if digits else ""


@app.on_event("startup")
async def startup_event():
    global db_pool
    try:
        db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
    except Exception as e:
        print(f"[Scout Service] DB Pool warning (running standalone): {e}")


@app.on_event("shutdown")
async def shutdown_event():
    if db_pool:
        await db_pool.close()


@app.get("/health")
async def health_check():
    return {"status": "ok", "service": "studio-scout-service", "budget_cap_usd": BUDGET_LIMIT_USD}


@app.get("/budget/apify-preflight")
async def apify_preflight_check(pilot_cap_usd: float = 15.0):
    """
    Pre-run Apify budget guard (checks BEFORE launching a Custom Creator Actor,
    since webhook checks only run after spend).
    """
    if not APIFY_TOKEN:
        return {"allowed": False, "reason": "APIFY_TOKEN not configured; use Tier-0 /ingest/local"}
    try:
        resp = requests.get(
            f"https://api.apify.com/v2/users/me/usage/monthly?token={APIFY_TOKEN}",
            timeout=15
        )
        if resp.status_code != 200:
            return {"allowed": False, "reason": f"Apify usage check failed: HTTP {resp.status_code}"}
        data = resp.json().get("data", {})
        total_usd = float(data.get("totalUsageCreditsUsdAfterVolumeDiscount", 0.0))
        cap = min(BUDGET_LIMIT_USD, pilot_cap_usd) if pilot_cap_usd > 0 else BUDGET_LIMIT_USD
        return {
            "allowed": total_usd < cap,
            "current_monthly_usd": total_usd,
            "enforced_cap_usd": cap,
            "creator_plan_note": "Store Actors blocked on Creator Plan; run your own Custom Actor or Universal Actors only."
        }
    except Exception as e:
        return {"allowed": False, "reason": str(e)}


class ApifyPayload(BaseModel):
    userId: Optional[str] = None
    eventType: Optional[str] = None
    resource: Optional[dict] = None


class LocalLeadItem(BaseModel):
    title: str
    website: str
    phone: Optional[str] = ""
    email: Optional[str] = None
    address: Optional[str] = ""
    city: Optional[str] = "Austin, TX"
    categoryName: Optional[str] = "contractor"
    placeId: Optional[str] = None


class LocalBatchPayload(BaseModel):
    metro_market: str = "Austin, TX"
    source_provenance: str = "local_maps_scraper"
    items: List[LocalLeadItem]


async def is_suppressed(conn, domain: str, email: Optional[str], phone_e164: str, place_id: Optional[str]) -> bool:
    checks = [("domain", domain)]
    if email:
        checks.append(("email", email.strip().lower()))
    if phone_e164:
        checks.append(("phone_e164", phone_e164))
    if place_id:
        checks.append(("place_id", place_id))

    for channel, val in checks:
        row = await conn.fetchrow(
            "SELECT 1 FROM global_suppression WHERE channel = $1 AND normalized_value = $2",
            channel, val
        )
        if row:
            return True
    return False


async def check_monthly_budget(conn) -> float:
    month_key = datetime.utcnow().strftime("%Y-%m")
    total = await conn.fetchval(
        "SELECT COALESCE(SUM(amount_usd), 0) FROM budget_ledger WHERE provider = 'apify' AND month_key = $1",
        month_key
    )
    return float(total or 0.0)


async def process_items(items: list, source_provenance: str, metro_market: str = "Austin, TX", cost_per_place: float = 0.0):
    queued = []
    skipped = 0

    if not db_pool:
        raise HTTPException(status_code=503, detail="Database pool unavailable")

    async with db_pool.acquire() as conn:
        for item in items:
            raw_website = item.get("website") or ""
            domain = normalize_domain(raw_website)
            if not domain or any(blocked in domain for blocked in CHAIN_BLOCKLIST):
                skipped += 1
                continue

            phone_e164 = normalize_phone_e164(item.get("phone", ""))
            email = (item.get("email") or "").strip().lower() or None
            place_id = item.get("placeId") or item.get("place_id")

            if await is_suppressed(conn, domain, email, phone_e164, place_id):
                skipped += 1
                continue

            row = await conn.fetchrow(
                """
                INSERT INTO organizations (
                    place_id, canonical_domain, business_name, phone_e164, contact_email,
                    address, metro_market, category_vertical, source_provenance, state, apify_cost_usd
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'DISCOVERED', $10)
                ON CONFLICT (canonical_domain) DO NOTHING
                RETURNING id, canonical_domain, category_vertical
                """,
                place_id,
                domain,
                item.get("title", "Unknown Business"),
                phone_e164,
                email,
                item.get("address", ""),
                item.get("city") or metro_market,
                (item.get("categoryName") or "contractor").lower(),
                source_provenance,
                cost_per_place,
            )
            if row:
                queued.append({"id": str(row["id"]), "domain": row["canonical_domain"], "vertical": row["category_vertical"]})
            else:
                skipped += 1

    return {"enqueued": len(queued), "skipped": skipped, "organizations": queued}


@app.post("/ingest/local")
async def ingest_local_batch(payload: LocalBatchPayload):
    """Tier-0 zero-cost ingestion endpoint for omkarcloud/google-maps-scraper or boring-marketing-skills JSON."""
    items = [item.model_dump() for item in payload.items]
    result = await process_items(items, source_provenance=payload.source_provenance, metro_market=payload.metro_market, cost_per_place=0.0)
    return {"status": "success", "mode": "tier0_free", **result}


@app.post("/webhooks/apify")
async def ingest_apify_run(
    request: Request,
    payload: ApifyPayload,
    x_apify_webhook_secret: Optional[str] = Header(None)
):
    if APIFY_WEBHOOK_SECRET and x_apify_webhook_secret != APIFY_WEBHOOK_SECRET:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid webhook secret")

    if db_pool:
        async with db_pool.acquire() as conn:
            spent = await check_monthly_budget(conn)
            if spent >= BUDGET_LIMIT_USD:
                raise HTTPException(
                    status_code=429,
                    detail=f"Apify monthly budget hard-stop reached (${spent:.2f} / ${BUDGET_LIMIT_USD:.2f})"
                )

    dataset_id = payload.resource.get("defaultDatasetId") if payload.resource else None
    if not dataset_id:
        return {"status": "ignored", "reason": "No defaultDatasetId in payload"}

    apify_url = f"https://api.apify.com/v2/datasets/{dataset_id}/items?token={APIFY_TOKEN}&format=json"
    resp = requests.get(apify_url, timeout=30)
    if resp.status_code != 200:
        raise HTTPException(status_code=502, detail=f"Failed to fetch Apify dataset: {resp.text}")

    items = resp.json()
    est_cost_total = round(len(items) * 0.005, 4)
    per_place = round(est_cost_total / max(len(items), 1), 4)

    result = await process_items(items, source_provenance="apify", cost_per_place=per_place)

    if db_pool:
        async with db_pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO budget_ledger (provider, month_key, amount_usd, places_count, run_id) VALUES ('apify', $1, $2, $3, $4)",
                datetime.utcnow().strftime("%Y-%m"),
                est_cost_total,
                len(items),
                dataset_id,
            )

    return {"status": "success", "processed_records": len(items), "estimated_cost_usd": est_cost_total, **result}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
