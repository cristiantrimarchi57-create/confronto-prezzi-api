import os
from typing import Optional
import asyncpg
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise RuntimeError("Variabile d'ambiente DATABASE_URL non impostata")

app = FastAPI(title="Grocery Price Comparison & Retail Media API", version="1.0.0")
pool: Optional[asyncpg.Pool] = None
origins = [
    "http://localhost:5173",
    "http://localhost:3000",
    "https://confronto-prezzi-web.vercel.app",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class AdEventIn(BaseModel):
    session_hash: Optional[str] = None
    campaign_id: Optional[str] = None
    event_type: Optional[str] = None
    ean: Optional[str] = None
    supermarket_id: Optional[str] = None


@app.on_event("startup")
async def startup() -> None:
    global pool
    pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
    async with pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ad_events (
                id BIGSERIAL PRIMARY KEY,
                campaign_id UUID,
                event_type VARCHAR(32) NOT NULL,
                session_hash TEXT,
                ean TEXT,
                supermarket_id UUID,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )


@app.on_event("shutdown")
async def shutdown() -> None:
    global pool
    if pool is not None:
        await pool.close()


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


@app.get("/api/v1/products/search")
async def search_products(q: str = Query(..., min_length=2)) -> list[dict]:
    assert pool is not None
    pattern = f"%{q}%"
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, ean, name, brand, category, unit_label
            FROM products
            WHERE name ILIKE $1
               OR brand ILIKE $1
               OR ean ILIKE $1
            ORDER BY name ASC
            LIMIT 10
            """,
            pattern,
        )
        return [dict(r) for r in rows]


@app.get("/api/v1/products/{ean}/compare")
async def compare_product(ean: str, city: Optional[str] = Query(default=None)) -> dict:
    assert pool is not None
    async with pool.acquire() as conn:
        product = await conn.fetchrow(
            "SELECT id, ean, name, brand, category, unit_label FROM products WHERE ean = $1",
            ean,
        )
        if not product:
            raise HTTPException(status_code=404, detail="Prodotto non trovato")

        query = """
            WITH latest_prices AS (
                SELECT DISTINCT ON (ph.supermarket_id)
                    ph.supermarket_id,
                    ph.price,
                    ph.price_per_unit,
                    ph.is_promo,
                    ph.recorded_at
                FROM price_history ph
                WHERE ph.product_id = $1
                ORDER BY ph.supermarket_id, ph.recorded_at DESC
            )
            SELECT
                s.id AS supermarket_id,
                s.chain_name,
                s.store_name,
                s.city,
                s.is_partner,
                lp.price,
                lp.price_per_unit,
                lp.is_promo,
                lp.recorded_at
            FROM latest_prices lp
            JOIN supermarkets s ON s.id = lp.supermarket_id
            WHERE ($2::text IS NULL OR LOWER(s.city) = LOWER($2))
            ORDER BY lp.price ASC
        """
        rows = await conn.fetch(query, product["id"], city)

        ads = await conn.fetch(
            """
            SELECT id, supermarket_id, campaign_type, cpc_eur, budget_eur, impressions, clicks
            FROM ad_campaigns
            WHERE active = TRUE
              AND (product_id = $1 OR product_id IS NULL)
              AND NOW() BETWEEN starts_at AND ends_at
            ORDER BY cpc_eur DESC
            LIMIT 3
            """,
            product["id"],
        )

        return {
            "product": dict(product),
            "offers": [dict(r) for r in rows],
            "sponsored_campaigns": [dict(a) for a in ads],
        }


@app.post("/api/v1/ads/{campaign_id}/impression")
async def track_impression(campaign_id: str, payload: AdEventIn) -> dict:
    assert pool is not None
    async with pool.acquire() as conn:
        async with conn.transaction():
            camp = await conn.fetchrow(
                "SELECT id, active FROM ad_campaigns WHERE id = $1::uuid",
                campaign_id,
            )
            if not camp or not camp["active"]:
                raise HTTPException(status_code=404, detail="Campagna non attiva")

            await conn.execute(
                """
                INSERT INTO ad_events (campaign_id, event_type, session_hash, ean, supermarket_id)
                VALUES ($1::uuid, 'IMPRESSION', $2, $3, $4::uuid)
                """,
                campaign_id,
                payload.session_hash,
                payload.ean,
                payload.supermarket_id,
            )
            await conn.execute(
                "UPDATE ad_campaigns SET impressions = impressions + 1 WHERE id = $1::uuid",
                campaign_id,
            )
    return {"status": "recorded", "event_type": "IMPRESSION"}


@app.post("/api/v1/ads/{campaign_id}/click")
async def track_click(campaign_id: str, payload: AdEventIn) -> dict:
    assert pool is not None
    async with pool.acquire() as conn:
        async with conn.transaction():
            camp = await conn.fetchrow(
                """
                SELECT id, active, budget_eur, cpc_eur
                FROM ad_campaigns
                WHERE id = $1::uuid
                FOR UPDATE
                """,
                campaign_id,
            )
            if not camp or not camp["active"]:
                raise HTTPException(status_code=404, detail="Campagna non attiva")
            if camp["budget_eur"] < camp["cpc_eur"]:
                raise HTTPException(status_code=409, detail="Budget campagna esaurito")

            await conn.execute(
                """
                INSERT INTO ad_events (campaign_id, event_type, session_hash, ean, supermarket_id)
                VALUES ($1::uuid, 'CLICK', $2, $3, $4::uuid)
                """,
                campaign_id,
                payload.session_hash,
                payload.ean,
                payload.supermarket_id,
            )
            await conn.execute(
                """
                UPDATE ad_campaigns
                SET clicks = clicks + 1,
                    budget_eur = budget_eur - cpc_eur
                WHERE id = $1::uuid
                """,
                campaign_id,
            )
    return {"status": "recorded", "event_type": "CLICK"}


@app.post("/api/v1/events", status_code=201)
async def create_event(payload: AdEventIn):
    assert pool is not None

    event_type = (payload.event_type or "IMPRESSION").upper()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO ad_events (campaign_id, event_type, session_hash, ean, supermarket_id)
            VALUES ($1::uuid, $2, $3, $4, $5::uuid)
            RETURNING id
            """,
            payload.campaign_id,
            event_type,
            payload.session_hash,
            payload.ean,
            payload.supermarket_id,
        )
    return {"status": "recorded", "event_type": event_type, "id": row["id"]}
