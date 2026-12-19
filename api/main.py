# API Server for GeckoTerminal self-hosted

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import asyncpg
import redis.asyncio as redis
from datetime import datetime
import os
import json

app = FastAPI(title="GeckoTerminal Self-Hosted API")

# CORS for frontend access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Database and Redis connections
DB_HOST = os.getenv("GECKO_DB_HOST", "geckoterminal-cluster.cluster-c188igseo9bs.eu-west-2.rds.amazonaws.com")
DB_PORT = int(os.getenv("GECKO_DB_PORT", "5432"))
DB_NAME = os.getenv("GECKO_DB_NAME", "gecko_data")
DB_USER = os.getenv("GECKO_DB_USER", "gecko")
DB_PASSWORD = os.getenv("GECKO_DB_PASSWORD", "")

REDIS_URL = os.getenv("GECKO_REDIS_URL", "redis://localhost:6379")

db_pool = None
redis_client = None

@app.on_event("startup")
async def startup():
    global db_pool, redis_client
    
    # Connect to PostgreSQL
    if DB_PASSWORD:
        db_pool = await asyncpg.create_pool(
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )
    
    # Connect to Redis
    redis_client = redis.from_url(REDIS_URL)

@app.on_event("shutdown")
async def shutdown():
    if db_pool:
        await db_pool.close()
    if redis_client:
        await redis_client.close()

@app.get("/health")
async def health():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "services": {
            "database": "connected" if db_pool else "not_configured",
            "redis": "connected" if redis_client else "not_configured"
        }
    }

@app.get("/api/v1/candles/{chain}/{pool}")
async def get_candles(chain: str, pool: str, resolution: int = 5, limit: int = 96):
    """Get OHLCV candles for a pool"""
    
    # Try Redis cache first
    cache_key = f"candles:{chain}:{pool}:{resolution}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    # Fallback to database
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE chain = $1 AND pool = $2 AND resolution = $3
                ORDER BY timestamp DESC
                LIMIT $4
            """, chain, pool.lower(), resolution, limit)
            
            if rows:
                candles = [
                    [int(r['timestamp']), float(r['open']), float(r['high']), 
                     float(r['low']), float(r['close']), float(r['volume'])]
                    for r in reversed(rows)
                ]
                
                # Cache for 60 seconds
                if redis_client:
                    await redis_client.setex(cache_key, 60, json.dumps({"candles": candles}))
                
                return {"candles": candles}
    
    # If no data available, raise error
    raise HTTPException(status_code=503, detail="Data not available - collector may not have synced this pool")

@app.get("/api/v1/trades/{chain}/{pool}")
async def get_trades(chain: str, pool: str, limit: int = 50):
    """Get recent trades for a pool"""
    
    # Try cache first
    cache_key = f"trades:{chain}:{pool}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    # Query database
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, timestamp as at, side, tx_hash as hash,
                       amount, usd, token_price as tokenPrice, maker
                FROM trades
                WHERE chain = $1 AND pool = $2
                ORDER BY timestamp DESC
                LIMIT $3
            """, chain, pool.lower(), limit)
            
            if rows:
                trades = [dict(r) for r in rows]
                
                # Cache for 15 seconds
                if redis_client:
                    await redis_client.setex(cache_key, 15, json.dumps({"trades": trades}))
                
                return {"trades": trades}
    
    raise HTTPException(status_code=503, detail="Trades not available")

@app.get("/api/v1/status")
async def status():
    """Get collector status"""
    if redis_client:
        chains = await redis_client.get("collector:chains")
        last_update = await redis_client.get("collector:last_update")
        return {
            "chains": json.loads(chains) if chains else [],
            "last_update": last_update or "unknown"
        }
    return {"status": "redis_not_connected"}

@app.get("/api/v1/new-pools/{chain}")
async def get_new_pools(chain: str, limit: int = 20):
    """Get new pools for a chain (GeckoTerminal format)"""
    
    cache_key = f"new_pools:{chain}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, volume_24h, txns_24h, fee, dex_id, image_url, created_at
                FROM pools
                WHERE chain = $1
                ORDER BY created_at DESC
                LIMIT $2
            """, chain.lower(), limit)
            
            if rows:
                pools_data = []
                for r in rows:
                    pools_data.append({
                        "id": r['pool'],
                        "type": "pools",
                        "attributes": {
                            "name": r['name'] or "",
                            "address": r['pool'],
                            "base_token_price_usd": str(r['price']) if r['price'] else "0",
                            "total_reserve_in_usd": str(r['liquidity']) if r['liquidity'] else "0",
                            "volume_usd": {
                                "h24": str(r['volume_24h']) if r['volume_24h'] else "0"
                            },
                            "transactions": {
                                "h24": {
                                    "buys": r['txns_24h'] or 0,
                                    "sells": 0
                                }
                            },
                            "fee_tier": r['fee'] or ""
                        },
                        "relationships": {
                            "base_token": {"data": {"id": r['base_token'] or ""}},
                            "quote_token": {"data": {"id": r['quote_token'] or ""}}
                        }
                    })
                
                result = {"data": pools_data}
                
                if redis_client:
                    await redis_client.setex(cache_key, 30, json.dumps(result))
                
                return result
    
    return {"data": []}

@app.get("/api/v1/pools/{chain}/{pool}")
async def get_pool_details(chain: str, pool: str):
    """Get pool details (GeckoTerminal format)"""
    
    cache_key = f"pool:{chain}:{pool}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    if db_pool:
        async with db_pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, market_cap, fdv, volume_24h, txns_24h, fee, dex_id, image_url
                FROM pools
                WHERE chain = $1 AND pool = $2
            """, chain.lower(), pool.lower())
            
            if row:
                result = {
                    "data": {
                        "id": row['pool'],
                        "type": "pools",
                        "attributes": {
                            "name": row['name'] or "",
                            "address": row['pool'],
                            "base_token_price_usd": str(row['price']) if row['price'] else "0",
                            "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                            "market_cap_usd": str(row['market_cap']) if row['market_cap'] else "0",
                            "fdv_usd": str(row['fdv']) if row['fdv'] else "0",
                            "volume_usd": {
                                "h24": str(row['volume_24h']) if row['volume_24h'] else "0"
                            },
                            "transactions": {
                                "h24": {
                                    "buys": row['txns_24h'] or 0,
                                    "sells": 0
                                }
                            },
                            "fee_tier": row['fee'] or ""
                        },
                        "relationships": {
                            "base_token": {"data": {"id": row['base_token'] or ""}},
                            "quote_token": {"data": {"id": row['quote_token'] or ""}}
                        }
                    }
                }
                
                if redis_client:
                    await redis_client.setex(cache_key, 60, json.dumps(result))
                
                return result
    
    raise HTTPException(status_code=404, detail="Pool not found")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
