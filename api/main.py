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

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
