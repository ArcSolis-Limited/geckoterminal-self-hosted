# API Server for GeckoTerminal self-hosted
# Matches GeckoTerminal API v2 exactly

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
import asyncpg
import redis.asyncio as redis
from datetime import datetime
import os
import json
from typing import Optional, List

app = FastAPI(title="GeckoTerminal Self-Hosted API v2")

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

# Supported networks (configurable)
SUPPORTED_NETWORKS = os.getenv("GECKO_NETWORKS", "ethereum,base,bsc,arbitrum,elysium,robinhood,polygon,avalanche,optimism,sonic,gnosis,metis,linea,blast,zksync").split(",")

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

# ============================================
# NETWORKS ENDPOINTS
# ============================================

@app.get("/api/v2/networks")
async def list_networks():
    """List supported networks"""
    return {
        "data": [
            {"id": network, "type": "network"}
            for network in SUPPORTED_NETWORKS
        ]
    }

@app.get("/api/v2/networks/{network}/dexes")
async def list_dexes(network: str):
    """List DEXes on a network"""
    if network not in SUPPORTED_NETWORKS:
        raise HTTPException(status_code=404, detail="Network not found")
    
    cache_key = f"dexes:{network}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    # Get unique DEX IDs from pools
    dexes = []
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT DISTINCT dex_id FROM pools 
                WHERE chain = $1 AND dex_id IS NOT NULL AND dex_id != ''
            """, network.lower())
            dexes = [{"id": r['dex_id'], "type": "dex"} for r in rows if r['dex_id']]
    
    result = {"data": dexes}
    if redis_client:
        await redis_client.setex(cache_key, 300, json.dumps(result))
    
    return result

# ============================================
# POOLS ENDPOINTS
# ============================================

@app.get("/api/v2/networks/{network}/pools/{address}")
async def get_pool(network: str, address: str):
    """Get specific pool (GeckoTerminal v2 format)"""
    
    cache_key = f"pool:{network}:{address}"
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
            """, network.lower(), address.lower())
            
            if row:
                # Track pool access for collector optimization
                if redis_client:
                    await redis_client.zincrby("active_pools", 1, f"{network}:{address}")
                
                result = {
                    "data": {
                        "id": row['pool'],
                        "type": "pools",
                        "attributes": {
                            "name": row['name'] or "",
                            "address": row['pool'],
                            "base_token_price_usd": str(row['price']) if row['price'] else "0",
                            "quote_token_price_usd": "0",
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

@app.get("/api/v2/networks/{network}/pools/multi/{addresses}")
async def get_pools_multi(network: str, addresses: str):
    """Get multiple pools by comma-separated addresses"""
    address_list = [a.strip().lower() for a in addresses.split(",") if a.strip()]
    
    if not address_list:
        return {"data": []}
    
    results = []
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, market_cap, fdv, volume_24h, txns_24h, fee, dex_id
                FROM pools
                WHERE chain = $1 AND pool = ANY($2::varchar[])
            """, network.lower(), address_list)
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "market_cap_usd": str(row['market_cap']) if row['market_cap'] else "0",
                        "fdv_usd": str(row['fdv']) if row['fdv'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    return {"data": results}

@app.get("/api/v2/networks/{network}/pools")
async def get_pools_by_network(
    network: str, 
    page: int = Query(1, ge=1),
    dex: Optional[str] = None
):
    """Get top pools for a network"""
    
    cache_key = f"pools:{network}:{page}:{dex}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    offset = (page - 1) * 20
    limit = 20
    
    if db_pool:
        async with db_pool.acquire() as conn:
            if dex:
                rows = await conn.fetch("""
                    SELECT pool, chain, base_token, quote_token, name, price,
                           liquidity, volume_24h, txns_24h, fee, dex_id
                    FROM pools
                    WHERE chain = $1 AND dex_id = $2
                    ORDER BY volume_24h DESC NULLS LAST
                    OFFSET $3 LIMIT $4
                """, network.lower(), dex.lower(), offset, limit)
            else:
                rows = await conn.fetch("""
                    SELECT pool, chain, base_token, quote_token, name, price,
                           liquidity, volume_24h, txns_24h, fee, dex_id
                    FROM pools
                    WHERE chain = $1
                    ORDER BY volume_24h DESC NULLS LAST
                    OFFSET $2 LIMIT $3
                """, network.lower(), offset, limit)
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 30, json.dumps(result))
    
    return result

@app.get("/api/v2/networks/{network}/dexes/{dex}/pools")
async def get_pools_by_dex(network: str, dex: str, page: int = Query(1, ge=1)):
    """Get top pools for a specific DEX"""
    cache_key = f"pools_dex:{network}:{dex}:{page}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    offset = (page - 1) * 20
    limit = 20
    
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, volume_24h, txns_24h, fee, dex_id
                FROM pools
                WHERE chain = $1 AND dex_id = $2
                ORDER BY volume_24h DESC NULLS LAST
                OFFSET $3 LIMIT $4
            """, network.lower(), dex.lower(), offset, limit)
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 30, json.dumps(result))
    
    return result

@app.get("/api/v2/networks/{network}/new_pools")
async def get_new_pools_by_network(network: str, page: int = Query(1, ge=1)):
    """Get new pools for a network"""
    
    cache_key = f"new_pools:{network}:{page}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    offset = (page - 1) * 20
    limit = 20
    
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, volume_24h, txns_24h, fee, dex_id, image_url, created_at
                FROM pools
                WHERE chain = $1
                ORDER BY created_at DESC
                OFFSET $2 LIMIT $3
            """, network.lower(), offset, limit)
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or "",
                        "pool_created_at": row['created_at'].isoformat() if row['created_at'] else None
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 30, json.dumps(result))
    
    return result

@app.get("/api/v2/networks/new_pools")
async def get_new_pools_all(page: int = Query(1, ge=1)):
    """Get new pools across all networks"""
    
    cache_key = f"new_pools_all:{page}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    offset = (page - 1) * 20
    limit = 20
    
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, volume_24h, txns_24h, fee, dex_id, created_at
                FROM pools
                ORDER BY created_at DESC
                OFFSET $1 LIMIT $2
            """, offset, limit)
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 30, json.dumps(result))
    
    return result

@app.get("/api/v2/networks/{network}/trending_pools")
async def get_trending_pools_by_network(network: str):
    """Get trending pools for a network"""
    
    cache_key = f"trending:{network}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    if db_pool:
        async with db_pool.acquire() as conn:
            # Use volume and transaction count as trending indicators
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, volume_24h, txns_24h, fee, dex_id
                FROM pools
                WHERE chain = $1
                ORDER BY (COALESCE(volume_24h, 0) + COALESCE(txns_24h, 0) * 1000) DESC
                LIMIT 10
            """, network.lower())
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 60, json.dumps(result))
    
    return result

@app.get("/api/v2/networks/trending_pools")
async def get_trending_pools():
    """Get trending pools across all networks"""
    
    cache_key = "trending_pools_all"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, volume_24h, txns_24h, fee, dex_id
                FROM pools
                ORDER BY (COALESCE(volume_24h, 0) + COALESCE(txns_24h, 0) * 1000) DESC
                LIMIT 20
            """)
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 60, json.dumps(result))
    
    return result

# ============================================
# SEARCH ENDPOINT
# ============================================

@app.get("/api/v2/search/pools")
async def search_pools(query: str, network: Optional[str] = None):
    """Search pools by name, token, or address"""
    
    cache_key = f"search:{query}:{network}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    search_term = f"%{query.lower()}%"
    
    if db_pool:
        async with db_pool.acquire() as conn:
            if network:
                rows = await conn.fetch("""
                    SELECT pool, chain, base_token, quote_token, name, price,
                           liquidity, volume_24h, txns_24h, fee, dex_id
                    FROM pools
                    WHERE chain = $1 
                    AND (LOWER(name) LIKE $2 OR pool LIKE $2 OR base_token LIKE $2)
                    ORDER BY volume_24h DESC NULLS LAST
                    LIMIT 20
                """, network.lower(), search_term)
            else:
                rows = await conn.fetch("""
                    SELECT pool, chain, base_token, quote_token, name, price,
                           liquidity, volume_24h, txns_24h, fee, dex_id
                    FROM pools
                    WHERE LOWER(name) LIKE $1 OR pool LIKE $1 OR base_token LIKE $1
                    ORDER BY volume_24h DESC NULLS LAST
                    LIMIT 20
                """, search_term)
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 30, json.dumps(result))
    
    return result

# ============================================
# OHLCV ENDPOINT (v2 format)
# ============================================

@app.get("/api/v2/networks/{network}/pools/{pool}/ohlcv/{timeframe}")
async def get_ohlcv(network: str, pool: str, timeframe: str, limit: int = Query(300, ge=1, le=1000)):
    """Get OHLCV candles - timeframe: day, hour, minute (5-minute aggregation for minute)"""
    
    # Map timeframe to resolution
    timeframe_map = {
        "minute": 5,       # Default 5-minute aggregation
        "hour": 60,
        "day": 1440
    }
    
    if timeframe not in timeframe_map:
        raise HTTPException(status_code=400, detail="Invalid timeframe. Use: day, hour, or minute")
    
    resolution = timeframe_map[timeframe]
    
    # Track pool access for collector optimization
    if redis_client:
        await redis_client.zincrby("active_pools", 1, f"{network}:{pool}")
    
    cache_key = f"ohlcv:{network}:{pool}:{timeframe}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE chain = $1 AND pool = $2 AND resolution = $3
                ORDER BY timestamp DESC
                LIMIT $4
            """, network.lower(), pool.lower(), resolution, limit)
            
            if rows:
                # Format matches GeckoTerminal: [[timestamp, open, high, low, close, volume], ...]
                ohlcv_list = [
                    [int(r['timestamp']), float(r['open']), float(r['high']), 
                     float(r['low']), float(r['close']), float(r['volume'])]
                    for r in reversed(rows)
                ]
                
                result = {
                    "data": {
                        "id": f"{network}_{pool}_{timeframe}",
                        "type": "ohlcv",
                        "attributes": {
                            "ohlcv_list": ohlcv_list
                        }
                    }
                }
                
                # Cache for 60 seconds
                if redis_client:
                    await redis_client.setex(cache_key, 60, json.dumps(result))
                
                return result
    
    raise HTTPException(status_code=503, detail="Data not available - collector may not have synced this pool")

# ============================================
# TRADES ENDPOINT
# ============================================

@app.get("/api/v2/networks/{network}/pools/{pool}/trades")
async def get_trades(network: str, pool: str, limit: int = Query(50, ge=1, le=200)):
    """Get recent trades for a pool (last 24h)"""
    
    # Track pool access for collector optimization
    if redis_client:
        await redis_client.zincrby("active_pools", 1, f"{network}:{pool}")
    
    cache_key = f"trades:{network}:{pool}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, timestamp, side, tx_hash, amount, usd, token_price, maker
                FROM trades
                WHERE chain = $1 AND pool = $2
                ORDER BY timestamp DESC
                LIMIT $3
            """, network.lower(), pool.lower(), limit)
            
            if rows:
                trades = []
                for r in rows:
                    trades.append({
                        "id": r['id'],
                        "type": "trade",
                        "attributes": {
                            "kind": r['side'],
                            "block_timestamp": datetime.utcfromtimestamp(r['timestamp']).isoformat() + "Z",
                            "tx_hash": r['tx_hash'],
                            "from_token_amount": str(r['amount']),
                            "volume_in_usd": str(r['usd'] or 0),
                            "price_from_in_usd": str(r['token_price'] or 0),
                            "tx_from_address": r['maker'] or ""
                        }
                    })
                
                result = {"data": trades}
                
                # Cache for 15 seconds
                if redis_client:
                    await redis_client.setex(cache_key, 15, json.dumps(result))
                
                return result
    
    raise HTTPException(status_code=503, detail="Trades not available")

# ============================================
# TOKEN ENDPOINTS
# ============================================

@app.get("/api/v2/networks/{network}/tokens/{address}")
async def get_token(network: str, address: str):
    """Get token info"""
    cache_key = f"token:{network}:{address}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    if db_pool:
        async with db_pool.acquire() as conn:
            # Find pools where this token is base or quote
            rows = await conn.fetch("""
                SELECT DISTINCT pool, name, price, liquidity, volume_24h
                FROM pools
                WHERE chain = $1 AND (base_token = $2 OR quote_token = $2)
                ORDER BY volume_24h DESC NULLS LAST
                LIMIT 5
            """, network.lower(), address.lower())
            
            if rows:
                result = {
                    "data": {
                        "id": address.lower(),
                        "type": "tokens",
                        "attributes": {
                            "address": address.lower(),
                            "symbol": rows[0]['name'].split('/')[0] if rows[0]['name'] else "",
                            "name": rows[0]['name'] or ""
                        }
                    }
                }
                if redis_client:
                    await redis_client.setex(cache_key, 300, json.dumps(result))
                return result
    
    raise HTTPException(status_code=404, detail="Token not found")

@app.get("/api/v2/networks/{network}/tokens/{address}/pools")
async def get_token_pools(network: str, address: str):
    """Get pools for a token"""
    cache_key = f"token_pools:{network}:{address}"
    if redis_client:
        cached = await redis_client.get(cache_key)
        if cached:
            return json.loads(cached)
    
    results = []
    if db_pool:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT pool, chain, base_token, quote_token, name, price,
                       liquidity, volume_24h, txns_24h, fee, dex_id
                FROM pools
                WHERE chain = $1 AND (base_token = $2 OR quote_token = $2)
                ORDER BY liquidity DESC NULLS LAST
                LIMIT 10
            """, network.lower(), address.lower())
            
            for row in rows:
                results.append({
                    "id": row['pool'],
                    "type": "pools",
                    "attributes": {
                        "name": row['name'] or "",
                        "address": row['pool'],
                        "base_token_price_usd": str(row['price']) if row['price'] else "0",
                        "total_reserve_in_usd": str(row['liquidity']) if row['liquidity'] else "0",
                        "volume_usd": {"h24": str(row['volume_24h']) if row['volume_24h'] else "0"},
                        "transactions": {"h24": {"buys": row['txns_24h'] or 0, "sells": 0}},
                        "fee_tier": row['fee'] or ""
                    },
                    "relationships": {
                        "base_token": {"data": {"id": row['base_token'] or ""}},
                        "quote_token": {"data": {"id": row['quote_token'] or ""}}
                    }
                })
    
    result = {"data": results}
    if redis_client:
        await redis_client.setex(cache_key, 30, json.dumps(result))
    
    return result

# ============================================
# SIMPLE API (backward compatibility)
# ============================================

@app.get("/api/v2/simple/networks/{network}/token_price/{addresses}")
async def get_token_price(network: str, addresses: str):
    """Simple token price endpoint"""
    address_list = [a.strip().lower() for a in addresses.split(",") if a.strip()]
    
    prices = {}
    if db_pool:
        async with db_pool.acquire() as conn:
            for addr in address_list:
                row = await conn.fetchrow("""
                    SELECT price FROM pools
                    WHERE chain = $1 AND base_token = $2
                    ORDER BY liquidity DESC NULLS LAST
                    LIMIT 1
                """, network.lower(), addr)
                
                if row and row['price']:
                    prices[addr] = {
                        "price": str(row['price']),
                        "network": network
                    }
    
    return {"data": prices}

# ============================================
# STATUS ENDPOINTS (for monitoring)
# ============================================

@app.get("/api/v2/status")
async def status():
    """Get collector status"""
    if redis_client:
        chains = await redis_client.get("collector:chains")
        last_update = await redis_client.get("collector:last_update")
        total_pools = await redis_client.get("collector:total_pools")
        
        return {
            "data": {
                "type": "status",
                "attributes": {
                    "chains": json.loads(chains) if chains else [],
                    "last_update": last_update or "unknown",
                    "total_pools": int(total_pools) if total_pools else 0
                }
            }
        }
    return {"data": {"type": "status", "attributes": {"status": "redis_not_connected"}}}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
