# GeckoTerminal Data Collector
# Polls GeckoTerminal API and stores data in PostgreSQL

import asyncio
import asyncpg
import aiohttp
import redis
import json
import os
import logging
from datetime import datetime
from typing import Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("collector")

# Configuration
GECKO_API_BASE = "https://api.geckoterminal.com/api/v2/networks"
DB_HOST = os.getenv("GECKO_DB_HOST", "localhost")
DB_PORT = int(os.getenv("GECKO_DB_PORT", "5432"))
DB_NAME = os.getenv("GECKO_DB_NAME", "gecko_data")
DB_USER = os.getenv("GECKO_DB_USER", "gecko")
DB_PASSWORD = os.getenv("GECKO_DB_PASSWORD", "")
REDIS_URL = os.getenv("GECKO_REDIS_URL", "redis://localhost:6379")
CHAINS = os.getenv("GECKO_CHAINS", "ethereum,base,bsc,arbitrum,elysium,robinhood").split(",")

# Rate limiting: GeckoTerminal allows ~30 req/min
RATE_LIMIT_DELAY = 2.1  # seconds between requests

class GeckoCollector:
    def __init__(self):
        self.db: Optional[asyncpg.Pool] = None
        self.redis: Optional[redis.Redis] = None
        self.session: Optional[aiohttp.ClientSession] = None
        self.running = True
        
    async def connect(self):
        """Connect to database and Redis"""
        self.db = await asyncpg.create_pool(
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )
        self.redis = redis.from_url(REDIS_URL)
        self.session = aiohttp.ClientSession()
        logger.info("Connected to database and Redis")
        
    async def close(self):
        """Close connections"""
        self.running = False
        if self.session:
            await self.session.close()
        if self.db:
            await self.db.close()
        if self.redis:
            await self.redis.close()
            
    async def fetch_pools(self, chain: str) -> list:
        """Fetch new pools for a chain"""
        url = f"{GECKO_API_BASE}/{chain}/new_pools"
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 429:
                    logger.warning(f"Rate limited on {chain}, waiting...")
                    await asyncio.sleep(60)
                    return []
                if resp.status != 200:
                    logger.error(f"Failed to fetch pools for {chain}: {resp.status}")
                    return []
                data = await resp.json()
                return data.get("data", [])
        except Exception as e:
            logger.error(f"Error fetching pools for {chain}: {e}")
            return []
    
    async def fetch_pool_details(self, chain: str, pool: str) -> dict:
        """Fetch pool details from GeckoTerminal"""
        url = f"{GECKO_API_BASE}/{chain}/pools/{pool}"
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 429:
                    await asyncio.sleep(60)
                    return {}
                if resp.status != 200:
                    return {}
                data = await resp.json()
                return data.get("data", {})
        except Exception as e:
            logger.debug(f"Pool details fetch error for {pool}: {e}")
            return {}
            
    async def fetch_candles(self, chain: str, pool: str, resolution: int = 5) -> list:
        """Fetch OHLCV candles for a pool"""
        url = f"{GECKO_API_BASE}/{chain}/pools/{pool}/ohlcv/{resolution}m"
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 429:
                    await asyncio.sleep(60)
                    return []
                if resp.status != 200:
                    return []
                data = await resp.json()
                return data.get("data", {}).get("attributes", {}).get("ohlcv_list", [])
        except Exception as e:
            logger.debug(f"Candle fetch error for {pool}: {e}")
            return []
            
    async def fetch_trades(self, chain: str, pool: str) -> list:
        """Fetch recent trades for a pool"""
        url = f"{GECKO_API_BASE}/{chain}/pools/{pool}/trades"
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 429:
                    await asyncio.sleep(60)
                    return []
                if resp.status != 200:
                    return []
                data = await resp.json()
                return data.get("data", [])
        except Exception as e:
            logger.debug(f"Trade fetch error for {pool}: {e}")
            return []
            
    async def store_candles(self, chain: str, pool: str, candles: list, resolution: int = 5):
        """Store candles in database"""
        if not candles:
            return
        async with self.db.acquire() as conn:
            for candle in candles[-100:]:  # Last 100 candles
                await conn.execute("""
                    INSERT INTO candles (chain, pool, resolution, timestamp, open, high, low, close, volume)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                    ON CONFLICT DO NOTHING
                """, chain, pool.lower(), resolution, int(candle[0]), 
                    float(candle[1]), float(candle[2]), float(candle[3]), 
                    float(candle[4]), float(candle[5]))
                    
    async def store_trades(self, chain: str, pool: str, trades: list):
        """Store trades in database"""
        if not trades:
            return
        async with self.db.acquire() as conn:
            for trade in trades[:50]:  # Last 50 trades
                attrs = trade.get("attributes", {})
                await conn.execute("""
                    INSERT INTO trades (id, chain, pool, timestamp, side, tx_hash, amount, usd, token_price, maker)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    ON CONFLICT DO NOTHING
                """,
                trade.get("id"),
                chain,
                pool.lower(),
                int(datetime.fromisoformat(attrs.get("block_timestamp", "2020-01-01")).timestamp()),
                attrs.get("kind", "buy").lower(),
                attrs.get("tx_hash", ""),
                float(attrs.get("from_token_amount", 0) or 0),
                float(attrs.get("volume_in_usd", 0) or 0),
                float(attrs.get("price_from_in_usd", 0) or 0),
                attrs.get("tx_from_address")
                )
    
    async def store_pool(self, chain: str, pool_data: dict):
        """Store pool data in database"""
        if not pool_data:
            return
        
        attrs = pool_data.get("attributes", {})
        pool_addr = attrs.get("address", "").lower()
        if not pool_addr:
            return
        
        pool_id = pool_data.get("id", pool_addr)
        
        # Extract token addresses from relationships
        relationships = pool_data.get("relationships", {})
        base_token = relationships.get("base_token", {}).get("data", {}).get("id", "")
        quote_token = relationships.get("quote_token", {}).get("data", {}).get("id", "")
        
        # Extract volume and transactions
        volume_usd = attrs.get("volume_usd", {})
        volume_24h = float(volume_usd.get("h24", 0) or 0)
        
        txns = attrs.get("transactions", {}).get("h24", {})
        txns_24h = (txns.get("buys", 0) or 0) + (txns.get("sells", 0) or 0)
        
        async with self.db.acquire() as conn:
            await conn.execute("""
                INSERT INTO pools (pool, chain, base_token, quote_token, name, price, 
                                   liquidity, volume_24h, txns_24h, fee, dex_id, image_url, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
                ON CONFLICT (pool) DO UPDATE SET
                    name = EXCLUDED.name,
                    price = EXCLUDED.price,
                    liquidity = EXCLUDED.liquidity,
                    volume_24h = EXCLUDED.volume_24h,
                    txns_24h = EXCLUDED.txns_24h,
                    fee = EXCLUDED.fee,
                    updated_at = NOW()
            """,
            pool_id,
            chain.lower(),
            base_token,
            quote_token,
            attrs.get("name", ""),
            float(attrs.get("base_token_price_usd", 0) or 0),
            float(attrs.get("total_reserve_in_usd", 0) or 0),
            volume_24h,
            txns_24h,
            attrs.get("fee_tier", ""),
            pool_data.get("relationships", {}).get("dex", {}).get("data", {}).get("id", ""),
            attrs.get("image_url", "")
            )
                
    async def collect_chain(self, chain: str):
        """Collect data for a single chain"""
        logger.info(f"Starting collection for {chain}")
        
        while self.running:
            try:
                # Fetch new pools
                pools = await self.fetch_pools(chain)
                logger.info(f"Found {len(pools)} new pools for {chain}")
                
                # Store pool list in Redis for quick access
                pool_addresses = [p.get("attributes", {}).get("address", "").lower() for p in pools if p.get("attributes", {}).get("address")]
                self.redis.set(f"pools:{chain}", json.dumps(pool_addresses[:20]))  # Top 20
                
                # Collect candles and trades for each pool
                for pool in pools[:10]:  # Top 10 new pools per chain
                    pool_addr = pool.get("attributes", {}).get("address", "").lower()
                    if not pool_addr:
                        continue
                    
                    # Store pool data
                    await self.store_pool(chain, pool)
                    
                    # Candles
                    candles = await self.fetch_candles(chain, pool_addr)
                    if candles:
                        await self.store_candles(chain, pool_addr, candles)
                    
                    await asyncio.sleep(RATE_LIMIT_DELAY)
                    
                    # Trades
                    trades = await self.fetch_trades(chain, pool_addr)
                    if trades:
                        await self.store_trades(chain, pool_addr, trades)
                    
                    await asyncio.sleep(RATE_LIMIT_DELAY)
                
                # Update sync status
                self.redis.set(f"collector:last_update:{chain}", datetime.utcnow().isoformat())
                self.redis.set("collector:last_update", datetime.utcnow().isoformat())
                self.redis.set("collector:chains", json.dumps(CHAINS))
                
            except Exception as e:
                logger.error(f"Collection error for {chain}: {e}")
            
            # Wait before next cycle (5 minutes)
            await asyncio.sleep(300)
            
    async def run(self):
        """Run collector for all chains"""
        try:
            await self.connect()
            tasks = [self.collect_chain(chain) for chain in CHAINS]
            await asyncio.gather(*tasks)
        finally:
            await self.close()

if __name__ == "__main__":
    collector = GeckoCollector()
    asyncio.run(collector.run())
