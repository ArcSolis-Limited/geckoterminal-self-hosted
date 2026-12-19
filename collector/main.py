# GeckoTerminal Data Collector - Optimized for self-hosted
# Aggressive polling with active pool tracking

import asyncio
import asyncpg
import aiohttp
import redis.asyncio as redis
import json
import os
import logging
from datetime import datetime, timedelta
from typing import Optional, Set, Dict
from collections import defaultdict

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
CHAINS = os.getenv("GECKO_NETWORKS", "ethereum,base,bsc,arbitrum,elysium,robinhood,polygon,avalanche,optimism,sonic,gnosis,metis,linea,blast,zksync").split(",")

# Polling intervals (seconds)
ACTIVE_POLL_INTERVAL = 10      # For actively requested pools
STANDARD_POLL_INTERVAL = 30    # During active hours
QUIET_POLL_INTERVAL = 300      # During quiet hours (3-9 UTC)
NEW_POOLS_POLL_INTERVAL = 60  # How often to check for new pools

# Active hours definition (UTC)
ACTIVE_HOURS_START = 9
ACTIVE_HOURS_END = 3


class GeckoCollector:
    def __init__(self):
        self.db: Optional[asyncpg.Pool] = None
        self.redis: Optional[redis.Redis] = None
        self.session: Optional[aiohttp.ClientSession] = None
        self.running = True
        self.active_pools: Dict[str, Set[str]] = defaultdict(set)  # chain -> set of pool addresses
        self.last_fetch: Dict[str, datetime] = {}
        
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
            
    def is_active_hours(self) -> bool:
        """Check if we're in active trading hours"""
        hour = datetime.utcnow().hour
        if ACTIVE_HOURS_START < ACTIVE_HOURS_END:
            return ACTIVE_HOURS_START <= hour < ACTIVE_HOURS_END
        else:  # Wraps around midnight
            return hour >= ACTIVE_HOURS_START or hour < ACTIVE_HOURS_END
    
    async def get_active_pools(self) -> Dict[str, Set[str]]:
        """Get pools that have been recently requested via API"""
        active = defaultdict(set)
        
        if self.redis:
            try:
                # Get top 100 most requested pools from last hour
                now = datetime.utcnow()
                results = await self.redis.zrangebyscore(
                    "active_pools", 
                    now.timestamp() - 3600, 
                    now.timestamp(),
                    withscores=True
                )
                
                for item, score in results:
                    if ':' in item:
                        chain, pool = item.split(':', 1)
                        if score > 5:  # At least 5 requests
                            active[chain].add(pool.lower())
            except Exception as e:
                logger.debug(f"Could not get active pools: {e}")
        
        return active
    
    async def fetch_pools(self, chain: str) -> list:
        """Fetch new pools for a chain"""
        url = f"{GECKO_API_BASE}/{chain}/new_pools"
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 429:
                    logger.warning(f"Rate limited on {chain}, waiting...")
                    await asyncio.sleep(30)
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
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 429:
                    await asyncio.sleep(30)
                    return {}
                if resp.status != 200:
                    return {}
                data = await resp.json()
                return data.get("data", {})
        except Exception as e:
            logger.debug(f"Pool details fetch error for {pool}: {e}")
            return {}
            
    async def fetch_ohlcv(self, chain: str, pool: str, timeframe: str = "minute") -> list:
        """Fetch OHLCV candles - matches v2 API format"""
        url = f"{GECKO_API_BASE}/{chain}/pools/{pool}/ohlcv/{timeframe}"
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 429:
                    await asyncio.sleep(30)
                    return []
                if resp.status != 200:
                    return []
                data = await resp.json()
                return data.get("data", {}).get("attributes", {}).get("ohlcv_list", [])
        except Exception as e:
            logger.debug(f"OHLCV fetch error for {pool}: {e}")
            return []
            
    async def fetch_trades(self, chain: str, pool: str) -> list:
        """Fetch recent trades for a pool"""
        url = f"{GECKO_API_BASE}/{chain}/pools/{pool}/trades"
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 429:
                    await asyncio.sleep(30)
                    return []
                if resp.status != 200:
                    return []
                data = await resp.json()
                return data.get("data", [])
        except Exception as e:
            logger.debug(f"Trade fetch error for {pool}: {e}")
            return []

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
                                   liquidity, market_cap, fdv, volume_24h, txns_24h, fee, dex_id, image_url, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NOW())
                ON CONFLICT (pool) DO UPDATE SET
                    name = EXCLUDED.name,
                    price = EXCLUDED.price,
                    liquidity = EXCLUDED.liquidity,
                    market_cap = EXCLUDED.market_cap,
                    fdv = EXCLUDED.fdv,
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
            float(attrs.get("market_cap_usd", 0) or 0),
            float(attrs.get("fdv_usd", 0) or 0),
            volume_24h,
            txns_24h,
            attrs.get("fee_tier", ""),
            pool_data.get("relationships", {}).get("dex", {}).get("data", {}).get("id", ""),
            attrs.get("image_url", "")
            )
            
    async def store_candles(self, chain: str, pool: str, candles: list, resolution: int = 5):
        """Store candles in database"""
        if not candles:
            return
        async with self.db.acquire() as conn:
            for candle in candles[-200:]:  # Store last 200 candles
                try:
                    await conn.execute("""
                        INSERT INTO candles (chain, pool, resolution, timestamp, open, high, low, close, volume)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                        ON CONFLICT DO NOTHING
                    """, chain, pool.lower(), resolution, int(candle[0]), 
                        float(candle[1]), float(candle[2]), float(candle[3]), 
                        float(candle[4]), float(candle[5]))
                except Exception as e:
                    logger.debug(f"Candle insert error: {e}")
                    
    async def store_trades(self, chain: str, pool: str, trades: list):
        """Store trades in database"""
        if not trades:
            return
        async with self.db.acquire() as conn:
            for trade in trades[:100]:  # Last 100 trades
                try:
                    attrs = trade.get("attributes", {})
                    tx_hash = attrs.get("tx_hash", "")
                    maker = attrs.get("tx_from_address", "")
                    
                    # Get price from_usd - different field names in different responses
                    price_from = attrs.get("price_from_in_usd", attrs.get("to_token_price_in_usd", 0)) or 0
                    volume_usd = attrs.get("volume_in_usd", attrs.get("volume_in_token", 0)) or 0
                    
                    await conn.execute("""
                        INSERT INTO trades (id, chain, pool, timestamp, side, tx_hash, amount, usd, token_price, maker)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                        ON CONFLICT DO NOTHING
                    """,
                    trade.get("id"),
                    chain,
                    pool.lower(),
                    int(datetime.fromisoformat(attrs.get("block_timestamp", "2020-01-01").replace("Z", "")).timestamp()),
                    attrs.get("kind", "buy").lower(),
                    tx_hash,
                    float(attrs.get("from_token_amount", attrs.get("amount", 0)) or 0),
                    float(volume_usd),
                    float(price_from),
                    maker
                    )
                except Exception as e:
                    logger.debug(f"Trade insert error: {e}")
    
    async def sync_pool(self, chain: str, pool_addr: str, include_details: bool = True):
        """Sync a single pool"""
        try:
            # Fetch pool details if needed
            if include_details:
                pool_data = await self.fetch_pool_details(chain, pool_addr)
                if pool_data:
                    await self.store_pool(chain, pool_data)
            
            # Always fetch candles (5-minute resolution)
            candles = await self.fetch_ohlcv(chain, pool_addr, "minute")
            if candles:
                await self.store_candles(chain, pool_addr, candles, resolution=5)
            
            # Fetch trades
            trades = await self.fetch_trades(chain, pool_addr)
            if trades:
                await self.store_trades(chain, pool_addr, trades)
                
            logger.debug(f"Synced pool {pool_addr} on {chain}")
            
        except Exception as e:
            logger.debug(f"Error syncing pool {pool_addr}: {e}")

    async def collect_active_pools(self):
        """Continuously sync pools that are being actively requested"""
        while self.running:
            try:
                # Get active pools from API requests
                active = await self.get_active_pools()
                self.active_pools = active
                
                for chain, pools in active.items():
                    if chain not in CHAINS:
                        continue
                    
                    for pool_addr in pools:
                        await self.sync_pool(chain, pool_addr, include_details=False)
                        await asyncio.sleep(0.5)  # Small delay between requests
                
                # Poll interval for active pools
                await asyncio.sleep(ACTIVE_POLL_INTERVAL)
                
            except Exception as e:
                logger.error(f"Active pool sync error: {e}")
                await asyncio.sleep(5)
    
    async def watch_new_pools(self, chain: str):
        """Watch for new pools on a chain"""
        logger.info(f"Starting new pool watcher for {chain}")
        
        while self.running:
            try:
                pools = await self.fetch_pools(chain)
                logger.info(f"Found {len(pools)} new pools for {chain}")
                
                # Store new pools
                for pool in pools[:25]:  # Process top 25 new pools
                    pool_addr = pool.get("attributes", {}).get("address", "").lower()
                    if not pool_addr:
                        continue
                    
                    await self.store_pool(chain, pool)
                    
                    # Also fetch initial candles and trades for new pools
                    await self.sync_pool(chain, pool_addr, include_details=False)
                    await asyncio.sleep(0.5)
                
                # Update sync status
                await self.redis.set(f"collector:last_update:{chain}", datetime.utcnow().isoformat())
                await self.redis.set("collector:last_update", datetime.utcnow().isoformat())
                await self.redis.set("collector:chains", json.dumps(CHAINS))
                
                # Update total pool count
                if pools:
                    all_pools = await self.redis.get("collector:total_pools") or "0"
                    all_pool_set = set(json.loads(await self.redis.get("pools:all") or "[]"))
                    for p in pools:
                        paddr = p.get("attributes", {}).get("address", "")
                        if paddr:
                            all_pool_set.add(paddr.lower())
                    all_pool_set_list = list(all_pool_set)[:1000]  # Keep top 1000
                    await self.redis.set("pools:all", json.dumps(all_pool_set_list))
                    await self.redis.set("collector:total_pools", str(len(all_pool_set_list)))
                
                # Check interval based on active hours
                interval = NEW_POOLS_POLL_INTERVAL if self.is_active_hours() else NEW_POOLS_POLL_INTERVAL * 2
                
            except Exception as e:
                logger.error(f"Pool watching error for {chain}: {e}")
                interval = 60
            
            await asyncio.sleep(interval)
    
    async def maintain_trending_pools(self):
        """Periodically refresh trending pool data"""
        while self.running:
            try:
                for chain in CHAINS:
                    # Get top pools by volume and sync them
                    if self.db:
                        async with self.db.acquire() as conn:
                            rows = await conn.fetch("""
                                SELECT pool FROM pools
                                WHERE chain = $1
                                ORDER BY volume_24h DESC NULLS LAST
                                LIMIT 10
                            """, chain)
                            
                            for row in rows:
                                await self.sync_pool(chain, row['pool'], include_details=True)
                                await asyncio.sleep(1)
                    
                    await asyncio.sleep(5)
                
            except Exception as e:
                logger.error(f"Trending pool maintenance error: {e}")
            
            # Run every 5 minutes during active hours, every 15 during quiet
            interval = 300 if self.is_active_hours() else 900
            await asyncio.sleep(interval)

    async def run(self):
        """Run collector for all chains"""
        try:
            await self.connect()
            
            # Start active pool syncer
            active_task = asyncio.create_task(self.collect_active_pools())
            
            # Start trending pool maintainer
            trending_task = asyncio.create_task(self.maintain_trending_pools())
            
            # Start new pool watchers for each chain
            pool_tasks = [self.watch_new_pools(chain) for chain in CHAINS]
            
            await asyncio.gather(active_task, trending_task, *pool_tasks)
        finally:
            await self.close()

if __name__ == "__main__":
    collector = GeckoCollector()
    asyncio.run(collector.run())
