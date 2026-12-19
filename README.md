# GeckoTerminal Self-Hosted Infrastructure

This directory contains the infrastructure and configuration for running a self-hosted GeckoTerminal data collector with API v2 compatibility.

## Infrastructure

| Component | Details |
|-----------|---------|
| **EC2 Instance** | `i-094b22d87e08fa2bd` - t3.medium (4 vCPU, 4GB RAM) |
| **Public IP** | `18.171.171.104` |
| **Private IP** | `172.31.27.246` |
| **Aurora PostgreSQL** | `geckoterminal-cluster.cluster-c188igseo9bs.eu-west-2.rds.amazonaws.com:5432` |
| **Database** | `gecko_data` |
| **Username** | `gecko` (password in Secrets Manager) |
| **Redis** | Docker container on port 6379 |

## AWS Secrets

| Secret Name | Purpose |
|--------------|---------|
| `geckoterminal/db-credentials` | Aurora PostgreSQL credentials |
| `geckoterminal/config` | Infrastructure configuration |

## API v2 Endpoints

Once deployed, the self-hosted API v2 is available at:

### Networks
- `GET /api/v2/networks` - List supported networks
- `GET /api/v2/networks/{network}/dexes` - List DEXes on network

### Pools
- `GET /api/v2/networks/{network}/pools/{address}` - Specific pool
- `GET /api/v2/networks/{network}/pools/multi/{addresses}` - Multiple pools (comma-separated)
- `GET /api/v2/networks/{network}/pools` - Top pools by network
- `GET /api/v2/networks/{network}/dexes/{dex}/pools` - Top pools by DEX
- `GET /api/v2/networks/{network}/new_pools` - New pools by network
- `GET /api/v2/networks/new_pools` - New pools across all networks
- `GET /api/v2/networks/trending_pools` - Trending pools (all networks)
- `GET /api/v2/networks/{network}/trending_pools` - Trending by network
- `GET /api/v2/search/pools?query={query}` - Search pools

### OHLCV (timeframe: day, hour, minute)
- `GET /api/v2/networks/{network}/pools/{pool}/ohlcv/{timeframe}` - OHLCV data

### Trades
- `GET /api/v2/networks/{network}/pools/{pool}/trades` - Recent trades (24h)

### Tokens
- `GET /api/v2/networks/{network}/tokens/{address}` - Token info
- `GET /api/v2/networks/{network}/tokens/{address}/pools` - Token pools

### Simple API
- `GET /api/v2/simple/networks/{network}/token_price/{addresses}` - Token prices

### Status
- `GET /api/v2/status` - Collector status
- `GET /health` - Health check

### Supported Networks

- `ethereum`
- `base`
- `bsc`
- `arbitrum`
- `elysium`
- `robinhood`
- `polygon`
- `avalanche`
- `optimism`
- `sonic`
- `gnosis`
- `metis`
- `linea`
- `blast`
- `zksync`

## Environment Variables

Services connecting to the self-hosted endpoint should set:

```bash
GECKOTERMINAL_SELF_HOSTED_URL=http://172.31.27.246:8000
```

Or for the frontend:

```bash
VITE_GECKOTERMINAL_SELF_HOSTED_URL=http://172.31.27.246:8000
```

## Collector Polling Strategy

The collector uses aggressive polling since rate limits no longer apply:

| Pool Type | Poll Interval | Description |
|-----------|---------------|-------------|
| Active pools | 10s | Pools being actively requested via API |
| New pools | 30-60s | During active hours (09:00-03:00 UTC) |
| Trending pools | 5min | Top pools by volume/transactions |
| Quiet hours | 5-10min | Outside active hours |

The collector automatically tracks which pools are being requested and prioritizes syncing those.

## Status

- [x] EC2 instance created
- [x] Aurora Serverless v2 cluster created
- [x] Security groups configured
- [x] Secrets stored in Secrets Manager
- [x] API v2 implemented with all GeckoTerminal endpoints
- [x] Collector optimized with active pool tracking
- [ ] Redis deployed
- [ ] Services migrated to self-hosted

## Migration Plan

1. **Collector Setup** ✅ - API v2 and collector ready
2. **API Layer** ✅ - FastAPI with full v2 endpoint support
3. **Test** - Verify endpoint returns valid OHLCV candles
4. **Migrate Worker** - Update overnight-desk-live to use self-hosted endpoint
5. **Migrate Frontend** - Update overnight-desk-live-web to use self-hosted endpoint
6. **Monitor** - Ensure data freshness and API response times
