# GeckoTerminal Self-Hosted Infrastructure

This directory contains the infrastructure and configuration for running a self-hosted GeckoTerminal data collector.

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

## API Endpoints

Once deployed, the self-hosted API will be available at:

- Health: `http://172.31.27.246:8000/health`
- Candles: `http://172.31.27.246:8000/api/v1/candles/{chain}/{pool}?resolution=5m&limit=96`
- Trades: `http://172.31.27.246:8000/api/v1/trades/{chain}/{pool}?limit=50`

### Supported Chains

- `ethereum`
- `base`
- `bsc`
- `arbitrum`
- `elysium`
- `robinhood`

## Environment Variables

Services connecting to the self-hosted endpoint should set:

```bash
GECKOTERMINAL_SELF_HOSTED_URL=http://172.31.27.246:8000
```

Or for the frontend:
```bash
VITE_GECKOTERMINAL_SELF_HOSTED_URL=http://172.31.27.246:8000
```

## Status

- [x] EC2 instance created
- [x] Aurora Serverless v2 cluster created
- [x] Security groups configured
- [x] Secrets stored in Secrets Manager
- [ ] GeckoTerminal collector installed (in progress)
- [ ] Redis deployed
- [ ] API endpoints configured
- [ ] Services migrated to self-hosted

## Migration Plan

1. **Collector Setup** - Install geckoterminal_collector to poll and cache data
2. **API Layer** - Deploy FastAPI/Flask to expose cached data
3. **Test** - Verify endpoint returns valid OHLCV candles
4. **Migrate Worker** - Update overnight-desk-live to use self-hosted endpoint
5. **Migrate Frontend** - Update overnight-desk-live-web to use self-hosted endpoint
6. **Monitor** - Ensure data freshness and API response times
