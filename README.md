# Financial Sentiment Analysis Pipeline

Production-ready sentiment analysis pipeline for financial news using FinBERT.

## 🎯 What This Does

1. **Ingest** news articles from 12 sources (crypto, financial, regulatory)
2. **Analyze** sentiment using FinBERT (86%+ accuracy)
3. **Store** results for dashboards and analysis

## 📁 Project Structure

```
FinancialSentimentAnalysis/
├── databricks/              # Databricks notebooks (upload these)
│   ├── 01_data_ingestion.py      # Fetch news articles
│   └── 02_sentiment_analysis.py  # Analyze sentiment
│
├── local/                   # Local development
│   └── pipeline.py               # Standalone pipeline (outputs to Redis)
│
├── config/                  # Configuration files
│   ├── news_sources.yml          # News sources (single source of truth)
│   └── redis_config.yml          # Redis config (for local pipeline)
│
├── src/                     # Core Python modules
│   ├── config_loader.py          # Load news sources config
│   ├── crypto_news_analyzer.py   # FinBERT analyzer
│   ├── crypto_news_scraper.py    # RSS scraper
│   └── web_scraper_historical.py # Wayback Machine scraper
│
├── requirements.txt              # Python dependencies (local)
└── requirements-databricks.txt   # Python dependencies (Databricks)
```

## 🚀 Databricks Deployment

### What to Upload

Upload these 2 notebooks to Databricks Workspace:

1. **`databricks/01_data_ingestion.py`**
   - Fetches news articles (historical or incremental)
   - Saves to: `{catalog}.{schema}.news_articles_raw`

2. **`databricks/02_sentiment_analysis.py`**
   - Analyzes sentiment with FinBERT
   - Saves to: `{catalog}.{schema}.news_articles_analyzed`

### How to Run

#### Option 1: Manual Execution (Testing)

1. Upload notebooks to Databricks Workspace
2. Attach to GPU cluster (g4dn.xlarge or better)
3. Run `01_data_ingestion.py` first
4. Run `02_sentiment_analysis.py` second

#### Option 2: Scheduled Execution (Production)

Create 2 jobs in Databricks UI:

**Job 1: Data Ingestion (Incremental)**
- Notebook: `01_data_ingestion.py`
- Schedule: Every 1-5 minutes
- Cluster: CPU only (no GPU needed)
- Environment variables:
  ```
  EXECUTION_MODE=incremental
  CATALOG_NAME=your_catalog
  SCHEMA_NAME=financial_sentiment
  ```

**Job 2: Sentiment Analysis**
- Notebook: `02_sentiment_analysis.py`
- Schedule: Every 5-10 minutes (after ingestion)
- Cluster: GPU-enabled (g4dn.xlarge)
- Environment variables:
  ```
  CATALOG_NAME=your_catalog
  SCHEMA_NAME=financial_sentiment
  ```

**Job 3: Historical Backfill (One-time)**
- Notebook: `01_data_ingestion.py`
- Schedule: Run once
- Cluster: CPU only
- Environment variables:
  ```
  EXECUTION_MODE=historical
  HISTORICAL_FROM_DATE=2025-01-01T00:00:00
  HISTORICAL_TO_DATE=2025-11-05T23:59:59
  MAX_SNAPSHOTS_PER_SOURCE=60
  ```

### Output Tables

```sql
-- Raw articles (after ingestion)
SELECT * FROM your_catalog.financial_sentiment.news_articles_raw;

-- Analyzed articles (with sentiment)
SELECT * FROM your_catalog.financial_sentiment.news_articles_analyzed;

-- Pipeline state (for incremental processing)
SELECT * FROM your_catalog.financial_sentiment.pipeline_state;
```

## 💻 Local Development

### Setup

```bash
# Install dependencies
pip install -r requirements.txt

# Start Redis (required)
docker run -d -p 6379:6379 redis:latest

# Or use existing Redis instance (configure in config/redis_config.yml)
```

### Run Pipeline

```bash
# Incremental mode (fetch new articles)
python local/pipeline.py --mode incremental

# Historical mode (one-time backfill)
python local/pipeline.py \
  --mode historical \
  --from-date 2025-01-01 \
  --to-date 2025-11-05 \
  --max-snapshots 30

# With custom config
python local/pipeline.py --mode incremental --config config/redis_config.yml
```

### Local Pipeline Features

- ✅ Mirrors Databricks functionality
- ✅ Fetches from same 12 sources
- ✅ Uses same FinBERT model
- ✅ Stores results in Redis
- ✅ Supports historical and incremental modes
- ✅ Configurable via YAML

## 📰 News Sources (12 Total)

All sources configured in `config/news_sources.yml`:

**Crypto-Native (6):**
- CryptoSlate, NewsBTC, CoinTelegraph, Decrypt, Bitcoin Magazine, Bitcoinist

**Mainstream Financial (3):**
- CNBC Crypto, MarketWatch, Yahoo Finance

**Regulatory (2):**
- Federal Reserve News, SEC Press Releases

**Business Analysis (1):**
- The Guardian Business

### Managing Sources

Edit `config/news_sources.yml` to:
- Add new sources
- Disable sources (set `enabled: false`)
- Change RSS URLs
- Categorize sources

No code changes needed!

## 🔧 Configuration

### Databricks Configuration

Set via environment variables in job configuration:
- `CATALOG_NAME`: Unity Catalog name
- `SCHEMA_NAME`: Schema name
- `EXECUTION_MODE`: `historical` or `incremental`

### Local Configuration

Edit `config/redis_config.yml`:
```yaml
redis:
  host: "localhost"
  port: 6379
  db: 0

pipeline:
  batch_size: 50
  run_sentiment_analysis: true
```

### News Sources

Edit `config/news_sources.yml`:
```yaml
sources:
  new_source:
    name: "New Source"
    url: "https://example.com/rss"
    category: "crypto_native"
    enabled: true
```

## 📊 Example Queries

### Sentiment Distribution
```sql
SELECT 
    sentiment,
    COUNT(*) as count,
    ROUND(AVG(sentiment_score), 3) as avg_confidence
FROM your_catalog.financial_sentiment.news_articles_analyzed
GROUP BY sentiment
ORDER BY count DESC;
```

### Sentiment Over Time
```sql
SELECT 
    DATE(publication_date) as date,
    sentiment,
    COUNT(*) as articles
FROM your_catalog.financial_sentiment.news_articles_analyzed
WHERE publication_date >= CURRENT_DATE - INTERVAL 7 DAYS
GROUP BY DATE(publication_date), sentiment
ORDER BY date DESC, sentiment;
```

### Sentiment by Source
```sql
SELECT 
    source,
    category,
    sentiment,
    COUNT(*) as articles,
    ROUND(AVG(sentiment_score), 3) as avg_confidence
FROM your_catalog.financial_sentiment.news_articles_analyzed
GROUP BY source, category, sentiment
ORDER BY source, sentiment;
```

## 🛠️ Dependencies

### Databricks
- **Runtime**: 13.3 LTS ML or higher
- **Cluster**: GPU-enabled (g4dn.xlarge or better)
- **Packages**: See `requirements-databricks.txt`

### Local
- **Python**: 3.8+
- **Redis**: 6.0+
- **Packages**: See `requirements.txt`

## 🎯 Quick Start

### Databricks (Recommended)
1. Upload `databricks/01_data_ingestion.py` and `databricks/02_sentiment_analysis.py`
2. Create GPU cluster (g4dn.xlarge)
3. Run ingestion notebook first
4. Run sentiment analysis notebook
5. Query results from Delta tables

### Local Testing
1. `pip install -r requirements.txt`
2. `docker run -d -p 6379:6379 redis:latest`
3. `python local/pipeline.py --mode incremental`
4. Check Redis for results

## 📝 Notes

- **GPU Required**: FinBERT needs GPU for reasonable performance
- **Rate Limiting**: Scrapers include delays to be respectful to sources
- **Deduplication**: Both pipelines prevent duplicate articles
- **State Management**: Incremental mode tracks last fetch timestamp
- **Free**: No API keys or subscriptions needed (all sources use RSS)

---

**Status**: ✅ Production Ready  
**Last Updated**: November 5, 2025

