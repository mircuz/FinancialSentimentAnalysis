# Quick Start Guide

## ⚡ The Problem You're Seeing

Getting **0 articles** from all sources? This is normal on first run!

### Why This Happens:
- **RSS feeds only contain recent articles** (last 24-48 hours)
- **Incremental mode** filters by timestamp
- If you're trying to fetch from 2025-01-01, RSS feeds don't have articles that old

## ✅ Solution: Run in Correct Order

### Step 1: Historical Backfill (Run ONCE)

Upload `databricks/01_data_ingestion.py` and set:

```python
EXECUTION_MODE = 'historical'
HISTORICAL_FROM_DATE = "2025-01-01T00:00:00"
HISTORICAL_TO_DATE = "2025-11-05T23:59:59"
MAX_SNAPSHOTS_PER_SOURCE = 60  # More = more articles
```

This will fetch **10,000-20,000 articles** from Wayback Machine (takes 30-60 minutes).

### Step 2: Incremental Updates (Schedule)

After historical backfill completes, switch to:

```python
EXECUTION_MODE = 'incremental'
```

Schedule to run every 5-10 minutes. This fetches only NEW articles.

### Step 3: Run Sentiment Analysis

Upload `databricks/02_sentiment_analysis.py` and run after ingestion.

## 🔍 Quick Debug

Run this in a notebook cell:

```python
# Check state table
spark.sql("SELECT * FROM your_catalog.financial_sentiment.pipeline_state ORDER BY updated_at DESC").show()

# Check what's in raw table
spark.sql("SELECT COUNT(*) FROM your_catalog.financial_sentiment.news_articles_raw").show()

# Check date range
spark.sql("""
    SELECT 
        MIN(publication_date) as oldest,
        MAX(publication_date) as newest,
        COUNT(*) as total
    FROM your_catalog.financial_sentiment.news_articles_raw
""").show()
```

## 🎯 Recommended Setup

### For Initial Data Collection:

**Job 1: Historical Backfill** (Run Once)
- Notebook: `01_data_ingestion.py`
- Config:
  ```
  EXECUTION_MODE=historical
  HISTORICAL_FROM_DATE=2025-01-01T00:00:00
  HISTORICAL_TO_DATE=2025-11-05T23:59:59
  MAX_SNAPSHOTS_PER_SOURCE=60
  ```
- Cluster: CPU only
- Expected time: 30-60 minutes
- Expected result: 10,000-20,000 articles

### For Ongoing Collection:

**Job 2: Incremental Ingestion** (Schedule every 5 min)
- Notebook: `01_data_ingestion.py`
- Config:
  ```
  EXECUTION_MODE=incremental
  ```
- Cluster: CPU only
- Expected: 10-50 new articles per run

**Job 3: Sentiment Analysis** (Schedule every 10 min)
- Notebook: `02_sentiment_analysis.py`
- Cluster: GPU (g4dn.xlarge)
- Analyzes articles from Job 2

## ⚠️ Common Mistakes

### ❌ Wrong: Running incremental mode first
```python
EXECUTION_MODE = 'incremental'
DEFAULT_START_TIMESTAMP = "2025-01-01T00:00:00"  # Too old!
```
Result: 0 articles (RSS doesn't have old articles)

### ✅ Correct: Historical first, then incremental
```python
# First run:
EXECUTION_MODE = 'historical'  # Get 10,000+ articles

# Then schedule:
EXECUTION_MODE = 'incremental'  # Get new articles only
```

## 📊 Expected Results

### Historical Mode:
```
📰 cryptoslate... ✓ 2,156 articles
📰 newsbtc... ✓ 2,843 articles
📰 cointelegraph... ✓ 1,892 articles
...
✅ Fetched 12,847 articles
```

### Incremental Mode (after historical):
```
📰 cryptoslate... ✓ 12 articles
📰 newsbtc... ✓ 8 articles
📰 cointelegraph... ✓ 15 articles
...
✅ Fetched 87 articles
```

## 🆘 Still Having Issues?

### Check 1: Are you uploading src/ folder?

You need to upload the entire project structure to Databricks:

```
Workspace/
└── YourProject/
    ├── databricks/
    │   ├── 01_data_ingestion.py
    │   └── 02_sentiment_analysis.py
    └── src/
        ├── crypto_news_scraper.py
        ├── crypto_news_analyzer.py
        └── ...
```

### Check 2: Dependencies installed?

Add this to Cell 1 of both notebooks:

```python
%pip install feedparser beautifulsoup4 python-dateutil requests pyyaml --quiet
dbutils.library.restartPython()
```

### Check 3: Network access?

Databricks needs internet access to:
- Fetch RSS feeds
- Access Wayback Machine (historical mode)
- Download FinBERT model (sentiment analysis)

## 💡 Pro Tips

1. **Start with historical mode** - Get bulk data first
2. **Use MAX_SNAPSHOTS=60** - Good balance of speed vs coverage
3. **Schedule incremental frequently** - Every 5 minutes catches most articles
4. **Monitor the state table** - See last fetch timestamp
5. **GPU for sentiment only** - Data ingestion doesn't need GPU

---

**Need help?** Check the logs for specific errors!

