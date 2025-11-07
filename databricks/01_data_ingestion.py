# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 📥 Data Ingestion Pipeline
# MAGIC 
# MAGIC **Purpose**: Fetch and store raw news articles
# MAGIC 
# MAGIC **Modes**:
# MAGIC - **Historical**: One-time backfill from past (Wayback Machine)
# MAGIC - **Incremental**: Fetch new articles since last run (scheduled)
# MAGIC 
# MAGIC **Output**: `{catalog}.{schema}.news_articles_raw`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

%pip install feedparser beautifulsoup4 python-dateutil requests pyyaml tqdm --quiet
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import os
from datetime import datetime, timezone, timedelta

# Unity Catalog
CATALOG_NAME = os.getenv('CATALOG_NAME', 'mircom_test')
SCHEMA_NAME = os.getenv('SCHEMA_NAME', 'financial_sentiment')
RAW_TABLE_NAME = 'news_articles_raw'
STATE_TABLE_NAME = 'pipeline_state'

RAW_TABLE_FULL_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.{RAW_TABLE_NAME}"
STATE_TABLE_FULL_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.{STATE_TABLE_NAME}"

# Execution mode: 'historical' or 'incremental'
EXECUTION_MODE = os.getenv('EXECUTION_MODE', 'incremental')

# Historical settings
HISTORICAL_FROM_DATE = "2025-01-01T00:00:00"
HISTORICAL_TO_DATE = "2025-11-05T23:59:59"
MAX_SNAPSHOTS_PER_SOURCE = 30

# Incremental settings (auto-calculated for first run)
MAX_ARTICLES_PER_SOURCE = None

# Sources
SOURCES_TO_FETCH = [
    'cryptoslate', 'newsbtc', 'cointelegraph', 'decrypt',
    'bitcoinmagazine', 'bitcoinist', 'cnbc_crypto', 'marketwatch',
    'yahoo_finance', 'fed_news', 'sec_news', 'guardian_business'
]

print("⚙️  Configuration loaded")
print(f"📁 Output: {RAW_TABLE_FULL_NAME}")
print(f"🔧 Mode: {EXECUTION_MODE}")
print(f"📰 Sources: {len(SOURCES_TO_FETCH)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Tables

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {RAW_TABLE_FULL_NAME} (
    article_id STRING,
    title STRING,
    url STRING,
    source STRING,
    category STRING,
    publication_date TIMESTAMP,
    content STRING,
    scrape_timestamp TIMESTAMP,
    ingestion_date DATE,
    metadata STRING
) USING DELTA
PARTITIONED BY (ingestion_date)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {STATE_TABLE_FULL_NAME} (
    last_fetch_timestamp STRING,
    last_fetch_utc STRING,
    articles_fetched BIGINT,
    metadata STRING,
    updated_at STRING
) USING DELTA
""")

print(f"✅ Tables ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup Python Path and Import src/ Modules

# COMMAND ----------

import sys
from pathlib import Path

# Add project root to Python path
notebook_path = Path.cwd()
project_root = notebook_path.parent
src_path = project_root / "src"

sys.path.insert(0, str(project_root))
sys.path.insert(0, str(src_path))

print(f"📂 Project root: {project_root}")
print(f"📂 Src path: {src_path}")

# Import from src/
from src.crypto_news_scraper import CryptoNewsScraper
from src.web_scraper_historical import scrape_historical_news_free

print("✅ Imported src/ modules successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Functions

# COMMAND ----------

import json
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, DateType
from delta.tables import DeltaTable
from datetime import date

# Define schema for articles DataFrame
ARTICLES_SCHEMA = StructType([
    StructField("article_id", StringType(), True),
    StructField("title", StringType(), True),
    StructField("url", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("publication_date", TimestampType(), True),
    StructField("content", StringType(), True),
    StructField("scrape_timestamp", TimestampType(), True),
    StructField("ingestion_date", DateType(), True),
    StructField("metadata", StringType(), True)
])

def categorize_source(source_name: str) -> str:
    """Categorize source by name."""
    s = source_name.lower()
    if any(x in s for x in ['cryptoslate', 'newsbtc', 'cointelegraph', 'decrypt', 'bitcoin', 'crypto']):
        return 'crypto_native'
    elif any(x in s for x in ['cnbc', 'marketwatch', 'yahoo']): return 'mainstream_financial'
    elif any(x in s for x in ['sec', 'fed']): return 'regulatory'
    elif any(x in s for x in ['guardian']): return 'business_analysis'
    return 'other'

def convert_to_timestamp(value):
    """Convert various timestamp formats to datetime object."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            # Try parsing ISO format string
            return datetime.fromisoformat(value.replace('Z', '+00:00'))
        except:
            return None
    return None

def get_last_fetch_timestamp():
    """Get last fetch timestamp from state table."""
    try:
        df_state = spark.sql(f"SELECT last_fetch_timestamp FROM {STATE_TABLE_FULL_NAME} ORDER BY updated_at DESC LIMIT 1")
        if df_state.count() > 0:
            return datetime.fromisoformat(df_state.first()['last_fetch_timestamp'])
        else:
            # First run - use last 48 hours
            return datetime.now(timezone.utc) - timedelta(hours=48)
    except:
        return datetime.now(timezone.utc) - timedelta(hours=48)

def update_state(timestamp: datetime, articles_fetched: int, metadata: dict = None):
    """Update pipeline state."""
    try:
        schema = StructType([
            StructField('last_fetch_timestamp', StringType()),
            StructField('last_fetch_utc', StringType()),
            StructField('articles_fetched', LongType()),
            StructField('metadata', StringType()),
            StructField('updated_at', StringType())
        ])
        
        state_row = Row(
            last_fetch_timestamp=timestamp.isoformat(),
            last_fetch_utc=timestamp.astimezone(timezone.utc).isoformat(),
            articles_fetched=articles_fetched,
            metadata=json.dumps(metadata or {}),
            updated_at=datetime.now(timezone.utc).isoformat()
        )
        
        df = spark.createDataFrame([state_row], schema=schema)
        df.write.format("delta").mode("append").saveAsTable(STATE_TABLE_FULL_NAME)
        print(f"✅ State updated: {articles_fetched} articles")
    except Exception as e:
        print(f"⚠️ Error updating state: {e}")

print("✅ Helper functions loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Ingestion

# COMMAND ----------

print(f"\n{'='*60}")
print(f"🚀 STARTING {EXECUTION_MODE.upper()} MODE")
print(f"{'='*60}")

run_start = datetime.now(timezone.utc)
all_articles = []

if EXECUTION_MODE == 'historical':
    # ========================================================================
    # HISTORICAL MODE: Use Wayback Machine
    # ========================================================================
    print(f"\n📅 Historical fetch: {HISTORICAL_FROM_DATE} to {HISTORICAL_TO_DATE}")
    print(f"📰 Sources: {len(SOURCES_TO_FETCH)}")
    print(f"🔢 Max snapshots per source: {MAX_SNAPSHOTS_PER_SOURCE}\n")
    
    # Use src/ function
    all_articles = scrape_historical_news_free(
        from_date=HISTORICAL_FROM_DATE,
        to_date=HISTORICAL_TO_DATE,
        sources=SOURCES_TO_FETCH,
        max_snapshots_per_source=MAX_SNAPSHOTS_PER_SOURCE,
        delay_between_requests=2.0
    )
    
    # Add categories
    for article in all_articles:
        if 'category' not in article:
            article['category'] = categorize_source(article.get('source', ''))
    
    print(f"\n✅ Fetched {len(all_articles)} articles from Wayback Machine")

else:
    # ========================================================================
    # INCREMENTAL MODE: Use current RSS feeds
    # ========================================================================
    last_fetch = get_last_fetch_timestamp()
    
    print(f"\n📅 Since: {last_fetch.isoformat()}")
    print(f"📅 Now: {datetime.now(timezone.utc).isoformat()}")
    time_window = (datetime.now(timezone.utc) - last_fetch).total_seconds() / 3600
    print(f"📅 Time window: {time_window:.1f} hours\n")
    
    if time_window > 48:
        print(f"⚠️ Time window > 48h - RSS feeds may not have all articles")
        print(f"💡 Consider running historical mode first for bulk data\n")
    
    # Use src/ scraper
    scraper = CryptoNewsScraper()
    
    for source_id in SOURCES_TO_FETCH:
        print(f"📰 {source_id}...", end=" ", flush=True)
        try:
            articles = scraper.scrape_rss_source(
                source_id, 
                since_timestamp=last_fetch,
                max_articles=MAX_ARTICLES_PER_SOURCE
            )
            
            # Add categories
            for article in articles:
                article['category'] = categorize_source(source_id)
            
            all_articles.extend(articles)
            print(f"✓ {len(articles)} articles")
        except Exception as e:
            print(f"❌ Error: {str(e)[:50]}")
    
    print(f"\n✅ Fetched {len(all_articles)} total articles")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save to Delta Table

# COMMAND ----------

print(f"\n{'='*60}")
print(f"💾 SAVING TO DELTA TABLE")
print(f"{'='*60}\n")

if len(all_articles) > 0:
    # Prepare rows
    ingestion_date = date.today()
    rows = []
    
    for article in all_articles:
        try:
            # Convert timestamps properly
            pub_date = convert_to_timestamp(article.get('publication_date'))
            scrape_ts = convert_to_timestamp(article.get('scrape_timestamp'))
            if scrape_ts is None:
                scrape_ts = datetime.now(timezone.utc)
            
            rows.append(Row(
                article_id=article.get('article_id'),
                title=article.get('title', ''),
                url=article.get('url', ''),
                source=article.get('source', ''),
                category=article.get('category', 'other'),
                publication_date=pub_date,
                content=article.get('content', ''),
                scrape_timestamp=scrape_ts,
                ingestion_date=ingestion_date,
                metadata=json.dumps(article.get('metadata', {}))
            ))
        except Exception as e:
            print(f"⚠️ Error preparing article: {e}")
    
    if len(rows) > 0:
        # Create DataFrame with explicit schema
        df = spark.createDataFrame(rows, schema=ARTICLES_SCHEMA)
        
        # Deduplicate and save
        if spark.catalog.tableExists(RAW_TABLE_FULL_NAME):
            delta_table = DeltaTable.forName(spark, RAW_TABLE_FULL_NAME)
            
            # Merge to avoid duplicates
            delta_table.alias("existing").merge(
                df.alias("new"),
                "existing.article_id = new.article_id"
            ).whenNotMatchedInsertAll().execute()
            
            print(f"✅ Merged {len(rows)} articles (duplicates skipped)")
        else:
            df.write.format("delta").mode("append").saveAsTable(RAW_TABLE_FULL_NAME)
            print(f"✅ Saved {len(rows)} articles")
        
        # Update state if incremental
        if EXECUTION_MODE == 'incremental':
            update_state(
                timestamp=run_start,
                articles_fetched=len(rows),
                metadata={'sources_count': len(SOURCES_TO_FETCH)}
            )
        
        # Show distribution
        print("\n📊 Articles by category:")
        df.groupBy("category").count().orderBy("count", ascending=False).show()
        
        print("\n📊 Articles by source:")
        df.groupBy("source").count().orderBy("count", ascending=False).show()
    else:
        print("❌ No valid articles to save")
else:
    print("⚠️ No articles fetched")
    if EXECUTION_MODE == 'incremental':
        print("\n💡 Troubleshooting:")
        print("   1. RSS feeds only have articles from last 24-48 hours")
        print("   2. Try running in 'historical' mode first to get bulk data")
        print("   3. Check if sources are accessible")

elapsed = (datetime.now(timezone.utc) - run_start).total_seconds()
print(f"\n⏱️ Total time: {elapsed:.1f}s")
print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Results

# COMMAND ----------

# Total count
total_count = spark.sql(f"SELECT COUNT(*) as count FROM {RAW_TABLE_FULL_NAME}").first()['count']
print(f"📊 Total articles in table: {total_count:,}\n")

if total_count > 0:
    # Show recent articles
    print("📊 Recent articles:\n")
    spark.sql(f"""
        SELECT 
            LEFT(title, 60) as title,
            source,
            DATE(publication_date) as pub_date,
            ingestion_date
        FROM {RAW_TABLE_FULL_NAME}
        ORDER BY ingestion_date DESC, publication_date DESC
        LIMIT 10
    """).show(truncate=False)
    
    # Date range
    print("\n📅 Date Range:\n")
    spark.sql(f"""
        SELECT 
            MIN(publication_date) as oldest_article,
            MAX(publication_date) as newest_article,
            COUNT(*) as total_articles,
            COUNT(DISTINCT source) as unique_sources
        FROM {RAW_TABLE_FULL_NAME}
    """).show(truncate=False)
else:
    print("⚠️  No articles in table")
    print("\n💡 Next steps:")
    print("   1. Set EXECUTION_MODE = 'historical'")
    print("   2. Rerun this notebook")
    print("   3. Wait 30-60 minutes for Wayback Machine scraping")
    print("   4. Then switch to EXECUTION_MODE = 'incremental' for ongoing updates")
