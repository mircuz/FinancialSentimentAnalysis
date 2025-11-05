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
# MAGIC ## Configuration

# COMMAND ----------

import os
from datetime import datetime, timezone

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

# Incremental settings
DEFAULT_START_TIMESTAMP = "2025-01-01T00:00:00"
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
# MAGIC ## Load Scraper Classes

# COMMAND ----------

import requests
import feedparser
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional
import time
import hashlib
import json
from bs4 import BeautifulSoup
from dateutil import parser as date_parser
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, LongType
from delta.tables import DeltaTable

class WaybackMachineScraper:
    """Scrapes historical RSS feeds from Internet Archive."""
    
    def __init__(self, delay_between_requests: float = 2.0):
        self.delay = delay_between_requests
        self.session = requests.Session()
        self.session.headers.update({'User-Agent': 'Mozilla/5.0 (compatible; ResearchBot/1.0)'})
    
    def get_archived_snapshots(self, url: str, from_date: datetime, to_date: datetime, 
                               max_snapshots: int = 30) -> List[str]:
        api_url = "http://web.archive.org/cdx/search/cdx"
        params = {
            'url': url, 'from': from_date.strftime('%Y%m%d'),
            'to': to_date.strftime('%Y%m%d'), 'output': 'json',
            'fl': 'timestamp', 'filter': 'statuscode:200',
            'collapse': 'timestamp:8'
        }
        try:
            response = self.session.get(api_url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            if len(data) <= 1: return []
            timestamps = [row[0] for row in data[1:]][:max_snapshots]
            return [f"http://web.archive.org/web/{ts}/{url}" for ts in timestamps]
        except: return []
    
    def scrape_archived_rss(self, archived_url: str) -> List[Dict]:
        try:
            time.sleep(self.delay)
            response = self.session.get(archived_url, timeout=30)
            response.raise_for_status()
            feed = feedparser.parse(response.content)
            articles = []
            for entry in feed.entries:
                article = {
                    'title': entry.get('title', ''),
                    'url': entry.get('link', ''),
                    'publication_date': self._parse_date(entry),
                    'content': entry.get('summary', entry.get('description', '')),
                    'scrape_timestamp': datetime.now(timezone.utc)
                }
                if article['url']:
                    article['article_id'] = hashlib.md5(article['url'].encode()).hexdigest()
                    articles.append(article)
            return articles
        except: return []
    
    def _parse_date(self, entry):
        for field in ['published', 'updated', 'created']:
            if hasattr(entry, field):
                try: return date_parser.parse(getattr(entry, field))
                except: pass
        return None

class RSSNewsScraper:
    """Scrapes current RSS feeds."""
    
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({'User-Agent': 'Mozilla/5.0 (compatible; NewsAggregator/1.0)'})
        self.rss_feeds = {
            'cryptoslate': 'https://cryptoslate.com/feed/',
            'newsbtc': 'https://www.newsbtc.com/feed/',
            'cointelegraph': 'https://cointelegraph.com/rss',
            'decrypt': 'https://decrypt.co/feed',
            'bitcoinmagazine': 'https://bitcoinmagazine.com/.rss/full/',
            'bitcoinist': 'https://bitcoinist.com/feed/',
            'cnbc_crypto': 'https://www.cnbc.com/id/10000115/device/rss/rss.html',
            'marketwatch': 'http://feeds.marketwatch.com/marketwatch/marketpulse/',
            'yahoo_finance': 'https://finance.yahoo.com/news/rssindex',
            'fed_news': 'https://www.federalreserve.gov/feeds/press_all.xml',
            'sec_news': 'https://www.sec.gov/news/pressreleases.rss',
            'guardian_business': 'https://www.theguardian.com/business/rss',
        }
    
    def scrape_source(self, source_id: str, since_timestamp: Optional[datetime] = None) -> List[Dict]:
        if source_id not in self.rss_feeds: return []
        try:
            time.sleep(1)
            feed = feedparser.parse(self.rss_feeds[source_id])
            articles = []
            for entry in feed.entries:
                pub_date = self._parse_date(entry)
                if since_timestamp and pub_date and pub_date <= since_timestamp: continue
                article = {
                    'title': entry.get('title', ''),
                    'url': entry.get('link', ''),
                    'publication_date': pub_date,
                    'content': entry.get('summary', entry.get('description', '')),
                    'scrape_timestamp': datetime.now(timezone.utc),
                    'source': source_id
                }
                if article['url']:
                    article['article_id'] = hashlib.md5(article['url'].encode()).hexdigest()
                    articles.append(article)
            return articles
        except: return []
    
    def _parse_date(self, entry):
        for field in ['published', 'updated', 'created']:
            if hasattr(entry, field):
                try: return date_parser.parse(getattr(entry, field))
                except: pass
        return None

def categorize_source(source_name: str) -> str:
    s = source_name.lower()
    if any(x in s for x in ['cryptoslate', 'newsbtc', 'cointelegraph', 'decrypt', 'bitcoin', 'crypto']):
        return 'crypto_native'
    elif any(x in s for x in ['cnbc', 'marketwatch', 'yahoo']): return 'mainstream_financial'
    elif any(x in s for x in ['sec', 'fed']): return 'regulatory'
    elif any(x in s for x in ['guardian']): return 'business_analysis'
    return 'other'

print("✅ Classes loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Ingestion

# COMMAND ----------

from datetime import date

print(f"\n🚀 STARTING {EXECUTION_MODE.upper()} MODE")
run_start = datetime.now(timezone.utc)
all_articles = []

if EXECUTION_MODE == 'historical':
    print(f"📅 {HISTORICAL_FROM_DATE} to {HISTORICAL_TO_DATE}\n")
    scraper = WaybackMachineScraper()
    from_dt = datetime.fromisoformat(HISTORICAL_FROM_DATE)
    to_dt = datetime.fromisoformat(HISTORICAL_TO_DATE)
    
    rss_feeds = {
        'cryptoslate': 'https://cryptoslate.com/feed/',
        'newsbtc': 'https://www.newsbtc.com/feed/',
        'cointelegraph': 'https://cointelegraph.com/rss',
        'decrypt': 'https://decrypt.co/feed',
        'bitcoinmagazine': 'https://bitcoinmagazine.com/.rss/full/',
        'bitcoinist': 'https://bitcoinist.com/feed/',
        'cnbc_crypto': 'https://www.cnbc.com/id/10000115/device/rss/rss.html',
        'marketwatch': 'http://feeds.marketwatch.com/marketwatch/marketpulse/',
        'yahoo_finance': 'https://finance.yahoo.com/news/rssindex',
        'fed_news': 'https://www.federalreserve.gov/feeds/press_all.xml',
        'sec_news': 'https://www.sec.gov/news/pressreleases.rss',
        'guardian_business': 'https://www.theguardian.com/business/rss',
    }
    
    for source_id in SOURCES_TO_FETCH:
        if source_id not in rss_feeds: continue
        print(f"📰 {source_id}...", end=" ")
        snapshots = scraper.get_archived_snapshots(rss_feeds[source_id], from_dt, to_dt, MAX_SNAPSHOTS_PER_SOURCE)
        articles = []
        for snap in snapshots:
            for art in scraper.scrape_archived_rss(snap):
                art['source'] = source_id
                art['category'] = categorize_source(source_id)
                articles.append(art)
        seen = set()
        unique = [a for a in articles if a['article_id'] not in seen and not seen.add(a['article_id'])]
        all_articles.extend(unique)
        print(f"✓ {len(unique)} articles")
else:
    df_state = spark.sql(f"SELECT last_fetch_timestamp FROM {STATE_TABLE_FULL_NAME} ORDER BY updated_at DESC LIMIT 1")
    last_fetch = datetime.fromisoformat(df_state.first()['last_fetch_timestamp']) if df_state.count() > 0 else datetime.fromisoformat(DEFAULT_START_TIMESTAMP)
    print(f"📅 Since: {last_fetch.isoformat()}\n")
    
    scraper = RSSNewsScraper()
    for source_id in SOURCES_TO_FETCH:
        print(f"📰 {source_id}...", end=" ")
        articles = scraper.scrape_source(source_id, last_fetch)
        for a in articles:
            a['category'] = categorize_source(source_id)
        all_articles.extend(articles)
        print(f"✓ {len(articles)}")

print(f"\n✅ Fetched {len(all_articles)} articles")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save to Delta

# COMMAND ----------

if len(all_articles) > 0:
    rows = [Row(
        article_id=a['article_id'], title=a['title'], url=a['url'],
        source=a['source'], category=a['category'],
        publication_date=a['publication_date'], content=a['content'],
        scrape_timestamp=a['scrape_timestamp'],
        ingestion_date=date.today(), metadata=json.dumps({})
    ) for a in all_articles]
    
    df = spark.createDataFrame(rows)
    
    if spark.catalog.tableExists(RAW_TABLE_FULL_NAME):
        DeltaTable.forName(spark, RAW_TABLE_FULL_NAME).alias("existing").merge(
            df.alias("new"), "existing.article_id = new.article_id"
        ).whenNotMatchedInsertAll().execute()
        print(f"✅ Merged {df.count()} articles")
    else:
        df.write.format("delta").mode("append").saveAsTable(RAW_TABLE_FULL_NAME)
        print(f"✅ Saved {len(all_articles)} articles")
    
    if EXECUTION_MODE == 'incremental':
        schema = StructType([
            StructField('last_fetch_timestamp', StringType()),
            StructField('last_fetch_utc', StringType()),
            StructField('articles_fetched', LongType()),
            StructField('metadata', StringType()),
            StructField('updated_at', StringType())
        ])
        state_df = spark.createDataFrame([Row(
            last_fetch_timestamp=run_start.isoformat(),
            last_fetch_utc=run_start.isoformat(),
            articles_fetched=len(all_articles),
            metadata=json.dumps({'sources': len(SOURCES_TO_FETCH)}),
            updated_at=datetime.now(timezone.utc).isoformat()
        )], schema=schema)
        state_df.write.format("delta").mode("append").saveAsTable(STATE_TABLE_FULL_NAME)
        print("✅ State updated")
    
    df.groupBy("category").count().orderBy("count", ascending=False).show()
else:
    print("⚠️ No articles to save")

elapsed = (datetime.now(timezone.utc) - run_start).total_seconds()
print(f"\n⏱️  Time: {elapsed:.1f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

spark.sql(f"""
    SELECT article_id, title, source, category, publication_date
    FROM {RAW_TABLE_FULL_NAME}
    ORDER BY publication_date DESC
    LIMIT 10
""").show(truncate=False)

