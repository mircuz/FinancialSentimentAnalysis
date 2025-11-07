# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 🤖 Sentiment Analysis Pipeline
# MAGIC 
# MAGIC **Purpose**: Analyze sentiment of raw articles using FinBERT
# MAGIC 
# MAGIC **Input**: `{catalog}.{schema}.news_articles_raw`  
# MAGIC **Output**: `{catalog}.{schema}.news_articles_analyzed`
# MAGIC 
# MAGIC **Model**: FinBERT (86%+ accuracy on financial text)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

%pip install transformers torch sentencepiece --quiet
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import os

# Unity Catalog
CATALOG_NAME = os.getenv('CATALOG_NAME', 'mircom_test')
SCHEMA_NAME = os.getenv('SCHEMA_NAME', 'financial_sentiment')

RAW_TABLE_NAME = 'news_articles_raw'
ANALYZED_TABLE_NAME = 'news_articles_analyzed'

RAW_TABLE_FULL_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.{RAW_TABLE_NAME}"
ANALYZED_TABLE_FULL_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.{ANALYZED_TABLE_NAME}"

# Processing settings
BATCH_SIZE = 50
REPROCESS_EXISTING = False

print("⚙️  Configuration loaded")
print(f"📥 Input: {RAW_TABLE_FULL_NAME}")
print(f"📤 Output: {ANALYZED_TABLE_FULL_NAME}")
print(f"🔢 Batch size: {BATCH_SIZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Output Table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ANALYZED_TABLE_FULL_NAME} (
    article_id STRING,
    title STRING,
    url STRING,
    source STRING,
    category STRING,
    publication_date TIMESTAMP,
    content STRING,
    scrape_timestamp TIMESTAMP,
    ingestion_date DATE,
    
    -- Sentiment fields
    sentiment STRING COMMENT 'positive, negative, or neutral',
    sentiment_score FLOAT COMMENT 'Confidence score (0-1)',
    sentiment_positive FLOAT COMMENT 'Positive score',
    sentiment_negative FLOAT COMMENT 'Negative score',
    sentiment_neutral FLOAT COMMENT 'Neutral score',
    analyzed_at TIMESTAMP COMMENT 'When sentiment analysis was performed',
    
    metadata STRING
) USING DELTA
PARTITIONED BY (ingestion_date)
""")

print(f"✅ Output table ready")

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
from src.crypto_news_analyzer import CryptoNewsAnalyzer

print("✅ Imported src/ modules successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load FinBERT Model

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, DateType

# Define schema for analyzed articles
ANALYZED_SCHEMA = StructType([
    StructField("article_id", StringType(), True),
    StructField("title", StringType(), True),
    StructField("url", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("publication_date", TimestampType(), True),
    StructField("content", StringType(), True),
    StructField("scrape_timestamp", TimestampType(), True),
    StructField("ingestion_date", DateType(), True),
    StructField("sentiment", StringType(), True),
    StructField("sentiment_score", FloatType(), True),
    StructField("sentiment_positive", FloatType(), True),
    StructField("sentiment_negative", FloatType(), True),
    StructField("sentiment_neutral", FloatType(), True),
    StructField("analyzed_at", TimestampType(), True),
    StructField("metadata", StringType(), True)
])

print("🤖 Loading FinBERT model from src/...")

analyzer = CryptoNewsAnalyzer()

print(f"✅ FinBERT loaded successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get Articles to Analyze

# COMMAND ----------

if REPROCESS_EXISTING:
    articles_df = spark.sql(f"SELECT * FROM {RAW_TABLE_FULL_NAME}")
    print(f"📊 Reprocessing {articles_df.count()} articles")
else:
    if spark.catalog.tableExists(ANALYZED_TABLE_FULL_NAME):
        articles_df = spark.sql(f"""
            SELECT raw.* 
            FROM {RAW_TABLE_FULL_NAME} raw
            LEFT JOIN {ANALYZED_TABLE_FULL_NAME} analyzed
                ON raw.article_id = analyzed.article_id
            WHERE analyzed.article_id IS NULL
        """)
        count = articles_df.count()
        print(f"📊 Found {count} new articles to analyze")
    else:
        articles_df = spark.sql(f"SELECT * FROM {RAW_TABLE_FULL_NAME}")
        print(f"📊 Analyzing {articles_df.count()} articles (first run)")

if articles_df.count() == 0:
    print("✅ No articles to analyze")
    dbutils.notebook.exit("No articles to analyze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analyze Sentiment

# COMMAND ----------

from pyspark.sql import Row
from delta.tables import DeltaTable
import json

print(f"\n🤖 Starting sentiment analysis...")
print(f"{'='*60}\n")

analyzed_rows = []
total = articles_df.count()
processed = 0
errors = 0

# Collect articles
articles = articles_df.collect()

print(f"Processing {len(articles)} articles...\n")

for i, article in enumerate(articles, 1):
    try:
        # Analyze sentiment using src/ module
        text = article.content or article.title or ""
        
        if len(text.strip()) < 10:
            print(f"   ⚠️ Skipping article {i}/{total}: text too short")
            continue
        
        result = analyzer.analyze(text)
        
        # Extract sentiment from the comprehensive analysis result
        sentiment_data = result.get('sentiment', {})
        
        # Create analyzed row
        analyzed_row = Row(
            article_id=article.article_id,
            title=article.title,
            url=article.url,
            source=article.source,
            category=article.category,
            publication_date=article.publication_date,
            content=article.content,
            scrape_timestamp=article.scrape_timestamp,
            ingestion_date=article.ingestion_date,
            sentiment=sentiment_data.get('label', 'neutral'),
            sentiment_score=float(sentiment_data.get('score', 0.33)),
            sentiment_positive=float(sentiment_data.get('score', 0.33)) if sentiment_data.get('label') == 'positive' else 0.33,
            sentiment_negative=float(sentiment_data.get('score', 0.33)) if sentiment_data.get('label') == 'negative' else 0.33,
            sentiment_neutral=float(sentiment_data.get('score', 0.34)) if sentiment_data.get('label') == 'neutral' else 0.34,
            analyzed_at=datetime.now(timezone.utc),
            metadata=article.metadata
        )
        
        analyzed_rows.append(analyzed_row)
        processed += 1
        
        if processed % 10 == 0:
            print(f"   Analyzed {processed}/{total} ({processed/total*100:.1f}%)")
    
    except Exception as e:
        errors += 1
        print(f"   ⚠️ Error processing article {i}: {str(e)[:100]}")
        continue

print(f"\n✅ Analyzed {processed} articles")
if errors > 0:
    print(f"⚠️ Errors: {errors}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Results

# COMMAND ----------

if len(analyzed_rows) > 0:
    print(f"\n💾 Saving {len(analyzed_rows)} analyzed articles...")
    
    # Create DataFrame with explicit schema
    analyzed_df = spark.createDataFrame(analyzed_rows, schema=ANALYZED_SCHEMA)
    
    # Save with deduplication
    if spark.catalog.tableExists(ANALYZED_TABLE_FULL_NAME):
        delta_table = DeltaTable.forName(spark, ANALYZED_TABLE_FULL_NAME)
        delta_table.alias("existing").merge(
            analyzed_df.alias("new"),
            "existing.article_id = new.article_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        
        print(f"✅ Merged {len(analyzed_rows)} analyzed articles")
    else:
        analyzed_df.write.format("delta").mode("append").saveAsTable(ANALYZED_TABLE_FULL_NAME)
        print(f"✅ Saved {len(analyzed_rows)} analyzed articles")
    
    # Show sentiment distribution
    print("\n📊 Sentiment Distribution:")
    analyzed_df.groupBy("sentiment").count().orderBy("count", ascending=False).show()
    
    print("\n📊 Sentiment by Category:")
    analyzed_df.groupBy("category", "sentiment").count().orderBy("category", "sentiment").show()
else:
    print("⚠️ No articles to save")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Display Results

# COMMAND ----------

# Show recent analyzed articles
total_analyzed = spark.sql(f"SELECT COUNT(*) as count FROM {ANALYZED_TABLE_FULL_NAME}").first()['count']
print(f"📊 Total analyzed articles: {total_analyzed:,}\n")

if total_analyzed > 0:
    print("📊 Recent analyzed articles:\n")
    spark.sql(f"""
        SELECT 
            LEFT(title, 50) as title,
            source,
            sentiment,
            ROUND(sentiment_score, 3) as confidence,
            DATE(publication_date) as pub_date
        FROM {ANALYZED_TABLE_FULL_NAME}
        ORDER BY analyzed_at DESC
        LIMIT 20
    """).show(truncate=False)
    
    # Summary statistics
    print("\n📈 Summary Statistics:\n")
    spark.sql(f"""
        SELECT 
            COUNT(*) as total_articles,
            COUNT(DISTINCT source) as unique_sources,
            ROUND(AVG(sentiment_score), 3) as avg_confidence,
            MIN(publication_date) as oldest_article,
            MAX(publication_date) as newest_article
        FROM {ANALYZED_TABLE_FULL_NAME}
    """).show(truncate=False)
    
    print("\n📊 Sentiment by Source (Top 10):\n")
    spark.sql(f"""
        SELECT 
            source,
            sentiment,
            COUNT(*) as count,
            ROUND(AVG(sentiment_score), 3) as avg_conf
        FROM {ANALYZED_TABLE_FULL_NAME}
        GROUP BY source, sentiment
        ORDER BY source, count DESC
        LIMIT 30
    """).show(truncate=False)
else:
    print("⚠️ No analyzed articles yet")
    print("\n💡 Next steps:")
    print("   1. Run 01_data_ingestion.py first")
    print("   2. Wait for articles to be ingested")
    print("   3. Then run this notebook")
