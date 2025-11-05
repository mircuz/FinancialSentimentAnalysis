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
BATCH_SIZE = 50  # Process articles in batches
REPROCESS_EXISTING = False  # Set to True to reanalyze all articles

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
# MAGIC ## Load FinBERT Model

# COMMAND ----------

from transformers import AutoTokenizer, AutoModelForSequenceClassification
import torch
from datetime import datetime, timezone

print("🤖 Loading FinBERT model...")

class FinBERTAnalyzer:
    """FinBERT sentiment analyzer for financial text."""
    
    def __init__(self):
        model_name = "ProsusAI/finbert"
        self.tokenizer = AutoTokenizer.from_pretrained(model_name)
        self.model = AutoModelForSequenceClassification.from_pretrained(model_name)
        
        # Move to GPU if available
        self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        self.model.to(self.device)
        self.model.eval()
        
        self.labels = ['positive', 'negative', 'neutral']
    
    def analyze(self, text: str) -> dict:
        """Analyze sentiment of text."""
        if not text or len(text.strip()) < 10:
            return {
                'sentiment': 'neutral',
                'sentiment_score': 0.33,
                'sentiment_positive': 0.33,
                'sentiment_negative': 0.33,
                'sentiment_neutral': 0.34
            }
        
        try:
            # Truncate long texts
            text = text[:512]
            
            # Tokenize
            inputs = self.tokenizer(
                text,
                return_tensors="pt",
                truncation=True,
                max_length=512,
                padding=True
            ).to(self.device)
            
            # Get predictions
            with torch.no_grad():
                outputs = self.model(**inputs)
                probs = torch.nn.functional.softmax(outputs.logits, dim=-1)
                probs = probs.cpu().numpy()[0]
            
            # Get label and scores
            predicted_class = probs.argmax()
            sentiment = self.labels[predicted_class]
            score = float(probs[predicted_class])
            
            return {
                'sentiment': sentiment,
                'sentiment_score': score,
                'sentiment_positive': float(probs[0]),
                'sentiment_negative': float(probs[1]),
                'sentiment_neutral': float(probs[2])
            }
        
        except Exception as e:
            print(f"   ⚠️ Error analyzing text: {e}")
            return {
                'sentiment': 'neutral',
                'sentiment_score': 0.33,
                'sentiment_positive': 0.33,
                'sentiment_negative': 0.33,
                'sentiment_neutral': 0.34
            }

analyzer = FinBERTAnalyzer()
print(f"✅ FinBERT loaded on {analyzer.device}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get Articles to Analyze

# COMMAND ----------

if REPROCESS_EXISTING:
    # Analyze all articles
    articles_df = spark.sql(f"""
        SELECT * FROM {RAW_TABLE_FULL_NAME}
    """)
    print(f"📊 Reprocessing {articles_df.count()} articles")
else:
    # Only analyze new articles (not yet in analyzed table)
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
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, DateType
from delta.tables import DeltaTable
import json

print(f"\n🤖 Starting sentiment analysis...")
analyzed_rows = []
total = articles_df.count()
processed = 0

# Collect articles to local memory (in batches if large)
articles = articles_df.collect()

print(f"Processing {len(articles)} articles...\n")

for i, article in enumerate(articles, 1):
    try:
        # Analyze sentiment
        text = article.content or article.title or ""
        result = analyzer.analyze(text)
        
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
            sentiment=result['sentiment'],
            sentiment_score=result['sentiment_score'],
            sentiment_positive=result['sentiment_positive'],
            sentiment_negative=result['sentiment_negative'],
            sentiment_neutral=result['sentiment_neutral'],
            analyzed_at=datetime.now(timezone.utc),
            metadata=article.metadata
        )
        
        analyzed_rows.append(analyzed_row)
        processed += 1
        
        # Progress update
        if processed % 10 == 0:
            print(f"   Analyzed {processed}/{total} ({processed/total*100:.1f}%)")
    
    except Exception as e:
        print(f"   ⚠️ Error processing article {article.article_id}: {e}")
        continue

print(f"\n✅ Analyzed {processed} articles")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Results

# COMMAND ----------

if len(analyzed_rows) > 0:
    # Create DataFrame
    analyzed_df = spark.createDataFrame(analyzed_rows)
    
    # Save with deduplication
    if spark.catalog.tableExists(ANALYZED_TABLE_FULL_NAME):
        # Merge to avoid duplicates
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
print("📊 Recent analyzed articles:\n")
spark.sql(f"""
    SELECT 
        title,
        source,
        sentiment,
        ROUND(sentiment_score, 3) as confidence,
        publication_date
    FROM {ANALYZED_TABLE_FULL_NAME}
    ORDER BY analyzed_at DESC
    LIMIT 20
""").show(truncate=False)

# Summary statistics
print("\n📈 Summary Statistics:\n")
spark.sql(f"""
    SELECT 
        COUNT(*) as total_articles,
        COUNT(DISTINCT source) as sources,
        AVG(sentiment_score) as avg_confidence,
        MIN(publication_date) as oldest_article,
        MAX(publication_date) as newest_article
    FROM {ANALYZED_TABLE_FULL_NAME}
""").show(truncate=False)

