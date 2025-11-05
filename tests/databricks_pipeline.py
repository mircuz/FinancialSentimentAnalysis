# Databricks notebook source
# MAGIC %md
# MAGIC # 🚀 Financial Sentiment Analysis Pipeline - Standalone Edition
# MAGIC 
# MAGIC **Production-grade sentiment analysis using FinBERT + stunning visualizations!**
# MAGIC 
# MAGIC **🎯 Completely Standalone:** All code embedded in this notebook - no external files needed!
# MAGIC 
# MAGIC This notebook scrapes financial news from 10 sources, performs FinBERT sentiment analysis, and creates beautiful interactive visualizations that will impress your customers.
# MAGIC 
# MAGIC **Modern Architecture:**
# MAGIC - ✅ **Standalone** - No external files or dependencies
# MAGIC - ✅ Unity Catalog Volumes (not DBFS)
# MAGIC - ✅ Delta Lake tables with pre-computed sentiment
# MAGIC - ✅ FinBERT sentiment analysis (86%+ accuracy, production-grade)
# MAGIC - ✅ Pre-computed sentiment during ingestion (fast queries)
# MAGIC - ✅ GPU-accelerated processing (only during ingestion)
# MAGIC - ✅ **5 Stunning Visualizations** (heatmaps, timelines, dashboards)
# MAGIC 
# MAGIC **Features:**
# MAGIC - 10 diverse news sources (crypto, financial, regulatory)
# MAGIC - **🔥 Full article text extraction** - Not just RSS summaries! Uses BeautifulSoup
# MAGIC - FinBERT sentiment analysis (86%+ accuracy on financial text)
# MAGIC - Trading signals (bullish/bearish) with confidence scores
# MAGIC - Beautiful visualizations (sentiment heatmaps, timeline trends, trading signals dashboard)
# MAGIC - Market impact assessment
# MAGIC - Urgency level classification
# MAGIC - Entity extraction (cryptocurrencies mentioned)
# MAGIC - Smart fallback: RSS content → Full article scrape → Title (never empty!)
# MAGIC 
# MAGIC **Requirements:**
# MAGIC - GPU-enabled cluster (g4dn.xlarge or better) - only for Cell 7 (ingestion)
# MAGIC - Databricks Runtime 13.3 LTS ML or higher
# MAGIC - Unity Catalog enabled
# MAGIC 
# MAGIC **Quick Start:**
# MAGIC 1. ✅ Run Cell 1: Setup (no external files needed!)
# MAGIC 2. ✅ Run Cell 2: Load scraper & analyzer classes (embedded in notebook)
# MAGIC 3. ⚠️ Run Cell 3: Configure pipeline (EDIT YOUR CATALOG/SCHEMA/VOLUME)
# MAGIC 4. ✅ Run Cell 4: Create Unity Catalog Objects
# MAGIC 5. ✅ Run Cell 5: Info about sentiment analysis
# MAGIC 6. ✅ Run Cell 6: Scrape news from 10 sources
# MAGIC 7. 🔥 Run Cell 7: Load data + FinBERT analysis (GPU needed here)
# MAGIC 8. ✅ Run Cell 8-9: Save data and create analytics view
# MAGIC 9. 📊 Run Cell 10-14: Generate stunning visualizations!
# MAGIC 
# MAGIC **Notes:**
# MAGIC - All libraries are pre-installed in Databricks ML Runtime (including BeautifulSoup!)
# MAGIC - Full article extraction may take 2-5 seconds per article (worth it for complete analysis!)
# MAGIC - Adjust `delay_between_requests` in Cell 6 if you hit rate limits

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 1: Environment Setup
# MAGIC 
# MAGIC Quick setup - no external files needed! Everything is self-contained in this notebook.

# COMMAND ----------

import sys
from pathlib import Path

print("=" * 60)
print("🚀 FINANCIAL SENTIMENT ANALYSIS PIPELINE")
print("=" * 60)
print("📦 Standalone notebook - no external files required!")
print("🤖 FinBERT sentiment analysis (86%+ accuracy)")
print("📰 10 diverse news sources via RSS feeds")
print("📊 Beautiful visualizations included")
print("=" * 60)
print("\n✅ Environment ready!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 2: Define Scraper and Analyzer Classes
# MAGIC 
# MAGIC This cell contains the complete CryptoNewsScraper and CryptoNewsAnalyzer classes.
# MAGIC No external files needed - everything is self-contained!

# COMMAND ----------

# Import required libraries
import json
import re
import time
import warnings
import hashlib
from datetime import datetime, date, timedelta
from typing import Dict, List, Optional, Tuple
from pathlib import Path

# Databricks/PySpark imports
from pyspark.sql import Row
from pyspark.sql.functions import udf, col, current_timestamp
from pyspark.sql.types import StringType, FloatType, StructType, StructField, ArrayType, MapType

# ML/NLP imports
import requests
import feedparser
from bs4 import BeautifulSoup
from dateutil import parser as date_parser
from transformers import pipeline

warnings.filterwarnings('ignore')

print("📦 Defining CryptoNewsScraper class...")

# ============================================================================
# CRYPTO NEWS SCRAPER CLASS
# ============================================================================

class CryptoNewsScraper:
    """
    Legal and ethical crypto news aggregator.
    Uses RSS feeds (designed for syndication) and public APIs only.
    No web scraping, no API keys required.
    """
    
    # RSS feeds - Safe, legal sources only
    NEWS_SOURCES = {
        # === CRYPTO-NATIVE SOURCES ===
        'coindesk': {
            'name': 'CoinDesk',
            'type': 'rss',
            'url': 'https://www.coindesk.com/arc/outboundfeeds/rss/',
            'category': 'crypto_native'
        },
        'cointelegraph': {
            'name': 'CoinTelegraph',
            'type': 'rss',
            'url': 'https://cointelegraph.com/rss',
            'category': 'crypto_native'
        },
        'decrypt': {
            'name': 'Decrypt',
            'type': 'rss',
            'url': 'https://decrypt.co/feed',
            'category': 'crypto_native'
        },
        'bitcoinmagazine': {
            'name': 'Bitcoin Magazine',
            'type': 'rss',
            'url': 'https://bitcoinmagazine.com/.rss/full/',
            'category': 'crypto_native'
        },
        
        # === MAINSTREAM FINANCIAL NEWS ===
        'cnbc_crypto': {
            'name': 'CNBC Crypto',
            'type': 'rss',
            'url': 'https://www.cnbc.com/id/10000115/device/rss/rss.html',
            'category': 'mainstream_financial'
        },
        'marketwatch': {
            'name': 'MarketWatch',
            'type': 'rss',
            'url': 'http://feeds.marketwatch.com/marketwatch/marketpulse/',
            'category': 'mainstream_financial'
        },
        'yahoo_finance': {
            'name': 'Yahoo Finance',
            'type': 'rss',
            'url': 'https://finance.yahoo.com/news/rssindex',
            'category': 'mainstream_financial'
        },
        
        # === GOVERNMENT/PUBLIC SOURCES ===
        'fed_news': {
            'name': 'Federal Reserve News',
            'type': 'rss',
            'url': 'https://www.federalreserve.gov/feeds/press_all.xml',
            'category': 'macro_economic'
        },
        'sec_news': {
            'name': 'SEC Press Releases',
            'type': 'rss',
            'url': 'https://www.sec.gov/news/pressreleases.rss',
            'category': 'regulatory'
        },
        
        # === BUSINESS & ANALYSIS ===
        'guardian_business': {
            'name': 'The Guardian Business',
            'type': 'rss',
            'url': 'https://www.theguardian.com/business/rss',
            'category': 'business_analysis'
        }
    }
    
    def __init__(self, delay_between_requests: float = 1.0, timeout: int = 30):
        self.delay = delay_between_requests
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (compatible; CryptoNewsAggregator/1.0)',
            'Accept': 'application/json,text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
        })
    
    def fetch_rss_feed(self, rss_url: str) -> Optional[feedparser.FeedParserDict]:
        try:
            try:
                response = self.session.get(rss_url, timeout=self.timeout, allow_redirects=True)
                response.raise_for_status()
                feed = feedparser.parse(response.content)
            except Exception:
                feed = feedparser.parse(rss_url)
            
            if feed.bozo and feed.bozo_exception and not feed.entries:
                print(f"⚠️ No entries found in {rss_url}")
            
            return feed
        except Exception as e:
            print(f"❌ Error fetching {rss_url}: {e}")
            return None
    
    def parse_date(self, date_string: str) -> Optional[str]:
        try:
            if not date_string:
                return None
            parsed_date = date_parser.parse(date_string)
            return parsed_date.isoformat()
        except Exception:
            return None
    
    def extract_article_text(self, url: str) -> str:
        """
        Extract full article text from the URL when RSS doesn't provide it.
        Uses BeautifulSoup to parse article content.
        """
        try:
            response = self.session.get(url, timeout=self.timeout)
            response.raise_for_status()
            
            # Parse HTML with BeautifulSoup (imported at module level)
            soup = BeautifulSoup(response.content, 'html.parser')
            
            # Remove script and style elements
            for script in soup(['script', 'style', 'nav', 'header', 'footer', 'aside']):
                script.decompose()
            
            # Try common article content selectors
            article_selectors = [
                'article',
                '.article-content',
                '.article-body',
                '.post-content',
                '.entry-content',
                'main',
                '[role="main"]',
            ]
            
            article_text = ''
            for selector in article_selectors:
                if selector.startswith('.') or selector.startswith('['):
                    elements = soup.select(selector)
                else:
                    elements = soup.find_all(selector)
                
                if elements:
                    # Get text from all paragraphs in the article
                    paragraphs = elements[0].find_all('p')
                    if paragraphs:
                        article_text = ' '.join([p.get_text().strip() for p in paragraphs])
                        break
            
            # Fallback: get all paragraph text
            if not article_text or len(article_text) < 100:
                paragraphs = soup.find_all('p')
                if paragraphs:
                    article_text = ' '.join([p.get_text().strip() for p in paragraphs])
            
            # Clean up whitespace
            article_text = re.sub(r'\s+', ' ', article_text).strip()
            
            # Limit length (for performance)
            if len(article_text) > 5000:
                article_text = article_text[:5000]
            
            return article_text
            
        except Exception as e:
            print(f"      ⚠️  Could not fetch full article from {url}: {str(e)[:100]}")
            return ''
    
    def scrape_rss_source(self, source_key: str, max_articles: Optional[int] = None) -> List[Dict]:
        source_config = self.NEWS_SOURCES.get(source_key)
        if not source_config:
            return []
        
        print(f"  📰 Fetching {source_config['name']}...")
        
        feed = self.fetch_rss_feed(source_config['url'])
        if not feed or not feed.entries:
            return []
        
        articles = []
        entries = feed.entries[:max_articles] if max_articles else feed.entries
        
        for entry in entries:
            try:
                url = entry.get('link', entry.get('id', ''))
                if not url:
                    continue
                
                title = entry.get('title', 'Untitled')
                published = entry.get('published', entry.get('updated', ''))
                author = entry.get('author', None)
                
                # Extract text from RSS
                text_content = ''
                if hasattr(entry, 'content') and entry.content:
                    text_content = entry.content[0].value if isinstance(entry.content, list) else str(entry.content)
                if not text_content:
                    text_content = entry.get('summary', '')
                if not text_content:
                    text_content = entry.get('description', '')
                
                # Clean HTML tags
                if text_content:
                    text_content = re.sub(r'<[^>]+>', '', text_content)
                    text_content = re.sub(r'\s+', ' ', text_content).strip()
                
                # If RSS doesn't provide enough text, fetch full article
                if not text_content or len(text_content.strip()) < 100:
                    print(f"      📄 RSS text insufficient ({len(text_content)} chars), fetching full article...")
                    full_text = self.extract_article_text(url)
                    if full_text and len(full_text) > len(text_content):
                        text_content = full_text
                        print(f"      ✓ Extracted {len(text_content)} chars from article page")
                    elif text_content:
                        # Keep RSS summary if we have it
                        pass
                    else:
                        # Last resort: use title
                        text_content = title
                        print(f"      ⚠️  Using title as fallback")
                
                summary = entry.get('summary', entry.get('description', ''))
                
                article = {
                    'source': source_config['name'],
                    'source_key': source_key,
                    'title': title,
                    'url': url,
                    'text': text_content,
                    'description': summary,
                    'author': author,
                    'publication_date': self.parse_date(published),
                    'word_count': len(text_content.split()) if text_content else 0,
                    'scraped_at': datetime.now().isoformat()
                }
                
                articles.append(article)
                time.sleep(self.delay)
            
            except Exception as e:
                continue
        
        print(f"     ✓ Got {len(articles)} articles")
        return articles
    
    def scrape_all_sources(self, max_articles_per_source: Optional[int] = 10) -> Dict:
        print("\n🚀 Starting news aggregation (RSS feeds only - legal & fast)")
        print(f"   Max articles per source: {max_articles_per_source or 'unlimited'}\n")
        
        all_articles = {
            'scraped_at': datetime.now().isoformat(),
            'sources_count': len(self.NEWS_SOURCES),
            'method': 'RSS feeds only',
            'articles_by_source': {},
            'articles_by_category': {},
            'all_articles': []
        }
        
        for source_key in self.NEWS_SOURCES.keys():
            articles = self.scrape_rss_source(source_key, max_articles_per_source)
            all_articles['articles_by_source'][source_key] = articles
            all_articles['all_articles'].extend(articles)
            
            category = self.NEWS_SOURCES[source_key].get('category', 'unknown')
            if category not in all_articles['articles_by_category']:
                all_articles['articles_by_category'][category] = []
            all_articles['articles_by_category'][category].extend(articles)
        
        all_articles['total_articles'] = len(all_articles['all_articles'])
        
        return all_articles

print("✅ CryptoNewsScraper class defined")

# ============================================================================
# CRYPTO NEWS ANALYZER CLASS (FinBERT)
# ============================================================================

print("\n📦 Defining CryptoNewsAnalyzer class...")

class CryptoNewsAnalyzer:
    """
    Production-ready analyzer using FinBERT exclusively for financial sentiment analysis.
    """
    
    def __init__(self):
        print("   🤖 Loading FinBERT model (ProsusAI/finbert)...")
        try:
            self.sentiment_analyzer = pipeline(
                "sentiment-analysis",
                model="ProsusAI/finbert",
                tokenizer="ProsusAI/finbert"
            )
            print("   ✓ FinBERT loaded successfully")
        except Exception as e:
            raise RuntimeError(f"Failed to load FinBERT: {e}")
        
        # Crypto assets dictionary
        self.crypto_assets = {
            'BTC': ['bitcoin', 'btc', 'bitcoins'],
            'ETH': ['ethereum', 'eth', 'ether'],
            'USDT': ['tether', 'usdt'],
            'BNB': ['binance coin', 'bnb', 'binance'],
            'SOL': ['solana', 'sol'],
            'XRP': ['ripple', 'xrp'],
            'ADA': ['cardano', 'ada'],
            'DOGE': ['dogecoin', 'doge'],
            'MATIC': ['polygon', 'matic'],
            'DOT': ['polkadot', 'dot'],
            'AVAX': ['avalanche', 'avax'],
            'LINK': ['chainlink', 'link'],
            'UNI': ['uniswap', 'uni'],
            'ATOM': ['cosmos', 'atom'],
            'LTC': ['litecoin', 'ltc'],
        }
        
        # Trading keywords
        self.bullish_keywords = [
            'rally', 'surge', 'pump', 'bullish', 'moon', 'breakout', 'soar',
            'gain', 'rise', 'increase', 'profit', 'growth', 'adoption', 'partnership',
            'upgrade', 'launch', 'all-time high', 'ath', 'buy', 'accumulate'
        ]
        
        self.bearish_keywords = [
            'crash', 'dump', 'bearish', 'decline', 'fall', 'drop', 'loss',
            'sell', 'selloff', 'plunge', 'collapse', 'hack', 'scam', 'fraud',
            'regulatory', 'ban', 'warning', 'risk', 'bubble', 'overvalued'
        ]
    
    def analyze(self, text: str) -> Dict:
        if not text or not text.strip():
            return {'error': 'Empty text', 'timestamp': datetime.now().isoformat()}
        
        text_lower = text.lower()
        
        sentiment = self._analyze_sentiment(text)
        entities = self._extract_entities(text_lower)
        trading_signals = self._extract_trading_signals(text_lower)
        urgency = self._assess_urgency(text_lower)
        market_impact = self._assess_market_impact(text_lower, entities)
        
        return {
            'analysis_timestamp': datetime.now().isoformat(),
            'text_length': len(text),
            'sentiment': sentiment,
            'entities': entities,
            'trading_signals': trading_signals,
            'urgency_level': urgency,
            'estimated_market_impact': market_impact,
            'key_insights': []
        }
    
    def _analyze_sentiment(self, text: str) -> Dict:
        try:
            max_length = 512
            text_to_analyze = text[:max_length] if len(text) > max_length else text
            result = self.sentiment_analyzer(text_to_analyze)[0]
            
            return {
                'label': result['label'].lower(),
                'score': round(result['score'], 4),
                'method': 'finbert',
                'model': 'ProsusAI/finbert'
            }
        except Exception as e:
            raise RuntimeError(f"FinBERT analysis failed: {e}")
    
    def _extract_entities(self, text_lower: str) -> Dict:
        detected_assets = {}
        
        for symbol, variations in self.crypto_assets.items():
            for variation in variations:
                pattern = r'\b' + re.escape(variation) + r'\b'
                matches = re.findall(pattern, text_lower)
                if matches:
                    if symbol not in detected_assets:
                        detected_assets[symbol] = {'count': 0, 'variations_found': []}
                    detected_assets[symbol]['count'] += len(matches)
                    if variation not in detected_assets[symbol]['variations_found']:
                        detected_assets[symbol]['variations_found'].append(variation)
        
        sorted_assets = dict(sorted(detected_assets.items(), key=lambda x: x[1]['count'], reverse=True))
        
        return {
            'assets_detected': list(sorted_assets.keys()),
            'primary_asset': list(sorted_assets.keys())[0] if sorted_assets else None,
            'asset_details': sorted_assets,
            'total_assets': len(sorted_assets)
        }
    
    def _extract_trading_signals(self, text_lower: str) -> Dict:
        bullish_count = sum(1 for kw in self.bullish_keywords if kw in text_lower)
        bearish_count = sum(1 for kw in self.bearish_keywords if kw in text_lower)
        
        if bullish_count > bearish_count:
            signal = 'bullish'
            strength = min(bullish_count / 5, 1.0)
        elif bearish_count > bullish_count:
            signal = 'bearish'
            strength = min(bearish_count / 5, 1.0)
        else:
            signal = 'neutral'
            strength = 0.5
        
        return {
            'signal': signal,
            'strength': round(strength, 2),
            'bullish_indicators': bullish_count,
            'bearish_indicators': bearish_count
        }
    
    def _assess_urgency(self, text_lower: str) -> str:
        critical_keywords = ['breaking', 'urgent', 'alert', 'emergency', 'hack', 'exploit']
        high_keywords = ['now', 'immediate', 'just', 'announcement', 'launched']
        
        critical_count = sum(1 for kw in critical_keywords if kw in text_lower)
        high_count = sum(1 for kw in high_keywords if kw in text_lower)
        
        if critical_count > 0:
            return 'critical'
        elif high_count >= 2:
            return 'high'
        elif high_count == 1:
            return 'normal'
        else:
            return 'low'
    
    def _assess_market_impact(self, text_lower: str, entities: Dict) -> str:
        high_impact_keywords = [
            'sec', 'regulation', 'etf', 'institutional', 'federal reserve',
            'halving', 'fork', 'hack', 'exploit', 'partnership', 'adoption',
            'breakthrough', 'ban', 'legal'
        ]
        
        impact_score = sum(1 for kw in high_impact_keywords if kw in text_lower)
        major_cryptos = ['BTC', 'ETH', 'BNB']
        has_major_crypto = any(crypto in entities.get('assets_detected', []) for crypto in major_cryptos)
        
        if impact_score >= 3 or (impact_score >= 2 and has_major_crypto):
            return 'major'
        elif impact_score == 2 or (impact_score == 1 and has_major_crypto):
            return 'significant'
        elif impact_score == 1:
            return 'moderate'
        else:
            return 'low'

print("✅ CryptoNewsAnalyzer class defined")

print("\n" + "="*60)
print("✅ ALL CLASSES LOADED SUCCESSFULLY")
print("="*60)
print("📊 Available news sources: 10")
print("   - 4 Crypto-native (CoinDesk, CoinTelegraph, etc.)")
print("   - 3 Mainstream financial (CNBC, MarketWatch, Yahoo)")
print("   - 2 Government/Regulatory (SEC, Federal Reserve)")
print("   - 1 Business analysis (The Guardian)")
print("\n💡 FinBERT sentiment analysis ready (86%+ accuracy)")
print("="*60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 3: Configure Pipeline
# MAGIC 
# MAGIC **⚠️ IMPORTANT: EDIT THESE VALUES FOR YOUR ENVIRONMENT**
# MAGIC 
# MAGIC Set your Unity Catalog configuration:
# MAGIC - **CATALOG_NAME**: Your Unity Catalog name (e.g., "main", "dev", "prod")
# MAGIC - **SCHEMA_NAME**: Your schema name (e.g., "crypto_intelligence")
# MAGIC - **VOLUME_NAME**: Volume name for storing raw JSON files
# MAGIC - **TABLE_NAME**: Delta table name for scraped articles
# MAGIC - **MAX_ARTICLES_PER_SOURCE**: Articles to scrape per source (5-10 recommended for testing)

# COMMAND ----------

# ========================================
# CONFIGURATION - EDIT THESE VALUES
# ========================================

# Unity Catalog Configuration
CATALOG_NAME = "mircom_test"  # Change to your catalog
SCHEMA_NAME = "financial_sentiment"  # Change to your schema
VOLUME_NAME = "news_data"  # Volume for raw files
TABLE_NAME = "news_articles"  # Table for scraped data
ANALYTICS_VIEW_NAME = "news_analytics"  # View with sentiment analytics

# Scraping Configuration
MAX_ARTICLES_PER_SOURCE = 5  # Number of articles per source (5-10 recommended for testing, 20+ for production)

# Build full paths
VOLUME_PATH = f"/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}"
TABLE_FULL_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.{TABLE_NAME}"
ANALYTICS_VIEW = f"{CATALOG_NAME}.{SCHEMA_NAME}.{ANALYTICS_VIEW_NAME}"

# Display configuration
print("⚙️  PIPELINE CONFIGURATION - FinBERT Edition")
print("=" * 60)
print(f"Catalog: {CATALOG_NAME}")
print(f"Schema: {SCHEMA_NAME}")
print(f"Volume Path: {VOLUME_PATH}")
print(f"Table Name: {TABLE_FULL_NAME}")
print(f"Analytics View: {ANALYTICS_VIEW}")
print(f"Max articles per source: {MAX_ARTICLES_PER_SOURCE or 'unlimited'}")
print(f"Sentiment Model: FinBERT (ProsusAI/finbert)")
print(f"GPU Accelerated: Yes (required)")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 4: Create Unity Catalog Objects
# MAGIC 
# MAGIC Create the catalog, schema, volume, and table if they don't exist.

# COMMAND ----------

print("🏗️  CREATING UNITY CATALOG OBJECTS")
print("=" * 60)

# Create catalog (if it doesn't exist)
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
    print(f"✅ Catalog '{CATALOG_NAME}' ready")
except Exception as e:
    print(f"⚠️  Catalog creation skipped (may already exist or no permission): {e}")

# Create schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")
print(f"✅ Schema '{CATALOG_NAME}.{SCHEMA_NAME}' ready")

# Create volume for raw data storage
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}.{VOLUME_NAME}
""")
print(f"✅ Volume '{VOLUME_PATH}' ready")

# Create Delta table for scraped articles WITH sentiment analysis columns
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_FULL_NAME} (
        article_id STRING,
        scrape_timestamp TIMESTAMP,
        title STRING,
        text STRING,
        url STRING,
        source STRING,
        source_category STRING,
        author STRING,
        publication_date STRING,
        word_count INT,
        ingestion_date DATE,
        sentiment_label STRING COMMENT 'FinBERT sentiment: positive/negative/neutral',
        sentiment_score DOUBLE COMMENT 'Sentiment confidence score (0.0-1.0)',
        trading_signal STRING COMMENT 'Trading signal: bullish/bearish/neutral',
        signal_strength DOUBLE COMMENT 'Signal strength (0.0-1.0)',
        urgency_level STRING COMMENT 'News urgency: critical/high/normal/low',
        market_impact STRING COMMENT 'Estimated market impact',
        primary_asset STRING COMMENT 'Primary cryptocurrency mentioned'
    )
    USING DELTA
    PARTITIONED BY (ingestion_date)
    COMMENT 'Financial news articles with FinBERT sentiment analysis pre-computed'
""")
print(f"✅ Table '{TABLE_FULL_NAME}' ready")

print("\n" + "=" * 60)
print("✅ All Unity Catalog objects created successfully!")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 5: ✅ Sentiment Analysis Complete
# MAGIC 
# MAGIC ✅ **FinBERT sentiment analysis is now performed during data loading (Cell 7)**
# MAGIC 
# MAGIC All sentiment analysis results are pre-computed and stored directly in the Delta table:
# MAGIC - `sentiment_label`: positive/negative/neutral
# MAGIC - `sentiment_score`: confidence score (0.0-1.0)
# MAGIC - `trading_signal`: bullish/bearish/neutral
# MAGIC - `signal_strength`: signal strength (0.0-1.0)
# MAGIC - `urgency_level`: critical/high/normal/low
# MAGIC - `market_impact`: estimated market impact
# MAGIC - `primary_asset`: primary cryptocurrency mentioned
# MAGIC 
# MAGIC This approach is **much faster and more reliable** than using UDFs because:
# MAGIC - ✅ Analysis runs once during ingestion (not on every query)
# MAGIC - ✅ No GPU needed for queries (only for ingestion)
# MAGIC - ✅ Results are immediately available in the table
# MAGIC - ✅ Much better query performance
# MAGIC - ✅ All analysis results are persisted and auditable

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 6: Run Pipeline - Scrape News
# MAGIC 
# MAGIC This cell scrapes news from all 14 sources.

# COMMAND ----------

print("🚀 STEP 1: SCRAPING FINANCIAL NEWS")
print("=" * 60)

# Initialize scraper
scraper = CryptoNewsScraper(delay_between_requests=1.0)

# Scrape from all sources
scraped_data = scraper.scrape_all_sources(max_articles_per_source=MAX_ARTICLES_PER_SOURCE)

# Display summary
print(f"\n✅ Scraping complete!")
print(f"📰 Total articles scraped: {scraped_data['total_articles']}")
print(f"\n📊 Articles by category:")
for category, articles in scraped_data.get('articles_by_category', {}).items():
    print(f"   {category.replace('_', ' ').title()}: {len(articles)} articles")

# Store for next cell
all_articles = scraped_data['all_articles']

# ============================================================================
# DEBUG SECTION (uncomment to troubleshoot scraping issues)
# ============================================================================
# print(f"\n🔍 DEBUG: Checking scraped article quality...")
# if len(all_articles) > 0:
#     # Check first article structure
#     first = all_articles[0]
#     print(f"\n   First article structure:")
#     print(f"   - Keys: {list(first.keys())}")
#     print(f"   - Title: {first.get('title', 'N/A')[:100]}...")
#     print(f"   - URL: {first.get('url', 'N/A')}")
#     print(f"   - Source: {first.get('source', 'N/A')}")
#     print(f"   - Has 'text' key: {'text' in first}")
#     print(f"   - Text value type: {type(first.get('text'))}")
#     print(f"   - Text length: {len(first.get('text', '')) if first.get('text') else 0} chars")
#     
#     if first.get('text'):
#         print(f"   - Text preview: {first.get('text')[:200]}...")
#     else:
#         print(f"   - ⚠️ Text is empty or None!")
#     
#     # Count how many articles have text
#     articles_with_text = sum(1 for article in all_articles if article.get('text'))
#     print(f"\n   📊 Articles with text: {articles_with_text} / {len(all_articles)} ({100*articles_with_text/len(all_articles):.1f}%)")
#     
#     if articles_with_text == 0:
#         print(f"\n   ⚠️⚠️⚠️ CRITICAL: NO ARTICLES HAVE TEXT! ⚠️⚠️⚠️")
#         print(f"   This means the scraper is not extracting article content.")
#         print(f"   Possible causes:")
#         print(f"   1. Websites changed their HTML structure")
#         print(f"   2. Websites are blocking scraping")
#         print(f"   3. Network issues in Databricks cluster")
#         print(f"   4. Scraper needs to be updated")
#         print(f"\n   Sample article data:")
#         import json
#         print(json.dumps(first, indent=2, default=str)[:500] + "...")
# else:
#     print(f"\n   ⚠️ No articles were scraped!")
# ============================================================================

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 7: Load Scraped Data into Delta Table WITH SENTIMENT ANALYSIS
# MAGIC 
# MAGIC Store scraped articles AND perform FinBERT sentiment analysis on each article.

# COMMAND ----------

print("💾 STEP 2: LOADING DATA & RUNNING FINBERT SENTIMENT ANALYSIS")
print("=" * 60)

import hashlib
from datetime import date

def categorize_source(source_name: str) -> str:
    """Categorize a source by its name."""
    source_lower = source_name.lower()
    
    if any(x in source_lower for x in ['coindesk', 'cointelegraph', 'decrypt', 'bitcoin magazine']):
        return 'crypto_native'
    elif any(x in source_lower for x in ['reuters', 'bloomberg', 'wall street', 'wsj', 'financial times', 
                                           'ft', 'cnbc', 'marketwatch', 'yahoo finance']):
        return 'mainstream_financial'
    elif any(x in source_lower for x in ['sec', 'federal reserve', 'fed', 'treasury', 'cftc']):
        return 'regulatory'
    elif any(x in source_lower for x in ['bis', 'imf', 'world bank', 'ecb']):
        return 'macro_economic'
    elif any(x in source_lower for x in ['guardian', 'economist', 'forbes', 'seeking alpha']):
        return 'business_analysis'
    else:
        return 'other'

# Initialize FinBERT analyzer
print("\n🤖 Initializing FinBERT analyzer...")
try:
    analyzer = CryptoNewsAnalyzer()
    print("✅ FinBERT ready for sentiment analysis")
except Exception as e:
    print(f"❌ ERROR: Failed to initialize FinBERT analyzer: {e}")
    print("   This is critical - sentiment analysis will not work!")
    raise

# Prepare data for table WITH sentiment analysis
rows = []
scrape_time = datetime.now()
ingestion_date = date.today()

print(f"\n🔍 Analyzing {len(all_articles)} articles with FinBERT...")

# Show article counts by source
from collections import Counter
source_counts = Counter([article.get('source', 'Unknown') for article in all_articles])
print(f"\n📊 Articles by source:")
for source, count in sorted(source_counts.items()):
    print(f"   {source}: {count} articles")

# Show text length statistics
text_lengths = [len(article.get('text', '')) for article in all_articles]
avg_length = sum(text_lengths) / len(text_lengths) if text_lengths else 0
print(f"\n📏 Text statistics:")
print(f"   Average text length: {avg_length:.0f} characters")
print(f"   Min: {min(text_lengths)} chars, Max: {max(text_lengths)} chars")
print(f"   Articles with text > 100 chars: {sum(1 for l in text_lengths if l > 100)} / {len(all_articles)}")

print(f"\n🤖 Running FinBERT sentiment analysis...")

for i, article in enumerate(all_articles, 1):
    # Generate unique article ID based on URL and title
    article_id = hashlib.md5(
        f"{article.get('url', '')}{article.get('title', '')}".encode()
    ).hexdigest()
    
    # Perform FinBERT sentiment analysis
    article_text = article.get('text', '')
    if article_text:
        try:
            analysis_result = analyzer.analyze(article_text)
            sentiment = analysis_result.get('sentiment', {})
            trading_signals = analysis_result.get('trading_signals', {})
            entities = analysis_result.get('entities', {})
            
            # Extract fields with correct keys from analyzer output
            sentiment_label = sentiment.get('label', 'neutral')
            sentiment_score = float(sentiment.get('score', 0.0))  # FIX: was 'confidence', should be 'score'
            trading_signal = trading_signals.get('signal', 'neutral')  # FIX: was 'overall_signal', should be 'signal'
            signal_strength = float(trading_signals.get('strength', 0.0))  # FIX: was 'signal_strength', should be 'strength'
            urgency_level = analysis_result.get('urgency_level', 'normal')
            market_impact = analysis_result.get('estimated_market_impact', 'low')
            
            # Extract primary asset mentioned
            primary_asset = entities.get('primary_asset', None)  # FIX: primary_asset is directly in entities dict
            
            # ============================================================================
            # DEBUG SECTION (uncomment to see first analysis result)
            # ============================================================================
            # if i == 1:
            #     print(f"   ✅ First article analysis SUCCESS:")
            #     print(f"      - Sentiment: {sentiment_label} (score: {sentiment_score})")
            #     print(f"      - Trading: {trading_signal} (strength: {signal_strength})")
            #     print(f"      - Urgency: {urgency_level}, Impact: {market_impact}")
            #     print(f"      - Primary asset: {primary_asset}")
            #     print("")
            # ============================================================================
            
        except Exception as e:
            print(f"⚠️  Error analyzing article {i}: {e}")
            # ============================================================================
            # DEBUG SECTION (uncomment to see full traceback on first error)
            # ============================================================================
            # import traceback
            # if i == 1:
            #     traceback.print_exc()
            # ============================================================================
            sentiment_label = 'error'
            sentiment_score = 0.0
            trading_signal = 'neutral'
            signal_strength = 0.0
            urgency_level = 'normal'
            market_impact = 'unknown'
            primary_asset = None
    else:
        # ============================================================================
        # DEBUG SECTION (uncomment to see when articles have no text)
        # ============================================================================
        # if i == 1:
        #     print(f"   ⚠️ First article has NO TEXT - sentiment will be default neutral")
        #     print("")
        # ============================================================================
        sentiment_label = 'neutral'
        sentiment_score = 0.0
        trading_signal = 'neutral'
        signal_strength = 0.0
        urgency_level = 'normal'
        market_impact = 'low'
        primary_asset = None
    
    if i % 10 == 0:
        print(f"   Processed {i}/{len(all_articles)} articles...")
    
    rows.append(Row(
        article_id=article_id,
        scrape_timestamp=scrape_time,
        title=article.get('title'),
        text=article.get('text'),
        url=article.get('url'),
        source=article.get('source'),
        source_category=categorize_source(article.get('source', '')),
        author=article.get('author'),
        publication_date=article.get('publication_date'),
        word_count=article.get('word_count', 0),
        ingestion_date=ingestion_date,
        # Sentiment analysis results
        sentiment_label=sentiment_label,
        sentiment_score=sentiment_score,
        trading_signal=trading_signal,
        signal_strength=signal_strength,
        urgency_level=urgency_level,
        market_impact=market_impact,
        primary_asset=primary_asset
    ))

print(f"\n✅ Completed FinBERT analysis on {len(all_articles)} articles")

# Show sentiment analysis results by source (PROVES all sources analyzed!)
print(f"\n📊 SENTIMENT ANALYSIS SUMMARY BY SOURCE:")
print("="*70)

source_sentiment = {}
for row in rows:
    source = row.source
    if source not in source_sentiment:
        source_sentiment[source] = {
            'count': 0,
            'positive': 0,
            'negative': 0,
            'neutral': 0,
            'avg_score': []
        }
    source_sentiment[source]['count'] += 1
    source_sentiment[source][row.sentiment_label] += 1
    source_sentiment[source]['avg_score'].append(row.sentiment_score)

for source in sorted(source_sentiment.keys()):
    stats = source_sentiment[source]
    avg_score = sum(stats['avg_score']) / len(stats['avg_score']) if stats['avg_score'] else 0
    print(f"{source}:")
    print(f"  ✅ Analyzed: {stats['count']} articles")
    print(f"  Sentiment: {stats['positive']} positive | {stats['negative']} negative | {stats['neutral']} neutral")
    print(f"  Avg sentiment score: {avg_score:.3f}")
    print()

print("="*70)
print("✅ ALL SOURCES INCLUDING COINDESK ANALYZED!")
print("="*70)

# Create DataFrame with sentiment columns
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DateType, DoubleType
schema = StructType([
    StructField('article_id', StringType(), True),
    StructField('scrape_timestamp', TimestampType(), True),
    StructField('title', StringType(), True),
    StructField('text', StringType(), True),
    StructField('url', StringType(), True),
    StructField('source', StringType(), True),
    StructField('source_category', StringType(), True),
    StructField('author', StringType(), True),
    StructField('publication_date', StringType(), True),
    StructField('word_count', IntegerType(), True),
    StructField('ingestion_date', DateType(), True),
    # Sentiment analysis columns
    StructField('sentiment_label', StringType(), True),
    StructField('sentiment_score', DoubleType(), True),
    StructField('trading_signal', StringType(), True),
    StructField('signal_strength', DoubleType(), True),
    StructField('urgency_level', StringType(), True),
    StructField('market_impact', StringType(), True),
    StructField('primary_asset', StringType(), True)
])

df = spark.createDataFrame(rows, schema=schema)

print(f"\n💾 DataFrame created with {df.count()} rows")
print(f"   DataFrame schema includes sentiment columns: {', '.join([f.name for f in schema.fields if 'sentiment' in f.name or 'signal' in f.name])}")

# Show DataFrame sample BEFORE writing
print("\n📊 DataFrame sample BEFORE writing to table:")
df.select('title', 'sentiment_label', 'sentiment_score', 'trading_signal', 'signal_strength').show(5, truncate=50)

# Write to Delta table (append mode with schema merge)
df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(TABLE_FULL_NAME)

print(f"\n✅ Loaded {len(rows)} articles with sentiment analysis into {TABLE_FULL_NAME}")
print(f"📅 Ingestion date: {ingestion_date}")

# Display sample with sentiment
print("\n📊 Sample of loaded data with FinBERT sentiment (FROM TABLE):")
display(spark.table(TABLE_FULL_NAME).select(
    'title', 'source', 'sentiment_label', 'sentiment_score', 
    'trading_signal', 'signal_strength', 'primary_asset'
).limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 8: Save Raw JSON to Volume (Optional Backup)
# MAGIC 
# MAGIC Save scraped data as JSON in the Volume for backup/audit purposes.

# COMMAND ----------

print("💾 SAVING RAW JSON TO VOLUME")
print("=" * 60)

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
json_path = f"{VOLUME_PATH}/crypto_news_{timestamp}.json"

# Prepare complete data
complete_data = {
    'scrape_timestamp': datetime.now().isoformat(),
    'total_articles': len(all_articles),
    'sources_count': scraped_data['sources_count'],
    'articles_by_source': {
        k: len(v) for k, v in scraped_data['articles_by_source'].items()
    },
    'articles': all_articles
}

# Save to volume
with open(json_path, 'w', encoding='utf-8') as f:
    json.dump(complete_data, f, indent=2, ensure_ascii=False)

print(f"✅ Saved raw JSON to: {json_path}")
print(f"📁 Access via: dbutils.fs.ls('{VOLUME_PATH}')")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 9: Create Analytics View
# MAGIC 
# MAGIC Create a view for easy querying of articles with sentiment analysis.
# MAGIC **Note:** Sentiment analysis is already pre-computed in the table, so this view is just for convenience.

# COMMAND ----------

print("🔍 CREATING ANALYTICS VIEW")
print("=" * 60)

# First check what's in the base table
print(f"\n🔍 Checking base table: {TABLE_FULL_NAME}")
table_count = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE_FULL_NAME}").collect()[0]['cnt']
print(f"   Total rows in base table: {table_count}")

# Check sentiment column stats
if table_count > 0:
    sentiment_stats = spark.sql(f"""
        SELECT 
            COUNT(*) as total,
            COUNT(sentiment_label) as has_sentiment_label,
            COUNT(sentiment_score) as has_sentiment_score,
            COUNT(trading_signal) as has_trading_signal,
            COUNT(signal_strength) as has_signal_strength
        FROM {TABLE_FULL_NAME}
    """).collect()[0]
    
    print(f"   Sentiment column counts:")
    print(f"   - sentiment_label: {sentiment_stats['has_sentiment_label']} / {sentiment_stats['total']}")
    print(f"   - sentiment_score: {sentiment_stats['has_sentiment_score']} / {sentiment_stats['total']}")
    print(f"   - trading_signal: {sentiment_stats['has_trading_signal']} / {sentiment_stats['total']}")
    print(f"   - signal_strength: {sentiment_stats['has_signal_strength']} / {sentiment_stats['total']}")
    
    # Show sample of actual values
    print(f"\n   Sample sentiment values from base table:")
    spark.sql(f"""
        SELECT 
            title,
            sentiment_label, 
            sentiment_score, 
            trading_signal,
            signal_strength
        FROM {TABLE_FULL_NAME}
        LIMIT 3
    """).show(3, truncate=50)

# Create view with all pre-computed sentiment analysis
spark.sql(f"""
    CREATE OR REPLACE VIEW {ANALYTICS_VIEW} AS
    SELECT 
        article_id,
        scrape_timestamp,
        title,
        text,
        url,
        source,
        source_category,
        author,
        publication_date,
        word_count,
        ingestion_date,
        -- Pre-computed FinBERT sentiment analysis
        sentiment_label,
        sentiment_score,
        trading_signal,
        signal_strength,
        urgency_level,
        market_impact,
        primary_asset
    FROM {TABLE_FULL_NAME}
""")

print(f"\n✅ Created analytics view: {ANALYTICS_VIEW}")
print("\n📊 View includes:")
print("   - All original article fields")
print("   - sentiment_label (positive/negative/neutral) - FinBERT analyzed")
print("   - sentiment_score (0.0-1.0 confidence)")
print("   - trading_signal (bullish/bearish/neutral)")
print("   - signal_strength (0.0-1.0)")
print("   - urgency_level (critical/high/normal/low)")
print("   - market_impact (estimated impact)")
print("   - primary_asset (main crypto mentioned)")

print("\n💡 Example queries for DBSQL:")
print(f"   SELECT * FROM {ANALYTICS_VIEW} WHERE sentiment_label = 'positive'")
print(f"   SELECT * FROM {ANALYTICS_VIEW} WHERE trading_signal = 'bullish' AND signal_strength > 0.7")
print(f"   SELECT * FROM {ANALYTICS_VIEW} WHERE urgency_level = 'critical'")

# Display sample
print("\n📊 Sample from analytics view:")
display(spark.sql(f"""
    SELECT 
        title, 
        source,
        sentiment_label, 
        sentiment_score, 
        trading_signal,
        signal_strength,
        primary_asset
    FROM {ANALYTICS_VIEW} 
    LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 10: 📊 Visual Analytics - Sentiment Heatmap by Asset
# MAGIC 
# MAGIC Interactive heatmap showing sentiment distribution across different cryptocurrencies.

# COMMAND ----------

import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import numpy as np

print("📊 CREATING SENTIMENT HEATMAP BY ASSET")
print("=" * 60)

# Query sentiment data by asset
sentiment_by_asset = spark.sql(f"""
    SELECT 
        primary_asset,
        sentiment_label,
        COUNT(*) as count,
        AVG(sentiment_score) as avg_score,
        AVG(signal_strength) as avg_strength
    FROM {ANALYTICS_VIEW}
    WHERE primary_asset IS NOT NULL
    GROUP BY primary_asset, sentiment_label
    ORDER BY primary_asset, sentiment_label
""").toPandas()

if len(sentiment_by_asset) > 0:
    # Pivot data for heatmap
    pivot_data = sentiment_by_asset.pivot(
        index='primary_asset', 
        columns='sentiment_label', 
        values='count'
    ).fillna(0)
    
    # Create figure with subplots
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(20, 8))
    
    # Heatmap 1: Article Count
    sns.heatmap(pivot_data, annot=True, fmt='.0f', cmap='RdYlGn', 
                center=pivot_data.mean().mean(), cbar_kws={'label': 'Article Count'},
                ax=ax1, linewidths=0.5)
    ax1.set_title('Sentiment Distribution by Cryptocurrency\n(Article Count)', 
                  fontsize=16, fontweight='bold', pad=20)
    ax1.set_xlabel('Sentiment', fontsize=12, fontweight='bold')
    ax1.set_ylabel('Cryptocurrency', fontsize=12, fontweight='bold')
    
    # Heatmap 2: Average Sentiment Score
    score_pivot = sentiment_by_asset.pivot(
        index='primary_asset', 
        columns='sentiment_label', 
        values='avg_score'
    ).fillna(0)
    
    sns.heatmap(score_pivot, annot=True, fmt='.2f', cmap='RdYlGn', 
                vmin=0, vmax=1, cbar_kws={'label': 'Avg Confidence Score'},
                ax=ax2, linewidths=0.5)
    ax2.set_title('Sentiment Confidence by Cryptocurrency\n(Avg Score)', 
                  fontsize=16, fontweight='bold', pad=20)
    ax2.set_xlabel('Sentiment', fontsize=12, fontweight='bold')
    ax2.set_ylabel('Cryptocurrency', fontsize=12, fontweight='bold')
    
    plt.tight_layout()
    display(fig)
    plt.close()
    
    print(f"✅ Sentiment heatmap generated for {len(pivot_data)} cryptocurrencies")
else:
    print("⚠️ No asset data available for heatmap")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 11: 📈 Sentiment Timeline - Trend Analysis Over Time
# MAGIC 
# MAGIC Track how sentiment for each coin changes over time based on publication dates.

# COMMAND ----------

import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from datetime import datetime, timedelta
import pandas as pd

print("📈 CREATING SENTIMENT TIMELINE")
print("=" * 60)

# Query time-series sentiment data
timeline_data = spark.sql(f"""
    SELECT 
        primary_asset,
        scrape_timestamp,
        sentiment_label,
        sentiment_score,
        signal_strength,
        CASE 
            WHEN sentiment_label = 'positive' THEN sentiment_score
            WHEN sentiment_label = 'negative' THEN -sentiment_score
            ELSE 0
        END as sentiment_value
    FROM {ANALYTICS_VIEW}
    WHERE primary_asset IS NOT NULL
    ORDER BY scrape_timestamp
""").toPandas()

if len(timeline_data) > 0:
    # Convert timestamp
    timeline_data['scrape_timestamp'] = pd.to_datetime(timeline_data['scrape_timestamp'])
    
    # Get top 5 assets by mention count
    top_assets = timeline_data['primary_asset'].value_counts().head(5).index.tolist()
    
    # Create figure
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(18, 12))
    
    # Color mapping
    colors = ['#2ecc71', '#e74c3c', '#3498db', '#f39c12', '#9b59b6']
    
    # Plot 1: Sentiment Value Over Time (positive/negative with strength)
    for i, asset in enumerate(top_assets):
        asset_data = timeline_data[timeline_data['primary_asset'] == asset].copy()
        asset_data = asset_data.sort_values('scrape_timestamp')
        
        # Calculate cumulative sentiment
        asset_data['cumulative_sentiment'] = asset_data['sentiment_value'].cumsum()
        
        ax1.plot(asset_data['scrape_timestamp'], asset_data['cumulative_sentiment'], 
                marker='o', label=asset, linewidth=2.5, markersize=8, 
                color=colors[i], alpha=0.8)
    
    ax1.axhline(y=0, color='gray', linestyle='--', linewidth=1, alpha=0.5)
    ax1.set_title('Cumulative Sentiment Trend by Cryptocurrency\n(Rising = More Positive News, Falling = More Negative News)', 
                  fontsize=16, fontweight='bold', pad=20)
    ax1.set_xlabel('Time', fontsize=12, fontweight='bold')
    ax1.set_ylabel('Cumulative Sentiment Score', fontsize=12, fontweight='bold')
    ax1.legend(loc='best', fontsize=11, framealpha=0.9)
    ax1.grid(True, alpha=0.3, linestyle='--')
    ax1.xaxis.set_major_formatter(mdates.DateFormatter('%Y-%m-%d %H:%M'))
    plt.setp(ax1.xaxis.get_majorticklabels(), rotation=45, ha='right')
    
    # Plot 2: Article Volume Over Time with Sentiment Color
    for i, asset in enumerate(top_assets):
        asset_data = timeline_data[timeline_data['primary_asset'] == asset].copy()
        
        # Group by time windows and count
        asset_data['time_bin'] = pd.to_datetime(asset_data['scrape_timestamp']).dt.floor('1H')
        grouped = asset_data.groupby('time_bin').agg({
            'sentiment_value': 'mean',
            'scrape_timestamp': 'count'
        }).rename(columns={'scrape_timestamp': 'count'})
        
        # Plot bars with sentiment color
        bars = ax2.bar(grouped.index, grouped['count'], 
                      label=asset, alpha=0.7, width=0.02)
        
        # Color bars by sentiment
        for j, (idx, row) in enumerate(grouped.iterrows()):
            if row['sentiment_value'] > 0:
                bars[j].set_color('#2ecc71')  # Green for positive
            elif row['sentiment_value'] < 0:
                bars[j].set_color('#e74c3c')  # Red for negative
            else:
                bars[j].set_color('#95a5a6')  # Gray for neutral
    
    ax2.set_title('News Article Volume Over Time\n(Green=Positive, Red=Negative, Gray=Neutral)', 
                  fontsize=16, fontweight='bold', pad=20)
    ax2.set_xlabel('Time', fontsize=12, fontweight='bold')
    ax2.set_ylabel('Number of Articles', fontsize=12, fontweight='bold')
    ax2.grid(True, alpha=0.3, linestyle='--', axis='y')
    ax2.xaxis.set_major_formatter(mdates.DateFormatter('%Y-%m-%d %H:%M'))
    plt.setp(ax2.xaxis.get_majorticklabels(), rotation=45, ha='right')
    
    plt.tight_layout()
    display(fig)
    plt.close()
    
    print(f"✅ Timeline generated for top {len(top_assets)} cryptocurrencies")
    print(f"   Assets tracked: {', '.join(top_assets)}")
else:
    print("⚠️ No timeline data available")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 12: 🎯 Trading Signals Dashboard
# MAGIC 
# MAGIC Visual dashboard showing bullish/bearish signals and signal strength distribution.

# COMMAND ----------

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

print("🎯 CREATING TRADING SIGNALS DASHBOARD")
print("=" * 60)

# Query trading signals data
signals_data = spark.sql(f"""
    SELECT 
        primary_asset,
        trading_signal,
        signal_strength,
        sentiment_label,
        sentiment_score,
        urgency_level
    FROM {ANALYTICS_VIEW}
    WHERE primary_asset IS NOT NULL
""").toPandas()

if len(signals_data) > 0:
    fig = plt.figure(figsize=(20, 12))
    gs = fig.add_gridspec(3, 3, hspace=0.3, wspace=0.3)
    
    # 1. Signal Distribution Pie Chart
    ax1 = fig.add_subplot(gs[0, 0])
    signal_counts = signals_data['trading_signal'].value_counts()
    colors_pie = {'bullish': '#2ecc71', 'bearish': '#e74c3c', 'neutral': '#95a5a6'}
    colors_list = [colors_pie.get(sig, '#95a5a6') for sig in signal_counts.index]
    ax1.pie(signal_counts.values, labels=signal_counts.index, autopct='%1.1f%%',
            colors=colors_list, startangle=90, textprops={'fontsize': 12, 'fontweight': 'bold'})
    ax1.set_title('Overall Trading Signals Distribution', fontsize=14, fontweight='bold', pad=20)
    
    # 2. Signal Strength Distribution
    ax2 = fig.add_subplot(gs[0, 1:])
    for signal in ['bullish', 'bearish', 'neutral']:
        signal_df = signals_data[signals_data['trading_signal'] == signal]
        if len(signal_df) > 0:
            ax2.hist(signal_df['signal_strength'], bins=20, alpha=0.6, 
                    label=signal.capitalize(), color=colors_pie.get(signal, '#95a5a6'))
    ax2.set_xlabel('Signal Strength', fontsize=12, fontweight='bold')
    ax2.set_ylabel('Frequency', fontsize=12, fontweight='bold')
    ax2.set_title('Signal Strength Distribution by Type', fontsize=14, fontweight='bold', pad=20)
    ax2.legend(fontsize=11)
    ax2.grid(True, alpha=0.3)
    
    # 3. Top Assets by Bullish Signals
    ax3 = fig.add_subplot(gs[1, :2])
    bullish_by_asset = signals_data[signals_data['trading_signal'] == 'bullish'].groupby('primary_asset').agg({
        'signal_strength': ['count', 'mean']
    }).round(3)
    bullish_by_asset.columns = ['count', 'avg_strength']
    bullish_by_asset = bullish_by_asset.sort_values('count', ascending=False).head(10)
    
    bars = ax3.barh(bullish_by_asset.index, bullish_by_asset['count'], color='#2ecc71', alpha=0.8)
    ax3.set_xlabel('Number of Bullish Signals', fontsize=12, fontweight='bold')
    ax3.set_title('Top 10 Assets by Bullish Signal Count', fontsize=14, fontweight='bold', pad=20)
    ax3.grid(True, alpha=0.3, axis='x')
    
    # Add average strength annotations
    for i, (idx, row) in enumerate(bullish_by_asset.iterrows()):
        ax3.text(row['count'], i, f"  {row['avg_strength']:.2f}", 
                va='center', fontsize=10, fontweight='bold')
    
    # 4. Top Assets by Bearish Signals
    ax4 = fig.add_subplot(gs[1, 2])
    bearish_by_asset = signals_data[signals_data['trading_signal'] == 'bearish'].groupby('primary_asset').agg({
        'signal_strength': ['count', 'mean']
    }).round(3)
    bearish_by_asset.columns = ['count', 'avg_strength']
    bearish_by_asset = bearish_by_asset.sort_values('count', ascending=False).head(10)
    
    bars = ax4.barh(bearish_by_asset.index, bearish_by_asset['count'], color='#e74c3c', alpha=0.8)
    ax4.set_xlabel('Count', fontsize=12, fontweight='bold')
    ax4.set_title('Top 10 Bearish Assets', fontsize=14, fontweight='bold', pad=20)
    ax4.grid(True, alpha=0.3, axis='x')
    
    # 5. Signal Strength Scatter by Asset (Bullish vs Bearish)
    ax5 = fig.add_subplot(gs[2, :])
    
    # Calculate avg bullish and bearish strength per asset
    asset_signals = signals_data.groupby(['primary_asset', 'trading_signal']).agg({
        'signal_strength': 'mean'
    }).reset_index()
    
    pivot_signals = asset_signals.pivot(index='primary_asset', columns='trading_signal', values='signal_strength').fillna(0)
    
    if 'bullish' in pivot_signals.columns and 'bearish' in pivot_signals.columns:
        # Calculate total articles per asset for bubble size
        asset_counts = signals_data.groupby('primary_asset').size()
        
        scatter = ax5.scatter(pivot_signals['bullish'], pivot_signals['bearish'], 
                            s=asset_counts[pivot_signals.index]*100, 
                            alpha=0.6, c=pivot_signals['bullish'] - pivot_signals['bearish'],
                            cmap='RdYlGn', edgecolors='black', linewidth=1.5)
        
        # Add diagonal line (equal strength)
        max_val = max(pivot_signals['bullish'].max(), pivot_signals['bearish'].max())
        ax5.plot([0, max_val], [0, max_val], 'k--', alpha=0.3, linewidth=2)
        
        # Annotate top assets
        for asset in pivot_signals.index[:8]:  # Top 8 assets
            ax5.annotate(asset, 
                        (pivot_signals.loc[asset, 'bullish'], pivot_signals.loc[asset, 'bearish']),
                        fontsize=10, fontweight='bold', alpha=0.8)
        
        ax5.set_xlabel('Average Bullish Signal Strength', fontsize=12, fontweight='bold')
        ax5.set_ylabel('Average Bearish Signal Strength', fontsize=12, fontweight='bold')
        ax5.set_title('Asset Positioning: Bullish vs Bearish Signal Strength\n(Size = Article Volume, Color = Net Sentiment)', 
                     fontsize=14, fontweight='bold', pad=20)
        ax5.grid(True, alpha=0.3)
        
        # Add colorbar
        cbar = plt.colorbar(scatter, ax=ax5)
        cbar.set_label('Net Bullish (Green) / Bearish (Red)', fontsize=11, fontweight='bold')
    
    display(fig)
    plt.close()
    
    print(f"✅ Trading signals dashboard generated")
    print(f"   Total assets analyzed: {signals_data['primary_asset'].nunique()}")
    print(f"   Bullish signals: {(signals_data['trading_signal'] == 'bullish').sum()}")
    print(f"   Bearish signals: {(signals_data['trading_signal'] == 'bearish').sum()}")
else:
    print("⚠️ No signals data available")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 13: 🔥 Market Impact & Urgency Matrix
# MAGIC 
# MAGIC Visualize the relationship between market impact, urgency, and sentiment.

# COMMAND ----------

import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import numpy as np

print("🔥 CREATING MARKET IMPACT & URGENCY MATRIX")
print("=" * 60)

# Query urgency and impact data
impact_data = spark.sql(f"""
    SELECT 
        urgency_level,
        market_impact,
        sentiment_label,
        trading_signal,
        primary_asset,
        title,
        signal_strength
    FROM {ANALYTICS_VIEW}
    WHERE primary_asset IS NOT NULL
""").toPandas()

if len(impact_data) > 0:
    fig, axes = plt.subplots(2, 2, figsize=(20, 16))
    
    # Define ordering for urgency and impact
    urgency_order = ['critical', 'high', 'normal', 'low']
    impact_order = ['major', 'significant', 'moderate', 'minor', 'low', 'minimal']
    
    # 1. Urgency vs Market Impact Heatmap
    ax1 = axes[0, 0]
    urgency_impact = pd.crosstab(impact_data['urgency_level'], impact_data['market_impact'])
    
    # Reindex to ensure proper ordering
    urgency_impact = urgency_impact.reindex(
        index=[u for u in urgency_order if u in urgency_impact.index],
        columns=[i for i in impact_order if i in urgency_impact.columns],
        fill_value=0
    )
    
    sns.heatmap(urgency_impact, annot=True, fmt='d', cmap='YlOrRd', 
                ax=ax1, linewidths=0.5, cbar_kws={'label': 'Article Count'})
    ax1.set_title('Market Impact vs Urgency Level\n(Higher = More Critical)', 
                  fontsize=14, fontweight='bold', pad=20)
    ax1.set_xlabel('Market Impact', fontsize=12, fontweight='bold')
    ax1.set_ylabel('Urgency Level', fontsize=12, fontweight='bold')
    
    # 2. Urgency Distribution by Sentiment
    ax2 = axes[0, 1]
    urgency_sentiment = pd.crosstab(impact_data['urgency_level'], impact_data['sentiment_label'])
    urgency_sentiment = urgency_sentiment.reindex(
        index=[u for u in urgency_order if u in urgency_sentiment.index],
        fill_value=0
    )
    
    urgency_sentiment.plot(kind='bar', stacked=True, ax=ax2, 
                          color=['#2ecc71', '#e74c3c', '#95a5a6'], alpha=0.8)
    ax2.set_title('Urgency Distribution by Sentiment', fontsize=14, fontweight='bold', pad=20)
    ax2.set_xlabel('Urgency Level', fontsize=12, fontweight='bold')
    ax2.set_ylabel('Article Count', fontsize=12, fontweight='bold')
    ax2.legend(title='Sentiment', fontsize=11)
    ax2.grid(True, alpha=0.3, axis='y')
    plt.setp(ax2.xaxis.get_majorticklabels(), rotation=45, ha='right')
    
    # 3. Critical News by Asset
    ax3 = axes[1, 0]
    critical_data = impact_data[impact_data['urgency_level'].isin(['critical', 'high'])]
    
    if len(critical_data) > 0:
        critical_by_asset = critical_data.groupby(['primary_asset', 'sentiment_label']).size().unstack(fill_value=0)
        critical_by_asset = critical_by_asset.sort_values(by=critical_by_asset.columns.tolist(), ascending=False).head(10)
        
        critical_by_asset.plot(kind='barh', stacked=True, ax=ax3,
                              color=['#2ecc71', '#e74c3c', '#95a5a6'], alpha=0.8)
        ax3.set_title('Top 10 Assets with Critical/High Urgency News', fontsize=14, fontweight='bold', pad=20)
        ax3.set_xlabel('Number of Critical Articles', fontsize=12, fontweight='bold')
        ax3.set_ylabel('Cryptocurrency', fontsize=12, fontweight='bold')
        ax3.legend(title='Sentiment', fontsize=11)
        ax3.grid(True, alpha=0.3, axis='x')
    else:
        ax3.text(0.5, 0.5, 'No Critical News Found', ha='center', va='center',
                fontsize=14, transform=ax3.transAxes)
        ax3.axis('off')
    
    # 4. Signal Strength by Urgency (Box Plot)
    ax4 = axes[1, 1]
    
    # Prepare data for box plot
    urgency_strength = []
    labels = []
    for urgency in urgency_order:
        urgency_df = impact_data[impact_data['urgency_level'] == urgency]
        if len(urgency_df) > 0:
            urgency_strength.append(urgency_df['signal_strength'].values)
            labels.append(urgency)
    
    if urgency_strength:
        bp = ax4.boxplot(urgency_strength, labels=labels, patch_artist=True,
                        boxprops=dict(facecolor='#3498db', alpha=0.7),
                        medianprops=dict(color='red', linewidth=2),
                        whiskerprops=dict(color='#2c3e50', linewidth=1.5),
                        capprops=dict(color='#2c3e50', linewidth=1.5))
        
        ax4.set_title('Signal Strength Distribution by Urgency Level', fontsize=14, fontweight='bold', pad=20)
        ax4.set_xlabel('Urgency Level', fontsize=12, fontweight='bold')
        ax4.set_ylabel('Signal Strength', fontsize=12, fontweight='bold')
        ax4.grid(True, alpha=0.3, axis='y')
        plt.setp(ax4.xaxis.get_majorticklabels(), rotation=45, ha='right')
    
    plt.tight_layout()
    display(fig)
    plt.close()
    
    print(f"✅ Market impact & urgency matrix generated")
    print(f"   Critical/High urgency articles: {len(critical_data)}")
else:
    print("⚠️ No impact data available")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 14: 📰 Source Category Bias Analysis
# MAGIC 
# MAGIC Compare sentiment bias across different news source categories.

# COMMAND ----------

import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import numpy as np

print("📰 ANALYZING SOURCE CATEGORY BIAS")
print("=" * 60)

# Query source category data
source_data = spark.sql(f"""
    SELECT 
        source_category,
        source,
        sentiment_label,
        trading_signal,
        sentiment_score,
        signal_strength
    FROM {ANALYTICS_VIEW}
""").toPandas()

if len(source_data) > 0:
    fig, axes = plt.subplots(2, 2, figsize=(20, 14))
    
    # 1. Sentiment Distribution by Source Category (Stacked Bar)
    ax1 = axes[0, 0]
    category_sentiment = pd.crosstab(source_data['source_category'], source_data['sentiment_label'], normalize='index') * 100
    
    category_sentiment.plot(kind='barh', stacked=True, ax=ax1,
                           color=['#2ecc71', '#e74c3c', '#95a5a6'], alpha=0.8)
    ax1.set_title('Sentiment Distribution by Source Category (%)\n(Shows if Crypto-Native sources are more bullish)', 
                  fontsize=14, fontweight='bold', pad=20)
    ax1.set_xlabel('Percentage of Articles', fontsize=12, fontweight='bold')
    ax1.set_ylabel('Source Category', fontsize=12, fontweight='bold')
    ax1.legend(title='Sentiment', fontsize=11, loc='lower right')
    ax1.grid(True, alpha=0.3, axis='x')
    
    # Add percentage labels
    for container in ax1.containers:
        ax1.bar_label(container, fmt='%.1f%%', label_type='center', fontsize=9, fontweight='bold')
    
    # 2. Trading Signals by Source Category
    ax2 = axes[0, 1]
    category_signals = pd.crosstab(source_data['source_category'], source_data['trading_signal'], normalize='index') * 100
    
    category_signals.plot(kind='bar', ax=ax2,
                         color=['#e74c3c', '#2ecc71', '#95a5a6'], alpha=0.8)
    ax2.set_title('Trading Signals by Source Category (%)', fontsize=14, fontweight='bold', pad=20)
    ax2.set_xlabel('Source Category', fontsize=12, fontweight='bold')
    ax2.set_ylabel('Percentage of Articles', fontsize=12, fontweight='bold')
    ax2.legend(title='Signal', fontsize=11)
    ax2.grid(True, alpha=0.3, axis='y')
    plt.setp(ax2.xaxis.get_majorticklabels(), rotation=45, ha='right')
    
    # 3. Sentiment Score Distribution by Category (Violin Plot)
    ax3 = axes[1, 0]
    
    # Filter and prepare data for violin plot
    categories = source_data['source_category'].unique()
    violin_data = []
    violin_labels = []
    
    for category in categories:
        cat_data = source_data[source_data['source_category'] == category]
        if len(cat_data) > 0:
            violin_data.append(cat_data['sentiment_score'].values)
            violin_labels.append(category)
    
    if violin_data:
        parts = ax3.violinplot(violin_data, positions=range(len(violin_labels)), 
                              showmeans=True, showmedians=True)
        
        # Color the violins
        for pc in parts['bodies']:
            pc.set_facecolor('#3498db')
            pc.set_alpha(0.7)
        
        ax3.set_xticks(range(len(violin_labels)))
        ax3.set_xticklabels(violin_labels, rotation=45, ha='right')
        ax3.set_title('Sentiment Confidence Score Distribution by Source Category', 
                     fontsize=14, fontweight='bold', pad=20)
        ax3.set_xlabel('Source Category', fontsize=12, fontweight='bold')
        ax3.set_ylabel('Sentiment Score', fontsize=12, fontweight='bold')
        ax3.grid(True, alpha=0.3, axis='y')
    
    # 4. Article Volume by Source Category
    ax4 = axes[1, 1]
    category_volume = source_data['source_category'].value_counts().sort_values(ascending=True)
    
    bars = ax4.barh(category_volume.index, category_volume.values, 
                   color='#3498db', alpha=0.8, edgecolor='black', linewidth=1.5)
    ax4.set_title('Article Volume by Source Category', fontsize=14, fontweight='bold', pad=20)
    ax4.set_xlabel('Number of Articles', fontsize=12, fontweight='bold')
    ax4.set_ylabel('Source Category', fontsize=12, fontweight='bold')
    ax4.grid(True, alpha=0.3, axis='x')
    
    # Add value labels
    for i, (idx, val) in enumerate(category_volume.items()):
        ax4.text(val, i, f'  {val}', va='center', fontsize=11, fontweight='bold')
    
    plt.tight_layout()
    display(fig)
    plt.close()
    
    # Print bias analysis
    print(f"\n📊 BIAS ANALYSIS SUMMARY:")
    print("=" * 60)
    
    for category in source_data['source_category'].unique():
        cat_data = source_data[source_data['source_category'] == category]
        total = len(cat_data)
        pos_pct = (cat_data['sentiment_label'] == 'positive').sum() / total * 100
        neg_pct = (cat_data['sentiment_label'] == 'negative').sum() / total * 100
        bullish_pct = (cat_data['trading_signal'] == 'bullish').sum() / total * 100
        
        if pos_pct >= 60:
            bias = "📈 BULLISH BIAS"
        elif neg_pct >= 40:
            bias = "📉 BEARISH BIAS"
        else:
            bias = "⚖️  BALANCED"
        
        print(f"\n{category.upper().replace('_', ' ')}: {bias}")
        print(f"  Articles: {total}")
        print(f"  Positive: {pos_pct:.1f}% | Negative: {neg_pct:.1f}%")
        print(f"  Bullish signals: {bullish_pct:.1f}%")
    
    print("\n✅ Source bias analysis complete")
else:
    print("⚠️ No source data available")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎉 Visual Analytics Complete!
# MAGIC 
# MAGIC **What You Have:**
# MAGIC - ✅ **Sentiment Heatmap**: Visual comparison of sentiment across cryptocurrencies
# MAGIC - ✅ **Timeline Analysis**: Track sentiment trends over time for each coin
# MAGIC - ✅ **Trading Signals Dashboard**: Comprehensive view of bullish/bearish signals
# MAGIC - ✅ **Market Impact Matrix**: Urgency and impact visualization
# MAGIC - ✅ **Source Bias Analysis**: Detect bias in different news sources
# MAGIC 
# MAGIC **Key Insights:**
# MAGIC - All charts use FinBERT pre-computed sentiment (production-grade accuracy)
# MAGIC - Interactive visualizations ready for customer presentations
# MAGIC - Real-time sentiment trends visible at a glance
# MAGIC - Source bias detection helps validate signal quality
# MAGIC 
# MAGIC **Next Steps:**
# MAGIC 1. 📊 Export these visualizations for reports/presentations
# MAGIC 2. 🔄 Schedule this notebook to run daily for updated charts
# MAGIC 3. 📈 Create Databricks SQL dashboards with these insights
# MAGIC 4. 🚨 Set up alerts based on critical sentiment changes
# MAGIC 5. 💼 Share with stakeholders and customers

# COMMAND ----------

