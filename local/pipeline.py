#!/usr/bin/env python3
"""
Local Financial News Sentiment Analysis Pipeline

Mirrors Databricks functionality for local deployment:
1. Ingest news (historical or incremental)
2. Analyze sentiment with FinBERT
3. Store results in Redis

Usage:
    # Historical mode (one-time backfill)
    python local_pipeline.py --mode historical --from-date 2025-01-01 --to-date 2025-11-05
    
    # Incremental mode (scheduled/continuous)
    python local_pipeline.py --mode incremental
    
    # With custom config
    python local_pipeline.py --mode incremental --config config/redis_config.yml
"""

import argparse
import logging
import sys
import json
import redis
import yaml
from pathlib import Path
from datetime import datetime, timezone, date
from typing import List, Dict, Optional
import hashlib

# Import local modules
from src.config_loader import load_news_sources
from src.crypto_news_scraper import CryptoNewsScraper
from src.crypto_news_analyzer import CryptoNewsAnalyzer
from src.web_scraper_historical import scrape_historical_news_free

# ============================================================================
# CONFIGURATION
# ============================================================================

class Config:
    """Configuration loader for pipeline."""
    
    def __init__(self, config_path: str = "config/redis_config.yml"):
        self.config_path = Path(config_path)
        self.config = self._load_config()
        
        # Set up logging
        self._setup_logging()
    
    def _load_config(self) -> dict:
        """Load configuration from YAML."""
        try:
            with open(self.config_path, 'r') as f:
                return yaml.safe_load(f)
        except FileNotFoundError:
            logging.warning(f"Config file not found: {self.config_path}, using defaults")
            return self._default_config()
    
    def _default_config(self) -> dict:
        """Default configuration."""
        return {
            'redis': {
                'host': 'localhost',
                'port': 6379,
                'db': 0,
                'password': None,
                'decode_responses': True,
                'keys': {
                    'raw_articles': 'news:raw:{article_id}',
                    'analyzed_articles': 'news:analyzed:{article_id}',
                    'state': 'pipeline:state',
                    'stats': 'pipeline:stats:{date}'
                },
                'ttl': {
                    'raw_articles': 2592000,
                    'analyzed_articles': 7776000,
                    'state': None,
                    'stats': 7776000
                }
            },
            'pipeline': {
                'batch_size': 50,
                'save_raw_articles': True,
                'run_sentiment_analysis': True,
                'save_analyzed_articles': True,
                'log_level': 'INFO',
                'log_to_file': True,
                'log_file': 'logs/pipeline.log'
            }
        }
    
    def _setup_logging(self):
        """Configure logging."""
        log_level = self.config['pipeline'].get('log_level', 'INFO')
        log_to_file = self.config['pipeline'].get('log_to_file', True)
        log_file = self.config['pipeline'].get('log_file', 'logs/pipeline.log')
        
        handlers = [logging.StreamHandler(sys.stdout)]
        
        if log_to_file:
            Path(log_file).parent.mkdir(parents=True, exist_ok=True)
            handlers.append(logging.FileHandler(log_file))
        
        logging.basicConfig(
            level=getattr(logging, log_level),
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=handlers
        )
    
    def get_redis_config(self) -> dict:
        """Get Redis connection configuration."""
        return self.config['redis']
    
    def get_pipeline_config(self) -> dict:
        """Get pipeline configuration."""
        return self.config['pipeline']

# ============================================================================
# REDIS STORAGE MANAGER
# ============================================================================

class RedisStorageManager:
    """Manages data storage in Redis."""
    
    def __init__(self, config: dict):
        self.config = config
        self.redis_client = self._connect()
        self.logger = logging.getLogger(__name__)
    
    def _connect(self) -> redis.Redis:
        """Connect to Redis."""
        try:
            client = redis.Redis(
                host=self.config['host'],
                port=self.config['port'],
                db=self.config['db'],
                password=self.config['password'],
                socket_timeout=self.config.get('socket_timeout', 5),
                socket_connect_timeout=self.config.get('socket_connect_timeout', 5),
                decode_responses=self.config.get('decode_responses', True)
            )
            # Test connection
            client.ping()
            self.logger.info(f"✅ Connected to Redis at {self.config['host']}:{self.config['port']}")
            return client
        except redis.ConnectionError as e:
            self.logger.error(f"❌ Failed to connect to Redis: {e}")
            raise
    
    def save_raw_article(self, article: dict):
        """Save raw article to Redis."""
        key_template = self.config['keys']['raw_articles']
        key = key_template.format(article_id=article['article_id'])
        ttl = self.config['ttl'].get('raw_articles')
        
        self.redis_client.set(key, json.dumps(article, default=str))
        if ttl:
            self.redis_client.expire(key, ttl)
    
    def save_analyzed_article(self, article: dict):
        """Save analyzed article (with sentiment) to Redis."""
        key_template = self.config['keys']['analyzed_articles']
        key = key_template.format(article_id=article['article_id'])
        ttl = self.config['ttl'].get('analyzed_articles')
        
        self.redis_client.set(key, json.dumps(article, default=str))
        if ttl:
            self.redis_client.expire(key, ttl)
        
        # Also add to sorted set for time-based queries
        score = article.get('publication_date', datetime.now()).timestamp()
        self.redis_client.zadd('news:timeline', {article['article_id']: score})
    
    def get_last_fetch_timestamp(self, default: str = "2025-01-01T00:00:00") -> datetime:
        """Get last fetch timestamp from Redis."""
        state_key = self.config['keys']['state']
        state_json = self.redis_client.get(state_key)
        
        if state_json:
            state = json.loads(state_json)
            return datetime.fromisoformat(state['last_fetch_timestamp'])
        else:
            return datetime.fromisoformat(default)
    
    def update_last_fetch_timestamp(self, timestamp: datetime, articles_fetched: int, metadata: dict = None):
        """Update last fetch timestamp in Redis."""
        state_key = self.config['keys']['state']
        state = {
            'last_fetch_timestamp': timestamp.isoformat(),
            'last_fetch_utc': timestamp.astimezone(timezone.utc).isoformat(),
            'articles_fetched': articles_fetched,
            'metadata': metadata or {},
            'updated_at': datetime.now(timezone.utc).isoformat()
        }
        
        self.redis_client.set(state_key, json.dumps(state, default=str))
        self.logger.info(f"✅ Updated pipeline state: {articles_fetched} articles")
    
    def save_stats(self, stats: dict):
        """Save daily statistics."""
        today = date.today().isoformat()
        key_template = self.config['keys']['stats']
        key = key_template.format(date=today)
        ttl = self.config['ttl'].get('stats')
        
        self.redis_client.set(key, json.dumps(stats, default=str))
        if ttl:
            self.redis_client.expire(key, ttl)
    
    def get_article_count(self) -> int:
        """Get total number of analyzed articles."""
        return self.redis_client.zcard('news:timeline')
    
    def close(self):
        """Close Redis connection."""
        self.redis_client.close()

# ============================================================================
# PIPELINE
# ============================================================================

class LocalPipeline:
    """Main pipeline for local deployment."""
    
    def __init__(self, config: Config):
        self.config = config
        self.logger = logging.getLogger(__name__)
        
        # Initialize components
        self.storage = RedisStorageManager(config.get_redis_config())
        self.scraper = CryptoNewsScraper()
        self.analyzer = None  # Lazy load (heavy model)
        
        # Load news sources
        try:
            self.news_config = load_news_sources()
            self.sources = self.news_config.get_source_list(enabled_only=True)
            self.logger.info(f"✅ Loaded {len(self.sources)} news sources from config")
        except Exception as e:
            self.logger.warning(f"⚠️ Could not load news sources config: {e}")
            self.sources = [
                'cryptoslate', 'newsbtc', 'cointelegraph', 'decrypt',
                'bitcoinmagazine', 'bitcoinist', 'cnbc_crypto', 'marketwatch',
                'yahoo_finance', 'fed_news', 'sec_news', 'guardian_business'
            ]
    
    def _load_analyzer(self):
        """Lazy load the sentiment analyzer (heavy model)."""
        if self.analyzer is None:
            self.logger.info("🤖 Loading FinBERT model...")
            self.analyzer = CryptoNewsAnalyzer()
            self.logger.info("✅ FinBERT model loaded")
    
    def run_historical(self, from_date: str, to_date: str, max_snapshots: int = 30):
        """Run historical data ingestion."""
        self.logger.info("=" * 60)
        self.logger.info(f"🚀 HISTORICAL MODE")
        self.logger.info(f"📅 Date range: {from_date} to {to_date}")
        self.logger.info(f"📰 Sources: {len(self.sources)}")
        self.logger.info(f"🔢 Max snapshots: {max_snapshots}")
        self.logger.info("=" * 60)
        
        start_time = datetime.now(timezone.utc)
        
        # Fetch historical articles
        self.logger.info("\n📥 Fetching historical articles...")
        articles = scrape_historical_news_free(
            from_date=from_date,
            to_date=to_date,
            sources=self.sources
        )
        
        self.logger.info(f"✅ Fetched {len(articles)} articles")
        
        # Process articles
        self._process_articles(articles)
        
        # Save stats
        elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
        self.logger.info(f"\n⏱️  Total time: {elapsed:.1f}s")
        self.logger.info("=" * 60)
    
    def run_incremental(self, default_start: str = "2025-01-01T00:00:00"):
        """Run incremental data ingestion."""
        self.logger.info("=" * 60)
        self.logger.info(f"🚀 INCREMENTAL MODE")
        self.logger.info("=" * 60)
        
        start_time = datetime.now(timezone.utc)
        
        # Get last fetch timestamp
        last_fetch = self.storage.get_last_fetch_timestamp(default_start)
        self.logger.info(f"\n📅 Fetching articles since: {last_fetch.isoformat()}")
        
        # Fetch new articles
        all_articles = []
        for source_id in self.sources:
            self.logger.info(f"📰 Scraping {source_id}...", end=" ")
            
            articles = self.scraper.scrape_rss_source(
                source_id,
                since_timestamp=last_fetch,
                max_articles=None
            )
            
            all_articles.extend(articles)
            self.logger.info(f"✓ {len(articles)} new articles")
        
        self.logger.info(f"\n✅ Fetched {len(all_articles)} total articles")
        
        # Process articles
        if len(all_articles) > 0:
            self._process_articles(all_articles)
            
            # Update state
            self.storage.update_last_fetch_timestamp(
                timestamp=start_time,
                articles_fetched=len(all_articles),
                metadata={'sources_count': len(self.sources)}
            )
        else:
            self.logger.info("⚠️ No new articles to process")
        
        elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
        self.logger.info(f"\n⏱️  Total time: {elapsed:.1f}s")
        self.logger.info("=" * 60)
    
    def _process_articles(self, articles: List[dict]):
        """Process articles: save raw, analyze sentiment, save analyzed."""
        pipeline_config = self.config.get_pipeline_config()
        
        # Save raw articles
        if pipeline_config.get('save_raw_articles', True):
            self.logger.info("\n💾 Saving raw articles to Redis...")
            for article in articles:
                self.storage.save_raw_article(article)
            self.logger.info(f"✅ Saved {len(articles)} raw articles")
        
        # Run sentiment analysis
        if pipeline_config.get('run_sentiment_analysis', True):
            self._load_analyzer()
            
            self.logger.info("\n🤖 Analyzing sentiment with FinBERT...")
            batch_size = pipeline_config.get('batch_size', 50)
            analyzed_count = 0
            
            for i in range(0, len(articles), batch_size):
                batch = articles[i:i + batch_size]
                
                for article in batch:
                    try:
                        # Analyze sentiment
                        sentiment = self.analyzer.analyze_sentiment(
                            article.get('content', '') or article.get('title', '')
                        )
                        
                        # Add sentiment to article
                        article['sentiment'] = sentiment['label']
                        article['sentiment_score'] = sentiment['score']
                        article['sentiment_scores'] = sentiment['scores']
                        article['analyzed_at'] = datetime.now(timezone.utc).isoformat()
                        
                        analyzed_count += 1
                        
                        if analyzed_count % 10 == 0:
                            self.logger.info(f"   Analyzed {analyzed_count}/{len(articles)}...")
                    
                    except Exception as e:
                        self.logger.error(f"   ⚠️ Error analyzing article: {e}")
                        continue
            
            self.logger.info(f"✅ Analyzed {analyzed_count} articles")
            
            # Save analyzed articles
            if pipeline_config.get('save_analyzed_articles', True):
                self.logger.info("\n💾 Saving analyzed articles to Redis...")
                for article in articles:
                    if 'sentiment' in article:
                        self.storage.save_analyzed_article(article)
                self.logger.info(f"✅ Saved {analyzed_count} analyzed articles")
            
            # Print sentiment distribution
            self._print_sentiment_stats(articles)
    
    def _print_sentiment_stats(self, articles: List[dict]):
        """Print sentiment statistics."""
        sentiments = {}
        for article in articles:
            if 'sentiment' in article:
                sentiment = article['sentiment']
                sentiments[sentiment] = sentiments.get(sentiment, 0) + 1
        
        if sentiments:
            self.logger.info("\n📊 Sentiment Distribution:")
            for sentiment, count in sorted(sentiments.items(), key=lambda x: x[1], reverse=True):
                percentage = (count / len(articles)) * 100
                self.logger.info(f"   {sentiment}: {count} ({percentage:.1f}%)")
    
    def close(self):
        """Clean up resources."""
        self.storage.close()

# ============================================================================
# MAIN
# ============================================================================

def main():
    parser = argparse.ArgumentParser(
        description='Local Financial News Sentiment Analysis Pipeline',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '--mode',
        choices=['historical', 'incremental'],
        required=True,
        help='Execution mode: historical (backfill) or incremental (new articles)'
    )
    
    parser.add_argument(
        '--from-date',
        type=str,
        help='Start date for historical mode (ISO format: 2025-01-01)'
    )
    
    parser.add_argument(
        '--to-date',
        type=str,
        help='End date for historical mode (ISO format: 2025-11-05)'
    )
    
    parser.add_argument(
        '--max-snapshots',
        type=int,
        default=30,
        help='Max snapshots per source for historical mode (default: 30)'
    )
    
    parser.add_argument(
        '--default-start',
        type=str,
        default='2025-01-01T00:00:00',
        help='Default start timestamp for incremental mode (default: 2025-01-01T00:00:00)'
    )
    
    parser.add_argument(
        '--config',
        type=str,
        default='config/redis_config.yml',
        help='Path to Redis config file (default: config/redis_config.yml)'
    )
    
    args = parser.parse_args()
    
    # Validate arguments
    if args.mode == 'historical':
        if not args.from_date or not args.to_date:
            parser.error("Historical mode requires --from-date and --to-date")
    
    # Load configuration
    config = Config(args.config)
    
    # Create and run pipeline
    pipeline = LocalPipeline(config)
    
    try:
        if args.mode == 'historical':
            pipeline.run_historical(
                from_date=args.from_date,
                to_date=args.to_date,
                max_snapshots=args.max_snapshots
            )
        else:
            pipeline.run_incremental(
                default_start=args.default_start
            )
    
    except KeyboardInterrupt:
        logging.info("\n⚠️ Pipeline interrupted by user")
    
    except Exception as e:
        logging.error(f"\n❌ Pipeline failed: {e}", exc_info=True)
        sys.exit(1)
    
    finally:
        pipeline.close()
        logging.info("\n✅ Pipeline completed")

if __name__ == '__main__':
    main()

