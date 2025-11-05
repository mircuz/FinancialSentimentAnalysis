"""
Crypto News Scraper
Legal, ethical crypto news aggregator using RSS feeds and public APIs
- Uses RSS content only (no web scraping)
- No API keys required
- Free and fast
"""

import requests
import feedparser
from datetime import datetime
from typing import List, Dict, Optional
import time
import logging
from dateutil import parser as date_parser
from tqdm import tqdm
import json
from pathlib import Path

# Import centralized configuration
try:
    from .config_loader import load_news_sources
    CONFIG_AVAILABLE = True
except (ImportError, ValueError):
    # Fallback for direct script execution
    try:
        import sys
        sys.path.insert(0, str(Path(__file__).parent))
        from config_loader import load_news_sources
        CONFIG_AVAILABLE = True
    except ImportError:
        CONFIG_AVAILABLE = False
        logger.warning("⚠️ Could not import config_loader, using fallback configuration")

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class CryptoNewsScraper:
    """
    Legal and ethical crypto news aggregator.
    Uses RSS feeds (designed for syndication) and public APIs only.
    No web scraping, no API keys required.
    
    Sources are now loaded from centralized config/news_sources.yml
    """
    
    def __init__(self, config_path: Optional[str] = None, delay_between_requests: float = 1.0, timeout: int = 30):
        """
        Initialize scraper
        
        Args:
            config_path: Optional path to news_sources.yml config file
            delay_between_requests: Delay in seconds between requests (rate limiting)
            timeout: Request timeout in seconds
        """
        # Load sources from centralized config
        if CONFIG_AVAILABLE:
            try:
                self._source_config = load_news_sources(config_path)
                self.NEWS_SOURCES = self._build_news_sources_dict()
                logger.info(f"✅ Loaded {len(self.NEWS_SOURCES)} sources from config")
            except Exception as e:
                logger.warning(f"⚠️ Could not load config, using fallback: {e}")
                self.NEWS_SOURCES = self._get_fallback_sources()
                self._source_config = None
        else:
            logger.warning("⚠️ Config loader not available, using fallback sources")
            self.NEWS_SOURCES = self._get_fallback_sources()
            self._source_config = None
    
    def _build_news_sources_dict(self) -> Dict:
        """Build NEWS_SOURCES dictionary from YAML config"""
        sources = {}
        for source_id, config in self._source_config.get_all_sources(enabled_only=True).items():
            sources[source_id] = {
                'name': config['name'],
                'type': 'rss',
                'url': config['url'],
                'category': config['category']
            }
        return sources
    
    def _get_fallback_sources(self) -> Dict:
        """Fallback sources if config file is not available"""
        return {
        # === CRYPTO-NATIVE SOURCES (RSS feeds are designed for syndication) ===
        # Note: CoinDesk removed - not well archived on Archive.org for historical data
        'cryptoslate': {
            'name': 'CryptoSlate',
            'type': 'rss',
            'url': 'https://cryptoslate.com/feed/',
            'category': 'crypto_native'
        },
        'newsbtc': {
            'name': 'NewsBTC',
            'type': 'rss',
            'url': 'https://www.newsbtc.com/feed/',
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
        'bitcoinist': {
            'name': 'Bitcoinist',
            'type': 'rss',
            'url': 'https://bitcoinist.com/feed/',
            'category': 'crypto_native'
        },
        
        # === MAINSTREAM FINANCIAL NEWS (RSS available, more balanced) ===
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
        
        # === GOVERNMENT/PUBLIC SOURCES (Public data, safe to use) ===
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
        
        # Initialize scraper settings
        self.delay = delay_between_requests
        self.timeout = timeout
        
        # Configure requests session with proper headers
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (compatible; CryptoNewsAggregator/1.0)',
            'Accept': 'application/json,text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
        })
    
    def fetch_rss_feed(self, rss_url: str) -> Optional[feedparser.FeedParserDict]:
        """
        Fetch and parse RSS feed using feedparser with better error handling.
        
        Args:
            rss_url: URL of the RSS feed
            
        Returns:
            Parsed feed or None if error
        """
        try:
            logger.info(f"Fetching RSS feed: {rss_url}")
            
            # First try to fetch with requests to handle redirects better
            try:
                response = self.session.get(rss_url, timeout=self.timeout, allow_redirects=True)
                response.raise_for_status()
                feed = feedparser.parse(response.content)
            except Exception:
                # Fallback to direct feedparser parsing
                feed = feedparser.parse(rss_url)
            
            if feed.bozo and feed.bozo_exception:
                # Only warn if there are no entries
                if not feed.entries:
                    logger.warning(f"RSS feed parsing issue for {rss_url}: {feed.bozo_exception}")
                    logger.warning("No entries found, this feed may be temporarily unavailable")
                else:
                    # Feed has entries despite bozo flag, just log debug
                    logger.debug(f"Minor RSS parsing warning for {rss_url}: {feed.bozo_exception}")
                    logger.info(f"Found {len(feed.entries)} entries despite parsing warning")
            
            return feed
        
        except Exception as e:
            logger.error(f"Error fetching RSS feed {rss_url}: {e}")
            return None
    
    def parse_date(self, date_string: str) -> Optional[str]:
        """
        Parse various date formats to ISO format.
        
        Args:
            date_string: Date string in various formats
            
        Returns:
            ISO formatted date string or None
        """
        try:
            if not date_string:
                return None
            
            # Use dateutil parser for robust date parsing
            parsed_date = date_parser.parse(date_string)
            return parsed_date.isoformat()
        
        except Exception as e:
            logger.debug(f"Could not parse date '{date_string}': {e}")
            return None
    
    def scrape_rss_source(self, source_key: str, max_articles: Optional[int] = None,
                          since_timestamp: Optional[datetime] = None) -> List[Dict]:
        """
        Get articles from RSS feed (uses RSS content only, no web scraping).
        
        Args:
            source_key: Key from NEWS_SOURCES dict
            max_articles: Maximum number of articles to get (None = all)
            since_timestamp: Only fetch articles published after this timestamp (for incremental fetching)
            
        Returns:
            List of article dictionaries
        """
        source_config = self.NEWS_SOURCES.get(source_key)
        if not source_config:
            logger.error(f"Unknown source: {source_key}")
            return []
        
        logger.info(f"Fetching {source_config['name']}...")
        
        # Fetch RSS feed
        feed = self.fetch_rss_feed(source_config['url'])
        if not feed or not feed.entries:
            logger.warning(f"No entries found in {source_config['name']} RSS feed")
            return []
        
        articles = []
        entries = feed.entries[:max_articles] if max_articles else feed.entries
        
        logger.info(f"Found {len(entries)} articles in RSS feed")
        if since_timestamp:
            logger.info(f"Filtering articles published after {since_timestamp.isoformat()}")
        
        # Process each entry
        for entry in tqdm(entries, desc=f"Processing {source_config['name']}", unit="article"):
            try:
                # Extract article info from RSS (no web scraping)
                url = entry.get('link', entry.get('id', ''))
                if not url:
                    continue
                
                # Get info from RSS feed only
                title = entry.get('title', 'Untitled')
                published = entry.get('published', entry.get('updated', ''))
                author = entry.get('author', None)
                
                # Parse publication date for filtering
                publication_date = self.parse_date(published)
                
                # Skip if article is older than since_timestamp
                if since_timestamp and publication_date:
                    try:
                        article_dt = datetime.fromisoformat(publication_date)
                        if article_dt <= since_timestamp:
                            logger.debug(f"Skipping old article: {title[:50]}... ({publication_date})")
                            continue
                    except (ValueError, TypeError) as e:
                        logger.debug(f"Could not compare dates for filtering: {e}")
                
                # Try multiple RSS content fields (in order of preference)
                text_content = ''
                
                # 1. Try content:encoded (full article content in some RSS feeds)
                if hasattr(entry, 'content') and entry.content:
                    text_content = entry.content[0].value if isinstance(entry.content, list) else str(entry.content)
                
                # 2. Try summary (most common)
                if not text_content:
                    text_content = entry.get('summary', '')
                
                # 3. Try description (fallback)
                if not text_content:
                    text_content = entry.get('description', '')
                
                # Clean HTML tags if present (RSS often has HTML in content)
                import re
                if text_content:
                    text_content = re.sub(r'<[^>]+>', '', text_content)  # Remove HTML tags
                    text_content = re.sub(r'\s+', ' ', text_content).strip()  # Clean whitespace
                
                # 4. If empty or very short after cleaning, use title as text (better than nothing for sentiment)
                if not text_content or len(text_content.strip()) < 50:
                    # For very short/empty content, use title (always better than empty for sentiment analysis)
                    if text_content and text_content.strip():
                        text_content = f"{title}. {text_content}".strip()
                    else:
                        # Completely empty - just use title
                        text_content = title
                
                summary = entry.get('summary', entry.get('description', ''))
                
                # Use RSS content only (this is legal - RSS is designed for syndication)
                article = {
                    'source': source_config['name'],
                    'source_key': source_key,
                    'title': title,
                    'url': url,
                    'text': text_content,  # Enhanced text extraction from RSS
                    'description': summary,
                    'author': author,
                    'publication_date': publication_date,
                    'word_count': len(text_content.split()) if text_content else 0,
                    'scraped_at': datetime.now().isoformat()
                }
                
                articles.append(article)
                logger.debug(f"✓ Processed: {title[:60]}...")
                
                # Rate limiting
                time.sleep(self.delay)
            
            except Exception as e:
                logger.error(f"Error processing entry: {e}")
                continue
        
        logger.info(f"Successfully processed {len(articles)} articles from {source_config['name']}")
        return articles
    
    def scrape_all_sources(self, max_articles_per_source: Optional[int] = 10, 
                          categories: Optional[List[str]] = None,
                          since_timestamp: Optional[datetime] = None) -> Dict:
        """
        Get articles from all configured sources.
        
        Args:
            max_articles_per_source: Max articles per source (None = all)
            categories: List of categories to include (None = all)
                       Options: 'crypto_native', 'mainstream_financial', 
                               'macro_economic', 'regulatory', 'business_analysis'
            since_timestamp: Only fetch articles published after this timestamp (for incremental fetching)
            
        Returns:
            Dictionary with articles organized by source
        """
        logger.info("Starting crypto news aggregation...")
        logger.info(f"Max articles per source: {max_articles_per_source or 'unlimited'}")
        logger.info("Using RSS feeds only (no web scraping) - legal and fast!")
        if since_timestamp:
            logger.info(f"Incremental mode: fetching articles since {since_timestamp.isoformat()}")
        
        # Filter sources by category if specified
        sources_to_fetch = {}
        if categories:
            logger.info(f"Filtering by categories: {', '.join(categories)}")
            for key, config in self.NEWS_SOURCES.items():
                if config.get('category') in categories:
                    sources_to_fetch[key] = config
        else:
            sources_to_fetch = self.NEWS_SOURCES
        
        all_articles = {
            'scraped_at': datetime.now().isoformat(),
            'sources_count': len(sources_to_fetch),
            'categories_used': categories or 'all',
            'method': 'RSS feeds only (no web scraping)',
            'articles_by_source': {},
            'articles_by_category': {},
            'all_articles': []
        }
        
        # Fetch from each source
        for source_key in sources_to_fetch.keys():
            articles = self.scrape_rss_source(source_key, max_articles_per_source, since_timestamp)
            all_articles['articles_by_source'][source_key] = articles
            all_articles['all_articles'].extend(articles)
            
            # Group by category
            category = self.NEWS_SOURCES[source_key].get('category', 'unknown')
            if category not in all_articles['articles_by_category']:
                all_articles['articles_by_category'][category] = []
            all_articles['articles_by_category'][category].extend(articles)
        
        # Summary statistics
        total_articles = len(all_articles['all_articles'])
        all_articles['total_articles'] = total_articles
        
        logger.info(f"\n{'='*60}")
        logger.info(f"Aggregation Complete!")
        logger.info(f"{'='*60}")
        logger.info(f"Total articles: {total_articles}")
        
        # Show breakdown by category
        logger.info(f"\nArticles by category:")
        for category, articles in all_articles['articles_by_category'].items():
            logger.info(f"  {category}: {len(articles)} articles")
        
        logger.info(f"\nArticles by source:")
        for source_key, articles in all_articles['articles_by_source'].items():
            source_name = self.NEWS_SOURCES[source_key]['name']
            category = self.NEWS_SOURCES[source_key].get('category', 'unknown')
            logger.info(f"  {source_name} [{category}]: {len(articles)} articles")
        
        return all_articles
    
    def save_to_json(self, data: Dict, output_path: str = "scraped_news.json"):
        """
        Save aggregated data to JSON file.
        
        Args:
            data: Articles data
            output_path: Output file path
        """
        output_file = Path(output_path)
        output_file.parent.mkdir(parents=True, exist_ok=True)
        
        with open(output_file, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        
        logger.info(f"Saved results to: {output_file}")
        return str(output_file)


def scrape_crypto_news(
    max_articles_per_source: Optional[int] = 10,
    save_to_file: bool = True,
    output_path: str = "scraped_crypto_news.json"
) -> Dict:
    """
    Convenience function to aggregate crypto news from all sources.
    
    Args:
        max_articles_per_source: Maximum articles per source (None = all)
        save_to_file: Whether to save results to JSON file
        output_path: Output file path if saving
        
    Returns:
        Dictionary with articles
    """
    scraper = CryptoNewsScraper(delay_between_requests=0.5)  # Faster since no scraping
    results = scraper.scrape_all_sources(max_articles_per_source)
    
    if save_to_file:
        scraper.save_to_json(results, output_path)
    
    return results
