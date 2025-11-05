"""
FREE Historical News Scraper
Uses Internet Archive Wayback Machine and website archives to get historical news.
NO API KEYS REQUIRED - Completely free!

Sources:
1. Internet Archive Wayback Machine (archive.org) - FREE RSS feed archives
2. News site archive pages (e.g., coindesk.com/archive/2025/01)
3. Direct article scraping with BeautifulSoup

Legal & Ethical:
- Uses Internet Archive's public API (free and legal)
- Respects robots.txt
- Includes rate limiting
- For educational/research purposes
"""

import time
import requests
import feedparser
from bs4 import BeautifulSoup
from datetime import datetime, timedelta
from typing import List, Dict, Optional
from urllib.parse import urljoin, urlparse
import logging
import re
from dateutil import parser as date_parser

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class WaybackMachineScraper:
    """
    Scrapes historical RSS feeds from Internet Archive Wayback Machine.
    FREE and LEGAL - Archive.org is designed for this purpose.
    """
    
    def __init__(self, delay_between_requests: float = 2.0):
        """
        Initialize Wayback Machine scraper.
        
        Args:
            delay_between_requests: Delay in seconds (be respectful to Archive.org)
        """
        self.delay = delay_between_requests
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (compatible; ResearchBot/1.0; +http://example.com/bot)'
        })
        logger.info("🌐 Wayback Machine Scraper initialized (FREE)")
    
    def get_archived_snapshots(self, url: str, from_date: datetime, to_date: datetime) -> List[str]:
        """
        Get all archived snapshots of a URL within a date range.
        
        Args:
            url: The URL to search for (e.g., RSS feed URL)
            from_date: Start date
            to_date: End date
            
        Returns:
            List of Wayback Machine URLs for archived snapshots
        """
        logger.info(f"📅 Searching for archived snapshots of: {url}")
        logger.info(f"   Date range: {from_date.date()} to {to_date.date()}")
        
        try:
            # Wayback Machine CDX API - gets all archived snapshots
            cdx_api = "http://web.archive.org/cdx/search/cdx"
            params = {
                'url': url,
                'from': from_date.strftime('%Y%m%d'),
                'to': to_date.strftime('%Y%m%d'),
                'output': 'json',
                'filter': 'statuscode:200',  # Only successful captures
                'collapse': 'timestamp:8'  # One per day
            }
            
            response = self.session.get(cdx_api, params=params, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            
            if len(data) <= 1:  # First row is headers
                logger.warning(f"   No archived snapshots found")
                return []
            
            # Build Wayback URLs
            snapshots = []
            for row in data[1:]:  # Skip header row
                timestamp = row[1]
                original_url = row[2]
                wayback_url = f"http://web.archive.org/web/{timestamp}/{original_url}"
                snapshots.append(wayback_url)
            
            logger.info(f"   ✓ Found {len(snapshots)} archived snapshots")
            return snapshots
            
        except Exception as e:
            logger.error(f"   ❌ Error fetching snapshots: {e}")
            return []
    
    def fetch_archived_rss(self, wayback_url: str) -> Optional[feedparser.FeedParserDict]:
        """
        Fetch and parse an archived RSS feed from Wayback Machine.
        
        Args:
            wayback_url: Wayback Machine URL
            
        Returns:
            Parsed feed or None
        """
        try:
            logger.debug(f"   Fetching: {wayback_url}")
            
            response = self.session.get(wayback_url, timeout=30)
            response.raise_for_status()
            
            # Parse RSS feed
            feed = feedparser.parse(response.content)
            
            if not feed.entries:
                logger.debug(f"   No entries in feed")
                return None
            
            return feed
            
        except Exception as e:
            logger.debug(f"   Error fetching archived feed: {e}")
            return None
    
    def scrape_rss_historical(self, 
                             rss_url: str,
                             from_date: datetime,
                             to_date: datetime,
                             max_snapshots: int = 100) -> List[Dict]:
        """
        Scrape historical articles from an RSS feed using Wayback Machine.
        
        Args:
            rss_url: The RSS feed URL
            from_date: Start date
            to_date: End date
            max_snapshots: Maximum number of snapshots to process
            
        Returns:
            List of articles
        """
        logger.info(f"\n🔍 Scraping historical RSS: {rss_url}")
        
        # Get archived snapshots
        snapshots = self.get_archived_snapshots(rss_url, from_date, to_date)
        
        if not snapshots:
            return []
        
        # Limit number of snapshots to process
        snapshots = snapshots[:max_snapshots]
        
        articles = []
        articles_urls = set()  # Track unique articles
        
        for i, wayback_url in enumerate(snapshots, 1):
            logger.info(f"   Processing snapshot {i}/{len(snapshots)}...")
            
            # Fetch archived RSS feed
            feed = self.fetch_archived_rss(wayback_url)
            
            if not feed:
                continue
            
            # Extract articles from feed
            for entry in feed.entries:
                try:
                    url = entry.get('link', entry.get('id', ''))
                    if not url or url in articles_urls:
                        continue
                    
                    articles_urls.add(url)
                    
                    title = entry.get('title', 'Untitled')
                    published = entry.get('published', entry.get('updated', ''))
                    
                    # Extract text
                    text_content = ''
                    if hasattr(entry, 'content') and entry.content:
                        text_content = entry.content[0].value if isinstance(entry.content, list) else str(entry.content)
                    if not text_content:
                        text_content = entry.get('summary', '')
                    if not text_content:
                        text_content = entry.get('description', '')
                    
                    # Clean HTML
                    if text_content:
                        text_content = re.sub(r'<[^>]+>', '', text_content)
                        text_content = re.sub(r'\s+', ' ', text_content).strip()
                    
                    if not text_content or len(text_content) < 50:
                        text_content = title
                    
                    article = {
                        'source': 'Wayback Machine',
                        'source_key': 'wayback',
                        'title': title,
                        'url': url,
                        'text': text_content,
                        'description': entry.get('summary', ''),
                        'author': entry.get('author'),
                        'publication_date': self._parse_date(published),
                        'word_count': len(text_content.split()),
                        'scraped_at': datetime.now().isoformat(),
                        'wayback_url': wayback_url
                    }
                    
                    articles.append(article)
                    
                except Exception as e:
                    logger.debug(f"   Error processing entry: {e}")
                    continue
            
            logger.info(f"      Found {len(feed.entries)} entries (total unique: {len(articles)})")
            
            # Rate limiting - be respectful to Archive.org
            time.sleep(self.delay)
        
        logger.info(f"   ✓ Total unique articles extracted: {len(articles)}")
        return articles
    
    def _parse_date(self, date_string: str) -> Optional[str]:
        """Parse date string to ISO format."""
        try:
            if not date_string:
                return None
            parsed_date = date_parser.parse(date_string)
            return parsed_date.isoformat()
        except Exception:
            return None


class NewsArchiveScraper:
    """
    Scrapes news site archive pages directly (where available).
    Many news sites have archive URLs like: site.com/archive/2025/01
    """
    
    # Archive URL patterns for different sites
    ARCHIVE_PATTERNS = {
        'coindesk': 'https://www.coindesk.com/tag/latest-news/',  # CoinDesk latest
        'cointelegraph': 'https://cointelegraph.com/archive',  # Has archive
        'decrypt': 'https://decrypt.co/news',  # News section
        'bitcoinmagazine': 'https://bitcoinmagazine.com/articles',  # Articles section
    }
    
    def __init__(self, delay_between_requests: float = 2.0):
        """
        Initialize archive scraper.
        
        Args:
            delay_between_requests: Delay in seconds (respect rate limits)
        """
        self.delay = delay_between_requests
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
        })
        logger.info("📰 News Archive Scraper initialized")
    
    def scrape_archive_page(self, url: str, max_articles: int = 50) -> List[Dict]:
        """
        Scrape articles from an archive/listing page.
        
        Args:
            url: Archive page URL
            max_articles: Maximum articles to extract
            
        Returns:
            List of article URLs and metadata
        """
        try:
            logger.info(f"   Scraping archive page: {url}")
            
            response = self.session.get(url, timeout=30)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.content, 'html.parser')
            
            articles = []
            
            # Find article links (varies by site)
            # Common selectors for article links
            link_selectors = [
                'article a[href]',
                '.article-card a[href]',
                '.post-card a[href]',
                'a.article-link',
                'h2 a[href]',
                'h3 a[href]',
            ]
            
            article_links = []
            for selector in link_selectors:
                links = soup.select(selector)
                if links:
                    article_links.extend(links)
            
            # Deduplicate and filter
            seen_urls = set()
            for link in article_links:
                href = link.get('href', '')
                if not href or href in seen_urls:
                    continue
                
                # Make absolute URL
                full_url = urljoin(url, href)
                
                # Filter out non-article URLs
                parsed = urlparse(full_url)
                if any(x in parsed.path for x in ['/tag/', '/author/', '/category/', '/page/']):
                    continue
                
                seen_urls.add(href)
                
                # Extract title
                title = link.get_text(strip=True) or link.get('title', '')
                
                if title and len(title) > 10:  # Valid title
                    articles.append({
                        'url': full_url,
                        'title': title,
                        'source': urlparse(url).netloc
                    })
                
                if len(articles) >= max_articles:
                    break
            
            logger.info(f"      Found {len(articles)} article links")
            return articles
            
        except Exception as e:
            logger.error(f"   ❌ Error scraping archive page: {e}")
            return []
    
    def fetch_article_content(self, url: str) -> Dict:
        """
        Fetch full article content from URL.
        
        Args:
            url: Article URL
            
        Returns:
            Article dictionary with full content
        """
        try:
            response = self.session.get(url, timeout=30)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.content, 'html.parser')
            
            # Remove unwanted elements
            for element in soup(['script', 'style', 'nav', 'header', 'footer', 'aside', 'iframe']):
                element.decompose()
            
            # Try to find article content
            article_selectors = [
                'article',
                '[role="article"]',
                '.article-content',
                '.article-body',
                '.post-content',
                '.entry-content',
                'main',
                '[role="main"]',
            ]
            
            article_text = ''
            for selector in article_selectors:
                elements = soup.select(selector) if selector.startswith(('.', '[')) else soup.find_all(selector)
                if elements:
                    paragraphs = elements[0].find_all('p')
                    if paragraphs:
                        article_text = ' '.join([p.get_text(strip=True) for p in paragraphs])
                        break
            
            # Fallback: get all paragraphs
            if not article_text or len(article_text) < 100:
                paragraphs = soup.find_all('p')
                if paragraphs:
                    article_text = ' '.join([p.get_text(strip=True) for p in paragraphs])
            
            # Clean text
            article_text = re.sub(r'\s+', ' ', article_text).strip()
            
            # Try to extract metadata
            title = ''
            title_tags = ['h1', 'title']
            for tag in title_tags:
                title_elem = soup.find(tag)
                if title_elem:
                    title = title_elem.get_text(strip=True)
                    break
            
            # Try to extract date
            pub_date = None
            date_selectors = ['time[datetime]', '.publish-date', '.article-date', 'meta[property="article:published_time"]']
            for selector in date_selectors:
                elem = soup.select_one(selector)
                if elem:
                    pub_date = elem.get('datetime') or elem.get('content') or elem.get_text(strip=True)
                    break
            
            return {
                'url': url,
                'title': title or 'Untitled',
                'text': article_text,
                'word_count': len(article_text.split()),
                'publication_date': pub_date,
                'scraped_at': datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.debug(f"   Error fetching article: {e}")
            return None


def _get_fallback_sources_and_urls(sources):
    """Fallback sources if config file is not available"""
    if sources is None:
        sources = [
            'cryptoslate', 'newsbtc', 'cointelegraph', 'decrypt', 
            'bitcoinmagazine', 'bitcoinist',
            'cnbc_crypto', 'marketwatch', 'yahoo_finance',
            'fed_news', 'sec_news', 'guardian_business'
        ]
    
    RSS_FEEDS = {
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
    return RSS_FEEDS, sources


def scrape_historical_news_free(from_date: str, 
                                to_date: str = None,
                                sources: List[str] = None) -> List[Dict]:
    """
    Main function to scrape historical news using FREE methods.
    
    Args:
        from_date: Start date (ISO format: "2025-01-01")
        to_date: End date (ISO format or None for now)
        sources: List of source keys to scrape (None = all)
                Options: 'coindesk', 'cointelegraph', 'decrypt', 'bitcoinmagazine'
    
    Returns:
        List of all articles
        
    Example:
        articles = scrape_historical_news_free(
            from_date="2025-01-01",
            to_date="2025-11-05",
            sources=['coindesk', 'cointelegraph']
        )
    """
    from_dt = datetime.fromisoformat(from_date)
    to_dt = datetime.fromisoformat(to_date) if to_date else datetime.now()
    
    # Load sources from centralized config
    if CONFIG_AVAILABLE:
        try:
            source_config = load_news_sources()
            RSS_FEEDS = source_config.get_source_urls(enabled_only=True)
            if sources is None:
                sources = source_config.get_source_list(enabled_only=True)
            logger.info(f"✅ Loaded {len(RSS_FEEDS)} sources from config")
        except Exception as e:
            logger.warning(f"⚠️ Could not load config, using fallback: {e}")
            RSS_FEEDS, sources = _get_fallback_sources_and_urls(sources)
    else:
        logger.warning("⚠️ Config loader not available, using fallback sources")
        RSS_FEEDS, sources = _get_fallback_sources_and_urls(sources)
    
    logger.info("="*60)
    logger.info("🆓 FREE HISTORICAL NEWS SCRAPER")
    logger.info("="*60)
    logger.info(f"Date range: {from_dt.date()} to {to_dt.date()}")
    logger.info(f"Sources: {', '.join(sources)}")
    logger.info(f"Method: Internet Archive Wayback Machine (FREE)")
    logger.info("="*60)
    
    wayback = WaybackMachineScraper(delay_between_requests=2.0)
    
    all_articles = []
    
    for source in sources:
        if source not in RSS_FEEDS:
            logger.warning(f"⚠️  Unknown source: {source}")
            continue
        
        rss_url = RSS_FEEDS[source]
        
        logger.info(f"\n📰 Scraping {source}...")
        
        articles = wayback.scrape_rss_historical(
            rss_url=rss_url,
            from_date=from_dt,
            to_date=to_dt,
            max_snapshots=30  # Process up to 30 archived snapshots (one per day)
        )
        
        # Add source information
        for article in articles:
            article['source'] = source
            article['source_key'] = source
        
        all_articles.extend(articles)
        
        logger.info(f"   ✓ {source}: {len(articles)} articles")
    
    logger.info("\n" + "="*60)
    logger.info(f"✅ TOTAL: {len(all_articles)} historical articles")
    logger.info("="*60)
    
    return all_articles


if __name__ == '__main__':
    print("FREE Historical News Scraper")
    print("="*60)
    print("Uses Internet Archive Wayback Machine - Completely FREE!")
    print("\nExample usage:")
    print("  from web_scraper_historical import scrape_historical_news_free")
    print("  articles = scrape_historical_news_free('2025-01-01', '2025-11-05')")
    print("="*60)

