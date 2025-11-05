"""
Configuration loader for news sources
Loads sources from centralized YAML configuration file
"""

import yaml
from pathlib import Path
from typing import Dict, List, Optional
import logging

logger = logging.getLogger(__name__)


class NewsSourceConfig:
    """Loads and provides access to news source configuration"""
    
    def __init__(self, config_path: Optional[str] = None):
        """
        Initialize configuration loader
        
        Args:
            config_path: Path to YAML config file. If None, uses default location.
        """
        if config_path is None:
            # Default: config/news_sources.yml relative to project root
            project_root = Path(__file__).parent.parent
            config_path = project_root / "config" / "news_sources.yml"
        
        self.config_path = Path(config_path)
        self._config = None
        self.load()
    
    def load(self):
        """Load configuration from YAML file"""
        try:
            with open(self.config_path, 'r') as f:
                self._config = yaml.safe_load(f)
            logger.info(f"✅ Loaded configuration from {self.config_path}")
        except FileNotFoundError:
            logger.error(f"❌ Config file not found: {self.config_path}")
            raise
        except yaml.YAMLError as e:
            logger.error(f"❌ Error parsing YAML: {e}")
            raise
    
    def get_all_sources(self, enabled_only: bool = True) -> Dict[str, Dict]:
        """
        Get all news sources
        
        Args:
            enabled_only: If True, only return enabled sources
            
        Returns:
            Dictionary of source_id -> source_config
        """
        sources = self._config.get('sources', {})
        
        if enabled_only:
            sources = {
                source_id: config 
                for source_id, config in sources.items() 
                if config.get('enabled', True)
            }
        
        return sources
    
    def get_source_by_id(self, source_id: str) -> Optional[Dict]:
        """Get a specific source by ID"""
        return self._config.get('sources', {}).get(source_id)
    
    def get_sources_by_category(self, category: str, enabled_only: bool = True) -> Dict[str, Dict]:
        """
        Get all sources in a specific category
        
        Args:
            category: Category name (e.g., 'crypto_native', 'regulatory')
            enabled_only: If True, only return enabled sources
            
        Returns:
            Dictionary of source_id -> source_config
        """
        all_sources = self.get_all_sources(enabled_only=enabled_only)
        return {
            source_id: config 
            for source_id, config in all_sources.items() 
            if config.get('category') == category
        }
    
    def get_source_urls(self, enabled_only: bool = True) -> Dict[str, str]:
        """
        Get mapping of source_id -> RSS URL
        
        Args:
            enabled_only: If True, only return enabled sources
            
        Returns:
            Dictionary of source_id -> url
        """
        sources = self.get_all_sources(enabled_only=enabled_only)
        return {source_id: config['url'] for source_id, config in sources.items()}
    
    def get_source_list(self, enabled_only: bool = True) -> List[str]:
        """
        Get list of source IDs
        
        Args:
            enabled_only: If True, only return enabled sources
            
        Returns:
            List of source IDs
        """
        return list(self.get_all_sources(enabled_only=enabled_only).keys())
    
    def get_categories(self) -> Dict[str, Dict]:
        """Get all category definitions"""
        return self._config.get('categories', {})
    
    def get_metadata(self) -> Dict:
        """Get configuration metadata"""
        return self._config.get('metadata', {})
    
    def categorize_source(self, source_name: str) -> str:
        """
        Categorize a source by name (for backward compatibility)
        
        Args:
            source_name: Source name or ID
            
        Returns:
            Category name
        """
        source_lower = source_name.lower()
        
        # Try to find in config first
        for source_id, config in self.get_all_sources(enabled_only=False).items():
            if source_id.lower() in source_lower or config['name'].lower() in source_lower:
                return config.get('category', 'other')
        
        # Fallback to heuristic matching
        if any(x in source_lower for x in ['cryptoslate', 'newsbtc', 'cointelegraph', 'decrypt', 'bitcoin', 'crypto']):
            return 'crypto_native'
        elif any(x in source_lower for x in ['cnbc', 'marketwatch', 'yahoo', 'reuters', 'bloomberg']):
            return 'mainstream_financial'
        elif any(x in source_lower for x in ['sec', 'federal reserve', 'fed', 'treasury', 'cftc']):
            return 'regulatory'
        elif any(x in source_lower for x in ['bis', 'imf', 'world bank', 'ecb']):
            return 'macro_economic'
        elif any(x in source_lower for x in ['guardian', 'economist', 'forbes']):
            return 'business_analysis'
        else:
            return 'other'
    
    def print_summary(self):
        """Print a summary of the configuration"""
        sources = self.get_all_sources(enabled_only=False)
        enabled_sources = self.get_all_sources(enabled_only=True)
        
        print("=" * 60)
        print("📰 NEWS SOURCES CONFIGURATION")
        print("=" * 60)
        print(f"Config file: {self.config_path}")
        print(f"Total sources: {len(sources)}")
        print(f"Enabled sources: {len(enabled_sources)}")
        print(f"Disabled sources: {len(sources) - len(enabled_sources)}")
        print()
        
        # Group by category
        for category_id, category_info in self.get_categories().items():
            cat_sources = self.get_sources_by_category(category_id, enabled_only=True)
            if cat_sources:
                print(f"{category_info['display_name']} ({len(cat_sources)} sources):")
                for source_id, config in cat_sources.items():
                    status = "✅" if config.get('enabled', True) else "❌"
                    print(f"  {status} {config['name']} ({source_id})")
                print()
        
        metadata = self.get_metadata()
        print(f"Last updated: {metadata.get('last_updated', 'Unknown')}")
        print(f"Version: {metadata.get('version', 'Unknown')}")
        print("=" * 60)


# Convenience function
def load_news_sources(config_path: Optional[str] = None) -> NewsSourceConfig:
    """
    Load news sources configuration
    
    Args:
        config_path: Optional path to config file
        
    Returns:
        NewsSourceConfig instance
    """
    return NewsSourceConfig(config_path)


if __name__ == "__main__":
    # Test the configuration loader
    import sys
    logging.basicConfig(level=logging.INFO)
    
    try:
        config = load_news_sources()
        config.print_summary()
        
        print("\n📋 Source URLs:")
        for source_id, url in config.get_source_urls().items():
            print(f"  {source_id}: {url}")
            
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)

