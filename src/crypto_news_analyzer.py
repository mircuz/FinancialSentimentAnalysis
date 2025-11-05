"""
Crypto News Sentiment Analyzer
Production-ready analyzer using FinBERT exclusively for reliable financial sentiment analysis.
Provides entity recognition, temporal analysis, and trading signal extraction.
"""

import re
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import warnings
warnings.filterwarnings('ignore')

from transformers import pipeline

class CryptoNewsAnalyzer:
    """
    Main class for analyzing crypto news articles using FinBERT.
    FinBERT is a BERT model fine-tuned on financial text for accurate sentiment analysis.
    """
    
    def __init__(self):
        """
        Initialize the analyzer with FinBERT model for financial sentiment analysis.
        FinBERT provides 85-90% accuracy on financial text.
        
        Raises:
            RuntimeError: If FinBERT model cannot be loaded
        """
        print("Loading FinBERT model for financial sentiment analysis...")
        try:
            # Load FinBERT model - this will download ~500MB on first run
            self.sentiment_analyzer = pipeline(
                "sentiment-analysis",
                model="ProsusAI/finbert",
                tokenizer="ProsusAI/finbert"
            )
            print("✓ FinBERT model loaded successfully")
        except Exception as e:
            raise RuntimeError(
                f"Failed to load FinBERT model: {e}\n"
                "Please ensure transformers and torch are installed:\n"
                "pip install transformers torch"
            )
        
        # Comprehensive list of crypto assets
        self.crypto_assets = {
            # Major cryptocurrencies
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
            'XLM': ['stellar', 'xlm'],
            'ALGO': ['algorand', 'algo'],
            'VET': ['vechain', 'vet'],
            'ICP': ['internet computer', 'icp'],
            'FIL': ['filecoin', 'fil'],
            'NEAR': ['near protocol', 'near'],
            'APT': ['aptos', 'apt'],
            'ARB': ['arbitrum', 'arb'],
            'OP': ['optimism', 'op'],
            'SUI': ['sui'],
            'TRX': ['tron', 'trx'],
            'TON': ['toncoin', 'ton', 'telegram open network'],
            'SHIB': ['shiba inu', 'shib'],
            'BCH': ['bitcoin cash', 'bch'],
            'PEPE': ['pepe'],
        }
        
        # Temporal indicators
        self.temporal_patterns = {
            'immediate': [
                r'\bnow\b', r'\btoday\b', r'\bcurrently\b', r'\bat present\b',
                r'\bthis moment\b', r'\bjust\b', r'\bbreaking\b', r'\blive\b'
            ],
            'near_future': [
                r'\btomorrow\b', r'\bthis week\b', r'\bnext week\b', r'\bsoon\b',
                r'\bcoming days\b', r'\bshortly\b', r'\bimminent\b', r'\bupcoming\b',
                r'\bin the coming\b', r'\bwithin.*days?\b'
            ],
            'future': [
                r'\bnext month\b', r'\bnext year\b', r'\bin \d+ months?\b',
                r'\bin \d+ years?\b', r'\blong[- ]?term\b', r'\beventually\b',
                r'\bwill\b', r'\bplans? to\b', r'\bexpects? to\b', r'\bby 20\d{2}\b'
            ],
            'past': [
                r'\byesterday\b', r'\blast week\b', r'\blast month\b', r'\blast year\b',
                r'\bpreviously\b', r'\bearlier\b', r'\bwas\b', r'\bhad\b', r'\bhave\b',
                r'\bago\b', r'\bhistorical\b'
            ]
        }
        
        # Trading signal keywords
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
        
        self.volatility_keywords = [
            'volatile', 'volatility', 'swing', 'fluctuat', 'unstable', 'uncertain',
            'turbulent', 'erratic'
        ]
    
    def analyze(self, text: str) -> Dict:
        """
        Perform comprehensive analysis on crypto news text.
        
        Args:
            text: The news article text to analyze
            
        Returns:
            Dictionary containing all analysis results
        """
        if not text or not text.strip():
            return {
                'error': 'Empty text provided',
                'timestamp': datetime.now().isoformat()
            }
        
        text_lower = text.lower()
        
        # Perform all analyses
        sentiment = self._analyze_sentiment(text)
        entities = self._extract_entities(text_lower)
        temporal = self._analyze_temporal(text_lower)
        trading_signals = self._extract_trading_signals(text_lower)
        price_mentions = self._extract_price_mentions(text)
        volume_mentions = self._extract_volume_mentions(text)
        urgency = self._assess_urgency(text_lower)
        market_impact = self._assess_market_impact(text_lower, entities)
        
        # Compile comprehensive analysis result
        result = {
            'analysis_timestamp': datetime.now().isoformat(),
            'text_length': len(text),
            'sentiment': sentiment,
            'entities': entities,
            'temporal_context': temporal,
            'trading_signals': trading_signals,
            'price_mentions': price_mentions,
            'volume_mentions': volume_mentions,
            'urgency_level': urgency,
            'estimated_market_impact': market_impact,
            'key_insights': self._generate_insights(
                sentiment, entities, temporal, trading_signals
            )
        }
        
        return result
    
    def _analyze_sentiment(self, text: str) -> Dict:
        """
        Analyze sentiment using FinBERT (financial BERT model).
        FinBERT is specifically trained on financial text for accurate sentiment classification.
        
        Args:
            text: Input text to analyze
            
        Returns:
            Dictionary with sentiment label (positive/negative/neutral), confidence score, and method
            
        Raises:
            RuntimeError: If FinBERT analysis fails
        """
        try:
            # FinBERT has a maximum token limit of 512
            # Truncate text if necessary while preserving meaningful content
            max_length = 512
            text_to_analyze = text[:max_length] if len(text) > max_length else text
            
            # Run FinBERT sentiment analysis
            result = self.sentiment_analyzer(text_to_analyze)[0]
            
            # FinBERT returns: positive, negative, or neutral with confidence score
            return {
                'label': result['label'].lower(),
                'score': round(result['score'], 4),
                'method': 'finbert',
                'model': 'ProsusAI/finbert'
            }
        except Exception as e:
            raise RuntimeError(
                f"FinBERT sentiment analysis failed: {e}\n"
                "This is a critical error as FinBERT is the only supported method."
            )
        
    
    def _extract_entities(self, text_lower: str) -> Dict:
        """
        Extract cryptocurrency entities mentioned in the text.
        
        Args:
            text_lower: Lowercase text
            
        Returns:
            Dictionary with detected assets and their mentions
        """
        detected_assets = {}
        
        for symbol, variations in self.crypto_assets.items():
            for variation in variations:
                # Use word boundaries for more accurate matching
                pattern = r'\b' + re.escape(variation) + r'\b'
                matches = re.findall(pattern, text_lower)
                if matches:
                    if symbol not in detected_assets:
                        detected_assets[symbol] = {
                            'count': 0,
                            'variations_found': []
                        }
                    detected_assets[symbol]['count'] += len(matches)
                    if variation not in detected_assets[symbol]['variations_found']:
                        detected_assets[symbol]['variations_found'].append(variation)
        
        # Sort by mention count
        sorted_assets = dict(
            sorted(detected_assets.items(), key=lambda x: x[1]['count'], reverse=True)
        )
        
        return {
            'assets_detected': list(sorted_assets.keys()),
            'primary_asset': list(sorted_assets.keys())[0] if sorted_assets else None,
            'asset_details': sorted_assets,
            'total_assets': len(sorted_assets)
        }
    
    def _analyze_temporal(self, text_lower: str) -> Dict:
        """
        Analyze temporal context of the news.
        
        Args:
            text_lower: Lowercase text
            
        Returns:
            Dictionary with temporal classification
        """
        temporal_scores = {
            'immediate': 0,
            'near_future': 0,
            'future': 0,
            'past': 0
        }
        
        matched_patterns = {
            'immediate': [],
            'near_future': [],
            'future': [],
            'past': []
        }
        
        for timeframe, patterns in self.temporal_patterns.items():
            for pattern in patterns:
                matches = re.findall(pattern, text_lower)
                if matches:
                    temporal_scores[timeframe] += len(matches)
                    matched_patterns[timeframe].extend(matches)
        
        # Determine primary timeframe
        max_score = max(temporal_scores.values())
        if max_score == 0:
            primary_timeframe = 'unknown'
            confidence = 0.0
        else:
            primary_timeframe = max(temporal_scores, key=temporal_scores.get)
            total_score = sum(temporal_scores.values())
            confidence = round(max_score / total_score if total_score > 0 else 0, 2)
        
        return {
            'primary_timeframe': primary_timeframe,
            'confidence': confidence,
            'timeframe_scores': temporal_scores,
            'matched_indicators': {k: v for k, v in matched_patterns.items() if v},
            'is_breaking_news': 'breaking' in text_lower or 'just in' in text_lower,
            'is_forward_looking': temporal_scores['future'] > 0 or temporal_scores['near_future'] > 0
        }
    
    def _extract_trading_signals(self, text_lower: str) -> Dict:
        """
        Extract trading-relevant signals from the text.
        
        Args:
            text_lower: Lowercase text
            
        Returns:
            Dictionary with trading signals
        """
        bullish_count = sum(1 for keyword in self.bullish_keywords if keyword in text_lower)
        bearish_count = sum(1 for keyword in self.bearish_keywords if keyword in text_lower)
        volatility_count = sum(1 for keyword in self.volatility_keywords if keyword in text_lower)
        
        # Determine signal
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
            'bearish_indicators': bearish_count,
            'volatility_indicators': volatility_count,
            'high_volatility_expected': volatility_count >= 2
        }
    
    def _extract_price_mentions(self, text: str) -> Dict:
        """
        Extract price mentions from the text.
        
        Args:
            text: Input text
            
        Returns:
            Dictionary with price information
        """
        # Pattern for prices: $X, X USD, X dollars, etc.
        price_patterns = [
            r'\$\s*(\d+(?:,\d{3})*(?:\.\d{2})?)',  # $1,000.00
            r'(\d+(?:,\d{3})*(?:\.\d{2})?)\s*(?:USD|dollars?)',  # 1000 USD
            r'(\d+(?:,\d{3})*(?:\.\d{2})?)\s*(?:K|k)\b',  # 50K
            r'(\d+(?:,\d{3})*(?:\.\d{2})?)\s*(?:M|million)',  # 50M or 50 million
            r'(\d+(?:,\d{3})*(?:\.\d{2})?)\s*(?:B|billion)',  # 1B or 1 billion
        ]
        
        prices_found = []
        for pattern in price_patterns:
            matches = re.finditer(pattern, text, re.IGNORECASE)
            for match in matches:
                prices_found.append(match.group(0))
        
        return {
            'prices_mentioned': len(prices_found) > 0,
            'price_count': len(prices_found),
            'price_values': prices_found[:5]  # Limit to first 5
        }
    
    def _extract_volume_mentions(self, text: str) -> Dict:
        """
        Extract volume/quantity mentions from the text.
        
        Args:
            text: Input text
            
        Returns:
            Dictionary with volume information
        """
        volume_keywords = ['volume', 'trading volume', 'market cap', 'marketcap', 
                          'liquidity', 'tvl', 'total value locked']
        
        text_lower = text.lower()
        volume_mentions = sum(1 for keyword in volume_keywords if keyword in text_lower)
        
        return {
            'volume_mentioned': volume_mentions > 0,
            'mention_count': volume_mentions,
            'discusses_liquidity': 'liquidity' in text_lower or 'tvl' in text_lower
        }
    
    def _assess_urgency(self, text_lower: str) -> str:
        """
        Assess the urgency level of the news.
        
        Args:
            text_lower: Lowercase text
            
        Returns:
            Urgency level: 'critical', 'high', 'medium', 'low'
        """
        critical_keywords = ['breaking', 'urgent', 'alert', 'emergency', 'hack', 'exploit']
        high_keywords = ['now', 'immediate', 'just', 'announcement', 'launched']
        
        critical_count = sum(1 for keyword in critical_keywords if keyword in text_lower)
        high_count = sum(1 for keyword in high_keywords if keyword in text_lower)
        
        if critical_count > 0:
            return 'critical'
        elif high_count >= 2:
            return 'high'
        elif high_count == 1:
            return 'medium'
        else:
            return 'low'
    
    def _assess_market_impact(self, text_lower: str, entities: Dict) -> str:
        """
        Assess potential market impact of the news.
        
        Args:
            text_lower: Lowercase text
            entities: Detected entities
            
        Returns:
            Market impact level: 'major', 'significant', 'moderate', 'minor'
        """
        high_impact_keywords = [
            'sec', 'regulation', 'etf', 'institutional', 'federal reserve',
            'halving', 'fork', 'hack', 'exploit', 'partnership', 'adoption',
            'breakthrough', 'ban', 'legal'
        ]
        
        impact_score = sum(1 for keyword in high_impact_keywords if keyword in text_lower)
        
        # Major crypto mentioned increases impact
        major_cryptos = ['BTC', 'ETH', 'BNB']
        has_major_crypto = any(crypto in entities.get('assets_detected', []) 
                               for crypto in major_cryptos)
        
        if impact_score >= 3 or (impact_score >= 2 and has_major_crypto):
            return 'major'
        elif impact_score == 2 or (impact_score == 1 and has_major_crypto):
            return 'significant'
        elif impact_score == 1:
            return 'moderate'
        else:
            return 'minor'
    
    def _generate_insights(self, sentiment: Dict, entities: Dict, 
                          temporal: Dict, trading_signals: Dict) -> List[str]:
        """
        Generate human-readable insights from the analysis.
        
        Args:
            sentiment: Sentiment analysis results
            entities: Entity recognition results
            temporal: Temporal analysis results
            trading_signals: Trading signal analysis results
            
        Returns:
            List of insight strings
        """
        insights = []
        
        # Sentiment insight
        if sentiment['label'] == 'positive':
            insights.append(f"Positive sentiment detected with {sentiment['score']:.1%} confidence")
        elif sentiment['label'] == 'negative':
            insights.append(f"Negative sentiment detected with {sentiment['score']:.1%} confidence")
        else:
            insights.append("Neutral sentiment detected")
        
        # Entity insight
        if entities['primary_asset']:
            insights.append(f"Primary focus on {entities['primary_asset']}")
            if entities['total_assets'] > 1:
                insights.append(f"Mentions {entities['total_assets']} different crypto assets")
        
        # Temporal insight
        if temporal['primary_timeframe'] != 'unknown':
            insights.append(f"News is primarily about {temporal['primary_timeframe'].replace('_', ' ')} events")
        
        if temporal['is_breaking_news']:
            insights.append("Breaking news - high urgency")
        
        # Trading signal insight
        if trading_signals['signal'] != 'neutral':
            insights.append(
                f"{trading_signals['signal'].capitalize()} trading signal "
                f"(strength: {trading_signals['strength']:.1%})"
            )
        
        if trading_signals['high_volatility_expected']:
            insights.append("High volatility expected based on content")
        
        return insights


def analyze_news(text: str) -> Dict:
    """
    Convenience function to analyze crypto news text using FinBERT.
    
    Args:
        text: The news article text to analyze
        
    Returns:
        Dictionary containing comprehensive analysis results including:
        - sentiment (positive/negative/neutral with confidence)
        - entities (cryptocurrencies detected)
        - temporal_context (timing of news)
        - trading_signals (bullish/bearish indicators)
        - market_impact (urgency and impact assessment)
    """
    analyzer = CryptoNewsAnalyzer()
    return analyzer.analyze(text)
