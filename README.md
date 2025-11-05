# Crypto News Intelligence System

Production-ready system for scraping crypto news from **14 diverse sources** and performing sentiment analysis with bias detection.

**Key Feature**: Detects when crypto-native sources are overly bullish compared to mainstream financial news, regulatory sources, and macro-economic data.

## 🎯 Two Deployment Options

### 🏠 Local Pipeline with Redis (New!)
**Best for**: Development, testing, personal use, real-time monitoring

Run locally with Redis storage and automated scheduling. Get started in 5 minutes!

```bash
# Quick start
./start_local_pipeline.sh

# Or see QUICKSTART.md for details
```

📚 **Documentation**: [LOCAL_PIPELINE_README.md](LOCAL_PIPELINE_README.md) | [QUICKSTART.md](QUICKSTART.md)

### ☁️ Databricks Pipeline
**Best for**: Production, large-scale, team collaboration, long-term storage

Run on Databricks with Delta Lake and Unity Catalog.

📚 **Documentation**: See Databricks Setup below

---

## 📊 Why This Matters

**Problem**: Crypto-native sources (CoinDesk, CoinTelegraph) are often 65-75% positive sentiment → echo chamber effect

**Solution**: Now scrapes 14 sources across 5 categories:
- 🔵 Crypto-Native (CoinDesk, CoinTelegraph, Decrypt, Bitcoin Magazine)
- 📰 Mainstream Financial (Reuters, Bloomberg, WSJ, FT, CNBC, MarketWatch, Yahoo)
- 🏛️ Regulatory (SEC, Federal Reserve, BIS)
- 📊 Macro-Economic (Central banks, interest rates)
- 💼 Business Analysis (Guardian, Economist, Forbes)

**Result**: Balanced ~45% positive sentiment + bias detection showing which sources are bullish vs bearish

---

## 🚀 Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2a. Databricks Setup (Optional)

If using Databricks, sync your folder and run setup:

```bash
# Sync with Databricks workspace
databricks sync /Users/mirco.meazzo/FinancialSentimentAnalysis /Users/mirco.meazzo@databricks.com/FinancialSentimentDemo --watch
```

In Databricks notebook, run this first:
```python
%run ./databricks_setup

# Then use the quick start
results = quick_start_databricks(max_articles=5)
```

### 2b. Local Setup with Conda (Recommended)

Add to `~/.zshrc`:
```bash
# Conda initialize
__conda_setup="$('/opt/anaconda3/bin/conda' 'shell.zsh' 'hook' 2> /dev/null)"
if [ $? -eq 0 ]; then
    eval "$__conda_setup"
else
    if [ -f "/opt/anaconda3/etc/profile.d/conda.sh" ]; then
        . "/opt/anaconda3/etc/profile.d/conda.sh"
    else
        export PATH="/opt/anaconda3/bin:$PATH"
    fi
fi
unset __conda_setup
```

Then: `source ~/.zshrc && conda activate SentimentAnalysis`

### 3. Run It

```bash
# Quick test (1 article per source, ~1 minute)
python tests/integrated_pipeline.py --mode full --max-articles 1 --no-finbert

# Production (5 articles per source, ~5 minutes)
python tests/integrated_pipeline.py --mode full --max-articles 5 --no-finbert
```

---

## 📈 Example Output

```
📰 Sentiment Bias by Source Category:

   Crypto Native: 📈 BULLISH BIAS
      Articles: 4
      Sentiment: +3 (75%) | -0 (0%) | =1
      Signals: 3 bullish (75%) | 0 bearish
   
   Mainstream Financial: ⚖️ BALANCED
      Articles: 6
      Sentiment: +2 (33%) | -2 (33%) | =2
      Signals: 2 bullish (33%) | 1 bearish
   
   Regulatory: 📉 BEARISH BIAS
      Articles: 2
      Sentiment: +0 (0%) | -1 (50%) | =1
      Signals: 0 bullish (0%) | 1 bearish

💰 Top Assets by Mention:
   BTC: 3 articles (+2 -0 =1)
   ETH: 2 articles (+1 -1 =0)
```

**Insight**: Crypto sources are bullish but mainstream + regulatory sources are cautious → Mixed signals, be careful!

---

## 📁 Project Structure

```
FinancialSentimentAnalysis/
├── src/                        # Core modules
│   ├── crypto_news_scraper.py  # Scrapes 14 news sources
│   ├── crypto_news_analyzer.py # Sentiment analysis (FinBERT/TextBlob)
│   └── batch_analyzer.py       # Batch processing utilities
├── tests/                      # Tests & pipelines
│   └── integrated_pipeline.py  # Complete automation + bias detection
├── requirements.txt            # Dependencies
├── .gitignore                  # Git ignore rules
└── README.md                   # This file
```

**That's it!** Clean and simple.

---

## 💻 Usage

### Option 1: Command Line (Recommended)

```bash
# Activate conda environment
conda activate SentimentAnalysis

# Run full pipeline
python tests/integrated_pipeline.py --mode full --max-articles 5 --no-finbert

# Options:
#   --mode full          : Scrape + analyze (recommended)
#   --mode scrape        : Scrape only, no analysis
#   --max-articles N     : Articles per source (0 = unlimited)
#   --no-finbert         : Use TextBlob (fast) instead of FinBERT (slow but accurate)
#   --output-dir DIR     : Output directory (default: intelligence_output/)
```

### Option 2: Python API

```python
from src.crypto_news_scraper import CryptoNewsScraper
from tests.integrated_pipeline import CryptoNewsIntelligencePipeline

# Initialize
pipeline = CryptoNewsIntelligencePipeline(use_finbert=False)

# Run complete pipeline
results = pipeline.run_full_pipeline(
    max_articles_per_source=5,
    save_results=True
)

# Check bias detection
bias = results['intelligence_report']['sentiment_by_source_category']
print(bias)
```

### Option 3: Custom Source Filtering

```python
from src.crypto_news_scraper import CryptoNewsScraper
from tests.integrated_pipeline import CryptoNewsIntelligencePipeline

scraper = CryptoNewsScraper()
pipeline = CryptoNewsIntelligencePipeline(use_finbert=False)

# Strategy 1: Only mainstream + regulatory (skip crypto hype)
results = scraper.scrape_all_sources(
    max_articles_per_source=10,
    categories=['mainstream_financial', 'regulatory', 'macro_economic']
)

# Strategy 2: Only crypto-native (quick pulse)
results = scraper.scrape_all_sources(
    max_articles_per_source=5,
    categories=['crypto_native']
)

# Analyze
analyzed = pipeline.analyze_articles(results['all_articles'])
report = pipeline.generate_intelligence_report(analyzed)
```

---

## 📊 News Sources

### Crypto-Native (4 sources)
- CoinDesk, CoinTelegraph, Decrypt, Bitcoin Magazine
- **Expected**: 60-75% positive sentiment

### Mainstream Financial (7 sources)
- Reuters, Bloomberg, Wall Street Journal, Financial Times
- CNBC, MarketWatch, Yahoo Finance
- **Expected**: 30-50% positive sentiment

### Regulatory & Macro (3 sources)
- SEC Press Releases, Federal Reserve News, Bank for International Settlements
- **Expected**: 10-40% positive sentiment

### Business Analysis (3 sources)
- The Guardian, The Economist, Forbes
- **Expected**: 35-50% positive sentiment

**Total: 14 sources** providing balanced market intelligence

---

## 🎯 Real-World Example

### Scenario: Fed Raises Interest Rates by 0.5%

**What you'll see:**

**Crypto Sources**:
- Headlines: "Bitcoin Holds Steady Despite Fed Hike"
- Sentiment: 60% positive (trying to stay bullish)

**Mainstream**:
- Headlines: "Risk Assets Under Pressure as Fed Tightens"
- Sentiment: 25% positive (bearish/cautious)

**Federal Reserve**:
- Headlines: "FOMC Raises Target Rate to 5.25-5.50%"
- Context: Fighting inflation, more hikes possible

**Your Intelligence Report**:
```
Crypto Native: 📈 BULLISH BIAS (60% positive)
Mainstream: 📉 BEARISH BIAS (25% positive)  
Regulatory: ⚖️ NEUTRAL (facts only)
```

**Decision**: Crypto media spinning positive, but mainstream + Fed context = bearish for speculative assets. **Trust the balanced view!**

---

## 🔧 Features

### Sentiment Analysis
- **FinBERT**: Financial-specific BERT model (85-90% accuracy, slower)
- **TextBlob**: Fast fallback (70-75% accuracy, faster)
- **Output**: Positive/Negative/Neutral with confidence scores

### Entity Recognition
- Detects 30+ cryptocurrencies (BTC, ETH, SOL, ADA, etc.)
- Identifies primary asset being discussed
- Tracks mention frequency

### Trading Signals
- Bullish/Bearish/Neutral classification
- Strength score (0-1)
- Volatility detection

### Temporal Analysis
- Immediate/Near Future/Future/Past classification
- Breaking news detection
- Forward-looking event identification

### Market Impact
- Critical/High/Medium/Low urgency levels
- Major/Significant/Moderate/Minor impact assessment
- Price and volume mention extraction

### Bias Detection (NEW)
- Sentiment breakdown by source category
- Shows if crypto sources are more bullish than mainstream
- Helps avoid echo chamber effect

---

## 📝 Output Files

All saved to `intelligence_output/` directory:

1. **crypto_intelligence_TIMESTAMP.json** (~70KB)
   - Complete data: scraped articles + analysis + report

2. **intelligence_report_TIMESTAMP.json** (~10KB)
   - Summary: sentiment distribution, top assets, bias by category

3. **critical_news_TIMESTAMP.json** (~4KB)
   - High-priority articles only (urgency: critical/high)

---

## 🛠️ Dependencies

Core libraries (all free, pip-installable):

- `trafilatura` - Best-in-class article extraction
- `feedparser` - RSS feed parsing
- `requests` - HTTP client
- `beautifulsoup4` - HTML parsing
- `python-dateutil` - Date parsing
- `tqdm` - Progress bars
- `transformers` - FinBERT (optional, for high-accuracy analysis)
- `torch` - PyTorch (optional, for FinBERT)
- `textblob` - Fallback sentiment analysis

Install all: `pip install -r requirements.txt`

---

## ⚡ Performance

- **Scraping**: ~1-2 seconds per article
- **Analysis (TextBlob)**: ~0.1 second per article
- **Analysis (FinBERT)**: ~0.5-1 second per article (first run downloads ~500MB model)
- **Memory**: ~200-500MB

**Example**: 50 articles (5 per source × 10 sources) = ~3-5 minutes total

---

## 🧪 Testing

Quick test to verify everything works:

```bash
conda activate SentimentAnalysis
python tests/integrated_pipeline.py --mode full --max-articles 1 --no-finbert
```

Should output:
- ✅ Scraped articles from multiple sources
- ✅ Sentiment analysis results
- ✅ Bias detection by category
- ✅ JSON files in `intelligence_output/`

---

## 📚 Advanced Usage

### Scrape Only Specific Categories

```python
from src.crypto_news_scraper import CryptoNewsScraper

scraper = CryptoNewsScraper()

# Risk assessment: focus on regulatory + macro
risk_data = scraper.scrape_all_sources(
    max_articles_per_source=10,
    categories=['regulatory', 'macro_economic']
)

# Quick sentiment: crypto sources only
crypto_data = scraper.scrape_all_sources(
    max_articles_per_source=5,
    categories=['crypto_native']
)
```

### Batch Analysis with CSV Export

```python
from src.batch_analyzer import BatchCryptoNewsAnalyzer

analyzer = BatchCryptoNewsAnalyzer()

# Analyze list of articles
articles = ["Bitcoin surges...", "SEC announces...", "Fed raises rates..."]
results = analyzer.analyze_list(articles)

# Export to CSV
analyzer.save_results(results, 'analysis.csv', format='csv')

# Generate summary
summary = analyzer.generate_summary(results)
print(summary['sentiment_distribution'])
```

### Scheduled Scraping (Cron Job)

```bash
# Add to crontab: daily at 9 AM
0 9 * * * cd /path/to/project && /opt/anaconda3/envs/SentimentAnalysis/bin/python tests/integrated_pipeline.py --mode full --max-articles 10 --no-finbert
```

---

## 🎓 Tips for Better Results

1. **Start Small**: Test with `--max-articles 1` first
2. **Use TextBlob**: Add `--no-finbert` for 10x faster analysis
3. **Check Bias**: Always look at "Sentiment by Source Category"
4. **Macro Context**: Pay attention to Fed and SEC news
5. **Compare Categories**: When crypto sources disagree with mainstream, dig deeper

---

## ⚠️ Known Issues

1. **The Block**: Returns 403 errors (anti-scraping protection) - Expected, not a bug
2. **FinBERT First Run**: Downloads ~500MB model - Use `--no-finbert` to avoid
3. **Rate Limiting**: Some sources may throttle - Increase delay if needed

---

## 🆘 Troubleshooting

**Issue**: `conda: command not found`
```bash
# Add to ~/.zshrc (see Quick Start section above)
source ~/.zshrc
```

**Issue**: `No module named 'transformers'`
```bash
conda activate SentimentAnalysis
pip install -r requirements.txt
```

**Issue**: Scraping is slow
```bash
# Use --no-finbert flag
python integrated_pipeline.py --mode full --max-articles 5 --no-finbert
```

**Issue**: No articles scraped
- Check internet connection
- Some sources may be temporarily unavailable
- Run with `--max-articles 1` to test individual sources

---

## 🎯 Use Cases

### For Traders
- Detect when crypto media is overly bullish vs reality
- Get early signals from Fed/SEC news
- Track sentiment changes across different source types

### For Researchers
- Build sentiment datasets with balanced perspective
- Study bias differences between source categories
- Track correlation between macro events and crypto sentiment

### For Risk Managers
- Monitor regulatory developments (SEC enforcement)
- Track macro-economic risks (interest rates, inflation)
- Identify potential market headwinds early

---

## 🧱 Databricks Usage

The system is fully compatible with Databricks notebooks.

### Setup in Databricks

**Step 1**: Sync your project to Databricks workspace
```bash
databricks sync /path/to/FinancialSentimentAnalysis /Users/your@email.com/FinancialSentimentDemo --watch
```

**Step 2**: In Databricks notebook, run setup cell:
```python
%run ./databricks_setup

# Quick start - scrape and analyze
results = quick_start_databricks(max_articles=5)
```

### Manual Usage in Databricks

```python
# Cell 1: Setup environment
from pathlib import Path
import sys

# Add project to path
project_root = Path("/Workspace/Users/your@email.com/FinancialSentimentDemo")
sys.path.insert(0, str(project_root))

# Cell 2: Import and run
from tests.integrated_pipeline import run_full_intelligence

results = run_full_intelligence(
    max_articles=5,
    use_finbert=False,  # Faster on Databricks
    save_results=True
)

# Cell 3: Display results
from databricks_setup import display_results_databricks
display_results_databricks(results)
```

### Features in Databricks
- ✅ Automatic path detection
- ✅ Works with `%run` magic commands
- ✅ Handles `__file__` not being defined
- ✅ Fallback import mechanisms
- ✅ Databricks-friendly output formatting

---

## 📄 License

For educational and research purposes. Respect terms of service of scraped websites.

---

## ✨ Summary

**Before**: 5 crypto sources → 70% positive → Echo chamber

**After**: 14 diverse sources → 45% positive → Reality

**You get**:
- ✅ Balanced news from crypto, finance, regulatory, and macro sources
- ✅ Bias detection showing which source types are bullish vs bearish
- ✅ Macro-economic context (Fed rates, SEC actions)
- ✅ Better trading decisions based on full picture, not just hype

**Run it**: `python tests/integrated_pipeline.py --mode full --max-articles 5 --no-finbert`

That's it! 🚀
