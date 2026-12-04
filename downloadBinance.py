"""
This Python script is designed to download candlestick data for various trading pairs from the 
Binance cryptocurrency exchange. It uses the Binance public API to fetch the list of trading pairs 
and then downloads monthly candlestick data in a compressed format for each available trading pair. 
The script supports multiple timeframes and employs multithreading to enhance the efficiency of data 
downloads.

Key features include:
- Fetching active trading pairs that involve USDT, ETH, and BTC as quote assets from the Binance 
  exchange.
- Downloading candlestick data for a range of specified timeframes, including 1 minute, 3 minutes, 
  up to 1 month.
- Utilizing a ThreadPoolExecutor to download data for different trading pairs and timeframes 
  concurrently, significantly improving the speed of data acquisition.
- Handling HTTP errors gracefully and skipping downloads for unavailable data.
- Organizing downloaded files into directories based on the trading pair and timeframe for easy 
  access and management.
- Also downloading delisted trading pairs (found by listing the data archive) and never deleting
  their data, so backtests are free of survivorship bias.
- Skipping files already on disk, writing atomically and reporting every failed job.

The script requires external libraries including requests for HTTP requests, datetime and dateutil 
for date manipulation, os for filesystem operations, and concurrent.futures for multithreading.

Note: This script is intended for educational and research purposes, and its use should comply with 
Binance's API terms of service.
"""

import argparse
import os
import sys

from binanceArchive import download_daily_tail, download_missing, months_cutoff, list_symbols, run_jobs, session

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/binance/monthly"
# Daily files for the days after the newest monthly file (see binanceArchive.download_daily_tail)
daily_dir = "/home/erlend/data/pricedata/binance/daily"

# Define the number of threads to use for downloading files
num_threads = 15



# Define the available timeframes
# timeframes = ["1m", "3m", "5m", "15m", "30m"]
# timeframes = ["30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", '3d', '1mo', '1w']
timeframes=['1m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '8h', '12h', '1d', '3d', '1w', '1mo', '3m']

# Default quote assets to download data for
default_quotes = ["USDC", "USDT", "ETH", "BTC"]


# Download active trading pairs from Binance for the given quote assets
def get_usdt_btc_trading_pairs(quotes=default_quotes):
    # Set up the API endpoint and parameters
    endpoint = "https://api.binance.com/api/v3/exchangeInfo?symbolStatus=TRADING"

    # Make the API request
    response = session.get(endpoint, timeout=60)
    response.raise_for_status()

    # Parse the response JSON and extract the actively trading pairs (grouped by quote asset)
    symbols = response.json()["symbols"]
    pairs = []
    for quote in quotes:
        pairs += [pair["symbol"] for pair in symbols if pair["quoteAsset"] == quote and pair["status"] == "TRADING"]
    # Return the list of trading pairs
    return pairs


# Find delisted tickers: symbols present in the Binance data archive that are no longer trading.
# Their data is kept (and downloaded) so backtests are not survivorship-biased.
def get_delisted_tickers(active_tickers, quotes=default_quotes):
    archived = list_symbols("spot/monthly/klines")
    return sorted(s for s in archived if s.endswith(tuple(quotes)) and s not in set(active_tickers))

# Define the function to download all available candlestick data for a given ticker and timeframe
def download_candlestick_data(ticker, timeframe, since=None):
    """
    Download every monthly candlestick file listed in the Binance data archive for ticker/timeframe
    that is not already on disk (works for delisted tickers whose data ended long ago).
    Errors other than 404 are raised so the caller sees the job as failed.
    """
    return download_missing(f"data/spot/monthly/klines/{ticker}/{timeframe}/", os.path.join(save_dir, ticker, timeframe), since)


def download_daily_candlestick_data(ticker, timeframe):
    """Daily files for the months after the newest local monthly file of ticker/timeframe."""
    return download_daily_tail(f"data/spot/daily/klines/{ticker}/{timeframe}/", f"{ticker}-{timeframe}",
                               os.path.join(save_dir, ticker, timeframe), os.path.join(daily_dir, ticker, timeframe))


def main():
    parser = argparse.ArgumentParser(description="Download Binance spot candlestick data (including delisted symbols)")
    parser.add_argument("--quotes", nargs="+", default=default_quotes, metavar="QUOTE",
                        help=f"Quote assets to download, e.g. USDT USDC (default: {' '.join(default_quotes)})")
    parser.add_argument("--timeframes", nargs="+", default=timeframes, choices=timeframes, metavar="TF",
                        help=f"Timeframes to download, e.g. 1d (default: all of {' '.join(timeframes)})")
    parser.add_argument("--no-delisted", action="store_true",
                        help="Only download currently trading symbols")
    parser.add_argument("--months", type=int, default=None, metavar="N",
                        help="Only download files from the last N months (incl. the current month), "
                             "e.g. 3 for a quick update. Default: all history")
    parser.add_argument("--daily", action="store_true",
                        help=f"Only update the daily tail in {daily_dir}: the days after the newest monthly "
                             "file, for currently trading symbols (daily files of months that now have a "
                             "monthly file are deleted). Fast; meant to run every day")
    args = parser.parse_args()
    since = months_cutoff(args.months) if args.months else None
    quotes = [q.upper() for q in args.quotes]

    os.makedirs(save_dir, exist_ok=True)

    tickers = get_usdt_btc_trading_pairs(quotes)
    if args.daily:
        jobs = [(t, tf) for t in tickers for tf in args.timeframes]
        failures = run_jobs(jobs, lambda job: download_daily_candlestick_data(*job), num_threads)
        sys.exit(1 if failures else 0)
    # Also download delisted tickers (kept on disk for backtesting)
    if not args.no_delisted:
        tickers += get_delisted_tickers(tickers, quotes)

    # Every (ticker, timeframe) is re-listed on each run; files already on disk are skipped, so
    # this both picks up new months and fills any gaps left by earlier failed runs.
    jobs = [(t, tf) for t in tickers for tf in args.timeframes]
    failures = run_jobs(jobs, lambda job: download_candlestick_data(*job, since=since), num_threads)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
