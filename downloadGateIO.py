"""
This Python script is designed to download spot and futures data for various trading pairs from the
Gate.io cryptocurrency exchange. It lists the public Gate.io data archive (download.gatedata.org)
month by month and downloads the monthly files in a compressed format for each trading pair or
contract. The script supports multiple timeframes and employs multithreading to enhance the
efficiency of data downloads.

Key features include:
- Downloading from the spot, futures_usdt (USDT-margined perpetuals) and futures_btc
  (BTC-margined perpetuals) markets, chosen with --markets.
- Fetching active trading pairs / contracts from the Gate.io API for the chosen quote assets
  (default USDT, USDC, or --quotes ALL for every pair). The quote filter only applies to spot,
  since each futures market has a single settle currency.
- Downloading candlestick data for the timeframes available in the archive (spot: 30s, 1m, 5m, 1h,
  4h, 1d, 7d; futures: 10s, 1m, 5m, 1h, 4h, 1d, 7d), plus optional extra data types with --extra
  (spot: deals; futures: trades, mark_prices, funding_updates, funding_applies).
- Utilizing a ThreadPoolExecutor to download files concurrently, significantly improving the
  speed of data acquisition.
- Retrying transient network errors, writing files atomically (gzip-verified) and reporting every
  failed file at the end instead of crashing or leaving truncated files.
- Organizing downloaded files as <market>/<data_type>/<ticker>/ (the layout checkGateIOFiles.py
  and downloadGateIOAll.py use).
- Also downloading delisted trading pairs and contracts (found by listing the data archive) and
  never deleting their data, so backtests are free of survivorship bias.
- Skipping files that are already on disk, so the script can be rerun to pick up new months.

The script requires external libraries including requests for HTTP requests, os for filesystem
operations, and concurrent.futures for multithreading.

Note: This script is intended for educational and research purposes, and its use should comply with
Gate.io's API terms of service.
"""

import argparse
import os
import sys

import requests

from downloadUtil import download_file, run_jobs, session
from gateioArchive import list_months, list_files, ticker_from_key

# Set the base URL for the Gate.io data download
base_url = "https://download.gatedata.org"

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/gateio"

# Define the number of threads to use for downloading files
num_threads = 15

# Define the available markets
markets = ["spot", "futures_usdt", "futures_btc"]

# Define the available timeframes (30s only exists for spot, 10s only for futures)
timeframes = ["1m", "5m", "1h", "4h", "1d", "7d"]
# timeframes = ["1d"]

# Define the extra (non-candlestick) data types per market
extra_types = {
    "spot": ["deals"],
    "futures_usdt": ["trades", "mark_prices", "funding_updates", "funding_applies"],
    "futures_btc": ["trades", "mark_prices", "funding_updates", "funding_applies"],
}

# Default quote assets to download spot data for
default_quotes = ["USDT", "USDC"]


# Download active trading pairs / contracts from Gate.io for a market
def get_trading_pairs(market, quotes=default_quotes):
    if market == "spot":
        response = session.get("https://api.gateio.ws/api/v4/spot/currency_pairs", timeout=60)
        response.raise_for_status()
        return [pair["id"] for pair in response.json()
                if (quotes is None or pair["quote"] in quotes) and pair["trade_status"] == "tradable"]

    settle = market.split("_")[1]
    response = session.get(f"https://api.gateio.ws/api/v4/futures/{settle}/contracts", timeout=60)
    response.raise_for_status()
    return [c["name"] for c in response.json() if c["status"] == "trading" and not c["in_delisting"]]


# Define the function to download one archive file unless it is already on disk
def download_key(key):
    """
    Downloads one monthly file from the Gate.io archive.
    Args:
        key (str): The archive key, e.g. 'spot/candlesticks_1d/202401/BTC_USDT-202401.csv.gz'.
    Notes:
        - The file is saved to <save_dir>/<market>/<data_type>/<ticker>/.
        - The function skips downloading if the file already exists and is not empty.
    """
    market, data_type = key.split("/")[:2]
    ticker_dir = os.path.join(save_dir, market, data_type, ticker_from_key(key))
    os.makedirs(ticker_dir, exist_ok=True)
    save_path = os.path.join(ticker_dir, os.path.basename(key))
    if os.path.exists(save_path) and os.path.getsize(save_path) > 0:
        return
    url = f"{base_url}/{key}"
    try:
        download_file(url, save_path)  # atomic + gzip-verified, retries transient errors
    except requests.exceptions.HTTPError as e:
        if e.response is not None and e.response.status_code == 404:
            return
        raise  # reported by run_jobs instead of being lost
    print(f"Downloaded {url} to {save_path}", flush=True)


# Define the function to download all data of one data type in a market
def download_data_type(market, data_type, quotes, active_tickers):
    """
    Lists every month in the archive for the data type and downloads the files of the wanted tickers.
    Args:
        market (str): 'spot', 'futures_usdt' or 'futures_btc'.
        data_type (str): The archive folder, e.g. 'candlesticks_1h' or 'funding_applies'.
        quotes (list | None): Spot quote assets to keep, e.g. ['USDT', 'USDC'], or None for all pairs.
        active_tickers (set | None): Only download these tickers, or None to include delisted ones.
    Returns:
        list: (key, exception) for every file that failed, so the run can report them at the end.
    """
    data_path = f"{market}/{data_type}"
    suffixes = tuple(f"_{q}" for q in quotes) if quotes and market == "spot" else ("",)
    months = list_months(data_path)
    if not months:
        print(f"{data_path}: not in the archive, skipping")
        return []
    failures = []
    for month in months:
        keys = [k for k in list_files(data_path, month) if ticker_from_key(k).endswith(suffixes)]
        if active_tickers is not None:
            keys = [k for k in keys if ticker_from_key(k) in active_tickers]
        print(f"{data_path}/{month}: {len(keys)} files")
        # Wait for the month to finish before listing the next one. A failed file no longer
        # aborts the run: it is reported and the run continues (rerun to fetch what failed).
        failures += run_jobs(keys, download_key, num_threads)
    return failures


def main():
    all_extra = sorted({t for types in extra_types.values() for t in types})
    parser = argparse.ArgumentParser(description="Download Gate.io spot and futures data (including delisted symbols)")
    parser.add_argument("--markets", nargs="+", default=["spot"], choices=markets, metavar="MARKET",
                        help=f"Markets to download, any of {' '.join(markets)} (default: spot)")
    parser.add_argument("--quotes", nargs="+", default=default_quotes, metavar="QUOTE",
                        help=f"Spot quote assets to download, e.g. USDT BTC, or ALL for every pair (default: {' '.join(default_quotes)})")
    parser.add_argument("--timeframes", nargs="+", default=timeframes, choices=timeframes, metavar="TF",
                        help=f"Candlestick timeframes to download, e.g. 1d (default: all of {' '.join(timeframes)})")
    parser.add_argument("--extra", nargs="*", default=[], choices=all_extra, metavar="TYPE",
                        help=f"Extra data types to download, any of {' '.join(all_extra)} (default: none)")
    parser.add_argument("--no-delisted", action="store_true",
                        help="Only download currently trading symbols")
    args = parser.parse_args()
    quotes = [q.upper() for q in args.quotes]
    if "ALL" in quotes:
        quotes = None

    # Create the directory to save the downloaded files
    os.makedirs(save_dir, exist_ok=True)

    failures = []
    for market in args.markets:
        # Delisted tickers are found by listing the archive, so only restrict when asked to
        active_tickers = set(get_trading_pairs(market, quotes)) if args.no_delisted else None
        # Skip timeframes / extra types this market doesn't have
        data_types = [f"candlesticks_{tf}" for tf in args.timeframes
                      if not (tf == "30s" and market != "spot") and not (tf == "10s" and market == "spot")]
        data_types += [t for t in args.extra if t in extra_types[market]]
        for data_type in data_types:
            try:
                failures += download_data_type(market, data_type, quotes, active_tickers)
            except requests.exceptions.RequestException as e:
                # Listing the archive failed even after retries: report and go on with the next type
                print(f"FAILED listing {market}/{data_type}: {e!r}", flush=True)
                failures.append((f"{market}/{data_type}", e))

    print(f"\nAll done: {len(failures)} failed", flush=True)
    for job, exc in failures:
        print(f"  failed: {job}: {exc!r}", flush=True)
    sys.exit(1 if failures else 0)

if __name__ == "__main__":
    main()
