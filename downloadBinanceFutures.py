import argparse
import os
import requests
import signal
from concurrent.futures import ThreadPoolExecutor

from binanceArchive import list_symbols, list_zip_files

# Set the base URL for the Binance data download
base_url = "https://data.binance.vision"

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/binance_futures/monthly"
logFile = "logBinanceFutures.txt"

# Define the number of threads to use for downloading files
num_threads = 15
num_errors = []
max_errors = 2

# Define the available timeframes
timeframes = ["1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", '3d']

# Download active trading pairs from Binance
def get_usdt_btc_trading_pairs(quotes=("USDC",)):
    # Set up the API endpoint for USD-Margined (UM) Futures
    endpoint = "https://fapi.binance.com/fapi/v1/exchangeInfo"

    # Make the API request
    response = requests.get(endpoint)

    # Parse the response JSON and extract only actively trading perpetual pairs for the given quote assets
    pairs = [pair['symbol'] for pair in response.json()["symbols"]
             if pair["quoteAsset"] in quotes and pair["contractType"] == "PERPETUAL"
             and pair["status"] == "TRADING"]

    # Return the list of trading pairs
    return pairs


# Non-ticker dataset subfolders that live directly under save_dir alongside ticker directories
dataset_subfolders = ["premiumIndexKlines", "fundingRate", "openInterest"]


# Find delisted perpetuals: symbols present in the Binance data archive that are no longer trading.
# Their data is kept (and downloaded) so backtests are not survivorship-biased.
# Dated delivery contracts (e.g. BTCUSDT_240628) contain "_" and are skipped.
def get_delisted_tickers(active_tickers, quotes=("USDC",)):
    archived = list_symbols("futures/um/monthly/klines")
    return sorted(s for s in archived if s.endswith(tuple(quotes)) and "_" not in s and s not in set(active_tickers))


# Download every .zip under an archive prefix that is not already in ticker_dir
def download_missing(archive_prefix, ticker_dir):
    os.makedirs(ticker_dir, exist_ok=True)
    for key in list_zip_files(archive_prefix):
        save_path = os.path.join(ticker_dir, os.path.basename(key))
        if os.path.exists(save_path) and os.path.getsize(save_path) > 0:
            continue
        url = f"{base_url}/{key}"
        try:
            download_file(url, save_path)
            print(f"Downloaded {url} to {save_path}")
        except requests.exceptions.HTTPError as e:
            if e.response.status_code != 404:
                raise

# Define the function to download a file from the Binance data download URL
def download_file(url, save_path):
    response = requests.get(url, stream=True)
    response.raise_for_status()
    with open(save_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

# Define the function to download all available candlestick-style (klines/premiumIndexKlines) data for a given ticker, dataset and timeframe
def download_klines_style_data(ticker, timeframe, dataset="klines"):
    # Keep "klines" at its original save_dir/ticker/timeframe location for backwards compatibility;
    # other datasets get their own save_dir/{dataset}/ticker/timeframe tree.
    if dataset == "klines":
        ticker_dir = os.path.join(save_dir, ticker, timeframe)
    else:
        ticker_dir = os.path.join(save_dir, dataset, ticker, timeframe)
    download_missing(f"data/futures/um/monthly/{dataset}/{ticker}/{timeframe}/", ticker_dir)

# Define the function to download all available funding rate data for a given ticker (no timeframe/interval)
def download_funding_rate_data(ticker):
    dataset = "fundingRate"
    download_missing(f"data/futures/um/monthly/{dataset}/{ticker}/", os.path.join(save_dir, dataset, ticker))

# Define the function to download open interest data for a given ticker.
# Binance only publishes open interest in the daily "metrics" archive (no monthly files); each file holds
# 5-minute rows with sum_open_interest, sum_open_interest_value and long/short ratio columns.
def download_open_interest_data(ticker):
    download_missing(f"data/futures/um/daily/metrics/{ticker}/", os.path.join(save_dir, "openInterest", ticker))

# The set of independently-trackable datasets a ticker can be downloaded for
datasets = ["klines", "premiumIndexKlines", "fundingRate", "openInterest"]

# Download a single dataset for a ticker (all timeframes, if the dataset has any)
def download_dataset(ticker, dataset):
    if dataset == "fundingRate":
        download_funding_rate_data(ticker)
    elif dataset == "openInterest":
        download_open_interest_data(ticker)
    else:
        with ThreadPoolExecutor(max_workers=num_threads) as executor:
            executor.map(lambda tf: download_klines_style_data(ticker, tf, dataset), timeframes)

# Define the main function to download all available candle

def main():
    parser = argparse.ArgumentParser(description="Download Binance USDT-M futures data (including delisted symbols)")
    parser.add_argument("--quotes", nargs="+", default=["USDC"], metavar="QUOTE",
                        help="Quote assets to download, e.g. USDT USDC (default: USDC)")
    parser.add_argument("--timeframes", nargs="+", default=None, choices=timeframes, metavar="TF",
                        help=f"Timeframes to download, e.g. 1d (default: all of {' '.join(timeframes)})")
    parser.add_argument("--datasets", nargs="+", default=None, choices=datasets, metavar="DATASET",
                        help=f"Datasets to download (default: all of {' '.join(datasets)})")
    parser.add_argument("--no-delisted", action="store_true",
                        help="Only download currently trading symbols")
    args = parser.parse_args()
    quotes = [q.upper() for q in args.quotes]
    # The log marks a (ticker, dataset) as fully downloaded, which is not true for a partial
    # timeframe selection, so it is neither read nor written when --timeframes is given
    use_log = args.timeframes is None
    if args.timeframes:
        timeframes[:] = args.timeframes
    selected_datasets = args.datasets or datasets

    # Create the directory to save the downloaded files
    os.makedirs(save_dir, exist_ok=True)

    # Retrieve all trading pairs from the Binance API
    tickers = get_usdt_btc_trading_pairs(quotes)
    # tickers = ['BTCUSDT']
    # print(tickers)

    # Also download delisted tickers (kept on disk for backtesting)
    if not args.no_delisted:
        tickers += get_delisted_tickers(tickers, quotes)

    # Check the log file for previously completed (ticker, dataset) pairs.
    # Entries are stored as "TICKER:dataset". Older log entries with no ":dataset"
    # suffix predate the premiumIndexKlines/fundingRate/openInterest additions and mean only
    # "klines" was completed for that ticker.
    completed = set()
    if use_log and os.path.exists(os.path.join(save_dir, logFile)):
        with open(os.path.join(save_dir, logFile), "r") as f:
            for line in f.read().splitlines():
                if not line:
                    continue
                if ":" in line:
                    ticker, dataset = line.split(":", 1)
                else:
                    ticker, dataset = line, "klines"
                completed.add((ticker, dataset))

    # Function to handle graceful shutdown on KeyboardInterrupt
    def handle_keyboard_interrupt(executor):
        # Shut down the executor and cancel all threads
        print("\nKeyboardInterrupt received. Shutting down...")
        executor.shutdown(wait=False)
        print("Executor shut down. Exiting...")

    # Set up a signal handler for KeyboardInterrupt
    signal.signal(signal.SIGINT, lambda s, f: handle_keyboard_interrupt(executor=None))

    # Download candlestick data using ThreadPoolExecutor
    try:
        with ThreadPoolExecutor(max_workers=num_threads) as executor:
            futures = []
            for ticker in tickers:
                for dataset in selected_datasets:
                    if (ticker, dataset) not in completed:
                        future = executor.submit(download_dataset, ticker, dataset)
                        futures.append(future)
                        # Log the completed (ticker, dataset) pair
                        if use_log:
                            with open(os.path.join(save_dir, logFile), "a") as f:
                                f.write(f"{ticker}:{dataset}\n")
    except KeyboardInterrupt:
        print("\nKeyboardInterrupt caught in main program. Cancelling tasks...")
        # Shutting down the executor immediately
        executor.shutdown(wait=False)
        print("Tasks have been cancelled.")

if __name__ == "__main__":
    main()