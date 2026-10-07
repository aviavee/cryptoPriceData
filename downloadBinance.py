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
- Keeping a log of downloaded tickers to avoid re-downloading data.

The script requires external libraries including requests for HTTP requests, datetime and dateutil 
for date manipulation, os for filesystem operations, and concurrent.futures for multithreading.

Note: This script is intended for educational and research purposes, and its use should comply with 
Binance's API terms of service.
"""

import argparse
import os
import requests
import signal
from concurrent.futures import ThreadPoolExecutor

from binanceArchive import list_symbols, list_zip_files

# Set the base URL for the Binance data download
base_url = "https://data.binance.vision"

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/binance/monthly"

# Define the number of threads to use for downloading files
num_threads = 15
num_errors = []
max_errors = 2



# Define the available timeframes
# timeframes = ["1m", "3m", "5m", "15m", "30m"]
# timeframes = ["30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", '3d', '1mo', '1w']
timeframes=['1m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '8h', '12h', '1d', '3d', '1w', '1mo', '3m']

# Default quote assets to download data for
default_quotes = ["USDC", "ETH", "BTC"]


# Download active trading pairs from Binance for the given quote assets
def get_usdt_btc_trading_pairs(quotes=default_quotes):
    # Set up the API endpoint and parameters
    endpoint = "https://api.binance.com/api/v3/exchangeInfo?symbolStatus=TRADING"

    # Make the API request
    response = requests.get(endpoint)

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

# Define the function to download a file from the Binance data download URL
def download_file(url, save_path):
    response = requests.get(url, stream=True)
    response.raise_for_status()
    with open(save_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

# Define the function to download all available candlestick data for a given ticker and timeframe
def download_candlestick_data(ticker, timeframe):
    """
    Downloads candlestick data for a given ticker and timeframe from Binance.
    This function creates a subfolder inside the save directory for the specified ticker and timeframe,
    and downloads every monthly candlestick file listed in the Binance data archive that is not already on disk.
    Args:
        ticker (str): The ticker symbol for the cryptocurrency (e.g., 'BTCUSDT').
        timeframe (str): The timeframe for the candlestick data (e.g., '1d', '1h').
    Raises:
        requests.exceptions.HTTPError: If there is an HTTP error during the download process.
    Notes:
        - The function assumes that the base URL and save directory are defined globally.
        - The function skips downloading if the file already exists and is not empty.
    """
    # Create a subfolder inside the save directory for the current ticker and timeframe
    ticker_dir = os.path.join(save_dir, ticker, timeframe)
    os.makedirs(ticker_dir, exist_ok=True)

    # List what the archive holds (works for delisted tickers whose data ended long ago)
    # and download every month we don't already have
    for key in list_zip_files(f"data/spot/monthly/klines/{ticker}/{timeframe}/"):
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

# Define the function to download all available candlestick data for a given ticker
def download_candlestick_data_all_timeframes(ticker):
    # Download candlestick data for each timeframe using multithreading
    with ThreadPoolExecutor(max_workers=num_threads) as executor:
        executor.map(lambda tf: download_candlestick_data(ticker, tf), timeframes)

# Define the main function to download all available candle

def main():
    parser = argparse.ArgumentParser(description="Download Binance spot candlestick data (including delisted symbols)")
    parser.add_argument("--quotes", nargs="+", default=default_quotes, metavar="QUOTE",
                        help=f"Quote assets to download, e.g. USDT USDC (default: {' '.join(default_quotes)})")
    parser.add_argument("--timeframes", nargs="+", default=timeframes, choices=timeframes, metavar="TF",
                        help=f"Timeframes to download, e.g. 1d (default: all of {' '.join(timeframes)})")
    parser.add_argument("--no-delisted", action="store_true",
                        help="Only download currently trading symbols")
    args = parser.parse_args()
    timeframes[:] = args.timeframes
    quotes = [q.upper() for q in args.quotes]

    # Create the directory to save the downloaded files
    os.makedirs(save_dir, exist_ok=True)

    # Retrieve all trading pairs from the Binance API
    tickers = get_usdt_btc_trading_pairs(quotes)
    # print(tickers)

    # Also download delisted tickers (kept on disk for backtesting)
    if not args.no_delisted:
        tickers += get_delisted_tickers(tickers, quotes)

    # Check the log file for previously downloaded tickers
    downloaded_tickers = []
    if os.path.exists(os.path.join(save_dir, "logBinance.txt")):
        with open(os.path.join(save_dir, "logBinance.txt"), "r") as f:
            downloaded_tickers = f.read().splitlines()
    downloaded_tickers = []
    # print(downloaded_tickers)
    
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
                if ticker not in downloaded_tickers:
                    future = executor.submit(download_candlestick_data_all_timeframes, ticker)
                    futures.append(future)
                    # Log the downloaded ticker
                    with open(os.path.join(save_dir, "logBinance.txt"), "a") as f:
                        f.write(f"{ticker}\n")
    except KeyboardInterrupt:
        print("\nKeyboardInterrupt caught in main program. Cancelling tasks...")
        # Shutting down the executor immediately
        executor.shutdown(wait=False)
        print("Tasks have been cancelled.")

if __name__ == "__main__":
    main()