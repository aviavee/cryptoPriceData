import os
import requests
import signal
from concurrent.futures import ThreadPoolExecutor

from binanceArchive import list_symbols, list_zip_files
import time

# Set the base URL for the Binance data download
base_url = "https://data.binance.vision"

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/binance_futures/trades/monthly"  # Modified save directory
logFile = "logBinanceFuturesTrades.txt"  # Modified log file name
max_tickers = 50   # Maximum number of tickers to download
# Define the number of threads to use for downloading files
num_threads = 15
num_errors = []
max_errors = 2
BINANCE_API_ENDPOINT = "https://fapi.binance.com/fapi/v1/ticker/24hr" #Unused, removing this.
BINANCE_DELAY = 1


# Download active trading pairs from Binance
def get_usdt_btc_trading_pairs():
    # Set up the API endpoint for USD-Margined (UM) Futures
    endpoint = "https://fapi.binance.com/fapi/v1/exchangeInfo"

    # Make the API request
    try:
            response = requests.get(endpoint)
            response.raise_for_status()  # Raise HTTPError for bad responses (4xx or 5xx)
            data = response.json()
    except requests.exceptions.RequestException as e:
            print(f"Error fetching data from Binance: {e}")
            return [], []

    # Parse the response JSON and extract only USDT pairs for UM futures and 24h volume
    pairs_with_volume = []
    
    # Creating dict of volume
    volume_dict = {}
    try:
        volume_response = requests.get("https://fapi.binance.com/fapi/v1/ticker/24hr")
        volume_response.raise_for_status()
        volume_data = volume_response.json()
        for item in volume_data:
            volume_dict[item["symbol"]] = float(item["volume"])
    except requests.exceptions.RequestException as e:
        print(f"Error fetching volume data from Binance: {e}")
        return [], []


    for pair in data["symbols"]:
        if pair["quoteAsset"] == "USDT" and pair["contractType"] == "PERPETUAL" and pair["status"] == "TRADING":
            symbol = pair["symbol"]
            volume = volume_dict.get(symbol) #Get volume from the dict
            if volume is not None:
                pairs_with_volume.append((symbol, volume))

    pairs_with_volume.sort(key=lambda x: x[1], reverse=True) #Sort by volume

    # Return the list of trading pairs
    sorted_tickers = [ticker for ticker, _ in pairs_with_volume]  # Extract only tickers

    return sorted_tickers, volume_dict


# Find delisted tickers: symbols present in the Binance data archive that are no longer trading.
# Their data is kept (and downloaded) so backtests are not survivorship-biased.
def get_delisted_tickers(active_tickers):
    archived = list_symbols("futures/um/monthly/trades")
    return sorted(s for s in archived if s.endswith("USDT") and "_" not in s and s not in set(active_tickers))


# Define the function to download a file from the Binance data download URL
def download_file(url, save_path):
    response = requests.get(url, stream=True)
    response.raise_for_status()
    with open(save_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

# Define the function to download all available trade data for a given ticker
def download_trade_data(ticker):
    ticker_dir = os.path.join(save_dir, ticker)
    os.makedirs(ticker_dir, exist_ok=True)

    # List what the archive holds (works for delisted tickers whose data ended long ago)
    # and download every month we don't already have
    for key in list_zip_files(f"data/futures/um/monthly/trades/{ticker}/"):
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


# Define the main function to download all available trade
def main():
    # Create the directory to save the downloaded files
    os.makedirs(save_dir, exist_ok=True)

    # Retrieve all trading pairs from the Binance API
    tickers, volume_dict = get_usdt_btc_trading_pairs()
    # tickers = ['BTCUSDT']

    delisted_tickers = get_delisted_tickers(tickers)

    # Check the log file for previously downloaded tickers
    downloaded_tickers = []
    if os.path.exists(os.path.join(save_dir, logFile)):
        with open(os.path.join(save_dir, logFile), "r") as f:
            downloaded_tickers = f.read().splitlines()

    # Function to handle graceful shutdown on KeyboardInterrupt
    def handle_keyboard_interrupt(executor):
        # Shut down the executor and cancel all threads
        print("\nKeyboardInterrupt received. Shutting down...")
        if executor:
            executor.shutdown(wait=False)
        print("Executor shut down. Exiting...")

    # Set up a signal handler for KeyboardInterrupt
    executor = None  # Initialize executor to None
    signal.signal(signal.SIGINT, lambda s, f: handle_keyboard_interrupt(executor))

    # Download data using ThreadPoolExecutor
    try:
        with ThreadPoolExecutor(max_workers=num_threads) as executor:
            futures = []
            tickers_downloaded_count = 0
            for ticker in tickers:
                if ticker not in downloaded_tickers:
                    future = executor.submit(download_trade_data, ticker)
                    futures.append(future)
                    # Log the downloaded ticker
                    with open(os.path.join(save_dir, logFile), "a") as f:
                        f.write(f"{ticker}\n")
                    tickers_downloaded_count += 1

                if tickers_downloaded_count >= max_tickers:
                   print(f"Downloaded {tickers_downloaded_count} tickers. Stopping download.")
                   break #Stop downloading after reaching max_tickers

            # Delisted tickers are always downloaded (kept for backtesting), outside the max_tickers limit
            for ticker in delisted_tickers:
                if ticker not in downloaded_tickers:
                    futures.append(executor.submit(download_trade_data, ticker))
                    with open(os.path.join(save_dir, logFile), "a") as f:
                        f.write(f"{ticker}\n")

    except KeyboardInterrupt:
        print("\nKeyboardInterrupt caught in main program. Cancelling tasks...")
        # Shutting down the executor immediately
        if executor:
             executor.shutdown(wait=False)
        print("Tasks have been cancelled.")


if __name__ == "__main__":
    main()
