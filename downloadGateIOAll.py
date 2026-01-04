import os
import requests
import gzip
import argparse
from datetime import datetime, date, timedelta
from dateutil.relativedelta import relativedelta
from concurrent.futures import ThreadPoolExecutor
from tqdm import tqdm
import logging  # Import the logging module

# Configure logging
logging.basicConfig(filename='debug.log', level=logging.WARNING,
                    format='%(asctime)s - %(levelname)s - %(message)s')

# Add argument parsing to the script to handle the --check-files option
parser = argparse.ArgumentParser(description='Download and check for missing data from Gate.io.')
parser.add_argument('--check-files', action='store_true',
                    help='Check for missing files and download them.')
args = parser.parse_args()

# Download active trading pairs from Gate.IO
def get_usdt_btc_trading_pairs():
    logging.debug("Entering get_usdt_btc_trading_pairs function")
    endpoint = "https://api.gateio.ws/api/v4/spot/currency_pairs"
    params = {"settle": "usdt,btc,eth"}
    response = requests.get(endpoint, params=params)
    pairs = [pair["id"] for pair in response.json()]
    return pairs


base_url = "https://download.gatedata.org"
save_dir = "/home/erlend/data/pricedata/gateio"
baseAssets = ['BTC', 'ETH', 'USDT']
num_threads = 64

# Data types for each biz
data_types = {
    "spot": ["deals", "orderbooks", "candlesticks_1m", "candlesticks_5m", "candlesticks_1h", "candlesticks_4h", "candlesticks_1d"],
    "futures_btc": ["trades", "orderbooks", "candlesticks_1m", "candlesticks_5m", "candlesticks_1h", "candlesticks_4h", "candlesticks_1d", "mark_prices", "funding_updates", "funding_applies"],
    "futures_usdt": ["trades", "orderbooks", "candlesticks_1m", "candlesticks_5m", "candlesticks_1h", "candlesticks_4h", "candlesticks_1d", "mark_prices", "funding_updates", "funding_applies"]
}


def download_file(url, save_path):
    response = requests.get(url, stream=True)
    response.raise_for_status()
    with open(save_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

def download_data(ticker, data_type, biz):
    # Set the parameters for the candlestick data URL
    today = date.today() - timedelta(days=50)
    # last_month = date.today() - timedelta(days=50)
    year_month = today.strftime("%Y%m")

    # Create a subfolder inside the save directory for the current ticker and timeframe
    ticker_dir = os.path.join(save_dir, biz, data_type, ticker)
    os.makedirs(ticker_dir, exist_ok=True)

    # Download candlestick data for each month, starting from last month
    while True:
        # Check if ticker ends with any value in baseAssets
        if any(ticker.endswith(asset) for asset in baseAssets):
            url = f"{base_url}/{biz}/{data_type}/{year_month}/{ticker}-{year_month}.csv.gz"
            save_path = os.path.join(ticker_dir, f"{ticker}-{year_month}.csv.gz")
            if os.path.exists(save_path):
                # Check if the existing file is a valid gzip file
                try:
                    with gzip.open(save_path, 'rb') as f:
                        # Try reading some data to ensure it's a valid gzip file
                        f.read(1)
                    # print(f"File {save_path} is a valid gzip file, skipping download")
                    # File is valid, skip download
                    pass
                except (OSError, EOFError) as e:
                    # If an error occurs, the file is not a valid gzip file
                    print(f"File {save_path} is not a valid gzip file. Deleting file...")
                    os.remove(save_path)
                    # After deleting, you might want to download the file again
                    try:
                        download_file(url, save_path)
                        print(f"Redownloaded {url} to {save_path}")
                    except requests.exceptions.HTTPError as e:
                        if e.response.status_code == 404:
                            # print(f"{url} not found. Skipping...")
                            break
            else:
                # File does not exist, proceed with download
                try:
                    download_file(url, save_path)
                    print(f"Downloaded {url} to {save_path}")
                except requests.exceptions.HTTPError as e:
                    if e.response.status_code == 404:
                        # print(f"{url} not found. Skipping...")
                        break
        else:
            # print(f"Ticker {ticker} does not end with a value contained in baseAssets, skipping...")
            # Optionally, you can decide to break or continue based on your loop's logic
            pass
            # break

        # Move to the previous month
        today = today - relativedelta(months=1)
        year_month = today.strftime("%Y%m")

def parse_date_from_filename(filename):
    try:
        # Assuming the filename format is 'TICKER-YYYYMM.csv.gz'
        date_str = filename.split('-')[-1].split('.')[0]  # Extract 'YYYYMM'
        return datetime.strptime(date_str, '%Y%m')
    except ValueError:
        return None

def construct_download_url(base_url, ticker, data_type, year_month, biz):
    return f"{base_url}/{biz}/{data_type}/{year_month}/{ticker}-{year_month}.csv.gz"

def find_missing_dates(start_date, end_date):
    # Generate a list of all expected months between start and end dates
    total_months = lambda dt: dt.month + 12 * dt.year
    missing_months = []
    for tot_m in range(total_months(start_date), total_months(end_date)):
        y, m = divmod(tot_m, 12)
        missing_months.append(datetime(y, m + 1, 1))
    return missing_months

def check_and_download_missing_files(ticker, data_type, base_url, save_dir, biz):
    ticker_dir = os.path.join(save_dir, biz, data_type, ticker)
    os.makedirs(ticker_dir, exist_ok=True)

    files = [f for f in os.listdir(ticker_dir) if os.path.isfile(os.path.join(ticker_dir, f))]
    dates = list(filter(None, (parse_date_from_filename(f) for f in files)))

    if not dates:
        print(f"No files found in {ticker_dir}. Skipping missing file check.")
        return

    dates.sort()
    start_date, end_date = dates[0], dates[-1]
    missing_dates = find_missing_dates(start_date, end_date)

    for missing_date in missing_dates:
        year_month = missing_date.strftime('%Y%m')
        if missing_date not in dates:
            url = construct_download_url(base_url, ticker, data_type, year_month, biz)
            save_path = os.path.join(ticker_dir, f"{ticker}-{year_month}.csv.gz")
            if not os.path.exists(save_path):
                print(f"Missing file detected: {save_path}. Attempting to download...")
                try:
                    download_file(url, save_path)
                    print(f"Downloaded missing file: {url}")
                except requests.exceptions.HTTPError as e:
                    print(f"Error downloading {url}: {e}")
                    if os.path.exists(save_path):
                        os.remove(save_path)  # Clean up partially downloaded file

def is_valid_gzip_file(filepath):
    try:
        with gzip.open(filepath, 'rb') as f:
            f.read(1)
        return True
    except:
        os.remove(filepath)  # Delete the file if it's not a valid gzip
        return False

def download_data_for_all_types(ticker, biz, data_types):
    with ThreadPoolExecutor(max_workers=num_threads) as executor:
        if args.check_files:
            executor.map(lambda dt: check_and_download_missing_files(ticker, dt, base_url, save_dir, biz), data_types)
        else:
            executor.map(lambda dt: download_data(ticker, dt, biz), data_types)

def select_biz_and_data_types():
    """
    Prompts the user to select a business option and corresponding data types.
    The function first displays a list of available business options and prompts the user to select one.
    If the user selects 'all', it returns all business options and no specific data types.
    Otherwise, it prompts the user to select one or more data types for the chosen business option.
    Returns:
        tuple: A tuple containing:
            - list: A list of selected business options.
            - list or None: A list of selected data types or None if no data types are selected.
    """
    print("Available biz options:")
    biz_options = ["spot", "futures_btc", "futures_usdt", "all"]
    for i, option in enumerate(biz_options):
        print(f"{i + 1}. {option}")
    
    while True:
        biz_choice = input("Select biz option (number) or 'all': ")
        if biz_choice == 'all':
            return biz_options[0:3], None # return all biz, but no data types selected
        try:
            biz_choice = int(biz_choice)
            if 1 <= biz_choice <= len(biz_options):
                biz = biz_options[biz_choice - 1]
                break
            else:
                print("Invalid input. Please try again.")
        except ValueError:
                print("Invalid input. Please enter a number.")
    
    if biz != 'all':
        print(f"\nData types available for {biz}:")
        data_type_options = data_types[biz]
        for i, option in enumerate(data_type_options):
            print(f"{i + 1}. {option}")
        print(f"{len(data_type_options) + 1}. all")

        while True:
            data_type_choice = input("Select data type (number), 'all', or multiple numbers separated by commas: ")
            if data_type_choice == 'all':
               return [biz], data_type_options  # return the selected biz and all datatypes
            try:
                if "," in data_type_choice:
                    selected_indices = [int(x) - 1 for x in data_type_choice.split(",")]
                    selected_types = [data_type_options[index] for index in selected_indices if 0 <= index < len(data_type_options)]
                    if len(selected_types) == len(selected_indices):
                        return [biz], selected_types
                    else:
                        print("Invalid input. Please make sure the numbers are in the data type selection.")
                elif data_type_choice == str(len(data_type_options) +1):
                   return [biz], data_type_options
                else:
                   data_type_choice = int(data_type_choice)
                   if 1 <= data_type_choice <= len(data_type_options):
                       return [biz], [data_type_options[data_type_choice - 1]]
                   else:
                      print("Invalid input. Please try again.")
            except ValueError:
                 print("Invalid input. Please enter a number or 'all'.")
    return [biz], None  # return selected biz, but no data types
       

def main():
    """
    Main function to download cryptocurrency data from GateIO.
    This function creates the necessary directories, retrieves the list of USDT/BTC trading pairs,
    and allows the user to select business types and data types for downloading. It then uses a 
    ThreadPoolExecutor to download data concurrently for the selected business types and data types.
    The function handles keyboard interrupts gracefully by waiting for all threads to finish before exiting.
    Parameters:
    None
    Returns:
    None
    """
    os.makedirs(save_dir, exist_ok=True)
    tickers = get_usdt_btc_trading_pairs()
    selected_biz, selected_data_types = select_biz_and_data_types()
    
    if selected_biz:
        for biz in selected_biz:
            print(f"Downloading data for {biz}...")
            progress_bar = tqdm(total=len(tickers), desc=f'Processing Tickers for {biz}', position=0)

            with ThreadPoolExecutor(max_workers=num_threads) as executor:
                if selected_data_types:
                    futures = {executor.submit(download_data_for_all_types, ticker, biz, selected_data_types): ticker for ticker in tickers}
                else:
                     futures = {executor.submit(download_data_for_all_types, ticker, biz, data_types[biz]): ticker for ticker in tickers}

                for future in futures:
                    ticker = futures[future]
                    try:
                        result = future.result()
                        progress_bar.update(1)
                    except KeyboardInterrupt:
                        print("Keyboard interrupt detected, waiting for threads to finish...")
                        executor.shutdown(wait=True)
                        break
            progress_bar.close()
    else:
        print("No biz selected")


if __name__ == "__main__":
    main()