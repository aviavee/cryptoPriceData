import argparse
import os
import sys
import threading

from binanceArchive import download_daily_tail, download_missing, months_cutoff, list_symbols, run_jobs, session

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/binance_futures/monthly"
# Daily files for the days after the newest monthly file (see binanceArchive.download_daily_tail),
# laid out like save_dir: daily_dir/ticker/tf for klines, daily_dir/{dataset}/ticker/tf otherwise
daily_dir = "/home/erlend/data/pricedata/binance_futures/daily"
logFile = "logBinanceFutures.txt"

# Define the number of threads to use for downloading files
num_threads = 15

# Define the available timeframes
timeframes = ["1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", '3d']

# Download active trading pairs from Binance
def get_usdt_btc_trading_pairs(quotes=("USDT",)):
    # Set up the API endpoint for USD-Margined (UM) Futures
    endpoint = "https://fapi.binance.com/fapi/v1/exchangeInfo"

    # Make the API request
    response = session.get(endpoint, timeout=60)
    response.raise_for_status()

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


# Define the function to download all available candlestick-style (klines/premiumIndexKlines) data for a given ticker, dataset and timeframe
def download_klines_style_data(ticker, timeframe, dataset="klines", since=None):
    # Keep "klines" at its original save_dir/ticker/timeframe location for backwards compatibility;
    # other datasets get their own save_dir/{dataset}/ticker/timeframe tree.
    if dataset == "klines":
        ticker_dir = os.path.join(save_dir, ticker, timeframe)
    else:
        ticker_dir = os.path.join(save_dir, dataset, ticker, timeframe)
    download_missing(f"data/futures/um/monthly/{dataset}/{ticker}/{timeframe}/", ticker_dir, since)

# Define the function to download all available funding rate data for a given ticker (no timeframe/interval)
def download_funding_rate_data(ticker, since=None):
    dataset = "fundingRate"
    download_missing(f"data/futures/um/monthly/{dataset}/{ticker}/", os.path.join(save_dir, dataset, ticker), since)

# Define the function to download open interest data for a given ticker.
# Binance only publishes open interest in the daily "metrics" archive (no monthly files); each file holds
# 5-minute rows with sum_open_interest, sum_open_interest_value and long/short ratio columns.
def download_open_interest_data(ticker, since=None):
    download_missing(f"data/futures/um/daily/metrics/{ticker}/", os.path.join(save_dir, "openInterest", ticker), since)

# The set of independently-trackable datasets a ticker can be downloaded for
datasets = ["klines", "premiumIndexKlines", "fundingRate", "openInterest"]

# Download a single dataset for a ticker (all selected timeframes, if the dataset has any)
def download_dataset(ticker, dataset, since=None):
    if dataset == "fundingRate":
        download_funding_rate_data(ticker, since)
    elif dataset == "openInterest":
        download_open_interest_data(ticker, since)
    else:
        for tf in timeframes:
            download_klines_style_data(ticker, tf, dataset, since)


# Daily update of one dataset for a ticker: the days after the newest monthly file for klines-style
# datasets, the last two months of the (already daily) open interest files. Binance has no daily
# fundingRate archive, so funding only arrives with the monthly files.
def download_dataset_daily(ticker, dataset):
    if dataset == "fundingRate":
        return
    if dataset == "openInterest":
        for month in sorted({months_cutoff(2), months_cutoff(1)}):
            download_missing(f"data/futures/um/daily/metrics/{ticker}/{ticker}-metrics-{month}",
                             os.path.join(save_dir, "openInterest", ticker))
        return
    sub = [] if dataset == "klines" else [dataset]
    for tf in timeframes:
        download_daily_tail(f"data/futures/um/daily/{dataset}/{ticker}/{tf}/", f"{ticker}-{tf}",
                            os.path.join(save_dir, *sub, ticker, tf), os.path.join(daily_dir, *sub, ticker, tf))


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
    parser.add_argument("--resume", action="store_true",
                        help=f"Skip (ticker, dataset) pairs listed in {logFile}, to continue an interrupted run. "
                             "Do not use for monthly updates: logged pairs would miss the new month.")
    parser.add_argument("--months", type=int, default=None, metavar="N",
                        help="Only download files from the last N months (incl. the current month), "
                             "e.g. 3 for a quick update. Default: all history")
    parser.add_argument("--daily", action="store_true",
                        help=f"Only update the daily tail in {daily_dir} for currently trading symbols "
                             "(daily files of months that now have a monthly file are deleted). "
                             "Fast; meant to run every day")
    args = parser.parse_args()
    since = months_cutoff(args.months) if args.months else None
    quotes = [q.upper() for q in args.quotes]
    # The log marks a (ticker, dataset) as fully downloaded, which is not true for a partial
    # timeframe selection, so it is neither read nor written when --timeframes is given
    use_log = args.timeframes is None and since is None
    if args.timeframes:
        timeframes[:] = args.timeframes
    selected_datasets = args.datasets or datasets

    os.makedirs(save_dir, exist_ok=True)
    log_path = os.path.join(save_dir, logFile)

    tickers = get_usdt_btc_trading_pairs(quotes)
    if args.daily:
        jobs = [(t, d) for t in tickers for d in selected_datasets]
        failures = run_jobs(jobs, lambda job: download_dataset_daily(*job), num_threads)
        sys.exit(1 if failures else 0)
    # Also download delisted tickers (kept on disk for backtesting)
    if not args.no_delisted:
        tickers += get_delisted_tickers(tickers, quotes)

    # With --resume, skip (ticker, dataset) pairs a previous run completed. Entries are "TICKER:dataset";
    # older entries with no ":dataset" suffix mean only "klines" was completed for that ticker.
    completed = set()
    if args.resume and use_log and os.path.exists(log_path):
        with open(log_path) as f:
            for line in f.read().splitlines():
                if line:
                    ticker, _, dataset = line.partition(":")
                    completed.add((ticker, dataset or "klines"))

    # A pair is logged only after every file for it downloaded without error, so a failed or
    # interrupted job is never recorded as done.
    log_lock = threading.Lock()

    def log_done(job):
        if use_log:
            with log_lock, open(log_path, "a") as f:
                f.write(f"{job[0]}:{job[1]}\n")

    jobs = [(t, d) for t in tickers for d in selected_datasets if (t, d) not in completed]
    failures = run_jobs(jobs, lambda job: download_dataset(*job, since=since), num_threads, on_success=log_done)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
