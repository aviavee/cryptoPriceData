"""
Download historical Oslo Børs stock prices from Yahoo Finance (via yfinance) for backtesting.

Data is stored in the same layout and file format as the Binance downloads, so the existing
importers (ohlcImport.py etc.) can read it unchanged:

    {save_dir}/{TICKER}/{timeframe}/{TICKER}-{timeframe}-{YYYY-MM}.zip

Each zip holds one headerless CSV with Binance kline columns:
    open_time, open, high, low, close, volume, close_time, quote_volume, count,
    taker_buy_volume, taker_buy_quote_volume, ignore
Times are epoch milliseconds in UTC. For daily bars open_time is the trading date at 00:00 UTC
(like Binance). quote_volume is close * volume (approximate NOK turnover); count and the
taker columns are not available from Yahoo and are written as 0.

Tickers are the Euronext symbols (e.g. EQNR); the ".OL" Yahoo suffix is added when fetching.
The list of listed companies is fetched from Euronext (Oslo Børs, Euronext Expand Oslo and
Euronext Growth Oslo). Note: delisted companies are not included (survivorship bias).

Prices are adjusted for splits and dividends by default (--raw for unadjusted, which is still
split-adjusted by Yahoo). Yahoo only serves 1h data for the last ~730 days; older 1h months
already on disk are kept, so 1h history builds up over repeated runs.

Updates are incremental. {save_dir}/metadata.json records, per ticker and timeframe, the
coverage and a check bar: the second-to-last bar fetched (the last one may still be in progress)
and its close. The next run fetches only from the check bar onwards and merges the new rows into
the existing monthly files. If the refetched close of the check bar differs from the stored one, Yahoo has re-adjusted the history (new dividend or split), and the full history is fetched
again instead. --full forces a full refresh.

For personal, non-commercial use only (Yahoo Finance terms of use).
"""
import argparse
import io
import json
import logging
import os
import time
import zipfile

import pandas as pd
import requests
import yfinance as yf

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/oslobors/monthly"

# Supported timeframes, mapped to the yfinance interval and the maximum history Yahoo serves
# (None = full history, otherwise number of days back)
timeframes = {"1d": ("1d", None), "1h": ("1h", 729)}

# Euronext MIC codes for Oslo Børs, Euronext Expand Oslo and Euronext Growth Oslo
euronext_mics = "XOSL,XOAS,MERK"
euronext_url = "https://live.euronext.com/en/pd_es/data/stocks/download"

# Relative close difference on the overlapping bar that triggers a full refresh
adjust_tolerance = 1e-6

# Seconds to wait between Yahoo requests to avoid rate limiting
request_delay = 0.5


# Fetch the symbols of all currently listed Oslo stocks from Euronext
def get_oslo_tickers():
    response = requests.post(f"{euronext_url}?mics={euronext_mics}", data={
        "args[fe_type]": "csv", "args[fe_layout]": "ver",
        "args[fe_decimal_separator]": ".", "args[fe_date_format]": "d/m/Y",
    }, timeout=60)
    response.raise_for_status()
    # The first lines after the header are free-text notes, which have no ISIN
    df = pd.read_csv(io.StringIO(response.text.lstrip("﻿")), sep=";", dtype=str)
    df = df.dropna(subset=["ISIN", "Symbol"])
    return sorted(set(df["Symbol"].str.strip()))


# Convert Euronext symbols to Yahoo symbols, e.g. "EQNR" -> "EQNR.OL", "2020" -> "2020.OL"
def yahoo_symbol(ticker):
    return f"{ticker}.OL"


# Convert a yfinance OHLCV frame to Binance kline-style rows
def to_klines(df, timeframe):
    if timeframe == "1d":
        # Use the trading date at 00:00 UTC, as Binance does for daily candles
        open_time = pd.to_datetime(df.index.date).tz_localize("UTC")
        duration = pd.Timedelta(days=1)
    else:
        open_time = df.index.tz_convert("UTC")
        duration = pd.Timedelta(hours=1)
    out = pd.DataFrame({
        "open_time": open_time.as_unit("ms").asi8,
        "open": df["Open"].values,
        "high": df["High"].values,
        "low": df["Low"].values,
        "close": df["Close"].values,
        "volume": df["Volume"].values,
        "close_time": (open_time + duration).as_unit("ms").asi8 - 1,
    })
    out["quote_volume"] = out["close"] * out["volume"]
    out["count"] = 0
    out["taker_buy_volume"] = 0
    out["taker_buy_quote_volume"] = 0
    out["ignore"] = 0
    out["month"] = open_time.strftime("%Y-%m")
    return out.dropna(subset=["open", "high", "low", "close"])


# Read the rows of an existing monthly zip (headerless kline CSV)
def read_month(path):
    with zipfile.ZipFile(path) as zf:
        with zf.open(zf.namelist()[0]) as f:
            return pd.read_csv(f, header=None, names=kline_columns)


kline_columns = ["open_time", "open", "high", "low", "close", "volume", "close_time", "quote_volume",
                 "count", "taker_buy_volume", "taker_buy_quote_volume", "ignore"]


# Write one zip per month. With merge=True, rows already in an existing file are kept and
# rows with the same open_time are replaced by the new ones, so a partial month never
# overwrites a more complete file.
def save_monthly(ticker, timeframe, klines, base_dir=None, merge=False):
    ticker_dir = os.path.join(base_dir or save_dir, ticker, timeframe)
    os.makedirs(ticker_dir, exist_ok=True)
    for month, rows in klines.groupby("month"):
        name = f"{ticker}-{timeframe}-{month}"
        rows = rows.drop(columns="month")
        path = os.path.join(ticker_dir, f"{name}.zip")
        if merge and os.path.exists(path):
            rows = pd.concat([read_month(path), rows], ignore_index=True)
            rows = rows.drop_duplicates("open_time", keep="last").sort_values("open_time")
        csv = rows.to_csv(index=False, header=False)
        tmp_path = os.path.join(ticker_dir, f"{name}.zip.tmp")
        with zipfile.ZipFile(tmp_path, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(f"{name}.csv", csv)
        os.replace(tmp_path, path)


# Load the per-ticker download state
def load_metadata(base_dir=None):
    path = os.path.join(base_dir or save_dir, "metadata.json")
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return {"tickers": {}}


# Write the download state atomically (called after every ticker so an interrupted run resumes)
def save_metadata(metadata, base_dir=None):
    path = os.path.join(base_dir or save_dir, "metadata.json")
    with open(f"{path}.tmp", "w") as f:
        json.dump(metadata, f, indent=2, sort_keys=True)
    os.replace(f"{path}.tmp", path)


# Rebuild the state of a ticker and timeframe from the monthly files on disk, for data downloaded
# before metadata.json existed. Assumes the files hold adjusted prices unless --raw is given; if
# Yahoo has re-adjusted since, the close check triggers a full refresh anyway.
def state_from_disk(ticker, timeframe, adjusted, base_dir=None):
    ticker_dir = os.path.join(base_dir or save_dir, ticker, timeframe)
    files = sorted(f for f in os.listdir(ticker_dir) if f.endswith(".zip")) if os.path.isdir(ticker_dir) else []
    if not files:
        return None
    first = read_month(os.path.join(ticker_dir, files[0]))
    rows = read_month(os.path.join(ticker_dir, files[-1]))
    if len(rows) < 2 and len(files) > 1:
        rows = pd.concat([read_month(os.path.join(ticker_dir, files[-2])), rows], ignore_index=True)
    check = rows.iloc[-2] if len(rows) > 1 else rows.iloc[-1]
    return {
        "first_open_time": int(first["open_time"].min()),
        "last_open_time": int(rows["open_time"].iloc[-1]),
        "check_open_time": int(check["open_time"]),
        "check_close": float(check["close"]),
        "adjusted": adjusted,
    }


# Fetch the full history Yahoo serves for a ticker and timeframe
def fetch_full(yt, timeframe, adjusted, actions=False):
    interval, max_days = timeframes[timeframe]
    if max_days is None:
        return yt.history(period="max", interval=interval, auto_adjust=adjusted, actions=actions)
    # period="730d" gives the most intraday history (it appears to count trading days), but for
    # stocks listed less than 730 days ago yfinance starts at the listing date, which Yahoo
    # rejects when that is more than 730 calendar days ago. Fall back to an explicit start date.
    # The expected rejection is logged by yfinance as an error, so silence it for this attempt
    yf_logger = logging.getLogger("yfinance")
    level = yf_logger.level
    yf_logger.setLevel(logging.CRITICAL)
    try:
        df = yt.history(period="730d", interval=interval, auto_adjust=adjusted, actions=actions)
    finally:
        yf_logger.setLevel(level)
    if df.empty:
        start = (pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=max_days)).date()
        df = yt.history(start=start, interval=interval, auto_adjust=adjusted, actions=actions)
    return df


# Download a ticker and timeframe, incrementally when the stored state allows it.
# Returns (rows fetched, rows newer than what was on disk, mode) and updates state in place.
# symbol is the Yahoo symbol (default: the Oslo symbol of ticker) and base_dir the output directory
# (default: save_dir). With on_actions, the fetched frame (including the Dividends and Stock Splits
# columns) is passed to on_actions(df) after the prices are saved.
def download_ticker(ticker, timeframe, state, adjusted=True, full=False, symbol=None, base_dir=None,
                    on_actions=None):
    interval, max_days = timeframes[timeframe]
    yt = yf.Ticker(symbol or yahoo_symbol(ticker))
    actions = on_actions is not None
    last = state.get(timeframe) or state_from_disk(ticker, timeframe, adjusted, base_dir)
    if last and last.get("adjusted") != adjusted:
        full = True
    if last and max_days is not None:
        # The incremental start must be within the range Yahoo serves
        if pd.Timestamp(last["check_open_time"], unit="ms") < pd.Timestamp.now() - pd.Timedelta(days=max_days):
            full = True

    mode = "full"
    klines = None
    if last and not full:
        # Refetch from the check bar: its close tells whether Yahoo has re-adjusted the history
        # since the last run, and the bars after it may have been incomplete
        start = pd.Timestamp(last["check_open_time"], unit="ms").date()
        df = yt.history(start=start, interval=interval, auto_adjust=adjusted, actions=actions)
        klines = to_klines(df, timeframe) if not df.empty else None
        overlap = None if klines is None else klines[klines["open_time"] == last["check_open_time"]]
        if overlap is not None and len(overlap) and \
                abs(overlap["close"].iloc[0] / last["check_close"] - 1) <= adjust_tolerance:
            mode = "incremental"
        else:
            mode = "full (history re-adjusted)"
            klines = None
    if klines is None:
        df = fetch_full(yt, timeframe, adjusted, actions)
        if df.empty:
            return 0, 0, mode
        klines = to_klines(df, timeframe)

    # Always merge: for 1h this keeps months older than Yahoo's window, and it keeps the start
    # of the oldest month when Yahoo's window begins mid-month
    save_monthly(ticker, timeframe, klines, base_dir=base_dir, merge=True)
    if actions:
        on_actions(df)
    new_rows = int((klines["open_time"] > last["last_open_time"]).sum()) if last else len(klines)
    tail = klines.iloc[-1]
    check = klines.iloc[-2] if len(klines) > 1 else tail
    first = klines["open_time"].iloc[0] if not last or mode != "incremental" else last["first_open_time"]
    if last and timeframe != "1d":
        # 1h keeps older months on disk, so the first bar on disk may predate this fetch
        first = min(first, last["first_open_time"])
    state[timeframe] = {
        "first_open_time": int(first),
        "last_open_time": int(tail["open_time"]),
        "check_open_time": int(check["open_time"]),
        "check_close": float(check["close"]),
        "first_date": pd.Timestamp(first, unit="ms").strftime("%Y-%m-%d %H:%M"),
        "last_date": pd.Timestamp(tail["open_time"], unit="ms").strftime("%Y-%m-%d %H:%M"),
        "adjusted": adjusted,
        "updated": pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    return len(klines), new_rows, mode


def main():
    parser = argparse.ArgumentParser(description="Download Oslo Børs stock prices from Yahoo Finance")
    parser.add_argument("--tickers", nargs="+", default=None, metavar="TICKER",
                        help="Euronext symbols to download, e.g. EQNR DNB (default: all listed Oslo stocks)")
    parser.add_argument("--timeframes", nargs="+", default=["1d"], choices=list(timeframes), metavar="TF",
                        help=f"Timeframes to download (default: 1d, available: {' '.join(timeframes)})")
    parser.add_argument("--raw", action="store_true",
                        help="Store unadjusted prices instead of split/dividend-adjusted prices")
    parser.add_argument("--full", action="store_true",
                        help="Ignore metadata.json and fetch the full history for every ticker")
    args = parser.parse_args()

    os.makedirs(save_dir, exist_ok=True)
    tickers = [t.upper().removesuffix(".OL") for t in args.tickers] if args.tickers else get_oslo_tickers()
    print(f"Downloading {len(tickers)} tickers: {' '.join(args.timeframes)}")

    metadata = load_metadata()
    failed = []
    for i, ticker in enumerate(tickers, 1):
        for timeframe in args.timeframes:
            try:
                state = metadata["tickers"].setdefault(ticker, {})
                rows, new_rows, mode = download_ticker(ticker, timeframe, state, adjusted=not args.raw, full=args.full)
                print(f"[{i}/{len(tickers)}] {ticker} {timeframe}: {rows} rows fetched, {new_rows} new ({mode})")
                if rows == 0:
                    failed.append(f"{ticker}:{timeframe}")
            except Exception as e:
                print(f"[{i}/{len(tickers)}] {ticker} {timeframe}: error {e}")
                failed.append(f"{ticker}:{timeframe}")
            time.sleep(request_delay)
        if not metadata["tickers"].get(ticker):
            metadata["tickers"].pop(ticker, None)
        save_metadata(metadata)

    if failed:
        print(f"No data for {len(failed)}: {' '.join(failed)}")


if __name__ == "__main__":
    main()
