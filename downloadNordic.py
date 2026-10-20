"""
Download historical Nasdaq Stockholm and Nasdaq Copenhagen stock prices from Yahoo Finance (via
yfinance) for backtesting. Main market and First North shares are included.

The layout, file format and update logic are the same as downloadUS.py, with one directory per
exchange:

    {save_dir}/{EXCHANGE}/{TICKER}/1d/{TICKER}-1d-{YYYY-MM}.zip
    {save_dir}/{EXCHANGE}/{TICKER}/actions.csv

EXCHANGE is ST (Stockholm, Yahoo suffix .ST) or CPH (Copenhagen, Yahoo suffix .CO), as in the
ebh_stock SQL dumps. Tickers use the dump notation, which is the Nasdaq symbol with spaces
replaced by "-" (e.g. "MAERSK B" -> MAERSK-B, Yahoo MAERSK-B.CO).

Prices are NOT dividend-adjusted, only split-adjusted (Yahoo's Close). Dividends and splits are
written to actions.csv (see downloadUS.py).

The list of listed shares is fetched from the Nasdaq Nordic screener. Note: delisted companies
are not included (survivorship bias); see importOseSql.py --exchange ST/CPH for the 2016-2019
history including delisted companies.

For personal, non-commercial use only (Yahoo Finance terms of use).
"""
import argparse
import os
import time

import pandas as pd
import requests

from downloadOsloBors import download_ticker, load_metadata, request_delay, save_metadata
from downloadUS import save_actions

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/nordic/monthly"

screener_url = "https://api.nasdaq.com/api/nordic/screener/shares"
# Exchange code -> (Nasdaq market, Yahoo suffix, name)
exchanges = {"ST": ("STO", ".ST", "Nasdaq Stockholm"), "CPH": ("CPH", ".CO", "Nasdaq Copenhagen")}
categories = {"MAIN_MARKET": "Main Market", "FIRST_NORTH": "First North"}


# Fetch the currently listed shares: DataFrame with ticker, exchange, name, segment, currency, isin
def get_nordic_tickers(exchange_codes=None):
    frames = []
    for exchange in exchange_codes or exchanges:
        market = exchanges[exchange][0]
        for category, segment in categories.items():
            response = requests.get(screener_url, params={"category": category, "tableonly": "false",
                                                          "market": market},
                                    headers={"User-Agent": "Mozilla/5.0"}, timeout=60)
            response.raise_for_status()
            rows = response.json()["data"]["instrumentListing"]["rows"]
            frames.append(pd.DataFrame({
                "ticker": [r["symbol"].strip().replace(" ", "-") for r in rows],
                "exchange": exchange,
                "name": [r["fullName"] for r in rows],
                "segment": segment,
                "currency": [r["currency"] for r in rows],
                "isin": [r["isin"] for r in rows],
            }))
    df = pd.concat(frames, ignore_index=True)
    return df.drop_duplicates(["exchange", "ticker"]).sort_values(["exchange", "ticker"])


def main():
    parser = argparse.ArgumentParser(description="Download Stockholm and Copenhagen stock prices from Yahoo Finance")
    parser.add_argument("--tickers", nargs="+", default=None, metavar="TICKER",
                        help="Tickers to download, e.g. VOLV-B MAERSK-B (default: all listed shares)")
    parser.add_argument("--exchanges", nargs="+", default=list(exchanges), choices=list(exchanges),
                        help="Exchanges to download (default: ST CPH)")
    parser.add_argument("--full", action="store_true",
                        help="Ignore metadata.json and fetch the full history for every ticker")
    parser.add_argument("--save-dir", default=save_dir, help=f"Output directory (default: {save_dir})")
    parser.add_argument("--list", action="store_true", help="Only print the ticker list and exit")
    args = parser.parse_args()

    listed = get_nordic_tickers(args.exchanges)
    if args.tickers:
        wanted = {t.upper().replace(" ", "-").removesuffix(".ST").removesuffix(".CO") for t in args.tickers}
        missing = wanted - set(listed["ticker"])
        if missing:
            print(f"Not in the listed shares, skipped: {' '.join(sorted(missing))}")
        listed = listed[listed["ticker"].isin(wanted)]
    if args.list:
        print(listed.to_string(index=False))
        return
    print(f"Downloading {len(listed)} tickers: "
          + ", ".join(f"{exchanges[e][2]} {n}" for e, n in listed["exchange"].value_counts().items()))

    failed = []
    for exchange, group in listed.groupby("exchange"):
        base_dir = os.path.join(args.save_dir, exchange)
        os.makedirs(base_dir, exist_ok=True)
        metadata = load_metadata(base_dir)
        suffix = exchanges[exchange][1]
        for i, row in enumerate(group.itertuples(), 1):
            ticker = row.ticker
            prefix = f"[{exchange} {i}/{len(group)}] {ticker} 1d"
            try:
                state = metadata["tickers"].setdefault(ticker, {})
                ticker_dir = os.path.join(base_dir, ticker)
                rows, new_rows, mode = download_ticker(
                    ticker, "1d", state, adjusted=False, full=args.full, symbol=f"{ticker}{suffix}",
                    base_dir=base_dir, on_actions=lambda df: save_actions(ticker_dir, df))
                print(f"{prefix}: {rows} rows fetched, {new_rows} new ({mode})")
                if rows == 0:
                    failed.append(f"{exchange}:{ticker}")
                else:
                    state["name"] = row.name
                    state["segment"] = row.segment
                    state["currency"] = row.currency
                    state["isin"] = row.isin
            except Exception as e:
                print(f"{prefix}: error {e}")
                failed.append(f"{exchange}:{ticker}")
            time.sleep(request_delay)
            if not metadata["tickers"].get(ticker):
                metadata["tickers"].pop(ticker, None)
            save_metadata(metadata, base_dir)

    if failed:
        print(f"No data for {len(failed)}: {' '.join(failed)}")


if __name__ == "__main__":
    main()
