"""
Download historical US stock prices (NYSE, NYSE American and Nasdaq) from Yahoo Finance (via
yfinance) for backtesting. Only common stocks and ADRs are included: ETFs, funds, preferred
stock, warrants, rights, units and notes are filtered out (ETFs cannot be traded from the EU).

The layout and file format are the same as downloadOsloBors.py, with one directory per exchange:

    {save_dir}/{EXCHANGE}/{TICKER}/1d/{TICKER}-1d-{YYYY-MM}.zip
    {save_dir}/{EXCHANGE}/{TICKER}/actions.csv

EXCHANGE is N (NYSE), A (NYSE American) or O (Nasdaq), as in the ebh_stock SQL dumps. Tickers
use the Yahoo notation (BRK-B), which is also the notation of the dumps.

Prices are NOT dividend-adjusted, only split-adjusted (Yahoo's Close). Dividends and splits are
written to actions.csv (date, dividends, stock_splits) so adjusted prices can be computed
locally. This keeps updates incremental: a new dividend does not change the stored history, so
only the new bars are fetched. A split changes Yahoo's split-adjusted history, which the check
bar detects (see downloadOsloBors.py), and the full history of that ticker is fetched again.

The list of listed stocks is fetched from the NASDAQ Trader symbol directory, which is updated
daily: https://www.nasdaqtrader.com/trader.aspx?id=symboldirdefs
Note: delisted companies are not included (survivorship bias); see importOseSql.py --exchange
for the 2000-2019 history including delisted companies.

For personal, non-commercial use only (Yahoo Finance terms of use).
"""
import argparse
import io
import os
import re
import time

import pandas as pd
import requests

from downloadOsloBors import download_ticker, load_metadata, request_delay, save_metadata

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/us/monthly"

symdir_url = "https://www.nasdaqtrader.com/dynamic/SymDir"
exchanges = {"N": "NYSE", "A": "NYSE American", "O": "Nasdaq"}

# Security names of instruments that are not common stock (ETFs are excluded by their flag)
excluded_names = re.compile(
    r"warrant|\bright|\bunits?\b|preferred|preference|%|\bnotes?\b|debenture|subordinated|"
    r"(?<!american )depositary shares|\bfund\b|municipal|closed.end|tangible equity|"
    r"contingent value|\betn\b|exchange.traded|trust certificates|beneficial unit|"
    r"strats|synthetic fixed.income|trust securities", re.I)

# Closed-end funds are not flagged as ETFs. They are recognised by a fund sponsor or an investment
# style in the name combined with a fund-like word (Trust, Portfolio, ...). REITs, which are often
# called "... Trust", and operating companies such as BlackRock, Inc. are kept.
cef_sponsors = (r"\b(?:blackrock|nuveen|eaton vance|gabelli|gamco|western asset|franklin|john hancock|"
                r"calamos|pimco|cohen & steers|allspring|invesco|abrdn|aberdeen|kayne anderson|tortoise|"
                r"clough|virtus|doubleline|flaherty|neuberger|royce|adams|liberty all.star|tekla|saba|"
                r"ellsworth|bancroft|templeton|mfs|putnam|pioneer|first trust|guggenheim|lazard|"
                r"duff & phelps|cornerstone|voya|highland|angel oak|dws|lmp|clearbridge|thornburg|"
                r"bny mellon|dreyfus|miller.howard|pgim|xai|rivernorth|destra|herzfeld)\b")
cef_styles = (r"income|dividend|municipal|\bmuni\b|credit|floating rate|duration|opportunit|strategic|"
              r"tax.free|tax.advantag|tax.managed|premium|yield|bond|enhanced|total return|utilit|"
              r"global|equity|growth|health sciences|science and technology|allocation|investment grade")
cef_words = r"\btrust\b|\bportfolio\b|\bfund\b|\bterm\b|\bopp\b"
reit_words = (r"realty|propert|\breit\b|real estate|mortgage|hotel|lodging|hospitality|residential|"
              r"homes|net lease|apartment|storage|office")


# Read one pipe-separated symbol directory file. keep_default_na=False keeps the ticker "NA".
def read_symdir(name):
    response = requests.get(f"{symdir_url}/{name}", timeout=60)
    response.raise_for_status()
    df = pd.read_csv(io.StringIO(response.text), sep="|", dtype=str, keep_default_na=False)
    # The last line is "File Creation Time: ..."
    return df[~df.iloc[:, 0].str.startswith("File Creation Time")]


# Fetch the currently listed common stocks: DataFrame with ticker (Yahoo notation), exchange, name
def get_us_tickers():
    nasdaq = read_symdir("nasdaqlisted.txt")
    nasdaq = pd.DataFrame({"symbol": nasdaq["Symbol"], "exchange": "O", "name": nasdaq["Security Name"],
                           "etf": nasdaq["ETF"], "test": nasdaq["Test Issue"]})
    other = read_symdir("otherlisted.txt")
    other = other[other["Exchange"].isin(["N", "A"])]
    other = pd.DataFrame({"symbol": other["ACT Symbol"], "exchange": other["Exchange"],
                          "name": other["Security Name"], "etf": other["ETF"], "test": other["Test Issue"]})
    df = pd.concat([nasdaq, other], ignore_index=True)
    df = df[(df["etf"] == "N") & (df["test"] == "N")]
    # Preferred stock has "$" in the ACT symbol, units/warrants/rights a .U/.W/.R suffix
    df = df[~df["symbol"].str.contains(r"\$|\.(?:U|W|WS|R|RT)$")]
    df = df[~df["name"].str.contains(excluded_names)]
    fundlike = df["name"].str.contains(cef_words, case=False)
    cef = fundlike & (df["name"].str.contains(cef_sponsors, case=False)
                      | df["name"].str.contains(rf"(?:{cef_styles}).*(?:{cef_words})", case=False))
    cef &= ~df["name"].str.contains(reit_words, case=False)
    df = df[~cef]
    df["ticker"] = df["symbol"].str.replace(".", "-", regex=False)
    df["adr"] = df["name"].str.contains(r"american depositary|\bADS\b|\bADR\b", case=False)
    return df[["ticker", "exchange", "name", "adr"]].drop_duplicates("ticker").sort_values("ticker")


# Fetch the symbols (Yahoo notation) of all listed ETFs on any US exchange
def get_us_etfs():
    nasdaq = read_symdir("nasdaqlisted.txt")
    other = read_symdir("otherlisted.txt")
    symbols = pd.concat([nasdaq.loc[nasdaq["ETF"] == "Y", "Symbol"], other.loc[other["ETF"] == "Y", "ACT Symbol"]])
    return set(symbols.str.replace(".", "-", regex=False))


# Merge the dividends and splits of a fetched Yahoo frame into {ticker}/actions.csv
def save_actions(ticker_dir, df):
    columns = {"Dividends": "dividends", "Stock Splits": "stock_splits"}
    if not set(columns) <= set(df.columns):
        return
    mask = (df[list(columns)] != 0).any(axis=1)
    new = df.loc[mask, list(columns)].rename(columns=columns)
    new.index = pd.Index([d.strftime("%Y-%m-%d") for d in df.index[mask]], name="date")
    path = os.path.join(ticker_dir, "actions.csv")
    if os.path.exists(path):
        old = pd.read_csv(path, index_col="date", dtype={"date": str})
        new = pd.concat([old, new])
        new = new[~new.index.duplicated(keep="last")]
    if new.empty:
        return
    os.makedirs(ticker_dir, exist_ok=True)
    new.sort_index().to_csv(f"{path}.tmp")
    os.replace(f"{path}.tmp", path)


def main():
    parser = argparse.ArgumentParser(description="Download US stock prices from Yahoo Finance")
    parser.add_argument("--tickers", nargs="+", default=None, metavar="TICKER",
                        help="Tickers to download, e.g. AAPL BRK-B (default: all listed common stocks)")
    parser.add_argument("--exchanges", nargs="+", default=list(exchanges), choices=list(exchanges),
                        help="Exchanges to download (default: N A O)")
    parser.add_argument("--full", action="store_true",
                        help="Ignore metadata.json and fetch the full history for every ticker")
    parser.add_argument("--save-dir", default=save_dir, help=f"Output directory (default: {save_dir})")
    parser.add_argument("--list", action="store_true", help="Only print the ticker list and exit")
    args = parser.parse_args()

    listed = get_us_tickers()
    listed = listed[listed["exchange"].isin(args.exchanges)]
    if args.tickers:
        wanted = {t.upper().replace(".", "-") for t in args.tickers}
        missing = wanted - set(listed["ticker"])
        if missing:
            print(f"Not in the listed common stocks, skipped: {' '.join(sorted(missing))}")
        listed = listed[listed["ticker"].isin(wanted)]
    if args.list:
        print(listed.to_string(index=False))
        return
    print(f"Downloading {len(listed)} tickers: "
          + ", ".join(f"{exchanges[e]} {n}" for e, n in listed["exchange"].value_counts().items()))

    failed = []
    for exchange, group in listed.groupby("exchange"):
        base_dir = os.path.join(args.save_dir, exchange)
        os.makedirs(base_dir, exist_ok=True)
        metadata = load_metadata(base_dir)
        for i, row in enumerate(group.itertuples(), 1):
            ticker = row.ticker
            prefix = f"[{exchange} {i}/{len(group)}] {ticker} 1d"
            try:
                state = metadata["tickers"].setdefault(ticker, {})
                ticker_dir = os.path.join(base_dir, ticker)
                rows, new_rows, mode = download_ticker(
                    ticker, "1d", state, adjusted=False, full=args.full, symbol=ticker, base_dir=base_dir,
                    on_actions=lambda df: save_actions(ticker_dir, df))
                print(f"{prefix}: {rows} rows fetched, {new_rows} new ({mode})")
                if rows == 0:
                    failed.append(f"{exchange}:{ticker}")
                else:
                    state["name"] = row.name
                    state["adr"] = bool(row.adr)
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
