"""
Import historical daily stock prices (Oslo Børs 1997-2019, US exchanges 2000-2019, Stockholm and
Copenhagen 2016-2019) from the
ebh_stock MariaDB SQL dumps into the same monthly zip layout as the other price data:

    {save_dir}/{TICKER}/1d/{TICKER}-1d-{YYYY-MM}.zip

--exchange selects the dump data/ebh_stock-{EXCHANGE}.sql.gz and the output directory:
    OSE  Oslo Børs       -> pricedata/oslobors_hist/monthly
    N    NYSE            -> pricedata/us_hist/monthly/N
    A    NYSE American   -> pricedata/us_hist/monthly/A
    O    Nasdaq          -> pricedata/us_hist/monthly/O
    ST   Nasdaq Stockholm   -> pricedata/nordic_hist/monthly/ST
    CPH  Nasdaq Copenhagen  -> pricedata/nordic_hist/monthly/CPH
    BTSE pan-European (mixed venues and currencies, tables E-{SYMBOL}{VENUE}) -> pricedata/btse_hist/monthly

Each dump has one table per ticker with the columns id, date, ticker, exch, open, high, low,
close, volume, value, alert. ticker/exch/alert are always 0 and are dropped. value (turnover
in the local currency) is written as quote_volume. Lower-case tables (paper, tickers) are
helper tables of the original database, not tickers, and are skipped.

The main value of this data is delisted companies that Yahoo Finance no longer has. Prices
are not dividend-adjusted and should not be mixed with the Yahoo data in pricedata/oslobors
or pricedata/us without checking the overlap.

Cleaning:
  - Rows identical (OHLCV) to the previous trading day are dropped. The source filled
    holidays such as Easter with the previous day's values.
  - Prices are stored as float(7,2), so prices above 99999.99 are capped at that value. Capped
    rows are dropped, and tickers with more than 1% capped rows (BRKA) are skipped.
  - OSE: ETPs (OBX*) and subscription rights (*-R) are skipped.
  - US: tickers that are ETFs today (NASDAQ Trader symbol directory) are skipped. ETFs that
    have been delisted since cannot be identified and are kept.
  - ST: ETPs (XACT*, SPOTR*) and Oslo shares quoted in Stockholm (an OSE ticker plus "O", e.g.
    EQNRO) are skipped.
  - CPH: Danish investment funds (fund family prefixes such as DKI, SYI, SPI) that are not listed
    as shares today are skipped.

A metadata.json (machine-readable, per-ticker coverage) and README.md (human-readable
description) are written to save_dir.
"""
import argparse
import gzip
import json
import os
import re
from datetime import date

import pandas as pd

from downloadNordic import get_nordic_tickers
from downloadOsloBors import get_oslo_tickers, save_monthly
from downloadUS import get_us_etfs, get_us_tickers

# Default paths
data_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
save_dirs = {
    "OSE": "/home/erlend/data/pricedata/oslobors_hist/monthly",
    "N": "/home/erlend/data/pricedata/us_hist/monthly/N",
    "A": "/home/erlend/data/pricedata/us_hist/monthly/A",
    "O": "/home/erlend/data/pricedata/us_hist/monthly/O",
    "ST": "/home/erlend/data/pricedata/nordic_hist/monthly/ST",
    "CPH": "/home/erlend/data/pricedata/nordic_hist/monthly/CPH",
    "BTSE": "/home/erlend/data/pricedata/btse_hist/monthly",
}
exchange_names = {"OSE": "Oslo Børs", "N": "NYSE", "A": "NYSE American", "O": "Nasdaq",
                  "ST": "Nasdaq Stockholm", "CPH": "Nasdaq Copenhagen",
                  "BTSE": "BTSE (pan-European, mixed venues)"}
currencies = {"OSE": "NOK", "ST": "SEK", "CPH": "DKK", "BTSE": "the venue's local currency (mixed)"}
yahoo_dirs = {"OSE": "pricedata/oslobors", "ST": "pricedata/nordic/ST", "CPH": "pricedata/nordic/CPH"}
listings = {"OSE": "Euronext Oslo", "ST": "Nasdaq Stockholm", "CPH": "Nasdaq Copenhagen", "BTSE": "BTSE"}

# Ticker prefixes of Danish investment fund families (Danske Invest, Sydinvest, Sparinvest, ...)
cph_fund_re = re.compile(r"^(?:ABI|ALI|AMI|BAI|BAK|BDI|BIV|BLK|BSK|CAI|COI|CWI|DKI|FII|FIK|FPI|FPK|GRI|HAI|HPI|"
                         r"III|IIK|IIV|INI|IRA|IRI|JYI|LSI|LSK|MAJ|MMI|MSI|NDI|NYI|PFI|PMI|SEI|SHI|SKI|SPI|SPV|"
                         r"SSI|STI|SYI|SYV|VAI|WEI)")

# Known ticker changes in the dump period: old ticker -> current ticker.
# The tables are kept separate; this is only recorded in the metadata.
successors = {
    "MHG": "MOWI",
    "STL": "EQNR",
    "DETNOR": "AKERBP",
    "OPERA": "OTELLO",
}

# Matches one value row: (id,'date','ticker',exch,open,high,low,close,volume,value,alert)
row_re = re.compile(r"\(\d+,'([\d-]+)','[^']*',-?\d+,([-\d.]+),([-\d.]+),([-\d.]+),([-\d.]+),(-?\d+),(-?\d+),-?\d+\)")


def is_excluded(table, exchange, etfs, listed=None, ose_tables=frozenset()):
    if exchange == "OSE":
        if table.startswith("OBX"):
            return "ETP"
        if table.endswith("-R"):
            return "subscription right"
    elif exchange == "ST":
        if table.startswith(("XACT", "SPOTR")):
            return "ETP"
        if table.endswith("O") and table[:-1] in ose_tables:
            return "Oslo share"
    elif exchange == "CPH":
        if cph_fund_re.match(table) and not (listed and table in listed):
            return "investment fund"
    elif table in etfs:
        return "ETF"
    return None


# Parse the dump into {table: DataFrame}
def parse_dump(path):
    rows = {}
    table = None
    with gzip.open(path, "rt", encoding="latin1") as f:
        for line in f:
            m = re.match(r"INSERT INTO `(.+?)`", line)
            if m:
                # Lower-case tables (paper, tickers) are helper tables, not tickers
                table = m.group(1) if not m.group(1).islower() else None
                if table:
                    rows.setdefault(table, [])
            elif line.startswith("UNLOCK TABLES"):
                table = None
            if table:
                rows[table].extend(row_re.findall(line))
    columns = ["date", "open", "high", "low", "close", "volume", "value"]
    frames = {}
    for table, data in rows.items():
        df = pd.DataFrame(data, columns=columns)
        df[["open", "high", "low", "close"]] = df[["open", "high", "low", "close"]].astype(float)
        df[["volume", "value"]] = df[["volume", "value"]].astype("int64")
        df["date"] = pd.to_datetime(df["date"])
        frames[table] = df.sort_values("date").drop_duplicates("date").reset_index(drop=True)
    return frames


# Prices at or above the float(7,2) column limit are capped and unusable
price_cap = 99999.99
max_capped_share = 0.01


# Drop rows with a capped price
def drop_capped(df):
    capped = (df[["open", "high", "low", "close"]] >= price_cap).any(axis=1)
    return df[~capped].reset_index(drop=True), int(capped.sum())


# Drop rows that repeat the previous day's OHLCV exactly (holiday filler)
def drop_filler(df):
    ohlcv = df[["open", "high", "low", "close", "volume"]]
    filler = (ohlcv == ohlcv.shift()).all(axis=1)
    return df[~filler].reset_index(drop=True), int(filler.sum())


# Convert to Binance kline-style rows (see downloadOsloBors.py)
def to_klines(df):
    open_time = pd.DatetimeIndex(df["date"]).tz_localize("UTC")
    return pd.DataFrame({
        "open_time": open_time.as_unit("ms").asi8,
        "open": df["open"].values,
        "high": df["high"].values,
        "low": df["low"].values,
        "close": df["close"].values,
        "volume": df["volume"].values,
        "close_time": (open_time + pd.Timedelta(days=1)).as_unit("ms").asi8 - 1,
        "quote_volume": df["value"].values,
        "count": 0,
        "taker_buy_volume": 0,
        "taker_buy_quote_volume": 0,
        "ignore": 0,
        "month": open_time.strftime("%Y-%m"),
    })


readme_template = """# {exchange_name} historical daily prices {start_year}-{end_year} (SQL dump import)

Generated by `importOseSql.py` on {generated} from `{source}`.

## Contents
- {n_tickers} tickers, {n_rows} daily rows, {start} to {end}.
- {n_delisted} tickers are not listed on {listing} today (delisted, merged or renamed).
  This is the main reason to use this data: Yahoo Finance does not have them.
- Per-ticker coverage, listing status and known successor tickers are in `metadata.json`.

## Layout and format
`{{TICKER}}/1d/{{TICKER}}-1d-{{YYYY-MM}}.zip`, each with one headerless CSV in Binance kline format:

| column | content |
|---|---|
| open_time | trading date 00:00 UTC, epoch ms |
| open, high, low, close | price in {currency} |
| volume | shares traded |
| close_time | open_time + 1 day - 1 ms |
| quote_volume | turnover in {currency} (from the source) |
| count, taker_buy_volume, taker_buy_quote_volume, ignore | always 0 |

## Caveats for backtesting
- **Not dividend-adjusted.** Prices largely match Yahoo's split-adjusted, unadjusted close, but
  some corporate actions (e.g. demergers) may differ. Do not splice with the Yahoo data
  (`{yahoo_dir}`) without checking the overlap.
- **Split-adjusted only up to {end}.** Splits after the dump ended (e.g. AAPL 4:1 in 2020) are
  not applied, so prices differ from Yahoo's by the split factor. Apply later splits (e.g. from
  `actions.csv` in `{yahoo_dir}`) before combining.
- **Survivorship:** the dump only covers stocks the original database tracked, not the whole
  exchange, and data ends {end}.
- **Ticker changes** (e.g. MHG -> MOWI, STL -> EQNR) are separate tickers; known ones are in
  `successor` in `metadata.json`.
- **Ticker reuse:** a symbol may belong to a different company today than in the dump.
- **Removed:** {n_filler} holiday filler rows (identical to the previous day), and
  {n_excluded} excluded instruments: {excluded}.{etf_note}
"""


def main():
    parser = argparse.ArgumentParser(description="Import an ebh_stock SQL dump to monthly zip files")
    parser.add_argument("--exchange", default="OSE", choices=list(save_dirs),
                        help="Exchange of the dump: OSE, N (NYSE), A (NYSE American), O (Nasdaq), ST (Stockholm), CPH (Copenhagen), BTSE (pan-European)")
    parser.add_argument("--dump", default=None,
                        help="Path to the .sql.gz dump (default: data/ebh_stock-{EXCHANGE}.sql.gz)")
    parser.add_argument("--save-dir", default=None, help="Output directory (default: per exchange)")
    args = parser.parse_args()
    exchange = args.exchange
    args.dump = args.dump or os.path.join(data_dir, f"ebh_stock-{exchange}.sql.gz")
    args.save_dir = args.save_dir or save_dirs[exchange]
    os.makedirs(args.save_dir, exist_ok=True)

    frames = parse_dump(args.dump)
    etfs = set()
    ose_tables = set()
    if exchange == "ST":
        ose_dump = os.path.join(data_dir, "ebh_stock-OSE.sql.gz")
        with gzip.open(ose_dump, "rt", encoding="latin1") as f:
            ose_tables = {m.group(1) for line in f if (m := re.match(r"INSERT INTO `(.+?)`", line))}
    try:
        if exchange == "OSE":
            listed = set(get_oslo_tickers())
        elif exchange in ("ST", "CPH"):
            listed = set(get_nordic_tickers([exchange])["ticker"])
        elif exchange == "BTSE":
            # No current listing source; tables are E-{SYMBOL}{VENUE SUFFIX}
            listed = None
        else:
            listed = set(get_us_tickers()["ticker"])
            etfs = get_us_etfs()
    except Exception as e:
        if exchange in ("N", "A", "O"):
            raise SystemExit(f"Could not fetch the NASDAQ Trader symbol directory, needed to skip ETFs: {e}")
        print(f"Could not fetch the current listing ({e}); listed_now will be null")
        listed = None

    tickers, excluded = {}, {}
    n_filler = 0
    for table, df in sorted(frames.items()):
        reason = is_excluded(table, exchange, etfs, listed, ose_tables)
        if reason:
            excluded[table] = reason
            continue
        capped_df, capped = drop_capped(df)
        if capped > max_capped_share * len(df):
            excluded[table] = f"{capped} rows above the price limit {price_cap}"
            continue
        df, filler = drop_filler(capped_df)
        n_filler += filler
        if df.empty:
            continue
        save_monthly(table, "1d", to_klines(df), base_dir=args.save_dir)
        tickers[table] = {
            "rows": len(df),
            "start": df["date"].min().strftime("%Y-%m-%d"),
            "end": df["date"].max().strftime("%Y-%m-%d"),
            "filler_rows_removed": filler,
            "capped_rows_removed": capped,
            "listed_now": None if listed is None else table in listed,
            "successor": successors.get(table) if exchange == "OSE" else None,
        }
        print(f"{table}: {len(df)} rows")

    start = min(t["start"] for t in tickers.values())
    end = max(t["end"] for t in tickers.values())
    currency = currencies.get(exchange, "USD")
    metadata = {
        "source": os.path.basename(args.dump),
        "generated": date.today().isoformat(),
        "exchange": exchange_names[exchange],
        "timeframes": ["1d"],
        "timezone": "UTC (open_time is the trading date at 00:00)",
        "currency": currency,
        "adjusted": "split-adjusted only, not dividend-adjusted",
        "columns": ["open_time", "open", "high", "low", "close", "volume", "close_time",
                    "quote_volume", "count", "taker_buy_volume", "taker_buy_quote_volume", "ignore"],
        "start": start,
        "end": end,
        "excluded": excluded,
        "tickers": tickers,
    }
    with open(os.path.join(args.save_dir, "metadata.json"), "w") as f:
        json.dump(metadata, f, indent=2, ensure_ascii=False)

    n_delisted = sum(1 for t in tickers.values() if t["listed_now"] is False)
    with open(os.path.join(args.save_dir, "README.md"), "w") as f:
        f.write(readme_template.format(
            exchange_name=metadata["exchange"],
            listing=listings.get(exchange, "any US exchange as a common stock"),
            start_year=start[:4], end_year=end[:4], currency=currency,
            yahoo_dir=yahoo_dirs.get(exchange, "pricedata/us"),
            generated=metadata["generated"], source=metadata["source"], n_tickers=len(tickers),
            n_rows=sum(t["rows"] for t in tickers.values()), start=start, end=end,
            n_delisted=n_delisted, n_filler=n_filler, n_excluded=len(excluded),
            excluded=", ".join(f"{k} ({v})" for k, v in excluded.items()),
            etf_note="" if exchange not in ("N", "A", "O") else
            "\n  ETFs were identified by today's ETF list; delisted ETFs could not be identified and are kept."))
    print(f"Imported {len(tickers)} tickers to {args.save_dir}, skipped {len(excluded)}")


if __name__ == "__main__":
    main()
