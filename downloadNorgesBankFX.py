"""
Download official daily exchange rates (NOK fixing) from Norges Bank's open SDMX API.

Source: https://data.norges-bank.no/api/data/EXR/B..NOK.SP  (business-day spot rates, fixed around
14:15 CET in the ECB concertation). The rates are mid rates, not traded prices.

Layout and file format are the same as the other downloaders (downloadOsloBors.py, downloadETF.py):

    {save_dir}/NORGESBANK/{BASE}NOK/1d/{BASE}NOK-1d-{YYYY-MM}.zip
    {save_dir}/NORGESBANK/metadata.json

Each zip holds one headerless CSV with Binance kline columns. open/high/low/close all hold the
fixing, volume/count/taker columns are 0. Rates are normalised to NOK per ONE unit of the base
currency (Norges Bank quotes e.g. SEK, DKK and JPY per 100 units; the original multiplier is kept
in metadata.json as unit_mult).

Updates are incremental: only the last --overlap days before the last stored date are re-fetched
and merged into the existing monthly files (Norges Bank sometimes revises recent values).
"""
import argparse
import io
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd

from downloadOsloBors import load_metadata, save_metadata, save_monthly
from downloadUtil import TIMEOUT, session

save_dir = "/home/erlend/data/pricedata/fx/monthly"
group = "NORGESBANK"
api_url = "https://data.norges-bank.no/api/data/EXR/B.{currencies}.NOK.SP"
history_start = "1990-01-01"  # earliest available is ~1990 for most series (EUR from 1999)
DAY_MS = 86_400_000


def fetch(currencies, start):
    """Return a DataFrame with BASE_CUR, UNIT_MULT, TIME_PERIOD, OBS_VALUE, BASE_NAME."""
    url = api_url.format(currencies="+".join(currencies))
    params = {"format": "csv", "startPeriod": start, "locale": "en"}
    for attempt in range(1, 4):
        try:
            r = session.get(url, params=params, timeout=TIMEOUT)
            if r.status_code == 404:  # SDMX: no observations in the period
                return pd.DataFrame()
            r.raise_for_status()
            break
        except Exception as e:
            if attempt == 3:
                raise
            print(f"Retry {attempt}/2: {e!r}", flush=True)
            time.sleep(5 * attempt)
    df = pd.read_csv(io.StringIO(r.text), sep=";", dtype={"OBS_VALUE": str})
    df = df.rename(columns={"Base Currency": "BASE_NAME"})
    return df[["BASE_CUR", "BASE_NAME", "UNIT_MULT", "TIME_PERIOD", "OBS_VALUE"]]


def to_klines(df):
    """Rows of one currency -> kline DataFrame (with a 'month' column for save_monthly)."""
    day = pd.to_datetime(df["TIME_PERIOD"], utc=True)
    # locale=en formats values >= 1000 with a thousands separator ("1,119.01")
    value = pd.to_numeric(df["OBS_VALUE"].str.replace(",", "", regex=False), errors="coerce")
    rate = (value / (10 ** df["UNIT_MULT"].astype(int))).round(8)
    # Milliseconds since epoch, independent of pandas' datetime resolution (ns in 1.x, s/us in 2.x)
    open_time = ((day - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(milliseconds=1)).astype("int64")
    out = pd.DataFrame({
        "open_time": open_time.values,
        "open": rate.values, "high": rate.values, "low": rate.values, "close": rate.values,
        "volume": 0,
        "close_time": (open_time + DAY_MS - 1).values,
        "quote_volume": 0, "count": 0, "taker_buy_volume": 0, "taker_buy_quote_volume": 0, "ignore": 0,
        "month": day.dt.strftime("%Y-%m").values,
    })
    return out.dropna(subset=["close"]).sort_values("open_time")


def main():
    parser = argparse.ArgumentParser(description="Download official NOK exchange rates from Norges Bank")
    parser.add_argument("--currencies", nargs="+", default=None, metavar="CUR",
                        help="Base currencies, e.g. USD EUR SEK (default: all Norges Bank publishes)")
    parser.add_argument("--full", action="store_true", help="Ignore metadata.json and fetch the full history")
    parser.add_argument("--overlap", type=int, default=14,
                        help="Days before the last stored date to re-fetch on update (default: 14)")
    parser.add_argument("--save-dir", default=save_dir, help=f"Output directory (default: {save_dir})")
    args = parser.parse_args()

    base_dir = os.path.join(args.save_dir, group)
    os.makedirs(base_dir, exist_ok=True)
    metadata = load_metadata(base_dir)
    tickers = metadata["tickers"]
    wanted = [c.upper() for c in args.currencies] if args.currencies else [""]  # "" = all series

    # One request for everything, starting at the earliest date any requested series needs
    # (when fetching all, a currency Norges Bank adds later is only fetched in full with --full)
    # Series not updated for 60+ days (discontinued) are ignored when fetching all, so they don't
    # drag the start date back
    cutoff = (date.today() - timedelta(days=60)).isoformat()
    check = wanted if wanted != [""] else [
        t[:-3] for t, s in tickers.items() if s.get("1d", {}).get("last_date", "")[:10] >= cutoff]
    starts = [history_start] if args.full or not check else []
    for cur in check:
        last = tickers.get(f"{cur}NOK", {}).get("1d", {}).get("last_date")
        starts.append((date.fromisoformat(last[:10]) - timedelta(days=args.overlap)).isoformat()
                      if last else history_start)
    start = min(starts)

    print(f"Fetching {'all currencies' if wanted == [''] else ' '.join(wanted)} from {start}", flush=True)
    df = fetch(wanted, start)
    if df.empty:
        print("No data returned")
        return

    failed = []
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for cur, rows in sorted(df.groupby("BASE_CUR")):
        ticker = f"{cur}NOK"
        try:
            klines = to_klines(rows)
            if klines.empty:
                failed.append(ticker)
                continue
            state = tickers.get(ticker, {})
            merge = bool(state) and not args.full
            save_monthly(ticker, "1d", klines, base_dir=base_dir, merge=merge)
            tf = state.get("1d", {})
            first = klines["open_time"].iloc[0]
            if merge and tf.get("first_open_time") is not None:
                first = min(first, tf["first_open_time"])
            last = klines["open_time"].iloc[-1]
            fmt = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M")
            state.update(
                name=rows["BASE_NAME"].iloc[0], currency="NOK", base=cur, source="Norges Bank EXR B.SP",
                unit_mult=int(rows["UNIT_MULT"].iloc[0]),
            )
            state["1d"] = {"first_open_time": int(first), "first_date": fmt(first),
                           "last_open_time": int(last), "last_date": fmt(last),
                           "check_close": float(klines["close"].iloc[-1]), "updated": now}
            tickers[ticker] = state
            print(f"{ticker} 1d: {len(klines)} rows ({'update' if merge else 'full'}), "
                  f"last {fmt(last)[:10]} = {klines['close'].iloc[-1]:.4f}", flush=True)
        except Exception as e:
            print(f"{ticker} 1d: error {e!r}", flush=True)
            failed.append(ticker)
    save_metadata(metadata, base_dir)

    missing = [c for c in wanted if c and c not in set(df["BASE_CUR"])]
    if failed or missing:
        print(f"No data for {len(failed) + len(missing)}: {' '.join(failed + missing)}")


if __name__ == "__main__":
    main()
