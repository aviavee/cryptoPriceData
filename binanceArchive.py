"""
Helpers for listing what exists in the public Binance data archive (data.binance.vision).

The exchangeInfo APIs only return symbols that are still listed, so delisted symbols can only be
discovered by listing the archive itself (an S3 bucket). Used by the download scripts to also
download data for delisted symbols (needed for survivorship-bias-free backtesting).
"""

import os
import re
import xml.etree.ElementTree as ET

import requests

# Re-exported so the download scripts can import everything from here
from downloadUtil import TIMEOUT, download_file, run_jobs, session  # noqa: F401

BASE_URL = "https://data.binance.vision"
BUCKET_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}


def _list(prefix, delimiter=None):
    """Yield (common_prefixes, keys) pages for a bucket prefix, following pagination."""
    marker = ""
    while True:
        params = {"prefix": prefix, "marker": marker}
        if delimiter:
            params["delimiter"] = delimiter
        response = session.get(BUCKET_URL, params=params, timeout=TIMEOUT)
        response.raise_for_status()
        root = ET.fromstring(response.content)
        prefixes = [e.text for e in root.findall("s3:CommonPrefixes/s3:Prefix", _NS)]
        keys = [e.text for e in root.findall("s3:Contents/s3:Key", _NS)]
        yield prefixes, keys
        if root.findtext("s3:IsTruncated", namespaces=_NS) != "true":
            return
        marker = root.findtext("s3:NextMarker", namespaces=_NS) or (keys or prefixes)[-1]


def list_symbols(market_path):
    """All symbols in the archive for e.g. 'spot/monthly/klines' or 'futures/um/monthly/klines'."""
    base = f"data/{market_path}/"
    symbols = set()
    for prefixes, _ in _list(base, delimiter="/"):
        symbols.update(p[len(base):].rstrip("/") for p in prefixes)
    return symbols


def list_zip_files(prefix):
    """Archive keys of all .zip files under a prefix, e.g. 'data/spot/monthly/klines/BTCUSDT/1d/'."""
    keys = []
    for _, page_keys in _list(prefix):
        keys += [k for k in page_keys if k.endswith(".zip")]
    return keys


_DATE_RE = re.compile(r"-(\d{4})-(\d{2})(?:-\d{2})?\.zip$")


def months_cutoff(months):
    """'YYYY-MM' of the first month to keep when downloading only the last `months` months
    (months=1 means the current month only, i.e. the latest daily files / no completed monthly file)."""
    from datetime import date
    today = date.today()
    total = today.year * 12 + today.month - 1 - (months - 1)
    return f"{total // 12:04d}-{total % 12 + 1:02d}"


def download_missing(archive_prefix, local_dir, since=None):
    """Download every .zip under an archive prefix that is not already in local_dir.

    since: optional 'YYYY-MM'; files whose name dates (…-YYYY-MM.zip or …-YYYY-MM-DD.zip) are
    earlier are skipped. Used to fetch only the most recent data.

    Returns the number of files downloaded. 404s (listed but not yet served) are skipped; any other
    error propagates so the caller can report the job as failed instead of silently losing data.
    """
    os.makedirs(local_dir, exist_ok=True)
    downloaded = 0
    for key in list_zip_files(archive_prefix):
        if since:
            m = _DATE_RE.search(key)
            if m and f"{m.group(1)}-{m.group(2)}" < since:
                continue
        save_path = os.path.join(local_dir, os.path.basename(key))
        if os.path.exists(save_path) and os.path.getsize(save_path) > 0:
            continue
        url = f"{BASE_URL}/{key}"
        try:
            download_file(url, save_path)
        except requests.exceptions.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                continue
            raise
        print(f"Downloaded {url} to {save_path}", flush=True)
        downloaded += 1
    return downloaded


# ---------------------------------------------------------------------------------------------
# Daily "tail": monthly archive files only appear a few days into the next month, daily files the
# next day. The daily tree holds just the days after the newest local monthly file; daily files of
# a month are deleted once its monthly file is on disk, so the two trees never overlap for long.
# ---------------------------------------------------------------------------------------------

_MONTHLY_RE = re.compile(r"-(\d{4}-\d{2})\.zip$")
_DAILY_RE = re.compile(r"-(\d{4}-\d{2})-\d{2}\.zip$")


def last_monthly(monthly_dir):
    """Newest 'YYYY-MM' with a non-empty monthly zip in monthly_dir, or None."""
    if not os.path.isdir(monthly_dir):
        return None
    months = [m.group(1) for f in os.listdir(monthly_dir)
              if (m := _MONTHLY_RE.search(f)) and os.path.getsize(os.path.join(monthly_dir, f)) > 0]
    return max(months, default=None)


def _next_month(ym):
    y, m = map(int, ym.split("-"))
    return f"{y + m // 12:04d}-{m % 12 + 1:02d}"


def prune_daily(daily_dir, monthly_dir):
    """Delete daily zips of months that are covered by a monthly zip. Returns the number deleted."""
    if not os.path.isdir(daily_dir):
        return 0
    covered = last_monthly(monthly_dir)
    removed = 0
    for f in os.listdir(daily_dir):
        m = _DAILY_RE.search(f)
        if m and covered and m.group(1) <= covered:
            os.remove(os.path.join(daily_dir, f))
            removed += 1
    return removed


def download_daily_tail(daily_archive_dir, stem, monthly_dir, daily_dir, fallback_months=2):
    """Download the daily zips for every month after the newest local monthly file.

    daily_archive_dir: e.g. 'data/spot/daily/klines/BTCUSDT/1h/'; stem: e.g. 'BTCUSDT-1h'.
    Without any monthly file (new listing), the last `fallback_months` months are fetched.
    Only the months needed are listed (key prefix '<stem>-YYYY-MM'), so this is cheap.
    """
    prune_daily(daily_dir, monthly_dir)
    covered = last_monthly(monthly_dir)
    current = months_cutoff(1)
    month = _next_month(covered) if covered else months_cutoff(fallback_months)
    downloaded = 0
    while month <= current:
        downloaded += download_missing(f"{daily_archive_dir}{stem}-{month}", daily_dir)
        month = _next_month(month)
    return downloaded
