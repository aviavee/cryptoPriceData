"""
Helpers for listing what exists in the public Binance data archive (data.binance.vision).

The exchangeInfo APIs only return symbols that are still listed, so delisted symbols can only be
discovered by listing the archive itself (an S3 bucket). Used by the download scripts to also
download data for delisted symbols (needed for survivorship-bias-free backtesting).
"""

import os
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


def download_missing(archive_prefix, local_dir):
    """Download every .zip under an archive prefix that is not already in local_dir.

    Returns the number of files downloaded. 404s (listed but not yet served) are skipped; any other
    error propagates so the caller can report the job as failed instead of silently losing data.
    """
    os.makedirs(local_dir, exist_ok=True)
    downloaded = 0
    for key in list_zip_files(archive_prefix):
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
