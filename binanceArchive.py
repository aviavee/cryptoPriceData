"""
Helpers for listing what exists in the public Binance data archive (data.binance.vision).

The exchangeInfo APIs only return symbols that are still listed, so delisted symbols can only be
discovered by listing the archive itself (an S3 bucket). Used by the download scripts to also
download data for delisted symbols (needed for survivorship-bias-free backtesting).
"""

import xml.etree.ElementTree as ET

import requests

BUCKET_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}


def _list(prefix, delimiter=None):
    """Yield (common_prefixes, keys) pages for a bucket prefix, following pagination."""
    marker = ""
    while True:
        params = {"prefix": prefix, "marker": marker}
        if delimiter:
            params["delimiter"] = delimiter
        response = requests.get(BUCKET_URL, params=params)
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
