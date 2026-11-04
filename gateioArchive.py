"""
Helpers for listing what exists in the public Gate.io data archive (download.gatedata.org).

The currency_pairs API only returns symbols that are still listed, so delisted symbols can only be
discovered by listing the archive itself (the S3 bucket behind download.gatedata.org). Used by the
download scripts to also download data for delisted symbols (needed for survivorship-bias-free
backtesting).

The archive is organised by month, e.g. 'spot/candlesticks_1d/202401/BTC_USDT-202401.csv.gz'.
"""

import xml.etree.ElementTree as ET

import requests

from downloadUtil import TIMEOUT, session

# download.gatedata.org ignores listing parameters, so list the bucket directly
BUCKET_URL = "https://gateio-public-data.s3.ap-northeast-1.amazonaws.com"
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


def list_months(data_path):
    """All months ('YYYYMM') in the archive for e.g. 'spot/candlesticks_1d'."""
    base = f"{data_path}/"
    months = []
    for prefixes, _ in _list(base, delimiter="/"):
        months += [p[len(base):].rstrip("/") for p in prefixes]
    return sorted(months)


def list_files(data_path, month):
    """Archive keys of all .csv.gz files for a month, e.g. ('spot/candlesticks_1d', '202401')."""
    keys = []
    for _, page_keys in _list(f"{data_path}/{month}/"):
        keys += [k for k in page_keys if k.endswith(".csv.gz")]
    return keys


def ticker_from_key(key):
    """'spot/candlesticks_1d/202401/BTC_USDT-202401.csv.gz' -> 'BTC_USDT'."""
    return key.rsplit("/", 1)[-1].rsplit("-", 1)[0]
