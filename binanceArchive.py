"""
Helpers for listing what exists in the public Binance data archive (data.binance.vision).

The exchangeInfo APIs only return symbols that are still listed, so delisted symbols can only be
discovered by listing the archive itself (an S3 bucket). Used by the download scripts to also
download data for delisted symbols (needed for survivorship-bias-free backtesting).
"""

import os
import xml.etree.ElementTree as ET
import zipfile

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://data.binance.vision"
BUCKET_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
TIMEOUT = 60  # seconds; without a timeout a stalled connection hangs a worker thread forever

# Shared session that retries transient failures (connection errors, 429, 5xx) with backoff.
# requests.Session is safe to share between threads for plain GETs like these.
session = requests.Session()
_retry = Retry(total=5, backoff_factor=2, status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",))
session.mount("https://", HTTPAdapter(max_retries=_retry, pool_maxsize=64))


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


def download_file(url, save_path):
    """Download url to save_path atomically and verify it is a readable zip.

    The data goes to a .part file that is only renamed into place once complete and valid, so an
    interrupted or corrupt download never leaves a file that later runs would mistake for done.
    """
    tmp_path = save_path + ".part"
    try:
        with session.get(url, stream=True, timeout=TIMEOUT) as response:
            response.raise_for_status()
            with open(tmp_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=1 << 16):
                    f.write(chunk)
        if save_path.endswith(".zip"):
            with zipfile.ZipFile(tmp_path) as zf:
                bad = zf.testzip()
            if bad is not None:
                raise zipfile.BadZipFile(f"corrupt member {bad} in {url}")
        os.replace(tmp_path, save_path)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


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


def run_jobs(jobs, fn, num_threads, on_success=None):
    """Run fn(job) for each job in a thread pool, reporting every failure instead of swallowing it.

    on_success(job) is called (in the main thread) only after a job finished without error.
    Returns the list of (job, exception) failures and prints a summary.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    failures = []
    executor = ThreadPoolExecutor(max_workers=num_threads)
    try:
        future_to_job = {executor.submit(fn, job): job for job in jobs}
        for future in as_completed(future_to_job):
            job = future_to_job[future]
            exc = future.exception()
            if exc is None:
                if on_success:
                    on_success(job)
            else:
                failures.append((job, exc))
                print(f"FAILED {job}: {exc!r}", flush=True)
    except KeyboardInterrupt:
        print("\nInterrupted, cancelling pending jobs...", flush=True)
        executor.shutdown(wait=False, cancel_futures=True)
        raise
    executor.shutdown()
    print(f"Done: {len(jobs) - len(failures)} jobs ok, {len(failures)} failed", flush=True)
    for job, exc in failures:
        print(f"  failed: {job}: {exc!r}", flush=True)
    return failures
