"""
Shared, robust HTTP download helpers for the archive download scripts (Binance, Gate.io).

- One requests session with retries/backoff on transient errors and a timeout on every request.
- Atomic downloads: data goes to a .part file that is verified (zip/gzip) and only then renamed into
  place, so an interrupted download never leaves a truncated file that later runs would skip.
- run_jobs(): a thread pool that reports every failed job instead of silently swallowing errors.
"""

import gzip
import os
import time
import zipfile

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

TIMEOUT = 60  # seconds; without a timeout a stalled connection hangs a worker thread forever

# Shared session that retries transient failures (connection errors, 429, 5xx) with backoff.
# requests.Session is safe to share between threads for plain GETs like these.
session = requests.Session()
_retry = Retry(total=5, backoff_factor=2, status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",))
session.mount("https://", HTTPAdapter(max_retries=_retry, pool_maxsize=64))


def verify_archive(path, name=None):
    """Raise if path (judged by name's extension, default path) is not a complete zip/gzip file."""
    name = name or path
    if name.endswith(".zip"):
        with zipfile.ZipFile(path) as zf:
            bad = zf.testzip()
        if bad is not None:
            raise zipfile.BadZipFile(f"corrupt member {bad} in {name}")
    elif name.endswith(".gz"):
        with gzip.open(path, "rb") as f:
            while f.read(1 << 20):
                pass


def download_file(url, save_path, attempts=4):
    """Download url to save_path atomically and verify it is a complete zip/gzip archive.

    The data goes to a .part file that is only renamed into place once complete and valid, so an
    interrupted or corrupt download never leaves a file that later runs would mistake for done.
    The session retries failed requests, but a connection dropped mid-body is not covered by that,
    so the whole file is retried here too (with backoff). HTTP errors (e.g. 404) are raised at once.
    """
    tmp_path = save_path + ".part"
    for attempt in range(1, attempts + 1):
        try:
            with session.get(url, stream=True, timeout=TIMEOUT) as response:
                response.raise_for_status()
                with open(tmp_path, "wb") as f:
                    for chunk in response.iter_content(chunk_size=1 << 16):
                        f.write(chunk)
            verify_archive(tmp_path, save_path)
            os.replace(tmp_path, save_path)
            return
        except requests.exceptions.HTTPError:
            raise
        except (requests.exceptions.RequestException, zipfile.BadZipFile, OSError, EOFError) as e:
            if attempt == attempts:
                raise
            print(f"Retry {attempt}/{attempts - 1} for {url}: {e!r}", flush=True)
            time.sleep(5 * attempt)
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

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
