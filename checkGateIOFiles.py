import os
from datetime import datetime, timedelta

def find_files_in_timeframe(path):
    """Yields all files within a specific timeframe directory."""
    for file in os.listdir(path):
        if file.endswith(".csv.gz"):
            yield file

def parse_date_from_filename(filename):
    """Extracts the date from the filename."""
    try:
        # Assuming the filename format is like 'USDP_USDT-202401.csv.gz'
        date_str = filename.split('-')[-1].split('.')[0]  # Extract '202401'
        return datetime.strptime(date_str, '%Y%m')
    except ValueError:
        return None

def construct_download_url(base_url, biz, data_type, ticker, year_month):
    """Constructs a direct download URL for the missing file."""
    return f"{base_url}/{biz}/{data_type}/{year_month}/{ticker}-{year_month}.csv.gz"

def find_missing_files(base_directory, base_url):
    """Finds missing monthly files for each biz/data_type/ticker folder (layout used by downloadGateIOAll.py), between the min and max dates, and prints download URLs."""
    for biz in sorted(os.listdir(base_directory)):
        biz_path = os.path.join(base_directory, biz)
        if not os.path.isdir(biz_path):
            continue
        for data_type in sorted(os.listdir(biz_path)):
            data_type_path = os.path.join(biz_path, data_type)
            if not os.path.isdir(data_type_path):
                continue
            for ticker in sorted(os.listdir(data_type_path)):
                ticker_path = os.path.join(data_type_path, ticker)
                if not os.path.isdir(ticker_path):
                    continue
                files = list(find_files_in_timeframe(ticker_path))
                dates = sorted(d for d in (parse_date_from_filename(f) for f in files) if d is not None)
                if not dates:
                    continue
                present = set(dates)
                current_date = dates[0]
                while current_date <= dates[-1]:
                    if current_date not in present:
                        year_month = current_date.strftime('%Y%m')
                        print(f"Missing file in {biz}/{data_type}/{ticker}: {ticker}-{year_month}.csv.gz")
                        print(f"Download URL: {construct_download_url(base_url, biz, data_type, ticker, year_month)}")
                    current_date += timedelta(days=31)
                    current_date = datetime(current_date.year, current_date.month, 1)  # Normalize to first of month

# Same folder downloadGateIOAll.py saves to.
base_url = "https://download.gatedata.org"
find_missing_files('/home/erlend/data/pricedata/gateio', base_url)
