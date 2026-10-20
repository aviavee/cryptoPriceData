"""
Download historical ETF prices from Yahoo Finance (via yfinance) for backtesting cross-asset
trend/rotation strategies (e.g. SMA40w on an ETF universe).

Two curated lists, one directory each:

    US     Long-history US-listed ETFs (mostly 1993-2007 inception). Not tradable from the EEA
           (PRIIPs), used as proxies for in-sample tests and placebo runs.
    UCITS  European-listed UCITS ETFs that can be bought from Norway/EEA (Xetra .DE, London .L,
           Euronext Amsterdam .AS, SIX .SW). Used for the out-of-sample check on what is actually
           tradable. The STOXX Europe 600 sector ETFs on Xetra go back to ~2002.

The layout, file format and update logic are the same as downloadUS.py:

    {save_dir}/{GROUP}/{SYMBOL}/1d/{SYMBOL}-1d-{YYYY-MM}.zip
    {save_dir}/{GROUP}/{SYMBOL}/actions.csv

SYMBOL is the Yahoo symbol including the exchange suffix (IWDA.AS, EXSA.DE). Prices are NOT
dividend-adjusted, only split-adjusted (Yahoo's Close); distributions are in actions.csv, so total
return can be computed locally (matters for distributing bond and equity-income ETFs). Name,
asset class and listing currency are stored in metadata.json.

For personal, non-commercial use only (Yahoo Finance terms of use).
"""
import argparse
import os
import time

from downloadOsloBors import download_ticker, load_metadata, request_delay, save_metadata
from downloadUS import save_actions

# Define the directory to save the downloaded files
save_dir = "/home/erlend/data/pricedata/etf/monthly"

# Yahoo symbol -> (name, asset class, currency)
etfs = {
    "US": {
        # Equity: US
        "SPY": ("SPDR S&P 500", "equity_us", "USD"),
        "QQQ": ("Invesco QQQ (Nasdaq 100)", "equity_us", "USD"),
        "MDY": ("SPDR S&P MidCap 400", "equity_us", "USD"),
        "IWM": ("iShares Russell 2000", "equity_us", "USD"),
        # Equity: developed ex-US / regions / countries
        "EFA": ("iShares MSCI EAFE", "equity_dev", "USD"),
        "VGK": ("Vanguard FTSE Europe", "equity_dev", "USD"),
        "EWJ": ("iShares MSCI Japan", "equity_dev", "USD"),
        "EWG": ("iShares MSCI Germany", "equity_dev", "USD"),
        "EWU": ("iShares MSCI United Kingdom", "equity_dev", "USD"),
        "EWQ": ("iShares MSCI France", "equity_dev", "USD"),
        "EWL": ("iShares MSCI Switzerland", "equity_dev", "USD"),
        "EWD": ("iShares MSCI Sweden", "equity_dev", "USD"),
        "EWC": ("iShares MSCI Canada", "equity_dev", "USD"),
        "EWA": ("iShares MSCI Australia", "equity_dev", "USD"),
        # Equity: emerging
        "EEM": ("iShares MSCI Emerging Markets", "equity_em", "USD"),
        "EWZ": ("iShares MSCI Brazil", "equity_em", "USD"),
        "FXI": ("iShares China Large-Cap", "equity_em", "USD"),
        "EWT": ("iShares MSCI Taiwan", "equity_em", "USD"),
        "EWY": ("iShares MSCI South Korea", "equity_em", "USD"),
        "EWW": ("iShares MSCI Mexico", "equity_em", "USD"),
        # Equity: US sectors (Select Sector SPDRs, 1998)
        "XLB": ("Materials Select Sector SPDR", "sector", "USD"),
        "XLE": ("Energy Select Sector SPDR", "sector", "USD"),
        "XLF": ("Financial Select Sector SPDR", "sector", "USD"),
        "XLI": ("Industrial Select Sector SPDR", "sector", "USD"),
        "XLK": ("Technology Select Sector SPDR", "sector", "USD"),
        "XLP": ("Consumer Staples Select Sector SPDR", "sector", "USD"),
        "XLU": ("Utilities Select Sector SPDR", "sector", "USD"),
        "XLV": ("Health Care Select Sector SPDR", "sector", "USD"),
        "XLY": ("Consumer Discretionary Select Sector SPDR", "sector", "USD"),
        # Real estate
        "VNQ": ("Vanguard Real Estate", "real_estate", "USD"),
        "RWX": ("SPDR Dow Jones International Real Estate", "real_estate", "USD"),
        # Bonds
        "SHY": ("iShares 1-3 Year Treasury", "bond_gov", "USD"),
        "IEF": ("iShares 7-10 Year Treasury", "bond_gov", "USD"),
        "TLT": ("iShares 20+ Year Treasury", "bond_gov", "USD"),
        "TIP": ("iShares TIPS", "bond_gov", "USD"),
        "BWX": ("SPDR International Treasury", "bond_gov", "USD"),
        "LQD": ("iShares Investment Grade Corporate", "bond_credit", "USD"),
        "HYG": ("iShares High Yield Corporate", "bond_credit", "USD"),
        "EMB": ("iShares J.P. Morgan USD EM Bond", "bond_credit", "USD"),
        # Commodities
        "GLD": ("SPDR Gold Shares", "commodity", "USD"),
        "SLV": ("iShares Silver Trust", "commodity", "USD"),
        "DBC": ("Invesco DB Commodity Index", "commodity", "USD"),
        "DBA": ("Invesco DB Agriculture", "commodity", "USD"),
        "USO": ("United States Oil Fund", "commodity", "USD"),
    },
    "UCITS": {
        # Equity: global / US
        "IWDA.AS": ("iShares Core MSCI World", "equity_global", "EUR"),
        "VWRL.AS": ("Vanguard FTSE All-World (Dist)", "equity_global", "EUR"),
        "IUSN.DE": ("iShares MSCI World Small Cap", "equity_global", "EUR"),
        "SXR8.DE": ("iShares Core S&P 500", "equity_us", "EUR"),
        "EQQQ.DE": ("Invesco EQQQ Nasdaq-100", "equity_us", "EUR"),
        # Equity: Europe / countries
        "EXSA.DE": ("iShares STOXX Europe 600 (DE)", "equity_dev", "EUR"),
        "EXW1.DE": ("iShares Core EURO STOXX 50 (DE)", "equity_dev", "EUR"),
        "EXS1.DE": ("iShares Core DAX", "equity_dev", "EUR"),
        "ISF.L": ("iShares Core FTSE 100", "equity_dev", "GBP"),
        "CSSMI.SW": ("iShares SMI (CH)", "equity_dev", "CHF"),
        # Equity: Japan / Pacific / emerging
        "SJPA.L": ("iShares Core MSCI Japan IMI", "equity_dev", "USD"),
        "CPXJ.L": ("iShares Core MSCI Pacific ex-Japan", "equity_dev", "USD"),
        "IS3N.DE": ("iShares Core MSCI EM IMI", "equity_em", "EUR"),
        "IEEM.L": ("iShares MSCI EM (Dist)", "equity_em", "USD"),
        # Equity: STOXX Europe 600 sectors (iShares, Xetra, ~2002)
        "EXV1.DE": ("iShares STOXX Europe 600 Banks", "sector", "EUR"),
        "EXV2.DE": ("iShares STOXX Europe 600 Telecommunications", "sector", "EUR"),
        "EXV3.DE": ("iShares STOXX Europe 600 Technology", "sector", "EUR"),
        "EXV4.DE": ("iShares STOXX Europe 600 Health Care", "sector", "EUR"),
        "EXV5.DE": ("iShares STOXX Europe 600 Automobiles & Parts", "sector", "EUR"),
        "EXV6.DE": ("iShares STOXX Europe 600 Basic Resources", "sector", "EUR"),
        "EXV7.DE": ("iShares STOXX Europe 600 Chemicals", "sector", "EUR"),
        "EXV8.DE": ("iShares STOXX Europe 600 Construction & Materials", "sector", "EUR"),
        "EXV9.DE": ("iShares STOXX Europe 600 Travel & Leisure", "sector", "EUR"),
        "EXH1.DE": ("iShares STOXX Europe 600 Oil & Gas", "sector", "EUR"),
        "EXH2.DE": ("iShares STOXX Europe 600 Financial Services", "sector", "EUR"),
        "EXH3.DE": ("iShares STOXX Europe 600 Food & Beverage", "sector", "EUR"),
        "EXH4.DE": ("iShares STOXX Europe 600 Industrial Goods & Services", "sector", "EUR"),
        "EXH5.DE": ("iShares STOXX Europe 600 Insurance", "sector", "EUR"),
        "EXH6.DE": ("iShares STOXX Europe 600 Media", "sector", "EUR"),
        "EXH7.DE": ("iShares STOXX Europe 600 Personal & Household Goods", "sector", "EUR"),
        "EXH8.DE": ("iShares STOXX Europe 600 Retail", "sector", "EUR"),
        "EXH9.DE": ("iShares STOXX Europe 600 Utilities", "sector", "EUR"),
        "EXI5.DE": ("iShares STOXX Europe 600 Real Estate", "real_estate", "EUR"),
        # Real estate
        "IQQ6.DE": ("iShares Developed Markets Property Yield", "real_estate", "EUR"),
        # Bonds
        "IBGS.AS": ("iShares Euro Govt Bond 1-3yr", "bond_gov", "EUR"),
        "IEGA.AS": ("iShares Core Euro Govt Bond", "bond_gov", "EUR"),
        "IBGL.AS": ("iShares Euro Govt Bond 15-30yr", "bond_gov", "EUR"),
        "IDTL.L": ("iShares USD Treasury Bond 20+yr", "bond_gov", "USD"),
        "IBCI.AS": ("iShares Euro Inflation Linked Govt Bond", "bond_gov", "EUR"),
        "IEAC.AS": ("iShares Core Euro Corporate Bond", "bond_credit", "EUR"),
        "IHYG.L": ("iShares Euro High Yield Corporate Bond", "bond_credit", "EUR"),
        "IEMB.L": ("iShares J.P. Morgan USD EM Bond", "bond_credit", "USD"),
        # Commodities
        "4GLD.DE": ("Xetra-Gold (ETC)", "commodity", "EUR"),
        "SGLN.L": ("iShares Physical Gold (ETC)", "commodity", "USD"),
        "PHAG.L": ("WisdomTree Physical Silver (ETC)", "commodity", "USD"),
        "CMOD.L": ("Invesco Bloomberg Commodity", "commodity", "USD"),
    },
}


def main():
    parser = argparse.ArgumentParser(description="Download curated ETF prices from Yahoo Finance")
    parser.add_argument("--groups", nargs="+", default=list(etfs), choices=list(etfs),
                        help="Groups to download (default: US UCITS)")
    parser.add_argument("--tickers", nargs="+", default=None, metavar="SYMBOL",
                        help="Only these Yahoo symbols, e.g. SPY IWDA.AS (default: the whole list)")
    parser.add_argument("--full", action="store_true",
                        help="Ignore metadata.json and fetch the full history for every ticker")
    parser.add_argument("--save-dir", default=save_dir, help=f"Output directory (default: {save_dir})")
    parser.add_argument("--list", action="store_true", help="Only print the ticker list and exit")
    args = parser.parse_args()

    wanted = {t.upper() for t in args.tickers} if args.tickers else None
    if args.list:
        for group in args.groups:
            for symbol, (name, asset_class, currency) in etfs[group].items():
                if wanted is None or symbol in wanted:
                    print(f"{group:6} {symbol:10} {asset_class:14} {currency}  {name}")
        return

    failed = []
    for group in args.groups:
        listed = {s: v for s, v in etfs[group].items() if wanted is None or s in wanted}
        base_dir = os.path.join(args.save_dir, group)
        os.makedirs(base_dir, exist_ok=True)
        metadata = load_metadata(base_dir)
        for i, (symbol, (name, asset_class, currency)) in enumerate(listed.items(), 1):
            prefix = f"[{group} {i}/{len(listed)}] {symbol} 1d"
            try:
                state = metadata["tickers"].setdefault(symbol, {})
                ticker_dir = os.path.join(base_dir, symbol)
                rows, new_rows, mode = download_ticker(
                    symbol, "1d", state, adjusted=False, full=args.full, symbol=symbol, base_dir=base_dir,
                    on_actions=lambda df: save_actions(ticker_dir, df))
                print(f"{prefix}: {rows} rows fetched, {new_rows} new ({mode})")
                if rows == 0:
                    failed.append(f"{group}:{symbol}")
                else:
                    state.update(name=name, asset_class=asset_class, currency=currency)
            except Exception as e:
                print(f"{prefix}: error {e}")
                failed.append(f"{group}:{symbol}")
            time.sleep(request_delay)
            if not metadata["tickers"].get(symbol):
                metadata["tickers"].pop(symbol, None)
            save_metadata(metadata, base_dir)

    if failed:
        print(f"No data for {len(failed)}: {' '.join(failed)}")


if __name__ == "__main__":
    main()
