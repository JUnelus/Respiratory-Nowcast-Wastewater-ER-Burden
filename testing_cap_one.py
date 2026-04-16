import requests
import csv
import os


def fetch_stock_prices(start_date: int, end_date: int, output_dir="raw_stock_prices_database"):
    """
    Fetch stock prices from the API between start_date and end_date (inclusive),
    and save them as a single CSV file.

    Example:
        fetch_stock_prices(20220101, 20220131)
    """
    url = "https://api.codesignalcontent.com/stockPrices/api/getPrices?date={}"
    os.makedirs(output_dir, exist_ok=True)

    output_file = os.path.join(output_dir, f"stock_prices_{start_date}_{end_date}.csv")

    with open(output_file, mode="w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "symbol", "price"])  # CSV header

        current = start_date
        while current <= end_date:
            try:
                response = requests.get(url.format(current))
                response.raise_for_status()
                data = response.json()  # {"date":"20220101","prices":{"SPY":..., "VOO":...}}

                date = data["date"]
                for symbol, price in data["prices"].items():
                    writer.writerow([date, symbol, price])

                print(f"✅ Fetched {date}")
            except Exception as e:
                print(f"❌ Error fetching {current}: {e}")

            # Increment date as integer (YYYYMMDD → next day)
            current += 1

    print(f"\nCSV saved at: {output_file}")

fetch_stock_prices(20220101, 20220131)