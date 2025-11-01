import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import os
from itertools import count
import threading
import time

# Thread-safe counter for page numbers
page_counter = count(start=1)
counter_lock = threading.Lock()

# Thread-safe CSV writing
csv_lock = threading.Lock()
CSV_FILE = 'shops_data.csv'

# Initialize CSV with headers (only once)
if not os.path.exists(CSV_FILE):
    with open(CSV_FILE, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['Page', 'Name', 'Type', 'Street', 'City', 'PostalCode', 'Status'])

def fetch_page():
    while True:
        with counter_lock:
            page = next(page_counter)
            if page >= 745:  # Safety limit; adjust based on actual pages
                return None

        url = f'https://meteor.api.prepaye.free.fr/places/shops?page={page}'
        print(f"Fetching Page: {page}")

        try:
            response = requests.get(url, timeout=10)
            if response.status_code != 200:
                print(f"Page {page}: HTTP {response.status_code}")
                if response.status_code == 404:
                    print("No more pages (404). Stopping.")
                    return None
                continue

            json_data = response.json()
            shops = json_data.get('hydra:member', [])

            if not shops:
                print(f"Page {page}: No more data. Stopping.")
                return None

            # Write shops to CSV
            rows = []
            for data in shops:
                name = data.get('name', 'Null')
                type_raw = data.get('type', 'Null')
                if type_raw != 'Null':
                    type_clean = type_raw.replace("/shop_type_enums/", '').replace("_", " ").title()
                else:
                    type_clean = 'Null'

                addr = data.get('address', {})
                street_add = addr.get('street', 'Null')
                city = addr.get('city', 'Null')
                postal_code = addr.get('postalCode', 'Null')

                status_raw = data.get("status", 'Null')
                if status_raw != 'Null':
                    open_status = status_raw.replace("/shop_status_enums/", "").capitalize()
                else:
                    open_status = 'Null'

                rows.append([page, name, type_clean, street_add, city, postal_code, open_status])

            # Thread-safe CSV append
            with csv_lock:
                with open(CSV_FILE, 'a', newline='', encoding='utf-8') as f:
                    writer = csv.writer(f)
                    writer.writerows(rows)

            print(f"Page {page}: Saved {len(shops)} shops.")
            return len(shops)  # Continue if data exists

        except requests.exceptions.RequestException as e:
            print(f"Page {page}: Network error - {e}")
            time.sleep(2)
            continue
        except Exception as e:
            print(f"Page {page}: Unexpected error - {e}")
            continue

    return None

# ================================
# MAIN EXECUTION
# ================================

def main():
    max_workers = 50  # Adjust based on server tolerance (avoid overwhelming API)
    print(f"Starting multi-threaded scraping with {max_workers} workers...")

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit initial batch
        futures = {executor.submit(fetch_page): i for i in range(max_workers)}

        # Keep submitting new tasks as old ones complete
        while futures:
            for future in as_completed(futures.copy()):
                result = future.result()
                futures.pop(future)

                # If a page returned data, keep going; if None (stop signal), reduce workers
                if result is None:
                    if not futures:  # All workers stopped
                        print("All pages processed.")
                        return

                # Resubmit a new task if we have active workers
                if len(futures) < max_workers:
                    new_future = executor.submit(fetch_page)
                    futures[new_future] = 1

    print(f"Scraping complete. Data saved to {CSV_FILE}")

if __name__ == "__main__":
    main()