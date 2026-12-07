import os
import re
import zipfile
import io
import csv
import requests
from datetime import datetime, timezone
from pyspark.sql import Row
from pyspark.sql.functions import lit, current_timestamp

# 1. Configuration (Note: AEMO enforced HTTPS on NEMWeb in April 2026)
BASE_URL = "https://www.nemweb.com.au/REPORTS/CURRENT/DispatchIS_Reports/"
LANDING_DIR = "/lakehouse/default/Files/landing/aemo_dispatch"
os.makedirs(LANDING_DIR, exist_ok=True)

# 2. Discover latest 5-minute ZIP files from NEMWeb directory listing
headers = {"User-Agent": "Mozilla/5.0 (FabricDataEngineeringPortfolio/1.0)"}
resp = requests.get(BASE_URL, headers=headers, timeout=30)
resp.raise_for_status()

# Match filenames like PUBLIC_DISPATCHIS_202612071240_0000000552500000.zip
zip_files = sorted(set(re.findall(r'PUBLIC_DISPATCHIS_\d+_\d+\.zip', resp.text)))
print(f"Total files available on NEMWeb CURRENT: {len(zip_files)}")

# Grab the latest 12 files (1 full hour of real 5-minute NEM intervals)
target_files = zip_files[-12:]
print(f"Fetching latest {len(target_files)} files: {target_files[0]} -> {target_files[-1]}")

# 3. Download ZIPs to OneLake Landing Zone & Parse AEMO C/I/D/F Format
price_rows = []
region_sum_rows = []
price_headers = None
region_sum_headers = None

for fname in target_files:
    file_url = BASE_URL + fname
    local_zip_path = os.path.join(LANDING_DIR, fname)
    
    # Idempotency check: skip download if already in landing zone
    if not os.path.exists(local_zip_path):
        r = requests.get(file_url, headers=headers, timeout=30)
        r.raise_for_status()
        with open(local_zip_path, "wb") as f:
            f.write(r.content)
            
    # Extract CSV in-memory and parse AEMO multi-table C/I/D/F structure
    with zipfile.ZipFile(local_zip_path, 'r') as z:
        csv_name = z.namelist()[0]
        with z.open(csv_name) as csvfile:
            reader = csv.reader(io.TextIOWrapper(csvfile, encoding='utf-8', errors='replace'))
            for row in reader:
                if not row:
                    continue
                record_type = row[0] # C=Comment, I=Header, D=Data, F=Footer
                
                # Capture Header ('I') definitions for target sub-tables
                if record_type == "I" and len(row) > 3:
                    if row[1] == "DISPATCH" and row[2] == "PRICE":
                        price_headers = row[4:]
                    elif row[1] == "DISPATCH" and row[2] == "REGIONSUM":
                        region_sum_headers = row[4:]
                        
                # Capture Data ('D') rows and attach source filename for lineage
                elif record_type == "D" and len(row) > 3:
                    if row[1] == "DISPATCH" and row[2] == "PRICE" and price_headers:
                        record = dict(zip(price_headers, row[4:]))
                        record["_source_file"] = fname
                        price_rows.append(record)
                    elif row[1] == "DISPATCH" and row[2] == "REGIONSUM" and region_sum_headers:
                        record = dict(zip(region_sum_headers, row[4:]))
                        record["_source_file"] = fname
                        region_sum_rows.append(record)

print(f"Parsed {len(price_rows)} DISPATCH_PRICE rows and {len(region_sum_rows)} DISPATCH_REGIONSUM rows.")

# 4. Write raw strings + audit metadata to Bronze Delta Tables
if price_rows:
    df_price_bronze = (
        spark.createDataFrame([Row(**r) for r in price_rows])
        .withColumn("_ingested_at_utc", current_timestamp())
    )
    df_price_bronze.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("bronze_dispatch_price")

if region_sum_rows:
    df_region_bronze = (
        spark.createDataFrame([Row(**r) for r in region_sum_rows])
        .withColumn("_ingested_at_utc", current_timestamp())
    )
    df_region_bronze.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("bronze_dispatch_regionsum")

print("Bronze ingestion complete!")