
import boto3
import psycopg2
import pandas as pd
import json
from getpass import getpass
from io import StringIO
from datetime import datetime, timezone

BUCKET = "spotify-data-lake-tanu-2026"

CONFIG_FILE = "metadata/incremental_config.json"
WATERMARK_FILE = "metadata/watermarks/watermark.json"

# PostgreSQL connection
password = getpass("Enter PostgreSQL password: ")

conn = psycopg2.connect(
    host="localhost",
    database="spotify_dw",
    user="postgres",
    password=password,
    port="5432"
)

s3 = boto3.client("s3")

# Load metadata
with open(CONFIG_FILE, "r") as file:
    config = json.load(file)

with open(WATERMARK_FILE, "r") as file:
    watermarks = json.load(file)

# Unique batch ID for this execution
batch_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")

try:
    for table, settings in config.items():

        print(f"\nProcessing {table}...")

        timestamp_column = settings["timestamp_column"]

        last_watermark = watermarks.get(table)

        query = f'SELECT * FROM "{table}"'

        if last_watermark:
            # Include the previous watermark timestamp.
            # Duplicate records will be handled during Silver merging.
            query += f' WHERE "{timestamp_column}" > %s'

            df = pd.read_sql_query(
                query,
                conn,
                params=(last_watermark,)
            )
        else:
            # First run: extract all records
            df = pd.read_sql_query(query, conn)

        print(f"Extracted {len(df)} rows")

        if df.empty:
            print("No new records found.")
            continue

        # Save each batch separately
        csv_buffer = StringIO()
        df.to_csv(csv_buffer, index=False)

        s3_key = (
            f"Bronze/incremental/{table}/"
            f"{batch_id}.csv"
        )

        # Upload to S3
        s3.put_object(
            Bucket=BUCKET,
            Key=s3_key,
            Body=csv_buffer.getvalue()
        )

        print(f"Uploaded: {s3_key}")

        # Record the latest timestamp
        watermarks[table] = str(
            df[timestamp_column].max()
        )

    # Save watermarks after all table uploads succeed
    with open(WATERMARK_FILE, "w") as file:
        json.dump(watermarks, file, indent=4)

finally:
    conn.close()

print("\nIncremental extraction completed!")
