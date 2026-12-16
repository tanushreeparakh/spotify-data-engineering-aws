
import boto3
import pandas as pd
import json
from io import BytesIO

BUCKET = "spotify-data-lake-tanu-2026"

CONFIG_FILE = "metadata/incremental_config.json"

s3 = boto3.client("s3")

# Read table metadata
with open(CONFIG_FILE, "r") as file:
    config = json.load(file)


def read_s3_csv(key):
    response = s3.get_object(
        Bucket=BUCKET,
        Key=key
    )
    return pd.read_csv(response["Body"])


def upload_silver(df, table):
    buffer = BytesIO()
    df.to_csv(buffer, index=False)

    s3.put_object(
        Bucket=BUCKET,
        Key=f"Silver/{table}.csv",
        Body=buffer.getvalue()
    )


for table, settings in config.items():

    print(f"\nProcessing {table}...")

    primary_key = settings["primary_key"]
    timestamp_column = settings["timestamp_column"]

    # Read existing Silver data
    try:
        existing_df = read_s3_csv(f"Silver/{table}.csv")
    except s3.exceptions.NoSuchKey:
        existing_df = pd.DataFrame()

    # Find all incremental batches
    prefix = f"Bronze/incremental/{table}/"

    paginator = s3.get_paginator("list_objects_v2")

    batch_keys = []

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                batch_keys.append(obj["Key"])

    if not batch_keys:
        print("No incremental batches found.")
        continue

    # Read all incremental batches
    incremental_data = []

    for key in sorted(batch_keys):
        print(f"Reading {key}")
        incremental_data.append(read_s3_csv(key))

    incremental_df = pd.concat(
        incremental_data,
        ignore_index=True
    )

    # Combine old Silver data with new records
    combined_df = pd.concat(
        [existing_df, incremental_df],
        ignore_index=True
    )

    # Remove rows without a primary key
    combined_df = combined_df.dropna(
        subset=[primary_key]
    )

    # Sort by timestamp so the latest version is retained
    combined_df["_sort_timestamp"] = pd.to_datetime(
        combined_df[timestamp_column],
        errors="coerce",
        utc=True
    )

    combined_df = combined_df.sort_values(
        "_sort_timestamp"
    )

    # Keep only the latest version of each primary key
    combined_df = combined_df.drop_duplicates(
        subset=[primary_key],
        keep="last"
    )

    combined_df = combined_df.drop(
        columns=["_sort_timestamp"]
    )

    # Upload merged data to Silver
    upload_silver(combined_df, table)

    print(
        f"{table}: {len(existing_df)} existing + "
        f"{len(incremental_df)} extracted -> "
        f"{len(combined_df)} final rows"
    )

print("\nIncremental Silver processing completed!")
