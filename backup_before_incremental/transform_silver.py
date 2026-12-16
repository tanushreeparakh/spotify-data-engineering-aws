
import boto3
import pandas as pd
from io import BytesIO

s3 = boto3.client("s3")
bucket = "spotify-data-lake-tanu-2026"

tables = [
    "dimuser",
    "dimartist",
    "dimtrack",
    "dimdate",
    "factstream"
]

for table in tables:
    print(f"Processing {table}...")

    # Read CSV from Bronze
    response = s3.get_object(
        Bucket=bucket,
        Key=f"Bronze/{table}.csv"
    )

    df = pd.read_csv(response["Body"])

    original_rows = len(df)

    # Remove duplicate rows
    df = df.drop_duplicates()

    # Clean column names
    df.columns = [
        col.strip().lower().replace(" ", "_")
        for col in df.columns
    ]

    # Remove completely empty rows
    df = df.dropna(how="all")

    # Upload cleaned CSV to Silver
    buffer = BytesIO()
    df.to_csv(buffer, index=False)

    s3.put_object(
        Bucket=bucket,
        Key=f"Silver/{table}.csv",
        Body=buffer.getvalue()
    )

    print(
        f"{table}: {original_rows} -> {len(df)} rows"
    )

print("\nSilver transformation completed!")
print("\n--- SILVER TABLE COLUMNS ---")

for table in tables:
    response = s3.get_object(
        Bucket=bucket,
        Key=f"Silver/{table}.csv"
    )

    df = pd.read_csv(response["Body"])

    print(f"\n{table}:")
    print(df.columns.tolist())