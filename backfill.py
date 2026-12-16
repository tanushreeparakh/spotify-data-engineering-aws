
import boto3
import psycopg2
import pandas as pd
from getpass import getpass
from io import StringIO
from datetime import datetime, timedelta

BUCKET = "spotify-data-lake-tanu-2026"

# Select historical date range
start_date = input("Enter start date (YYYY-MM-DD): ")
end_date = input("Enter end date (YYYY-MM-DD): ")

start = datetime.strptime(start_date, "%Y-%m-%d")
end = datetime.strptime(end_date, "%Y-%m-%d")

if end < start:
    raise ValueError("End date cannot be before start date.")

# End boundary is exclusive, so the full end date is included
end_exclusive = end + timedelta(days=1)

password = getpass("Enter PostgreSQL password: ")

conn = psycopg2.connect(
    host="localhost",
    database="spotify_dw",
    user="postgres",
    password=password,
    port="5432"
)

s3 = boto3.client("s3")

try:
    query = """
        SELECT *
        FROM factstream
        WHERE stream_timestamp >= %s
          AND stream_timestamp < %s
        ORDER BY stream_timestamp
    """

    df = pd.read_sql_query(
        query,
        conn,
        params=(start, end_exclusive)
    )

    print(f"\nHistorical records found: {len(df)}")

    if not df.empty:
        buffer = StringIO()
        df.to_csv(buffer, index=False)

        filename = (
            f"Bronze/backfill/factstream/"
            f"{start_date}_to_{end_date}.csv"
        )

        s3.put_object(
            Bucket=BUCKET,
            Key=filename,
            Body=buffer.getvalue()
        )

        print(f"Uploaded to S3: {filename}")
    else:
        print("No records found for this date range.")

finally:
    conn.close()

print("\nBackfill extraction completed!")
