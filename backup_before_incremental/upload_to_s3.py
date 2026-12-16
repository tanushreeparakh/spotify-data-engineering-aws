
import boto3
import psycopg2
import pandas as pd
from getpass import getpass
from io import StringIO

# PostgreSQL connection
password = getpass("Enter PostgreSQL password: ")

conn = psycopg2.connect(
    host="localhost",
    database="spotify_dw",
    user="postgres",
    password=password,
    port="5432"
)

# AWS S3 connection using configured AWS CLI credentials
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
    print(f"Exporting {table}...")

    df = pd.read_sql_query(
        f'SELECT * FROM "{table}"',
        conn
    )

    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False)

    s3.put_object(
        Bucket=bucket,
        Key=f"Bronze/{table}.csv",
        Body=csv_buffer.getvalue()
    )

    print(f"Uploaded {table}.csv ({len(df)} rows)")

conn.close()

print("\nAll tables uploaded successfully!")
