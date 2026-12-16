
import boto3
import pandas as pd
from io import BytesIO

s3 = boto3.client("s3")
bucket = "spotify-data-lake-tanu-2026"


# Read Silver CSV files from S3
def read_silver(table):
    response = s3.get_object(
        Bucket=bucket,
        Key=f"Silver/{table}.csv"
    )
    return pd.read_csv(response["Body"])


# Upload Gold datasets to S3
def upload_gold(df, filename):
    buffer = BytesIO()
    df.to_csv(buffer, index=False)

    s3.put_object(
        Bucket=bucket,
        Key=f"Gold/{filename}",
        Body=buffer.getvalue()
    )

    print(f"Uploaded Gold/{filename}: {len(df)} rows")


print("Reading Silver datasets...")

users = read_silver("dimuser")
artists = read_silver("dimartist")
tracks = read_silver("dimtrack")
dates = read_silver("dimdate")
streams = read_silver("factstream")


# 1. Listening Analytics
print("\nCreating Listening Analytics...")

listening = streams.merge(
    dates,
    on="date_key",
    how="left"
)

listening_analytics = listening.groupby(
    ["date_key", "date", "year", "month", "weekday"],
    as_index=False
).agg(
    total_streams=("stream_id", "count"),
    unique_listeners=("user_id", "nunique"),
    unique_tracks=("track_id", "nunique"),
    total_listen_duration=("listen_duration", "sum")
)

upload_gold(
    listening_analytics,
    "listening_analytics.csv"
)


# 2. User Analytics
print("\nCreating User Analytics...")

user_activity = streams.groupby(
    "user_id",
    as_index=False
).agg(
    total_streams=("stream_id", "count"),
    total_listen_duration=("listen_duration", "sum")
)

user_data = users.merge(
    user_activity,
    on="user_id",
    how="left"
)

user_data[["total_streams", "total_listen_duration"]] = (
    user_data[["total_streams", "total_listen_duration"]]
    .fillna(0)
)

user_analytics = user_data.groupby(
    ["country", "subscription_type"],
    as_index=False
).agg(
    total_users=("user_id", "nunique"),
    total_streams=("total_streams", "sum"),
    total_listen_duration=("total_listen_duration", "sum")
)

upload_gold(
    user_analytics,
    "user_analytics.csv"
)


# 3. Track Analytics
print("\nCreating Track Analytics...")

track_activity = streams.groupby(
    "track_id",
    as_index=False
).agg(
    total_streams=("stream_id", "count"),
    total_listen_duration=("listen_duration", "sum")
)

track_data = tracks.merge(
    artists,
    on="artist_id",
    how="left",
    suffixes=("_track", "_artist")
)

track_data = track_data.merge(
    track_activity,
    on="track_id",
    how="left"
)

track_data[["total_streams", "total_listen_duration"]] = (
    track_data[["total_streams", "total_listen_duration"]]
    .fillna(0)
)

track_analytics = track_data[[
    "track_id",
    "track_name",
    "artist_name",
    "genre",
    "album_name",
    "duration_sec",
    "total_streams",
    "total_listen_duration"
]]

upload_gold(
    track_analytics,
    "track_analytics.csv"
)

print("\nGold transformation completed successfully!")
