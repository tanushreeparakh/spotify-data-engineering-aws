
import sys
from pyspark.sql import SparkSession
from spark_utils import (
    clean_column_names,
    remove_duplicates,
    drop_empty_rows,
    add_processed_timestamp,
    standardize_text
)

spark = SparkSession.builder \
    .appName("SpotifySparkUtilsTest") \
    .master("local[1]") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.sql.shuffle.partitions", "1") \
    .config("spark.pyspark.python", sys.executable) \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

data = [
    (1, "  JUSTIN ", 100),
    (2, "  TAYLOR ", 200),
    (1, "  JUSTIN ", 100),
    (3, None, None)
]

df = spark.createDataFrame(
    data,
    ["User ID", "Artist Name", "Streams"]
)

df = clean_column_names(df)
df = remove_duplicates(df, ["user_id"])
df = drop_empty_rows(df)
df = standardize_text(df, "artist_name")
df = add_processed_timestamp(df)

df.show(truncate=False)

print("Spark utilities test completed successfully!")

spark.stop()
