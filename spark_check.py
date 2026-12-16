
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PythonWorkerCheck") \
    .master("local[1]") \
    .config("spark.pyspark.python", sys.executable) \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Testing Python worker...")

result = spark.sparkContext.parallelize([1, 2, 3, 4, 5]) \
    .map(lambda x: x * 2) \
    .collect()

print("Result:", result)

spark.stop()
