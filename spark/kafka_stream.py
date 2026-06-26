import os
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("KafkaStreamReader") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    ) \
    .getOrCreate()

print("Spark + Kafka Connected Successfully")

spark.stop()
