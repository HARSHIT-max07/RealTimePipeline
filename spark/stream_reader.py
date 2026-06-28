from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

from config.config import (
    BOOTSTRAP_SERVERS,
    TOPIC_NAME,
    DB_HOST,
    DB_PORT,
    DB_NAME,
    DB_USER,
    DB_PASSWORD,
    DB_TABLE,
    CHECKPOINT_LOCATION
)

from utils.logger import get_logger

import sys

logger = get_logger("spark")

# ---------------------------------
# Create Spark Session
# ---------------------------------
try:
    spark = SparkSession.builder \
        .appName("ClickStreamReader") \
        .master("local[*]") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
        ) \
        .config(
            "spark.jars",
            "jars/postgresql-42.7.11.jar"
        ) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    logger.info("Spark Session Created Successfully.")

except Exception as e:
    logger.exception(f"Unable to create Spark Session: {e}")
    sys.exit(1)

# ---------------------------------
# JSON Schema
# ---------------------------------
schema = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("event", StringType(), True)
])

# ---------------------------------
# Read Kafka Stream
# ---------------------------------
try:
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS) \
        .option("subscribe", TOPIC_NAME) \
        .load()

    logger.info("Connected to Kafka Stream.")

except Exception as e:
    logger.exception(f"Unable to connect to Kafka Stream: {e}")
    sys.exit(1)

# ---------------------------------
# Parse JSON
# ---------------------------------
parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# ---------------------------------
# Write to PostgreSQL
# ---------------------------------
def write_to_postgres(batch_df, batch_id):
    try:
        row_count = batch_df.count()

        logger.info(
        f"Writing Batch {batch_id} | Rows: {row_count}"
        )
        jdbc_url = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"

        batch_df.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", DB_TABLE) \
            .option("user", DB_USER) \
            .option("password", DB_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()

    except Exception as e:
        logger.exception(f"Failed to write Batch {batch_id}: {e}")

# ---------------------------------
# Start Streaming
# ---------------------------------
try:
    query = parsed.writeStream \
        .foreachBatch(write_to_postgres) \
        .outputMode("append") \
        .option("checkpointLocation", CHECKPOINT_LOCATION) \
        .start()

    logger.info("Streaming Started Successfully.")

    query.awaitTermination()

except KeyboardInterrupt:
    logger.info("Spark Streaming stopped by user.")

except Exception as e:
    logger.exception(f"Streaming Error: {e}")

finally:
    spark.stop()
    logger.info("Spark Session Closed.")