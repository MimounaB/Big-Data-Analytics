import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

spark = (
    SparkSession.builder
    .appName("CampusRealTimeAnalytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "campus-events")
    .option("startingOffsets", "earliest")
    .load()
)

json_events = raw.selectExpr("CAST(value AS STRING) AS json")

parsed = (
    json_events
    .select(from_json(col("json"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_ts", to_timestamp(col("eventTime")))
    .filter(col("event_ts").isNotNull())
)

counts = (
    parsed
    .withWatermark("event_ts", "30 seconds")
    .groupBy(
        window(col("event_ts"), "1 minute"),
        col("eventType"),
        col("department")
    )
    .count()
)

query = (
    counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/task12_event_type")
    .trigger(processingTime="5 seconds")
    .start()
)

try:
    while query.isActive:
        time.sleep(5)

        progress = query.lastProgress

        if progress is not None:
            print("\n--- Streaming Rates ---")
            print("Input Rate:",
                  progress.get("inputRowsPerSecond"))

            print("Processing Rate:",
                  progress.get("processedRowsPerSecond"))

except KeyboardInterrupt:
    print("Stopping Spark...")

finally:
    query.stop()
    spark.stop()
