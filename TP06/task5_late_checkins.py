
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    hour,
    minute
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

spark = (
    SparkSession.builder
    .appName("LateCheckinAlert")
    .config("spark.sql.session.timeZone", "Africa/Algiers")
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

late_checkins = (
    parsed
    .filter(col("eventType") == "check-in")
    .filter(
        (hour(col("event_ts")) > 8) |
        (
            (hour(col("event_ts")) == 8) &
            (minute(col("event_ts")) > 15)
        )
    )
    .select("studentId", "department", "eventTime")
)

query = (
    late_checkins.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/task5_late")
    .start()
)

query.awaitTermination()
