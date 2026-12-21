import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StringType, StructField, StructType

topic = sys.argv[1]
bronze = f"s3a://bronze/smoke/{topic}"
checkpoint = f"s3a://checkpoints/smoke/{topic}"

spark = SparkSession.builder.appName("smoke-stream").getOrCreate()

schema = StructType([
    StructField("event_id", StringType()),
    StructField("player_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType()),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw.select(from_json(col("value").cast("string"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_time", to_timestamp("event_time"))
)

q = (
    parsed.writeStream.format("delta")
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .start(bronze)
)
q.awaitTermination()

count = spark.read.format("delta").load(bronze).count()
if count != 10:
    print(f"FAIL: expected 10 rows in delta table, got {count}")
    sys.exit(1)
print(f"PASS: kafka -> spark streaming -> delta on minio ({count} rows)")
spark.stop()