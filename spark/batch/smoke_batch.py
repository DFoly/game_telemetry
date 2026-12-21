import sys

from pyspark.sql import SparkSession

path = "s3a://silver/smoke/airflow_batch"
spark = SparkSession.builder.appName("airflow-smoke-batch").getOrCreate()

spark.range(10).write.format("delta").mode("overwrite").save(path)
count = spark.read.format("delta").load(path).count()

if count != 10:
    print(f"FAIL: expected 10 rows, got {count}")
    sys.exit(1)
print(f"PASS: airflow -> spark -> delta on minio ({count} rows)")
spark.stop()