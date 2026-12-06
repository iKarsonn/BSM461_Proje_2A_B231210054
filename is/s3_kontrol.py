
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("S3-Parquet-Kontrol")
    .getOrCreate()
)

veri = spark.read.parquet("s3a://islenmis/akis/iot/")

print("TOPLAM SATIR:", veri.count())

veri.show(10, truncate=False)

spark.stop()
