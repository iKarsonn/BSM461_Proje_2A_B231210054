
from pyspark.sql import SparkSession, functions as F

TOPIC = "z8_restart_test"

CHECKPOINT = "s3a://islenmis/_checkpoint/z8_restart_test/"
OUTPUT = "s3a://islenmis/akis/z8_restart_test/"

spark = (
    SparkSession.builder
    .appName("Z8-Restart-Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Z8 RESTART TESTI BASLADI")
print("Kafka topic:", TOPIC)
print("Checkpoint:", CHECKPOINT)

ham = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

sonuc = ham.select(
    F.col("value").cast("string").alias("mesaj"),
    F.col("partition"),
    F.col("offset"),
    F.col("timestamp").alias("kafka_zamani")
)

sorgu = (
    sonuc.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", OUTPUT)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="5 seconds")
    .start()
)

sorgu.awaitTermination()
