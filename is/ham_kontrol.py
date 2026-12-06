
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Ham-Veri-Kontrol")
    .getOrCreate()
)

ham = spark.read.json("s3a://ham/iot/")

print("HAM VERİ ŞEMASI:")
ham.printSchema()

print("TOPLAM KAYIT:")
print(ham.count())

print("İLK 5 KAYIT:")
ham.show(5, truncate=False)

spark.stop()
