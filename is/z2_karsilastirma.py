
# -*- coding: utf-8 -*-
"""Z2 - JSON, Parquet Snappy ve Parquet GZIP karsilastirmasi."""

import time
import statistics

from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("Z2-Format-Karsilastirma").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

KAYNAK = "s3a://islenmis/iot/"
JSON_YOL = "s3a://islenmis/z2_karsilastirma/json/"
SNAPPY_YOL = "s3a://islenmis/z2_karsilastirma/parquet_snappy/"
GZIP_YOL = "s3a://islenmis/z2_karsilastirma/parquet_gzip/"

# Ayni temiz veri kumesini kaynak al
veri = spark.read.parquet(KAYNAK)

print("\nKAYNAK VERI")
print("Kayit sayisi:", veri.count())
print("Sutunlar:", veri.columns)

# Uc formati da ayni veriyle olustur
print("\nFORMATLAR YAZILIYOR...")

t0 = time.time()
veri.write.mode("overwrite").option("compression", "none").json(JSON_YOL)
print(f"JSON yazma suresi: {time.time() - t0:.2f} sn")

t0 = time.time()
veri.write.mode("overwrite").option("compression", "snappy").parquet(SNAPPY_YOL)
print(f"Parquet Snappy yazma suresi: {time.time() - t0:.2f} sn")

t0 = time.time()
veri.write.mode("overwrite").option("compression", "gzip").parquet(GZIP_YOL)
print(f"Parquet GZIP yazma suresi: {time.time() - t0:.2f} sn")


# S3 uzerindeki klasorlerin toplam boyutunu byte olarak hesapla
def klasor_boyutu(yol):
    jvm = spark._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(yol)
    fs = path.getFileSystem(hadoop_conf)
    return fs.getContentSummary(path).getLength()


formatlar = [
    ("JSON", JSON_YOL, "json"),
    ("Parquet Snappy", SNAPPY_YOL, "parquet"),
    ("Parquet GZIP", GZIP_YOL, "parquet"),
]

print("\nDOSYA BOYUTLARI")
boyutlar = {}

for ad, yol, bicim in formatlar:
    boyut = klasor_boyutu(yol)
    boyutlar[ad] = boyut
    print(f"{ad}: {boyut:,} byte ({boyut / 1_000_000:.3f} MB)")


# JSON okurken de ayni veri tiplerini kullan
sema = T.StructType([
    T.StructField("bolge", T.StringType(), True),
    T.StructField("nem", T.DoubleType(), True),
    T.StructField("olay_zamani", T.TimestampType(), True),
    T.StructField("sensor_id", T.StringType(), True),
    T.StructField("sicaklik", T.DoubleType(), True),
    T.StructField("titresim", T.DoubleType(), True),
    T.StructField("tarih", T.DateType(), True),
])


def sorgu_olustur(df):
    return (
        df.filter(F.col("tarih") >= F.date_sub(F.current_date(), 3))
          .select("sensor_id", "sicaklik", "tarih")
          .groupBy("sensor_id")
          .agg(
              F.count("*").alias("kayit_sayisi"),
              F.avg("sicaklik").alias("ortalama_sicaklik")
          )
          .orderBy("sensor_id")
    )


# Ayni sorguyu her formatta calistir
print("\nSORGULAMA PERFORMANSI")
sureler = {}
sonuclar = {}

for ad, yol, bicim in formatlar:
    if bicim == "json":
        df = spark.read.schema(sema).json(yol)
    else:
        df = spark.read.parquet(yol)

    sorgu = sorgu_olustur(df)

    print(f"\n--- {ad} ---")
    sorgu.explain(mode="formatted")

    # Ilk calistirma isinma icin; olcume dahil degil
    sorgu.collect()

    olcumler = []
    for tekrar in range(5):
        baslangic = time.time()
        sonuc = sorgu.collect()
        gecen = time.time() - baslangic
        olcumler.append(gecen)

    sureler[ad] = olcumler
    sonuclar[ad] = [
        (r["sensor_id"], r["kayit_sayisi"], round(r["ortalama_sicaklik"], 6))
        for r in sonuc
    ]

    print("5 olcum:", [round(x, 3) for x in olcumler])
    print(f"Medyan: {statistics.median(olcumler):.3f} saniye")


# Sonuclarin ayni olup olmadigini kontrol et
print("\nSONUC TUTARLILIGI")
print("JSON = Snappy:", sonuclar["JSON"] == sonuclar["Parquet Snappy"])
print("JSON = GZIP:", sonuclar["JSON"] == sonuclar["Parquet GZIP"])


# Ozet tablo
print("\nZ2 KARSILASTIRMA OZETI")
print(f"{'Format':<18} {'Boyut (MB)':>12} {'Medyan (sn)':>14}")
print("-" * 48)

for ad, _, _ in formatlar:
    print(
        f"{ad:<18} "
        f"{boyutlar[ad] / 1_000_000:>12.3f} "
        f"{statistics.median(sureler[ad]):>14.3f}"
    )

print("\nZ2 karsilastirmasi tamamlandi.")
spark.stop()
