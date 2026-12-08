
import time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("Z7-Parquet-Delta-Karsilastirma").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

KAYNAK = "s3a://tablolar/iot"
PARQUET = "s3a://tablolar/z7_karsilastirma/parquet"
DELTA = "s3a://tablolar/z7_karsilastirma/delta"

# Aynı kaynak veriyi oku
veri = spark.read.format("delta").load(KAYNAK)
kaynak_sayi = veri.count()

print("KAYNAK KAYIT SAYISI:", kaynak_sayi)

# Parquet yazma
baslangic = time.time()
veri.write.mode("overwrite").parquet(PARQUET)
parquet_yazma = time.time() - baslangic

# Delta yazma
baslangic = time.time()
veri.write.format("delta").mode("overwrite").save(DELTA)
delta_yazma = time.time() - baslangic

print("PARQUET YAZMA SÜRESİ:", round(parquet_yazma, 3))
print("DELTA YAZMA SÜRESİ:", round(delta_yazma, 3))

# Kayıt sayılarını doğrula
parquet_veri = spark.read.parquet(PARQUET)
delta_veri = spark.read.format("delta").load(DELTA)

print("PARQUET KAYIT SAYISI:", parquet_veri.count())
print("DELTA KAYIT SAYISI:", delta_veri.count())

# Aynı sorguyu iki formatta çalıştır
def sorgu_testi(df):
    return (
        df.filter(F.col("tarih") >= F.date_sub(F.current_date(), 3))
        .groupBy("sensor_id")
        .agg(
            F.count("*").alias("olcum_sayisi"),
            F.round(F.avg("sicaklik"), 2).alias("ortalama_sicaklik")
        )
        .orderBy(F.desc("olcum_sayisi"))
        .collect()
    )

parquet_sureler = []
delta_sureler = []

# İlk tur ısınma, sonraki 5 tur ölçüm
for i in range(6):
    baslangic = time.time()
    sonuc_p = sorgu_testi(parquet_veri)
    sure_p = time.time() - baslangic

    baslangic = time.time()
    sonuc_d = sorgu_testi(delta_veri)
    sure_d = time.time() - baslangic

    if i > 0:
        parquet_sureler.append(sure_p)
        delta_sureler.append(sure_d)

    print(f"Tur {i + 1}: Parquet={sure_p:.3f}s Delta={sure_d:.3f}s")

print("SONUÇLAR AYNI MI:", sonuc_p == sonuc_d)
print("PARQUET SÜRELERİ:", parquet_sureler)
print("DELTA SÜRELERİ:", delta_sureler)
print("PARQUET MEDYAN:", round(sorted(parquet_sureler)[2], 3))
print("DELTA MEDYAN:", round(sorted(delta_sureler)[2], 3))

# Delta sürüm geçmişi
print("DELTA SÜRÜM GEÇMİŞİ:")
spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`") \
    .select("version", "operation") \
    .show(truncate=False)

spark.stop()
