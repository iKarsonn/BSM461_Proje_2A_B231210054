
import time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("z5-performans").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Mevcut Delta tablosunu oku
tablo = spark.read.format("delta").load("s3a://tablolar/iot")

# Kontrollu carpiklik: sensor-120 kayitlarini 40 kat cogalt
yogun_sensor = tablo.filter(F.col("sensor_id") == "sensor-120")

tekrarlar = (
    yogun_sensor
    .withColumn(
        "_tekrar",
        F.explode(F.sequence(F.lit(1), F.lit(40)))
    )
    .drop("_tekrar")
)

skew_verisi = tablo.unionByName(tekrarlar)

# 8 alt gruba tuzlama uygula
tuzlu_veri = skew_verisi.withColumn(
    "salt",
    F.when(
        F.col("sensor_id") == "sensor-120",
        F.pmod(
            F.xxhash64("olay_zamani", "sicaklik", "nem"),
            F.lit(8)
        )
    ).otherwise(F.lit(0))
)

normal_sureler = []
tuzlu_sureler = []

normal_dict = None
tuzlu_dict = None

# Isinma turlari: olcumlere dahil edilmeyecek
print("Isinma turlari basliyor...")

skew_verisi.groupBy("sensor_id").count().collect()

(
    tuzlu_veri
    .groupBy("sensor_id", "salt")
    .count()
    .groupBy("sensor_id")
    .agg(F.sum("count").alias("count"))
    .collect()
)

print("Isinma tamamlandi.")
# Bes tekrarli performans testi
for i in range(5):

    if i % 2 == 0:
        yontemler = ["normal", "tuzlu"]
    else:
        yontemler = ["tuzlu", "normal"]

    for yontem in yontemler:

        baslangic = time.time()

        if yontem == "normal":
            sonuc = (
                skew_verisi
                .groupBy("sensor_id")
                .count()
                .collect()
            )
        else:
            sonuc = (
                tuzlu_veri
                .groupBy("sensor_id", "salt")
                .count()
                .groupBy("sensor_id")
                .agg(F.sum("count").alias("count"))
                .collect()
            )

        sure = time.time() - baslangic

        sonuc_dict = {
            row["sensor_id"]: row["count"]
            for row in sonuc
        }

        if yontem == "normal":
            normal_sureler.append(sure)
            normal_dict = sonuc_dict
        else:
            tuzlu_sureler.append(sure)
            tuzlu_dict = sonuc_dict

        print(f"Tur {i + 1} - {yontem}: {sure:.3f} saniye")


# Ortalama ve medyan hesapla
normal_ortalama = sum(normal_sureler) / len(normal_sureler)
tuzlu_ortalama = sum(tuzlu_sureler) / len(tuzlu_sureler)

normal_medyan = sorted(normal_sureler)[2]
tuzlu_medyan = sorted(tuzlu_sureler)[2]

print("\n===== Z5 PERFORMANS SONUCLARI =====")
print("Normal sureler:", [round(x, 3) for x in normal_sureler])
print("Tuzlu sureler:", [round(x, 3) for x in tuzlu_sureler])

print(f"Normal ortalama: {normal_ortalama:.3f} saniye")
print(f"Tuzlu ortalama: {tuzlu_ortalama:.3f} saniye")

print(f"Normal medyan: {normal_medyan:.3f} saniye")
print(f"Tuzlu medyan: {tuzlu_medyan:.3f} saniye")

print("Sonuclar ayni mi?:", normal_dict == tuzlu_dict)

if normal_ortalama > 0:
    fark = ((tuzlu_ortalama - normal_ortalama) / normal_ortalama) * 100
    print(f"Ortalama sure farki: %{fark:.2f}")

spark.stop()
