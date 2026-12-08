# -*- coding: utf-8 -*-
"""TOPLU HAT İSKELETİ — ham JSON (S3) → Parquet → Delta tablosu → sorgu.

Çalıştırma (önce toplu veri üretin):
  docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon log --toplu 500000
  docker compose exec spark spark-submit is/toplu_is.py --sablon log

Bu dosya ÇALIŞIR hâlde gelir; ama projeniz değildir. "TODO" ile işaretli yerleri kendi şablonunuza
göre değiştirmeniz ve her kararınızı raporda gerekçelendirmeniz beklenir.
Bağlantılı haftalar: H2 (biçim) · H4 (nesne deposu) · H6–H7 (Spark, explain, çarpıklık) · H9 (tablo biçimi)
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F, types as T
ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HAM = f"s3a://ham/{a.sablon}/"
PARQUET = f"s3a://islenmis/{a.sablon}/"
TABLO = f"s3a://tablolar/{a.sablon}"

# ── 1. Ham veriyi oku ──────────────────────────────────────────────────────

# ── 1. Ham veriyi oku ──────────────────────────────────────────────────────
SEMA = T.StructType([
    T.StructField("bolge", T.StringType(), True),
    T.StructField("nem", T.DoubleType(), True),
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("sensor_id", T.StringType(), True),
    T.StructField("sicaklik", T.DoubleType(), True),
    T.StructField("titresim", T.DoubleType(), True),
    T.StructField("tarih", T.DateType(), True)
])

t0 = time.time()

ham = (spark.read
       .schema(SEMA)
       .json(HAM))

ham = (ham
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))

print(f"ham satır: {ham.count():,}   ({time.time()-t0:.1f} s)")



# ── 2. Temizle ─────────────────────────────────────────────────────────────

# Zorunlu alanları eksik veya boş olan kayıtları belirle
eksik_kosulu = (
    F.col("olay_zamani").isNull() |
    F.col("sensor_id").isNull() |
    (F.trim(F.col("sensor_id")) == "") |
    F.col("bolge").isNull() |
    (F.trim(F.col("bolge")) == "") |
    F.col("sicaklik").isNull() |
    F.col("nem").isNull() |
    F.col("titresim").isNull()
)

eksik_sayisi = ham.filter(eksik_kosulu).count()

# Eksik veya boş alanlı kayıtları çıkar
gecerli = ham.filter(~eksik_kosulu)

# Tamamen aynı olan kayıtları kaldır
gecerli_sayisi = gecerli.count()
temiz = gecerli.dropDuplicates()

tekrar_sayisi = gecerli_sayisi - temiz.count()

print("VERİ TEMİZLEME SONUÇLARI")
print(f"Başlangıç kayıt sayısı : {ham.count():,}")
print(f"Eksik/boş kayıt sayısı : {eksik_sayisi:,}")
print(f"Tekrar kayıt sayısı    : {tekrar_sayisi:,}")
print(f"Temiz kayıt sayısı     : {temiz.count():,}")
print(f"Toplam çıkarılan       : {eksik_sayisi + tekrar_sayisi:,}")


# ── 3. Parquet olarak yaz ──────────────────────────────────────────────────
# TODO (H2, H9): hangi sütuna göre bölümlüyorsunuz, neden? Kaç dosya oluştu (küçük dosya problemi, H4)?
t0 = time.time()
temiz.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
print(f"Parquet yazıldı: {PARQUET}   ({time.time()-t0:.1f} s)")


# ── 4. Delta tablosu ───────────────────────────────────────────────────────

# Sürüm 0: Temizlenmiş sensör verileri
temiz.write.format("delta").mode("overwrite") \
    .partitionBy("tarih").save(TABLO)

print("Delta version 0 oluşturuldu.")

# Sürüm 1: Anomali etiketi eklenmiş sensör verileri
zenginlestirilmis = temiz.withColumn(
    "anomali",
    F.when(F.col("titresim") >= 1.5, 1).otherwise(0)
)

zenginlestirilmis.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("tarih").save(TABLO)

print("Delta version 1 oluşturuldu.")

# Sürüm geçmişini göster
print("DELTA SÜRÜM GEÇMİŞİ:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`") \
    .select("version", "timestamp", "operation") \
    .show(truncate=False)


# Time Travel: Son iki sürümü dinamik olarak oku
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")

son_surum = gecmis.agg(F.max("version")).first()[0]
eski_surum_no = son_surum - 1

eski_sur = spark.read.format("delta") \
    .option("versionAsOf", eski_surum_no).load(TABLO)

yeni_sur = spark.read.format("delta") \
    .option("versionAsOf", son_surum).load(TABLO)

print(f"Eski sürüm numarası: {eski_surum_no}")
print(f"Yeni sürüm numarası: {son_surum}")

print("ESKİ SÜRÜM KAYIT SAYISI:", eski_sur.count())
print("YENİ SÜRÜM KAYIT SAYISI:", yeni_sur.count())

print("YENİ SÜRÜM ANOMALİ DAĞILIMI:")
yeni_sur.groupBy("anomali").count().show()

print("ESKİ SÜRÜM KAYIT SAYISI:", eski_sur.count())
print("YENİ SÜRÜM KAYIT SAYISI:", yeni_sur.count())

print("YENİ SÜRÜM ANOMALİ DAĞILIMI:")
yeni_sur.groupBy("anomali").count().show()

# ── 5. Bir analiz sorgusu ve fiziksel planı ────────────────────────────────
tablo = spark.read.format("delta").load(TABLO)
# Z5: Sensör boyut tablosunu oku ve ölçüm verileriyle birleştir
boyut = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("s3a://ham/boyut/iot/sensorler.csv")
    .select("sensor_id", "model", "kurulum_yili")
)

zengin_tablo = tablo.join(
    boyut,
    on="sensor_id",
    how="left"
)

print("BOYUT TABLOSU JOIN KONTROLÜ")
print("Birleştirilmiş kayıt:", zengin_tablo.count())
print(
    "Boyut bilgisi eşleşmeyen kayıt:",
    zengin_tablo.filter(F.col("model").isNull()).count()
)
# Sensör modeline göre ölçüm ve anomali analizi
model_analizi = (
    zengin_tablo
    .groupBy("model")
    .agg(
        F.count("*").alias("olcum_sayisi"),
        F.round(F.avg("sicaklik"), 2).alias("ortalama_sicaklik"),
        F.sum("anomali").alias("anomali_sayisi")
    )
    .orderBy(F.desc("olcum_sayisi"))
)

print("SENSOR MODELİNE GORE ANALİZ")
model_analizi.show(truncate=False)
ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]

# TODO (H6–H7): bu sorguyu kendi sorunuzla değiştirin. explain() çıktısını raporda satır satır
#               yorumlayın: hangi aşamalar var, shuffle nerede, hangi filtre aşağı itildi (pushdown)?
sorgu = (tablo.filter(F.col("tarih") >= F.date_sub(F.current_date(), 3))
              .groupBy(ANAHTAR).count()
              .orderBy(F.desc("count")))
sorgu.explain(mode="formatted")
t0 = time.time()
sorgu.show(10, truncate=False)
print(f"sorgu süresi: {time.time()-t0:.2f} s")


# ── 6. Çarpıklık kontrolü (H3, H7) ─────────────────────────────────────────

# Sensör bazında kayıt sayılarını hesapla
sensor_dagilimi = (
    tablo.groupBy("sensor_id")
    .count()
    .orderBy(F.desc("count"))
)

toplam = tablo.count()
sensor_sayisi = sensor_dagilimi.count()
en_buyuk = sensor_dagilimi.first()["count"]
ortalama = toplam / sensor_sayisi

print("DOĞAL VERİ DAĞILIMI")
print(f"Toplam kayıt             : {toplam:,}")
print(f"Farklı sensör sayısı     : {sensor_sayisi}")
print(f"En yoğun sensör kaydı    : {en_buyuk:,}")
print(f"Ortalama sensör kaydı    : {ortalama:.1f}")
print(f"En büyük sensör / ortalama: {en_buyuk / ortalama:.2f}")

print("En yoğun 10 sensör:")
sensor_dagilimi.show(10, truncate=False)


# Kontrollü Data Skew deneyi
# sensor-120 kayıtlarını 40 kat çoğalt

yogun_sensor = tablo.filter(
    F.col("sensor_id") == "sensor-120"
)

tekrarlar = (
    yogun_sensor
    .withColumn(
        "_tekrar",
        F.explode(F.sequence(F.lit(1), F.lit(40)))
    )
    .drop("_tekrar")
)

skew_verisi = tablo.unionByName(tekrarlar)

print("KONTROLLÜ SKEW VERİSİ")
print("Toplam kayıt:", skew_verisi.count())

skew_dagilimi = (
    skew_verisi.groupBy("sensor_id")
    .count()
    .orderBy(F.desc("count"))
)

skew_toplam = skew_verisi.count()
skew_ortalama = skew_toplam / sensor_sayisi
skew_en_buyuk = skew_dagilimi.first()["count"]

print(f"En yoğun sensör kaydı: {skew_en_buyuk:,}")
print(f"Ortalama sensör kaydı: {skew_ortalama:.1f}")
print(f"En büyük / ortalama: {skew_en_buyuk / skew_ortalama:.2f}")

skew_dagilimi.show(5, truncate=False)
# SALTING DENEYİ
# sensor-120 kayıtlarını 8 alt gruba dağıt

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

tuzlu_dagilim = (
    tuzlu_veri
    .groupBy("sensor_id", "salt")
    .count()
)

sicak_sensor = tuzlu_dagilim.filter(
    F.col("sensor_id") == "sensor-120"
)

print("SALTING SONRASI SENSOR-120 DAĞILIMI")
sicak_sensor.orderBy("salt").show(8, truncate=False)

salt_istatistik = sicak_sensor.agg(
    F.max("count").alias("en_yuksek"),
    F.min("count").alias("en_dusuk"),
    F.avg("count").alias("ortalama")
).first()

print(f"En yüksek alt grup: {salt_istatistik['en_yuksek']:,}")
print(f"En düşük alt grup: {salt_istatistik['en_dusuk']:,}")
print(f"Alt grup ortalaması: {salt_istatistik['ortalama']:.1f}")


# SALTING ONCESI VE SONRASI PERFORMANS KARSILASTIRMASI


# SALTING ONCESI VE SONRASI 5 TEKRARLI PERFORMANS TESTI

normal_sureler = []
tuzlu_sureler = []

normal_dict = None
tuzlu_dict = None

for i in range(5):

    # Her turda calisma sirasini degistir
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

        print(
            f"Tur {i + 1} - {yontem}: {sure:.3f} saniye"
        )


# Medyan hesaplama
normal_sirali = sorted(normal_sureler)
tuzlu_sirali = sorted(tuzlu_sureler)

normal_medyan = normal_sirali[2]
tuzlu_medyan = tuzlu_sirali[2]

print("\n5 TEKRARLI PERFORMANS SONUCLARI")

print("Salting olmadan sureler:", normal_sureler)
print("Salting ile sureler:    ", tuzlu_sureler)

print(f"Normal medyan: {normal_medyan:.3f} saniye")
print(f"Salting medyan: {tuzlu_medyan:.3f} saniye")

print(
    "Sonuclar ayni mi?:",
    normal_dict == tuzlu_dict
)

if normal_medyan > 0:
    fark_yuzdesi = (
        (tuzlu_medyan - normal_medyan)
        / normal_medyan
    ) * 100

    print(f"Sure farki: %{fark_yuzdesi:.2f}")

if tuzlu_medyan > 0:
    print(
        f"Normal / Salting sure orani: "
        f"{normal_medyan / tuzlu_medyan:.2f}"
    )


spark.stop()

