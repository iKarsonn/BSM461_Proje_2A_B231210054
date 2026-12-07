# -*- coding: utf-8 -*-
"""AKIŞ HATTI İSKELETİ — Kafka → Spark Structured Streaming → pencereli sayım → çıktı.

Çalıştırma (iki ayrı terminalde):
  1) docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon iot --hiz 50
  2) docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot

Varsayılan hâliyle her 1 dakikalık pencerede anahtar başına olay sayısını konsola yazar.
"TODO" yerlerini doldurmanız ve kararlarınızı raporda gerekçelendirmeniz beklenir.
Bağlantılı haftalar: H3 (idempotentlik) · H10 (Kafka, ofset, teslim) · H11 (pencere, watermark, garanti)
"""
import argparse
import time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                help="konsol: ekrana yaz · s3: Parquet olarak s3a://islenmis/akis/<sablon>/")
a = ap.parse_args()

KONU = {"log": "web-loglari", "satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]
ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]

# Şablonların alanları — TODO: kullanacağınız alanları ekleyin/çıkarın
SEMA = {
    "log":   "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING",
    "satis": "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING",
    "iot":   "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE",
    "haber": "olay_zamani STRING, haber_id STRING, kaynak STRING, kategori STRING, baslik STRING, metin STRING",
}[a.sablon]

spark = SparkSession.builder.appName(f"akis-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────

ham = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", KONU)
    .option("startingOffsets", "latest")
    .load()
)

olaylar = (
    ham.select(
        F.from_json(
            F.col("value").cast("string"), SEMA
        ).alias("o"),
        F.col("timestamp").alias("islem_zamani")
    )
    .select("o.*", "islem_zamani")
    .withColumn(
        "olay_zamani",
        F.to_timestamp("olay_zamani")
    )
    .withColumn(
        "gecikme_dakika",
        (
            F.col("islem_zamani").cast("long")
            - F.col("olay_zamani").cast("long")
        ) / 60.0
    )
)

              
# ── GECIKME OLCUMU ────────────────────────────────────────────────────────

gecikme_toplamlari = {
    "toplam": 0,
    "gec": 0,
    "30_dakikadan_fazla": 0
}

def gecikme_raporu(batch_df, batch_id):
    gecerli = batch_df.filter(
        F.col("olay_zamani").isNotNull()
        & F.col("gecikme_dakika").isNotNull()
    )

    sonuc = gecerli.agg(
        F.count("*").alias("toplam"),
        F.sum(
            F.when(F.col("gecikme_dakika") > 0, 1).otherwise(0)
        ).alias("gec"),
        F.sum(
            F.when(F.col("gecikme_dakika") > 30, 1).otherwise(0)
        ).alias("30_dakikadan_fazla")
    ).first()

    toplam = sonuc["toplam"] or 0
    gec = sonuc["gec"] or 0
    fazla = sonuc["30_dakikadan_fazla"] or 0

    gecikme_toplamlari["toplam"] += toplam
    gecikme_toplamlari["gec"] += gec
    gecikme_toplamlari["30_dakikadan_fazla"] += fazla

    genel_toplam = gecikme_toplamlari["toplam"]
    genel_gec = gecikme_toplamlari["gec"]
    genel_fazla = gecikme_toplamlari["30_dakikadan_fazla"]

    gec_orani = (
        genel_gec / genel_toplam * 100
        if genel_toplam > 0 else 0
    )

    print("\n========== GECIKME RAPORU ==========")
    print(f"Batch numarasi: {batch_id}")
    print(f"Bu batch gecerli kayit: {toplam}")
    print(f"Bu batch gec gelen: {gec}")
    print(f"Bu batch 30 dk'dan fazla gec: {fazla}")
    print("-----------------------------------")
    print(f"Toplam gecerli kayit: {genel_toplam}")
    print(f"Toplam gec gelen: {genel_gec}")
    print(f"Toplam 30 dk'dan fazla gec: {genel_fazla}")
    print(f"Genel gec gelen oranı: %{gec_orani:.2f}")
    print("===================================\n")


# ── 2. Pencere ve watermark ────────────────────────────────────────────────
# TODO (H11): watermark süresini seçin ve gerekçelendirin. Üretici olayların ~%5'ini 1–10 dakika
#             GEÇ gönderiyor. 2 dakikalık watermark bunların ne kadarını kaçırır? Ölçün.
# TODO (H11): pencere türü (sabit / kayan / oturum) ve boyutu sizin sorunuza uygun mu?
# TODO (H10–H11): üretici bazı olayları İKİ KEZ gönderiyor. Sayımınız bundan etkileniyor mu?
#                 Nasıl önlersiniz (dropDuplicates + watermark, idempotent yazma)?

if a.sablon == "iot":
    # Eksik veya geçersiz kayıtları temizle
    temiz_olaylar = (olaylar
                    .filter(F.col("olay_zamani").isNotNull())
                    .filter(F.col("sensor_id").isNotNull())
                    .filter(F.col("sicaklik").isNotNull())
                    .filter(F.col("nem").isNotNull())
                    .filter(F.col("titresim").isNotNull()))

    # Titreşim 1.5 ve üzerindeyse anomali kabul et
    temiz_olaylar = temiz_olaylar.withColumn(
        "anomali",
        F.when(F.col("titresim") >= 1.5, 1).otherwise(0)
    )

    # Sensör ve bir dakikalık zaman penceresi bazında analiz
    pencereli = (temiz_olaylar
                 .withWatermark("olay_zamani", "30 minutes")
                 .groupBy(
                     F.window("olay_zamani", "1 minute"),
                     F.col("sensor_id")
                 )
                 .agg(
                     F.count("*").alias("olay_sayisi"),
                     F.avg("sicaklik").alias("ortalama_sicaklik"),
                     F.avg("nem").alias("ortalama_nem"),
                     F.max("sicaklik").alias("maksimum_sicaklik"),
                     F.max("titresim").alias("maksimum_titresim"),
                     F.sum("anomali").alias("anomali_sayisi")
                 ))
else:
    # Diğer şablonların mevcut davranışını koru
    pencereli = (olaylar
                 .withWatermark("olay_zamani", "30 minutes")
                 .groupBy(F.window("olay_zamani", "1 minute"), F.col(ANAHTAR))
                 .agg(F.count("*").alias("olay_sayisi")))


# ── 3. Çıktı ───────────────────────────────────────────────────────────────
# TODO (H11): "konsol" yalnızca geliştirme içindir. Gerçek çıktınız nereye gidiyor (S3/Delta, ES,
#             servis deposu)? Teslim garantiniz ne: en az bir kez mi, tam bir kez mi? Neden?

if a.cikti == "konsol":
    # IoT için yalnızca anomali bulunan sensörleri göster
    if a.sablon == "iot":
        konsol_verisi = pencereli.filter(F.col("anomali_sayisi") > 0)
    else:
        konsol_verisi = pencereli

    sorgu = (konsol_verisi.writeStream
             .outputMode("update")
             .format("console")
             .option("truncate", False)
             .option("numRows", 20)
             .trigger(processingTime="10 seconds")
             .start())


else:
    # IoT için temizlenmiş ham kayıtları, diğer şablonlar için olayları yaz
    if a.sablon == "iot":
        s3_verisi = temiz_olaylar
    else:
        s3_verisi = olaylar

    sorgu = (s3_verisi.writeStream
             .outputMode("append")
             .format("parquet")
             .option("path", f"s3a://islenmis/akis/{a.sablon}/")
             .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.sablon}/")
             .trigger(processingTime="30 seconds")
             .start())


# Gecikme olcum akisini baslat
gecikme_sorgusu = (
    olaylar.writeStream
    .foreachBatch(gecikme_raporu)
    .option(
        "checkpointLocation",
        "s3a://islenmis/_checkpoint/gecikme/iot/"
    )
    .trigger(processingTime="10 seconds")
    .start()
)


son_batch_id = -1
dusurulen_toplam = 0
gelen_toplam = 0

try:
    while sorgu.isActive:
        ilerleme = sorgu.lastProgress

        if ilerleme is not None:
            batch_id = ilerleme.get("batchId", -1)

            if batch_id != son_batch_id:
                son_batch_id = batch_id

                batch_gelen = ilerleme.get("numInputRows", 0)
                gelen_toplam += batch_gelen

                durumlar = ilerleme.get("stateOperators", [])

                batch_dusurulen = sum(
                    int(durum.get("numRowsDroppedByWatermark", 0) or 0)
                    for durum in durumlar
                )

                dusurulen_toplam += batch_dusurulen

                kayip_orani = (
                    dusurulen_toplam / gelen_toplam * 100
                    if gelen_toplam > 0 else 0
                )

                print("\n========== WATERMARK KAYIP RAPORU ==========")
                print(f"Batch numarasi: {batch_id}")
                print(f"Bu batch gelen kayit: {batch_gelen}")
                print(f"Bu batch watermark nedeniyle atilan: {batch_dusurulen}")
                print(f"Toplam gelen kayit: {gelen_toplam}")
                print(f"Toplam watermark nedeniyle atilan: {dusurulen_toplam}")
                print(f"Toplam kayip orani: %{kayip_orani:.4f}")
                print("============================================\n")

        time.sleep(2)

except KeyboardInterrupt:
    print("Akis durduruluyor...")

finally:
    sorgu.stop()
    gecikme_sorgusu.stop()
