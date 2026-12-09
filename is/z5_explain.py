
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("z5-explain").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Mevcut Delta tablosunu oku
tablo = spark.read.format("delta").load("s3a://tablolar/iot")

# Sorgu 1: Son uc gun icin sensor bazinda olcum sayisi
sorgu = (
    tablo
    .filter(F.col("tarih") >= F.date_sub(F.current_date(), 3))
    .groupBy("sensor_id")
    .count()
    .orderBy(F.desc("count"))
)

print("\n========== SORGU 1: SENSOR BAZINDA OLCUM SAYISI ==========")
sorgu.explain(mode="formatted")

# Boyut tablosunu oku ve JOIN yap
boyut = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("s3a://ham/boyut/iot/sensorler.csv")
    .select("sensor_id", "model", "kurulum_yili")
)

zengin_tablo = tablo.join(boyut, on="sensor_id", how="left")

# Sorgu 2: Model bazinda toplulastirma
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

print("\n========== SORGU 2: BOYUT TABLOSU JOIN VE MODEL ANALIZI ==========")
model_analizi.explain(mode="formatted")

spark.stop()
