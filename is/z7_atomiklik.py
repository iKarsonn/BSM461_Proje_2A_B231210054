from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.functions import udf
import time

spark = SparkSession.builder.appName("Z7-Delta-Atomiklik-Testi").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

TABLO = "s3a://tablolar/z7_atomiklik_test"

# Başlangıç sürümü: 100 kayıt
baslangic = spark.range(100).withColumnRenamed("id", "kayit_id")

baslangic.write.format("delta").mode("overwrite").save(TABLO)

onceki_sayi = spark.read.format("delta").load(TABLO).count()
print("Başlangıç sürümü kayıt sayısı:", onceki_sayi)

# Kontrollü hata üreten fonksiyon
def hata_uret(kayit_id):
    if kayit_id == 500:
        raise ValueError("Z7 kontrollü yazma kesintisi")
    return kayit_id

hata_udf = udf(hata_uret, T.LongType())

# Yeni sürüm yazılırken belirli bir kayıtta hata oluştur
yeni_veri = (
    spark.range(1000)
    .withColumnRenamed("id", "kayit_id")
    .withColumn("kontrol", hata_udf(F.col("kayit_id")))
)

try:
    yeni_veri.write.format("delta").mode("overwrite").save(TABLO)
    print("UYARI: Yazma beklenmedik şekilde başarılı oldu.")
except Exception as e:
    print("Beklenen yazma hatası yakalandı.")
    print("Hata türü:", type(e).__name__)

# Hata sonrasında mevcut Delta tablosunu kontrol et
sonraki = spark.read.format("delta").load(TABLO)
sonraki_sayi = sonraki.count()

print("Hata sonrası kayıt sayısı:", sonraki_sayi)
print("Önceki sürüm korundu:", onceki_sayi == sonraki_sayi == 100)

print("DELTA SÜRÜM GEÇMİŞİ:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`") \
    .select("version", "operation") \
    .show(truncate=False)

spark.stop()
