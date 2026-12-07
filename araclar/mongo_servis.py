
# -*- coding: utf-8 -*-
"""Z6 - Temiz IoT verilerini MongoDB servis deposuna aktarir."""

import io
from datetime import timezone

import pyarrow.parquet as pq
from pymongo import MongoClient, ASCENDING, DESCENDING

from ortak import s3, MONGO_ADRES

KOVA = "islenmis"
ON_EK = "iot/"
VERITABANI = "bsm461"
KOLEKSIYON = "sensor_olcumleri"
PARTI_BOYUTU = 1000

# MongoDB baglantisi
client = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=10000)
client.admin.command("ping")

db = client[VERITABANI]
collection = db[KOLEKSIYON]

# Bu deney koleksiyonunu yeniden calistirmalarda temiz baslat
collection.delete_many({})

# S3 baglantisi
s3_client = s3()
sayfalayici = s3_client.get_paginator("list_objects_v2")

parquet_dosyalar = []

for sayfa in sayfalayici.paginate(Bucket=KOVA, Prefix=ON_EK):
    for nesne in sayfa.get("Contents", []):
        if nesne["Key"].endswith(".parquet"):
            parquet_dosyalar.append(nesne["Key"])

print("Bulunan Parquet dosyasi:", len(parquet_dosyalar))

toplam = 0
parti = []

for dosya in sorted(parquet_dosyalar):
    yanit = s3_client.get_object(Bucket=KOVA, Key=dosya)
    tablo = pq.read_table(io.BytesIO(yanit["Body"].read()))

    for kayit in tablo.to_pylist():
        zaman = kayit["olay_zamani"]

        # PyArrow/Pandas timestamp degerini BSON uyumlu datetime yap
        if hasattr(zaman, "to_pydatetime"):
            zaman = zaman.to_pydatetime()

        if zaman.tzinfo is None:
            zaman = zaman.replace(tzinfo=timezone.utc)

        kayit["olay_zamani"] = zaman
        parti.append(kayit)

        if len(parti) >= PARTI_BOYUTU:
            collection.insert_many(parti, ordered=False)
            toplam += len(parti)
            parti = []

    print(f"Islendi: {dosya}")

if parti:
    collection.insert_many(parti, ordered=False)
    toplam += len(parti)

# Servis sorgulari icin bilesik indeksler
collection.create_index(
    [("sensor_id", ASCENDING), ("olay_zamani", DESCENDING)],
    name="idx_sensor_zaman"
)

collection.create_index(
    [("bolge", ASCENDING), ("olay_zamani", DESCENDING)],
    name="idx_bolge_zaman"
)

print("\nMONGODB AKTARIM SONUCU")
print("Aktarilan kayit:", toplam)
print("MongoDB kayit sayisi:", collection.count_documents({}))
print("Indeksler:", collection.index_information())

client.close()
