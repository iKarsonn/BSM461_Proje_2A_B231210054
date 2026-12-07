
# -*- coding: utf-8 -*-
"""Z9 - MongoDB IoT verilerini Elasticsearch'e aktarir."""

from datetime import timezone
from pymongo import MongoClient
from elasticsearch import Elasticsearch, helpers

from ortak import MONGO_ADRES, ES_ADRES

VERITABANI = "bsm461"
KOLEKSIYON = "sensor_olcumleri"
INDEKS = "iot_sensorler"
PARTI_BOYUTU = 1000

# MongoDB baglantisi
mongo = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=10000)
mongo.admin.command("ping")
collection = mongo[VERITABANI][KOLEKSIYON]

# Elasticsearch baglantisi
es = Elasticsearch(ES_ADRES, request_timeout=60)
if not es.ping():
    raise RuntimeError("Elasticsearch baglantisi basarisiz.")

# Indeks ayarlari ve veri semasi
if es.indices.exists(index=INDEKS):
    es.indices.delete(index=INDEKS)

es.indices.create(
    index=INDEKS,
    settings={"number_of_shards": 1, "number_of_replicas": 0},
    mappings={
        "dynamic": "strict",
        "properties": {
            "sensor_id": {"type": "keyword"},
            "bolge": {"type": "keyword"},
            "olay_zamani": {"type": "date"},
            "sicaklik": {"type": "double"},
            "nem": {"type": "double"},
            "titresim": {"type": "double"}
        }
    }
)

# MongoDB'den toplu aktarim
def belgeler():
    for kayit in collection.find({}).batch_size(PARTI_BOYUTU):
        zaman = kayit["olay_zamani"]

        if zaman.tzinfo is None:
            zaman = zaman.replace(tzinfo=timezone.utc)

        kayit["olay_zamani"] = zaman.isoformat()
        belge_id = str(kayit.pop("_id"))

        yield {
            "_index": INDEKS,
            "_id": belge_id,
            "_source": kayit
        }

aktarilan, hatalar = helpers.bulk(
    es,
    belgeler(),
    chunk_size=PARTI_BOYUTU,
    request_timeout=120,
    raise_on_error=False
)

es.indices.refresh(index=INDEKS)

mongo_sayisi = collection.count_documents({})
es_sayisi = es.count(index=INDEKS)["count"]

print("\nELASTICSEARCH AKTARIM SONUCU")
print("MongoDB kayit sayisi:", mongo_sayisi)
print("Aktarilan belge:", aktarilan)
print("Elasticsearch belge sayisi:", es_sayisi)
print("Aktarim hatasi:", len(hatalar))

mongo.close()
