
# -*- coding: utf-8 -*-

import time
import statistics

from pymongo import MongoClient, DESCENDING
from ortak import MONGO_ADRES

client = MongoClient(MONGO_ADRES)
collection = client["bsm461"]["sensor_olcumleri"]

def sorgu():
    return list(
        collection.find(
            {
                "sensor_id": "sensor-120",
                "olay_zamani": {
                    "$gte": __import__("datetime").datetime(2026, 12, 4),
                    "$lt": __import__("datetime").datetime(2026, 12, 6)
                }
            },
            {"_id": 0, "sensor_id": 1, "olay_zamani": 1, "sicaklik": 1}
        )
        .sort("olay_zamani", DESCENDING)
        .limit(10)
    )

# Isinma
sorgu()

sureler = []

for i in range(100):
    baslangic = time.perf_counter()
    sonuc = sorgu()
    sure = (time.perf_counter() - baslangic) * 1000
    sureler.append(sure)

sirali = sorted(sureler)

def yuzdelik(dizi, p):
    index = max(0, min(len(dizi) - 1, int((p / 100) * len(dizi)) - 1))
    return dizi[index]

print("MONGODB 100 SORGU PERFORMANSI")
print("Son sorgu kayit sayisi:", len(sonuc))
print(f"Minimum: {min(sirali):.3f} ms")
print(f"Medyan (p50): {statistics.median(sirali):.3f} ms")
print(f"p95: {yuzdelik(sirali, 95):.3f} ms")
print(f"p99: {yuzdelik(sirali, 99):.3f} ms")
print(f"Maksimum: {max(sirali):.3f} ms")

client.close()
