from pymongo import MongoClient
from pymongo.errors import ServerSelectionTimeoutError

print("Z11 - MONGODB BAGLANTI HATA TESTI")

adres = "mongodb://127.0.0.1:27018/"
istemci = MongoClient(
    adres,
    serverSelectionTimeoutMS=3000,
    connectTimeoutMS=1000
)

try:
    istemci.admin.command("ping")
    print("SONUC: MongoDB baglantisi basarili.")
except ServerSelectionTimeoutError as hata:
    print("BAGLANTI HATASI:", type(hata).__name__)
    print("SONUC: MongoDB erisilemedi.")
finally:
    istemci.close()

print("TEST TAMAMLANDI.")