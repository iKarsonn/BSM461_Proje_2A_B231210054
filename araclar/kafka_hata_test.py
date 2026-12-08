
from confluent_kafka import Producer
import time

print("Z11 - KAFKA BAGLANTI HATA TESTI")

hatalar = []
basarili = []

def teslimat(err, msg):
    if err is not None:
        hatalar.append(str(err))
        print("TESLIMAT HATASI:", err)
    else:
        basarili.append(msg.offset())

# Bilerek erişilemeyen test adresi
ayarlar = {
    "bootstrap.servers": "127.0.0.1:19092",
    "message.timeout.ms": 5000,
    "socket.timeout.ms": 2000,
    "reconnect.backoff.ms": 500,
    "reconnect.backoff.max.ms": 1000
}

producer = Producer(ayarlar)

print("Test Kafka adresi: 127.0.0.1:19092")

for i in range(3):
    producer.produce(
        "z11_baglanti_test",
        key=f"test-{i}",
        value=f"test-mesaji-{i}",
        callback=teslimat
    )
    producer.poll(0)

kalan = producer.flush(10)

print("Flush sonrasi kalan mesaj:", kalan)
print("Basarili teslimat:", len(basarili))
print("Basarisiz teslimat:", len(hatalar))

if kalan > 0 or hatalar:
    print("SONUC: Kafka baglanti hatasi tespit edildi.")
else:
    print("SONUC: Mesajlar basariyla gonderildi.")

print("TEST TAMAMLANDI.")
