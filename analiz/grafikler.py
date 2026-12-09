
import matplotlib.pyplot as plt
from pathlib import Path

# Proje ve kanit klasörlerinin konumu
proje_klasoru = Path(__file__).resolve().parents[1]
kanit_klasoru = proje_klasoru / "kanit"
kanit_klasoru.mkdir(exist_ok=True)

# Spark toplu işleme sonuçları
modeller = ["KM-5", "SN-12", "SN-10", "TX-100", "TX-200"]

olcum_sayilari = [123653, 114305, 111521, 85792, 62712]
anomali_sayilari = [394, 329, 320, 255, 705]
ortalama_sicakliklar = [21.63, 21.26, 22.07, 24.23, 21.96]

# GRAFIK 1: Sensör modellerine göre anomali sayısı
plt.figure(figsize=(9, 5))
bars = plt.bar(modeller, anomali_sayilari)

plt.title("Sensor Modellerine Gore Anomali Sayisi")
plt.xlabel("Sensor Modeli")
plt.ylabel("Anomali Sayisi")
plt.grid(axis="y", alpha=0.3)

for bar, deger in zip(bars, anomali_sayilari):
    plt.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height(),
        str(deger),
        ha="center",
        va="bottom"
    )

plt.tight_layout()
plt.savefig(kanit_klasoru / "z5_model_anomali.png", dpi=300)
plt.close()

# GRAFIK 2: Sensör modellerine göre ortalama sıcaklık
plt.figure(figsize=(9, 5))
bars = plt.bar(modeller, ortalama_sicakliklar)

plt.title("Sensor Modellerine Gore Ortalama Sicaklik")
plt.xlabel("Sensor Modeli")
plt.ylabel("Ortalama Sicaklik (C)")
plt.grid(axis="y", alpha=0.3)

for bar, deger in zip(bars, ortalama_sicakliklar):
    plt.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height(),
        f"{deger:.2f}",
        ha="center",
        va="bottom"
    )

plt.tight_layout()
plt.savefig(kanit_klasoru / "z5_model_sicaklik.png", dpi=300)
plt.close()

print("Iki grafik basariyla olusturuldu.")
print(kanit_klasoru / "z5_model_anomali.png")
print(kanit_klasoru / "z5_model_sicaklik.png")
