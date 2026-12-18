"""SUMO -> Kafka veri üreticisi (producer).

Simülasyonu TraCI ile adım adım ilerletir. Her saniye her kavşak için
kuyruk, bekleme, hız, doluluk, duruş ve geçen araç sayısını ölçer ve
Kafka'daki "trafik.olcum" topic'ine JSON olarak yazar.

Çalıştırma (proje klasöründe):
    python servisler/uretici/uretici.py --gui
Seçenekler için:
    python servisler/uretici/uretici.py --help
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

# TraCI, SUMO kurulumuyla gelir: SUMO_HOME\tools klasöründen yüklenir
if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME tanımlı değil. SUMO kurulumunu kontrol edin.")
sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci  # noqa: E402

from kafka import KafkaProducer  # noqa: E402

PROJE = Path(__file__).resolve().parents[2]
DURMA_HIZI = 0.1  # m/s; bunun altındaki araç "duruyor" sayılır


def json_oku(yol):
    return json.loads((PROJE / yol).read_text(encoding="utf-8"))


def argumanlar():
    p = argparse.ArgumentParser(description="SUMO'dan Kafka'ya trafik ölçümleri gönderir.")
    p.add_argument("--ayar", default="ayarlar/uretici.json", help="ayar dosyası")
    p.add_argument("--gui", action="store_true", help="SUMO'yu ekranlı açar (sunum için)")
    p.add_argument("--tohum", type=int, default=1, help="rastgele tohum (deney tekrarı için)")
    p.add_argument("--kontrol", choices=["sabit", "adaptif"], default="sabit",
                   help="kontrol yöntemi (adaptif kısım Parça 6'da eklenecek)")
    p.add_argument("--hiz", type=float, help="kaç kat hızlı (0 = bekleme yok, en hızlı)")
    return p.parse_args()


class Kavsak:
    """Bir ışıklı kavşağın giriş şeritlerini ve bir önceki adımın durumunu tutar."""

    def __init__(self, ad, isik_id, yaklasim_adlari, ek_yollar):
        self.ad = ad
        self.isik = isik_id
        # Işığın kontrol ettiği giriş şeritleri -> hangi yön (bati, dogu, ...)
        self.seritler = {}
        for serit in dict.fromkeys(traci.trafficlight.getControlledLanes(isik_id)):
            yol = traci.lane.getEdgeID(serit)
            self.seritler[serit] = yaklasim_adlari.get(yol, yol)
        # Kısa girişlerde kuyruk bir önceki yola taşar; o yolun şeritlerini de ekle
        for yol, yon in ek_yollar.items():
            for i in range(traci.edge.getLaneNumber(yol)):
                self.seritler[f"{yol}_{i}"] = yon
        self.onceki_araclar = {}  # yön -> o yöndeki araç kimlikleri
        self.onceki_hiz = {}      # araç -> hız

    def olc(self):
        araclar_yon = {yon: set() for yon in self.seritler.values()}
        kuyruk_yon = {yon: 0 for yon in self.seritler.values()}
        doluluk = []
        for serit, yon in self.seritler.items():
            araclar_yon[yon].update(traci.lane.getLastStepVehicleIDs(serit))
            kuyruk_yon[yon] += traci.lane.getLastStepHaltingNumber(serit)
            doluluk.append(traci.lane.getLastStepOccupancy(serit))
        kuyruk = sum(kuyruk_yon.values())

        tum_araclar = set().union(*araclar_yon.values())
        hizlar, beklemeler, yeni_durus, duran = [], [], 0, 0
        for arac in tum_araclar:
            hiz = traci.vehicle.getSpeed(arac)
            hizlar.append(hiz)
            beklemeler.append(traci.vehicle.getWaitingTime(arac))
            if hiz < DURMA_HIZI:
                duran += 1
                if self.onceki_hiz.get(arac, hiz + 1) >= DURMA_HIZI:
                    yeni_durus += 1  # hareket ederken bu adımda durdu
        self.onceki_hiz = {a: h for a, h in zip(tum_araclar, hizlar)}

        # Önceki adımda giriş şeridinde olup şimdi olmayan araç kavşağa girmiştir
        gecen_yon = {yon: len(self.onceki_araclar.get(yon, set()) - simdi)
                     for yon, simdi in araclar_yon.items()}
        self.onceki_araclar = araclar_yon

        def ort(liste):
            return round(sum(liste) / len(liste), 3) if liste else 0.0

        return {
            "kavsak": self.ad,
            "plan": traci.trafficlight.getProgram(self.isik),
            "faz": traci.trafficlight.getPhase(self.isik),
            "arac_sayisi": len(tum_araclar),
            "kuyruk": kuyruk,
            "kuyruk_yon": kuyruk_yon,
            "duran_arac": duran,
            "ort_bekleme": ort(beklemeler),
            "ort_hiz": ort(hizlar),
            "doluluk": ort(doluluk),
            "yeni_durus": yeni_durus,
            "gecen_arac": sum(gecen_yon.values()),
            "gecen_yon": gecen_yon,
        }


def senaryo_adi(dilimler, saniye):
    for d in dilimler:
        if d["bas"] <= saniye < d["son"]:
            return d["ad"]
    return "bitis"


def main():
    arg = argumanlar()
    ayar = json_oku(arg.ayar)
    planlar = json_oku(ayar["planlar"])
    dilimler = json_oku(ayar["talep"])["dilimler"]
    hiz = ayar["hiz_carpani"] if arg.hiz is None else arg.hiz

    producer = KafkaProducer(
        bootstrap_servers=ayar["kafka_adresi"],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=20,
    )

    program = "sumo-gui" if arg.gui else "sumo"
    traci.start([program, "-c", str(PROJE / ayar["sumo_ayar"]), "--seed", str(arg.tohum),
                 "--start", "--quit-on-end"])

    kavsaklar = [Kavsak(ad, k["isik"], ayar["yaklasimlar"].get(ad, {}), ayar["ek_yollar"].get(ad, {}))
                 for ad, k in planlar["kavsaklar"].items()]
    deney_id = f'{arg.kontrol}_t{arg.tohum}_{datetime.now():%Y%m%d_%H%M%S}'
    baslangic = datetime.now(timezone.utc)  # simülasyonun 0. saniyesine karşılık gelen an
    duvar_bas = time.perf_counter()
    gonderilen = 0
    print(f"Başladı: {deney_id}  Kafka: {ayar['kafka_adresi']}  topic: {ayar['topic_olcum']}")

    try:
        while traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            saniye = traci.simulation.getTime()
            if saniye > ayar["bitis_saniye"]:
                break
            ortak = {
                "deney_id": deney_id,
                "kontrol": arg.kontrol,
                "tohum": arg.tohum,
                "senaryo": senaryo_adi(dilimler, saniye),
                "sim_saniye": saniye,
                # Spark pencereleri bu zamana göre kurulur (simülasyon zamanı)
                "olay_zamani": (baslangic + timedelta(seconds=saniye)).isoformat(),
            }
            for k in kavsaklar:
                mesaj = {**ortak, **k.olc(), "uretim_ms": int(time.time() * 1000)}
                producer.send(ayar["topic_olcum"], key=k.ad, value=mesaj)
                gonderilen += 1

            if saniye % ayar["rapor_araligi_saniye"] == 0:
                print(f"t={saniye:>5.0f}s  {ortak['senaryo']:<11} gönderilen={gonderilen}")

            # İstenen hızda ilerlemek için bekle (hiz=5: 1 saniyelik trafik 0.2 saniyede)
            if hiz > 0:
                kalan = saniye / hiz - (time.perf_counter() - duvar_bas)
                if kalan > 0:
                    time.sleep(kalan)
    finally:
        producer.flush()
        producer.close()
        traci.close()
    print(f"Bitti. Toplam {gonderilen} mesaj gönderildi.")


if __name__ == "__main__":
    main()
