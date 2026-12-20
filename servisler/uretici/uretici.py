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

from kafka import KafkaConsumer, KafkaProducer  # noqa: E402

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
                   help="sabit: plan hiç değişmez, adaptif: karar servisinin komutları uygulanır")
    p.add_argument("--hiz", type=float, help="kaç kat hızlı (0 = bekleme yok, en hızlı)")
    p.add_argument("--deney-id", help="deney kimliği (verilmezse otomatik oluşturulur)")
    p.add_argument("--tripinfo", help="araç bazlı SUMO sonuç dosyası (deney karşılaştırması için)")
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


def komutlari_uygula(tuketici, producer, ayar, deney_id, isikler, saniye):
    """Karar servisinden gelen komutları SUMO'daki ışıklara uygular.

    Her uygulama "sinyal.uygulama" topic'ine yazılır. gecikme_ms: kararın
    dayandığı son ölçümün üretilmesinden ışığın değiştiği ana kadar geçen süre
    (uçtan uca gecikme: SUMO -> Kafka -> Spark -> karar -> Kafka -> SUMO).
    """
    for mesajlar in tuketici.poll(timeout_ms=0).values():
        for m in mesajlar:
            komut = m.value
            if komut.get("deney_id") != deney_id:
                continue  # başka bir deneyin komutu
            try:
                traci.trafficlight.setProgram(isikler[komut["kavsak"]], komut["yeni_plan"])
            except (KeyError, traci.TraCIException) as hata:
                print(f"Komut uygulanamadı: {komut} ({hata})")
                continue
            simdi = int(time.time() * 1000)
            producer.send(ayar["topic_uygulama"], key=komut["kavsak"], value={
                "deney_id": deney_id, "kavsak": komut["kavsak"], "plan": komut["yeni_plan"],
                "sim_saniye": saniye, "son_uretim_ms": komut["son_uretim_ms"],
                "spark_ms": komut["spark_ms"], "karar_ms": komut["karar_ms"],
                "uygulama_ms": simdi, "gecikme_ms": simdi - komut["son_uretim_ms"],
            })
            print(f'UYGULANDI {komut["kavsak"]} t={saniye:.0f}: {komut["eski_plan"]} -> '
                  f'{komut["yeni_plan"]}  gecikme={simdi - komut["son_uretim_ms"]} ms')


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
    sumo_komutu = [program, "-c", str(PROJE / ayar["sumo_ayar"]), "--seed", str(arg.tohum),
                   "--start", "--quit-on-end"]
    if arg.tripinfo:
        # Her aracın seyahat süresi, bekleme, duruş ve CO2 emisyonu bu dosyaya yazılır
        Path(arg.tripinfo).parent.mkdir(parents=True, exist_ok=True)
        # write-unfinished: simülasyon bittiğinde yolculuğunu tamamlayamamış araçlar da yazılır
        sumo_komutu += ["--tripinfo-output", arg.tripinfo, "--device.emissions.probability", "1",
                        "--tripinfo-output.write-unfinished", "true"]
    traci.start(sumo_komutu)

    kavsaklar = [Kavsak(ad, k["isik"], ayar["yaklasimlar"].get(ad, {}), ayar["ek_yollar"].get(ad, {}))
                 for ad, k in planlar["kavsaklar"].items()]
    deney_id = arg.deney_id or f'{arg.kontrol}_t{arg.tohum}_{datetime.now():%Y%m%d_%H%M%S}'
    isikler = {ad: k["isik"] for ad, k in planlar["kavsaklar"].items()}

    # Adaptif modda karar servisinin komutlarını dinle
    tuketici = None
    if arg.kontrol == "adaptif":
        tuketici = KafkaConsumer(
            ayar["topic_komut"],
            bootstrap_servers=ayar["kafka_adresi"],
            group_id=f"uretici_{deney_id}",
            auto_offset_reset="latest",
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        )
        tuketici.poll(timeout_ms=2000)  # Kafka'ya katılmak için kısa bir ilk bekleme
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

            if tuketici is not None:
                komutlari_uygula(tuketici, producer, ayar, deney_id, isikler, saniye)

            if saniye % ayar["rapor_araligi_saniye"] == 0:
                print(f"t={saniye:>5.0f}s  {ortak['senaryo']:<11} gönderilen={gonderilen}")

            # İstenen hızda ilerlemek için bekle (hiz=5: 1 saniyelik trafik 0.2 saniyede)
            if hiz > 0:
                kalan = saniye / hiz - (time.perf_counter() - duvar_bas)
                if kalan > 0:
                    time.sleep(kalan)
        # Boşaltma: talep bitti (yeni araç gelmez) ama ağda ve giriş kuyruğunda araç kalabilir.
        # Onlar yolculuğunu tamamlasın ki seyahat süresi ve bekleme eksik ölçülmesin.
        # Bu sürede Kafka'ya veri gönderilmez ve beklenmez (sonuçlar yalnızca tripinfo'ya yazılır).
        if arg.tripinfo:
            kalan_arac = traci.simulation.getMinExpectedNumber()
            print(f"Boşaltma: ağda {kalan_arac} araç kaldı, yolculuklarını bitirmeleri bekleniyor...")
            while (traci.simulation.getMinExpectedNumber() > 0
                   and traci.simulation.getTime() < ayar["bosaltma_bitis_saniye"]):
                traci.simulationStep()
            print(f"Boşaltma bitti: t={traci.simulation.getTime():.0f}s, "
                  f"tamamlanamayan araç: {traci.simulation.getMinExpectedNumber()}")
    finally:
        producer.flush()
        producer.close()
        if tuketici is not None:
            tuketici.close()
        traci.close()
    print(f"Bitti. Toplam {gonderilen} mesaj gönderildi.")


if __name__ == "__main__":
    main()
