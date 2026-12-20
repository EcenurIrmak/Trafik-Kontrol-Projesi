"""Sabit zamanlı ve adaptif kontrolü aynı koşullarda karşılaştıran deney otomasyonu.

Her deney için:
  1. Spark yeniden başlatılır (önceki deneyin pencere durumu karışmasın).
  2. Üretici aynı yol ağı, aynı talep ve verilen tohumla çalıştırılır.
  3. SUMO'nun tripinfo çıktısından seyahat süresi, bekleme, duruş, hız,
     throughput ve CO2; ClickHouse'tan kuyruk, gecikme ve kayıt/saniye okunur.
  4. Senaryo bazında sonuç trafik.deney_sonuc tablosuna yazılır.
Sonunda 3 tohumun ortalamasıyla karşılaştırma tablosu ve grafikler üretilir.

Çalıştırma (proje klasöründe, Docker servisleri açıkken):
    python deneyler/deney_calistir.py               # 6 deneyin hepsi (~40 dk)
    python deneyler/deney_calistir.py --tohumlar 1  # yalnızca tohum 1 (hızlı deneme)
    python deneyler/deney_calistir.py --yalnizca-rapor   # deney yapmadan raporu yeniden üret
"""
import argparse
import base64
import csv
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime
from pathlib import Path

PROJE = Path(__file__).resolve().parents[1]
AYAR = json.loads((PROJE / "ayarlar/deney.json").read_text(encoding="utf-8"))
SONUC = PROJE / AYAR["sonuc_klasoru"]
# Trafik metrikleri: (kısa ad, ClickHouse ifadesi, okunur ad)
METRIKLER = [
    ("ort_bekleme_s", "ort_bekleme_s", "Ort. bekleme (sn/araç)"),
    ("ort_giris_gecikme_s", "ort_giris_gecikme_s", "Ort. ağa giriş gecikmesi (sn/araç)"),
    ("ort_seyahat_s", "ort_seyahat_s", "Ort. seyahat süresi (sn)"),
    ("ort_kuyruk", "ort_kuyruk", "Ort. kuyruk (araç)"),
    ("ort_durus", "ort_durus", "Ort. duruş sayısı (araç başı)"),
    ("ort_hiz_kmsa", "ort_hiz_kmsa", "Ort. hız (km/sa)"),
    ("throughput_saat", "throughput_saat", "Throughput (araç/saat)"),
    # Toplam CO2 araç sayısıyla artar; adil karşılaştırma için araç başına
    ("co2_g_arac", "co2_kg * 1000 / greatest(arac_sayisi, 1)", "CO2 (g/araç)"),
]
# Sistem metrikleri: yönteme değil akışın hızına bağlı, ayrı tabloda gösterilir
SISTEM = [
    ("ort_gecikme_ms", "Uçtan uca gecikme (ms)"),
    ("kayit_saniye", "İşlenen kayıt/sn"),
    ("plan_degisimi", "Plan değişikliği (deney başına)"),
    ("tamamlanamayan", "Yolculuğunu tamamlayamayan araç"),
    ("kayip_kayit_yuzde", "Veri sürekliliği: kayıp kayıt (%)"),
    ("en_buyuk_aralik_ms", "Veri sürekliliği: en uzun ölçüm aralığı (ms)"),
]
# Sonradan eklenen sütunlar: eski bir veritabanında tablo varsa bunlar eklenir
YENI_SUTUNLAR = {
    "ort_giris_gecikme_s": "Float32", "tamamlanamayan": "UInt32",
    "kayip_kayit_yuzde": "Float32", "en_buyuk_aralik_ms": "Float32",
}


# ---------------------------------------------------------------- ClickHouse
def ch(sorgu, veri=None):
    """ClickHouse'a HTTP ile sorgu gönderir. veri verilirse INSERT gövdesi olarak gider."""
    adres = AYAR["clickhouse_url"]
    govde = (sorgu if veri is None else veri).encode("utf-8")
    if veri is not None:
        adres += "?" + urllib.parse.urlencode({"query": sorgu})
    istek = urllib.request.Request(adres, data=govde, method="POST", headers={
        "X-ClickHouse-User": AYAR["clickhouse_kullanici"],
        "X-ClickHouse-Key": AYAR["clickhouse_sifre"]})
    with urllib.request.urlopen(istek, timeout=60) as yanit:
        return yanit.read().decode("utf-8")


def ch_json(sorgu):
    return json.loads(ch(sorgu + " FORMAT JSON"))["data"]


def tablo_hazirla():
    ch((PROJE / "clickhouse/02_deney_sonuc.sql").read_text(encoding="utf-8")
       .split("\n", 2)[2])  # baştaki iki yorum satırını atla
    for ad, tip in YENI_SUTUNLAR.items():
        ch(f"ALTER TABLE trafik.deney_sonuc ADD COLUMN IF NOT EXISTS {ad} {tip}")


# ---------------------------------------------------------------- Docker
def spark_yeniden_baslat():
    print("  Spark yeniden başlatılıyor...", flush=True)
    subprocess.run(["docker", "compose", "up", "-d", "--force-recreate", "spark"],
                   cwd=PROJE, check=True, capture_output=True)
    bitis = time.time() + AYAR["spark_hazir_bekleme_saniye"]
    while time.time() < bitis:
        log = subprocess.run(["docker", "compose", "logs", "spark"], cwd=PROJE,
                             capture_output=True).stdout
        if b"pencere analizi ba" in log:
            time.sleep(3)
            return
        time.sleep(3)
    sys.exit("Spark zamanında başlamadı. 'docker compose logs spark' ile bakın.")


# ---------------------------------------------------------------- Ölçüm
def dilimler():
    """talep.json'dan senaryo sınırları: S1 0-900, S2 900-1800, S3 1800-2700."""
    sinir = defaultdict(lambda: [10**9, 0])
    for d in json.loads((PROJE / AYAR["talep"]).read_text(encoding="utf-8"))["dilimler"]:
        s = d["ad"].split("_")[0]
        sinir[s][0] = min(sinir[s][0], d["bas"])
        sinir[s][1] = max(sinir[s][1], d["son"])
    return dict(sinir)


def senaryo_bul(sinirlar, saniye):
    for s, (bas, son) in sinirlar.items():
        if bas <= saniye < son:
            return s
    return None


def tripinfo_ozet(dosya, sinirlar):
    """Araç bazlı SUMO çıktısından senaryo başına trafik metrikleri.

    Giriş gecikmesi (departDelay): yol doluysa araç planlanan anda ağa giremez,
    girişte bekler. SUMO bu süreyi waitingTime ve duration içine katmaz; burada
    bekleme ve seyahat süresine eklenir, yoksa en sıkışık durum eksik ölçülür.
    Araç, planlanan çıkış anının senaryosuna sayılır (gerçek giriş anının değil).
    """
    araclar = defaultdict(list)
    varis = defaultdict(int)
    tamamlanamayan = 0
    for t in ET.parse(dosya).getroot().iter("tripinfo"):
        if float(t.get("arrival")) < 0:
            tamamlanamayan += 1  # simülasyon bittiğinde hâlâ yoldaydı
            continue
        sure = float(t.get("duration"))
        giris = float(t.get("departDelay") or 0)
        e = t.find("emissions")
        kayit = {
            "seyahat": sure + giris,
            "bekleme": float(t.get("waitingTime")) + giris,
            "giris": giris,
            "durus": float(t.get("waitingCount")),
            "hiz": float(t.get("routeLength")) / sure * 3.6 if sure > 0 else 0.0,
            "co2": float(e.get("CO2_abs")) / 1e6 if e is not None else 0.0,  # mg -> kg
        }
        s = senaryo_bul(sinirlar, float(t.get("depart")) - giris)
        if s:
            araclar[s].append(kayit)
            araclar["TUMU"].append(kayit)
        s_varis = senaryo_bul(sinirlar, float(t.get("arrival")))
        if s_varis:
            varis[s_varis] += 1
            varis["TUMU"] += 1

    def ort(liste, alan):
        return round(sum(k[alan] for k in liste) / len(liste), 3) if liste else 0.0

    toplam_sure = max(son for _, son in sinirlar.values()) - min(bas for bas, _ in sinirlar.values())
    ozet = {}
    for s, liste in araclar.items():
        sure_saat = (toplam_sure if s == "TUMU" else sinirlar[s][1] - sinirlar[s][0]) / 3600
        ozet[s] = {
            "arac_sayisi": len(liste),
            "ort_seyahat_s": ort(liste, "seyahat"), "ort_bekleme_s": ort(liste, "bekleme"),
            "ort_giris_gecikme_s": ort(liste, "giris"),
            "ort_durus": ort(liste, "durus"), "ort_hiz_kmsa": ort(liste, "hiz"),
            "throughput_saat": round(varis[s] / sure_saat, 1),
            "co2_kg": round(sum(k["co2"] for k in liste), 3),
            "tamamlanamayan": tamamlanamayan,
        }
    return ozet


def clickhouse_ozet(deney_id):
    """ClickHouse'taki akış verisinden kuyruk, gecikme, kayıt/sn ve plan değişimi."""
    kuyruk = {r["s"]: r["k"] for r in ch_json(
        "SELECT splitByChar('_', senaryo)[1] AS s, avg(kuyruk) AS k FROM trafik.olcum "
        f"WHERE deney_id = '{deney_id}' AND senaryo != 'bitis' GROUP BY s")}
    kuyruk["TUMU"] = ch_json(f"SELECT avg(kuyruk) AS k FROM trafik.olcum WHERE deney_id = '{deney_id}'")[0]["k"]
    genel = ch_json(
        "SELECT (SELECT avg(gecikme_ms) FROM trafik.uygulama WHERE deney_id = '{d}') AS g, "
        "(SELECT count() FROM trafik.komut WHERE deney_id = '{d}') AS p, "
        "(SELECT count() / greatest(1, dateDiff('second', min(kayit_zamani), max(kayit_zamani))) "
        " FROM trafik.olcum WHERE deney_id = '{d}') AS h, "
        # Süreklilik 1: her kavşak için her simülasyon saniyesinin bir kaydı olmalı
        "(SELECT greatest(0, 100 * (1 - count() / ((max(sim_saniye) - min(sim_saniye) + 1) "
        " * uniqExact(kavsak)))) FROM trafik.olcum WHERE deney_id = '{d}') AS kayip, "
        # Süreklilik 2: aynı kavşağın art arda iki ölçümü arasındaki en uzun süre
        "(SELECT max(a) FROM (SELECT arrayMax(arrayDifference(arraySort(groupArray(uretim_ms)))) AS a "
        " FROM trafik.olcum WHERE deney_id = '{d}' GROUP BY kavsak)) AS aralik".format(d=deney_id))[0]
    return kuyruk, genel


def deney_yap(kontrol, tohum):
    deney_id = f"{kontrol}_t{tohum}_{datetime.now():%Y%m%d_%H%M%S}"
    print(f"\n=== {deney_id} ===", flush=True)
    spark_yeniden_baslat()
    trip = SONUC / f"{deney_id}_tripinfo.xml"
    komut = [sys.executable, str(PROJE / "servisler/uretici/uretici.py"),
             "--kontrol", kontrol, "--tohum", str(tohum),
             "--hiz", str(AYAR["hiz"][kontrol]), "--deney-id", deney_id,
             "--tripinfo", str(trip)]
    subprocess.run(komut, cwd=PROJE, check=True)
    time.sleep(10)  # son mesajların ClickHouse'a ulaşması için

    sinirlar = dilimler()
    trafik = tripinfo_ozet(trip, sinirlar)
    kuyruk, genel = clickhouse_ozet(deney_id)
    satirlar = []
    for s, m in trafik.items():
        satirlar.append({
            "deney_id": deney_id, "kontrol": kontrol, "tohum": tohum, "senaryo": s, **m,
            "ort_kuyruk": round(float(kuyruk.get(s) or 0), 3),
            "ort_gecikme_ms": round(float(genel["g"] or 0), 1),
            "kayit_saniye": round(float(genel["h"] or 0), 1),
            "plan_degisimi": int(genel["p"]),
            "kayip_kayit_yuzde": round(float(genel["kayip"] or 0), 2),
            "en_buyuk_aralik_ms": float(genel["aralik"] or 0),
        })
    ch("INSERT INTO trafik.deney_sonuc FORMAT JSONEachRow",
       "\n".join(json.dumps(r, ensure_ascii=False) for r in satirlar))
    t = trafik.get("TUMU", {})
    print(f"  Bitti: {t.get('arac_sayisi')} araç, ort. bekleme {t.get('ort_bekleme_s')} sn, "
          f"plan değişimi {genel['p']}, tamamlanamayan {t.get('tamamlanamayan')}", flush=True)


# ---------------------------------------------------------------- Rapor
def rapor():
    """Her kontrol+tohum için en son deneyin ortalaması: tablolar (CSV + Markdown) ve grafikler."""
    son_deneyler = ("deney_id IN (SELECT argMax(deney_id, kayit_zamani) FROM trafik.deney_sonuc "
                    "GROUP BY kontrol, tohum)")
    sutunlar = ", ".join(f"avg({ifade}) AS {ad}" for ad, ifade, _ in METRIKLER)
    veri = ch_json(f"SELECT kontrol, senaryo, uniqExact(tohum) AS n, {sutunlar} "
                   f"FROM trafik.deney_sonuc WHERE {son_deneyler} GROUP BY kontrol, senaryo")
    if not veri:
        sys.exit("trafik.deney_sonuc boş. Önce deneyleri çalıştırın.")
    sistem = {r["kontrol"]: r for r in ch_json(
        "SELECT kontrol, uniqExact(tohum) AS n, "
        + ", ".join(f"avg({ad}) AS {ad}" for ad, _ in SISTEM)
        + f" FROM trafik.deney_sonuc WHERE {son_deneyler} AND senaryo = 'TUMU' GROUP BY kontrol")}
    tablo = {(r["kontrol"], r["senaryo"]): r for r in veri}
    senaryolar = [s for s in AYAR["senaryo_adlari"] if ("sabit", s) in tablo]
    tohum_sayisi = min(int(r["n"]) for r in veri)
    SONUC.mkdir(exist_ok=True)

    satirlar = []
    for s in senaryolar:
        for ad, _, okunur in METRIKLER:
            a = float(tablo[("sabit", s)][ad] or 0)
            b = float(tablo.get(("adaptif", s), {}).get(ad) or 0)
            degisim = round((b - a) / a * 100, 1) if a else None
            satirlar.append([AYAR["senaryo_adlari"][s], okunur, round(a, 2), round(b, 2), degisim])
    def sistem_degeri(kontrol, ad):
        if kontrol == "sabit" and ad == "ort_gecikme_ms":
            return "ölçülmez"  # sabit kontrolde karar döngüsü yok
        return round(float(sistem.get(kontrol, {}).get(ad) or 0), 2)
    sistem_satir = [[okunur, sistem_degeri("sabit", ad), sistem_degeri("adaptif", ad)]
                    for ad, okunur in SISTEM]

    with open(SONUC / "karsilastirma.csv", "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f, delimiter=";")
        w.writerows([["Senaryo", "Metrik", "Sabit", "Adaptif", "Değişim %"]] + satirlar)
        w.writerows([[], ["Sistem metriği", "Sabit", "Adaptif"]] + sistem_satir)
    md = [f"# Sabit zamanlı / adaptif kontrol karşılaştırması\n",
          f"Değerler {tohum_sayisi} tohumun ortalamasıdır. "
          "Değişim % = (adaptif - sabit) / sabit x 100. Negatif değer, bekleme, giriş gecikmesi, "
          "seyahat süresi, kuyruk, duruş ve CO2 için iyileşme; hız ve throughput için kötüleşme demektir. "
          "Bekleme ve seyahat süresine aracın ağa girmek için beklediği süre de dahildir.\n",
          "## Trafik metrikleri\n",
          "| Senaryo | Metrik | Sabit | Adaptif | Değişim % |", "|---|---|---|---|---|"]
    md += [f"| {s} | {m} | {a} | {b} | {'' if d is None else d} |" for s, m, a, b, d in satirlar]
    md += ["\n## Sistem metrikleri (tüm simülasyon)\n",
           "Sabit deneyde karar döngüsü olmadığı için uçtan uca gecikme ölçülmez ve simülasyon "
           "beklemesiz çalışır; adaptif deney 5 kat hızda çalışır. Bu yüzden kayıt/sn değerleri "
           "yöntemi değil çalışma hızını yansıtır.\n",
           "| Metrik | Sabit | Adaptif |", "|---|---|---|"]
    md += [f"| {m} | {a} | {b} |" for m, a, b in sistem_satir]
    (SONUC / "karsilastirma.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"\nTablo: {SONUC / 'karsilastirma.md'}  ({tohum_sayisi} tohum)")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib kurulu değil, grafik çizilmedi: pip install -r deneyler/requirements.txt")
        return
    for eski in SONUC.glob("grafik_*.png"):
        eski.unlink()
    adlar = [AYAR["senaryo_adlari"][s] for s in senaryolar]
    for ad, _, okunur in METRIKLER:
        a = [float(tablo[("sabit", s)][ad] or 0) for s in senaryolar]
        b = [float(tablo.get(("adaptif", s), {}).get(ad) or 0) for s in senaryolar]
        x = range(len(adlar))
        fig, ax = plt.subplots(figsize=(7, 4))
        ax.bar([i - 0.2 for i in x], a, 0.4, label="Sabit zamanlı", color="#4C72B0")
        ax.bar([i + 0.2 for i in x], b, 0.4, label="Eşik tabanlı adaptif", color="#DD8452")
        ax.set_xticks(list(x), adlar)
        ax.set_title(f"{okunur} ({tohum_sayisi} tohum ortalaması)")
        ax.legend()
        ax.grid(axis="y", alpha=0.3)
        fig.tight_layout()
        fig.savefig(SONUC / f"grafik_{ad}.png", dpi=150)
        plt.close(fig)
    print(f"Grafikler: {SONUC / 'grafik_*.png'}")


def main():
    p = argparse.ArgumentParser(description="Sabit / adaptif kontrol deneyleri")
    p.add_argument("--tohumlar", type=int, nargs="+", help="ayar dosyasındaki tohumlar yerine")
    p.add_argument("--yalnizca-rapor", action="store_true", help="deney yapmadan raporu üret")
    arg = p.parse_args()
    SONUC.mkdir(exist_ok=True)
    tablo_hazirla()
    if not arg.yalnizca_rapor:
        for tohum in arg.tohumlar or AYAR["tohumlar"]:
            for kontrol in AYAR["kontroller"]:
                deney_yap(kontrol, tohum)
    rapor()


if __name__ == "__main__":
    main()
