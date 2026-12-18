"""Tek sentetik veri setini üretir.

talep.json    -> izmit.rou.xml      (araçlar: S1 normal, S2 yoğun, S3 bozulma)
talep.json    -> kapanma.add.xml    (S3'te kapanan şerit)
planlar.json  -> planlar.add.xml    (hazır sinyal planları)

Çalıştırma:  python sumo/veri/veri_uret.py
Yalnızca Python'ın kendi kütüphanelerini kullanır.
"""
import heapq
import json
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

KLASOR = Path(__file__).resolve().parent


def oku(ad):
    return json.loads((KLASOR / ad).read_text(encoding="utf-8"))


def yaz(kok, ad):
    ET.indent(kok, space="    ")
    ET.ElementTree(kok).write(KLASOR / ad, encoding="UTF-8", xml_declaration=True)
    print("yazıldı:", ad)


def agi_oku(dosya):
    """Her yol için uzunluğu ve oradan geçilebilen sonraki yolları döndürür."""
    kok = ET.parse(dosya).getroot()
    uzunluk = {e.get("id"): float(e.find("lane").get("length"))
               for e in kok.findall("edge") if e.get("function") != "internal"}
    sonraki = defaultdict(set)
    for b in kok.findall("connection"):
        if b.get("from") in uzunluk and b.get("to") in uzunluk and b.get("dir") != "t":
            sonraki[b.get("from")].add(b.get("to"))
    isiklar = {t.get("id"): len(t.find("phase").get("state")) for t in kok.findall("tlLogic")}
    seritler = {s.get("id") for s in kok.iter("lane")}
    return uzunluk, sonraki, isiklar, seritler


def en_kisa_yol(uzunluk, sonraki, bas, son):
    """Dijkstra: bas yolundan son yoluna en kısa yol listesi."""
    for yol in (bas, son):
        if yol not in uzunluk:
            raise SystemExit(f"Ağda böyle bir yol yok: {yol}")
    sira, gorulen = [(0.0, [bas])], set()
    while sira:
        mesafe, yol = heapq.heappop(sira)
        simdi = yol[-1]
        if simdi == son:
            return yol
        if simdi in gorulen:
            continue
        gorulen.add(simdi)
        for s in sonraki[simdi]:
            if s not in gorulen:
                heapq.heappush(sira, (mesafe + uzunluk[s], yol + [s]))
    raise SystemExit(f"Yol bulunamadı: {bas} -> {son}")


def araclari_uret(talep, uzunluk, sonraki):
    kok = ET.Element("routes")
    ET.SubElement(kok, "vType", id="araba", vClass="passenger", sigma="0.5",
                  maxSpeed=str(talep["azami_hiz_ms"]))
    for a in talep["akislar"]:
        duraklar = [a["nereden"]] + ([a["uzerinden"]] if "uzerinden" in a else []) + [a["nereye"]]
        yol = [duraklar[0]]
        for b, s in zip(duraklar, duraklar[1:]):
            yol += en_kisa_yol(uzunluk, sonraki, b, s)[1:]
        ET.SubElement(kok, "route", id=a["ad"], edges=" ".join(yol))
    # SUMO akışların başlangıç zamanına göre sıralı olmasını ister
    for d in sorted(talep["dilimler"], key=lambda d: d["bas"]):
        for a in talep["akislar"]:
            # probability: her saniye araç gelme olasılığı. Tohum (seed) değişince
            # araçların geliş anları da değişir, aynı tohum hep aynı trafiği verir.
            ET.SubElement(kok, "flow", id=f'{d["ad"]}.{a["ad"]}', type="araba", route=a["ad"],
                          begin=str(d["bas"]), end=str(d["son"]),
                          probability=f'{a[d["talep"]] / 3600:.5f}',
                          departLane="best", departSpeed="max")
    yaz(kok, "izmit.rou.xml")


def kapanmalari_uret(talep, seritler):
    kok = ET.Element("additional")
    for i, k in enumerate(talep["kapanan_seritler"]):
        if k["serit"] not in seritler:
            raise SystemExit(f'Ağda böyle bir şerit yok: {k["serit"]}')
        r = ET.SubElement(kok, "rerouter", id=f"kapanma_{i}", edges=k["serit"].rsplit("_", 1)[0])
        z = ET.SubElement(r, "interval", begin=str(k["bas"]), end=str(k["son"]))
        ET.SubElement(z, "closingLaneReroute", id=k["serit"], disallow="all")
    yaz(kok, "kapanma.add.xml")


def planlari_uret(p, isiklar):
    kok = ET.Element("additional")
    for ad, k in p["kavsaklar"].items():
        if isiklar.get(k["isik"]) != len(k["ana"]) or len(k["ana"]) != len(k["yan"]):
            raise SystemExit(f"{ad}: ışık kimliği veya durum uzunluğu ağa uymuyor")
        # SUMO en son okuduğu planla başlar, bu yüzden "sabit" en sonda olmalı
        for plan, sure in p["planlar"].items():
            t = ET.SubElement(kok, "tlLogic", id=k["isik"], type="static", programID=plan, offset="0")
            for yon in ("ana", "yan"):
                ET.SubElement(t, "phase", duration=str(sure[yon]), state=k[yon])
                sari = k[yon].replace("G", "y").replace("g", "y")
                ET.SubElement(t, "phase", duration=str(p["sari"]), state=sari)
    yaz(kok, "planlar.add.xml")


if __name__ == "__main__":
    talep, planlar = oku("talep.json"), oku("planlar.json")
    assert list(planlar["planlar"])[-1] == "sabit", "planlar.json içinde 'sabit' en sonda olmalı"
    uzunluk, sonraki, isiklar, seritler = agi_oku(KLASOR / talep["ag"])
    araclari_uret(talep, uzunluk, sonraki)
    kapanmalari_uret(talep, seritler)
    planlari_uret(planlar, isiklar)
