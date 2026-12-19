"""Eşik tabanlı karar servisi.

Spark'ın "trafik.gosterge" topic'ine yazdığı pencere sonuçlarını okur ve her
kavşak için sinyal planı değişikliğine karar verir. Kararı "sinyal.komut"
topic'ine yazar; SUMO üreticisi bu komutu alıp ışığa uygular.

Kurallar (sayılar ayarlar/karar.json içinde):
  1. Yüksek yoğunluk en az 20 pencere ÜST ÜSTE sürerse -> Spark'ın önerdiği
     yoğun plana geç (ana_yogun veya yan_yogun).
  2. Düşük yoğunluk en az 20 pencere üst üste sürerse -> sabit plana dön.
  3. Minimum kontrol aralığı: bir kavşakta son değişiklikten sonra en az
     120 saniye geçmeden yeni değişiklik yapılmaz.
  4. Histerezis: "orta" düzeyde hiçbir şey değişmez; yüksekten çıkmak için
     düşüğe inmek gerekir (eşikler Spark tarafında: orta=6, yuksek=9).
Yalnızca kontrol="adaptif" olan deneylerde karar verilir; sabit zamanlı
deneylerde plan hiç değişmez.
"""
import json
import os
import time

AYAR_DOSYASI = os.environ.get("AYAR_DOSYASI", "/app/ayarlar/karar.json")


def karar_ver(g, durum, ayar):
    """Tek bir gösterge satırı için karar. Komut gerekiyorsa sözlük, yoksa None döndürür.

    durum: (deney_id, kavsak) -> {"plan": ..., "son_degisim": sim_saniye}
    Kafka'ya bağımlı değildir, bu yüzden ayrı test edilebilir.
    """
    if g.get("kontrol") != "adaptif":
        return None
    anahtar = (g["deney_id"], g["kavsak"])
    d = durum.setdefault(anahtar, {"plan": ayar["baslangic_plani"], "son_degisim": None})
    simdi = g["son_sim_saniye"]

    yeni, neden = None, ""
    if g["ust_uste_yuksek"] >= ayar["esik_pencere"] and g["oneri_plan"] in ayar["yogun_planlar"]:
        yeni = g["oneri_plan"]
        neden = (f'{g["ust_uste_yuksek"]} pencere üst üste yüksek yoğunluk '
                 f'(kuyruk {g["ort_kuyruk"]}, baskın yön {g["baskin_yon"]})')
    elif g["ust_uste_dusuk"] >= ayar["esik_pencere"]:
        yeni = ayar["baslangic_plani"]
        neden = f'{g["ust_uste_dusuk"]} pencere üst üste düşük yoğunluk (kuyruk {g["ort_kuyruk"]})'

    if yeni is None or yeni == d["plan"]:
        return None
    if d["son_degisim"] is not None and simdi - d["son_degisim"] < ayar["min_kontrol_araligi_saniye"]:
        return None  # çok erken: minimum kontrol aralığı dolmadı

    komut = {
        "deney_id": g["deney_id"], "kavsak": g["kavsak"],
        "eski_plan": d["plan"], "yeni_plan": yeni, "neden": neden,
        "son_sim_saniye": simdi,
        "son_uretim_ms": g["son_uretim_ms"], "spark_ms": g["spark_ms"],
        "karar_ms": int(time.time() * 1000),
    }
    d["plan"], d["son_degisim"] = yeni, simdi
    return komut


def main():
    from kafka import KafkaConsumer, KafkaProducer

    with open(AYAR_DOSYASI, encoding="utf-8") as f:
        ayar = json.load(f)
    tuketici = KafkaConsumer(
        ayar["topic_gosterge"],
        bootstrap_servers=ayar["kafka_adresi"],
        group_id="karar_servisi",
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    uretici = KafkaProducer(
        bootstrap_servers=ayar["kafka_adresi"],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    durum = {}
    print(f'Karar servisi başladı. Eşik: {ayar["esik_pencere"]} pencere, '
          f'min aralık: {ayar["min_kontrol_araligi_saniye"]} s', flush=True)
    for mesaj in tuketici:
        komut = karar_ver(mesaj.value, durum, ayar)
        if komut:
            uretici.send(ayar["topic_komut"], key=komut["kavsak"], value=komut)
            uretici.flush()
            print(f'KOMUT {komut["kavsak"]} t={komut["son_sim_saniye"]:.0f}: '
                  f'{komut["eski_plan"]} -> {komut["yeni_plan"]}  ({komut["neden"]})', flush=True)


if __name__ == "__main__":
    main()
