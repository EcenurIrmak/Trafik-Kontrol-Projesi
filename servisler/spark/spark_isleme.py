"""Spark Structured Streaming: pencere tabanlı trafik analizi.

1. Kafka'daki "trafik.olcum" topic'ini okur (SUMO üreticisinin ölçümleri).
2. Her kavşak için kayan pencerelerde ortalama kuyruk, bekleme, hız, doluluk,
   geçen araç (toplam ve ana/yan yön ayrı) ve duruş sayısını hesaplar.
3. Her pencereye düşük / orta / yüksek düzey verir.
4. Yüksek (veya düşük) düzeyin kaç pencere ÜST ÜSTE sürdüğünü sayar.
   Anlık bir artış sayacı 1 yapar; plan değişikliği için sayacın
   karar servisindeki eşiğe (ör. 20 pencere) ulaşması gerekir.
5. Sonucu "trafik.gosterge" topic'ine yazar.

Docker Compose içinde "spark" servisi olarak çalışır. Ayarlar: ayarlar/spark.json
"""
import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

with open(os.environ.get("AYAR_DOSYASI", "/app/ayarlar/spark.json"), encoding="utf-8") as f:
    AYAR = json.load(f)

spark = (SparkSession.builder.appName("trafik-pencere-analizi")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "3")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Üreticinin gönderdiği JSON mesajın yapısı
OLCUM_SEMASI = T.StructType([
    T.StructField("deney_id", T.StringType()),
    T.StructField("kontrol", T.StringType()),
    T.StructField("tohum", T.IntegerType()),
    T.StructField("senaryo", T.StringType()),
    T.StructField("sim_saniye", T.DoubleType()),
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("kavsak", T.StringType()),
    T.StructField("plan", T.StringType()),
    T.StructField("arac_sayisi", T.IntegerType()),
    T.StructField("kuyruk", T.IntegerType()),
    T.StructField("ort_bekleme", T.DoubleType()),
    T.StructField("ort_hiz", T.DoubleType()),
    T.StructField("doluluk", T.DoubleType()),
    T.StructField("yeni_durus", T.IntegerType()),
    T.StructField("gecen_arac", T.IntegerType()),
    T.StructField("kuyruk_yon", T.MapType(T.StringType(), T.IntegerType())),
    T.StructField("gecen_yon", T.MapType(T.StringType(), T.IntegerType())),
    T.StructField("uretim_ms", T.LongType()),
])


def ana_yon_toplami(alan):
    """Her kavşağın ana yönlerindeki (yan yol boyunca) toplam: kuyruk_yon veya gecen_yon.

    Örnek çıktı: CASE WHEN kavsak='K1' THEN coalesce(kuyruk_yon['bati'],0)+... END
    Ana yönler ayar dosyasından gelir, koda gömülü değildir.
    """
    parcalar = []
    for kavsak, yonler in AYAR["ana_yonler"].items():
        toplam = " + ".join(f"coalesce({alan}['{y}'], 0)" for y in yonler)
        parcalar.append(f"WHEN kavsak = '{kavsak}' THEN {toplam}")
    return F.expr("CASE " + " ".join(parcalar) + " ELSE 0 END")


# 1) Kafka'dan oku
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", AYAR["kafka_adresi"])
       .option("subscribe", AYAR["topic_olcum"])
       .option("startingOffsets", "latest")
       .option("failOnDataLoss", "false")
       .load())

olcum = (ham.select(F.from_json(F.col("value").cast("string"), OLCUM_SEMASI).alias("m"))
         .select("m.*")
         .withColumn("olay", F.to_timestamp("olay_zamani"))
         .withColumn("kuyruk_ana", ana_yon_toplami("kuyruk_yon"))
         .withColumn("kuyruk_yan", F.col("kuyruk") - F.col("kuyruk_ana"))
         .withColumn("gecen_ana", ana_yon_toplami("gecen_yon"))
         .withColumn("gecen_yan", F.col("gecen_arac") - F.col("gecen_ana")))

# 2) Kayan pencerelerde göstergeleri hesapla
pencereler = (olcum
              .withWatermark("olay", AYAR["gec_veri_payi"])
              .groupBy(F.window("olay", AYAR["pencere_uzunlugu"], AYAR["pencere_kayma"]),
                       "deney_id", "kavsak")
              .agg(F.first("kontrol").alias("kontrol"),
                   F.first("tohum").alias("tohum"),
                   F.max_by("senaryo", "sim_saniye").alias("senaryo"),
                   F.max_by("plan", "sim_saniye").alias("plan"),
                   F.max("sim_saniye").alias("son_sim_saniye"),
                   F.count("*").alias("kayit_sayisi"),
                   F.avg("kuyruk").alias("ort_kuyruk"),
                   F.max("kuyruk").alias("max_kuyruk"),
                   F.avg("kuyruk_ana").alias("ort_kuyruk_ana"),
                   F.avg("kuyruk_yan").alias("ort_kuyruk_yan"),
                   F.avg("ort_bekleme").alias("ort_bekleme"),
                   # hız yalnızca araç varken anlamlı
                   F.avg(F.when(F.col("arac_sayisi") > 0, F.col("ort_hiz"))).alias("ort_hiz"),
                   F.avg("doluluk").alias("ort_doluluk"),
                   F.sum("gecen_arac").alias("gecen_arac"),
                   F.sum("gecen_ana").alias("gecen_ana"),
                   F.sum("gecen_yan").alias("gecen_yan"),
                   F.sum("yeni_durus").alias("durus_sayisi"),
                   F.max("uretim_ms").alias("son_uretim_ms")))

# 3-4) Düzey ve üst üste sayaçları. Sayaçlar sürücüde (driver) tutulur:
#      her kavşak için "kaç penceredir yüksek" ve "kaç penceredir düşük".
SAYACLAR = {}


def duzey_bul(deger):
    if deger >= AYAR["esikler"]["yuksek"]:
        return "yuksek"
    if deger >= AYAR["esikler"]["orta"]:
        return "orta"
    return "dusuk"


def yuvarla(x):
    return round(float(x), 3) if x is not None else 0.0


def toplu_isle(batch_df, batch_id):
    satirlar = batch_df.collect()
    if not satirlar:
        return
    simdi = int(time.time() * 1000)
    cikti = []
    # Pencereleri zaman sırasıyla işle ki "üst üste" doğru sayılsın
    for r in sorted(satirlar, key=lambda r: (r["window"]["end"], r["kavsak"])):
        anahtar = (r["deney_id"], r["kavsak"])
        sayac = SAYACLAR.setdefault(anahtar, {"yuksek": 0, "dusuk": 0})
        duzey = duzey_bul(r[AYAR["olcut"]] or 0)
        sayac["yuksek"] = sayac["yuksek"] + 1 if duzey == "yuksek" else 0
        sayac["dusuk"] = sayac["dusuk"] + 1 if duzey == "dusuk" else 0
        baskin = "ana" if (r["ort_kuyruk_ana"] or 0) >= (r["ort_kuyruk_yan"] or 0) else "yan"
        oneri = {"yuksek": f"{baskin}_yogun", "dusuk": "sabit"}.get(duzey, "")
        cikti.append({
            "deney_id": r["deney_id"], "kontrol": r["kontrol"], "tohum": r["tohum"],
            "kavsak": r["kavsak"], "senaryo": r["senaryo"], "plan": r["plan"],
            "pencere_bas": r["window"]["start"].isoformat() + "Z",
            "pencere_bit": r["window"]["end"].isoformat() + "Z",
            "son_sim_saniye": r["son_sim_saniye"], "kayit_sayisi": r["kayit_sayisi"],
            "ort_kuyruk": yuvarla(r["ort_kuyruk"]), "max_kuyruk": r["max_kuyruk"],
            "ort_kuyruk_ana": yuvarla(r["ort_kuyruk_ana"]),
            "ort_kuyruk_yan": yuvarla(r["ort_kuyruk_yan"]),
            "ort_bekleme": yuvarla(r["ort_bekleme"]), "ort_hiz": yuvarla(r["ort_hiz"]),
            "ort_doluluk": yuvarla(r["ort_doluluk"]),
            "gecen_arac": r["gecen_arac"], "gecen_ana": r["gecen_ana"], "gecen_yan": r["gecen_yan"],
            "durus_sayisi": r["durus_sayisi"],
            "duzey": duzey, "baskin_yon": baskin,
            "ust_uste_yuksek": sayac["yuksek"], "ust_uste_dusuk": sayac["dusuk"],
            "oneri_plan": oneri,
            "son_uretim_ms": r["son_uretim_ms"], "spark_ms": simdi,
        })

    # 5) Sonuçları Kafka'ya yaz
    (spark.createDataFrame([(c["kavsak"], json.dumps(c, ensure_ascii=False)) for c in cikti],
                           ["key", "value"])
     .write.format("kafka")
     .option("kafka.bootstrap.servers", AYAR["kafka_adresi"])
     .option("topic", AYAR["topic_gosterge"])
     .save())
    for c in cikti:
        print(f'{c["kavsak"]} t={c["son_sim_saniye"]:.0f} {c["senaryo"]:<11} '
              f'kuyruk={c["ort_kuyruk"]:5.1f} {c["duzey"]:<6} '
              f'ust_uste_yuksek={c["ust_uste_yuksek"]:<3} oneri={c["oneri_plan"]}', flush=True)


sorgu = (pencereler.writeStream
         .outputMode("append")
         .foreachBatch(toplu_isle)
         .option("checkpointLocation", AYAR["checkpoint"])
         .trigger(processingTime=AYAR["tetikleme_araligi"])
         .start())
print("Spark pencere analizi başladı. Kafka bekleniyor...", flush=True)
sorgu.awaitTermination()
