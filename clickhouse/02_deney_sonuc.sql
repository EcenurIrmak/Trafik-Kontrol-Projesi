-- Deney sonuçları: her deney ve senaryo için bir satır.
-- deneyler/deney_calistir.py doldurur (tablo yoksa kendisi de oluşturur).
CREATE TABLE IF NOT EXISTS trafik.deney_sonuc
(
    deney_id          String,
    kontrol           LowCardinality(String),
    tohum             UInt16,
    senaryo           LowCardinality(String),
    arac_sayisi       UInt32,
    ort_seyahat_s     Float32,
    ort_bekleme_s     Float32,
    ort_durus         Float32,
    ort_hiz_kmsa      Float32,
    throughput_saat   Float32,
    co2_kg            Float32,
    ort_kuyruk        Float32,
    ort_gecikme_ms    Float32,
    kayit_saniye      Float32,
    plan_degisimi     UInt16,
    ort_giris_gecikme_s Float32,
    tamamlanamayan    UInt32,
    kayip_kayit_yuzde Float32,
    en_buyuk_aralik_ms Float32,
    kayit_zamani      DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (kontrol, senaryo, tohum, deney_id);
