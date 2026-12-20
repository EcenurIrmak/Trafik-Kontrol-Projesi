-- ClickHouse tabloları. Docker ilk açılışta bu dosyayı kendiliğinden çalıştırır.
-- Her Kafka topic'i için üç parça var:
--   1) *_kuyruk : Kafka motoru. Topic'i dinler, veriyi saklamaz.
--   2) asıl tablo: MergeTree. Veri burada kalıcı olarak saklanır.
--   3) *_mv     : Materialized view. Kafka'dan gelen her satırı asıl tabloya yazar.

------------------------------------------------------------------
-- 1. Ham ölçümler (topic: trafik.olcum, gönderen: SUMO üreticisi)
------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trafik.olcum
(
    deney_id      String,
    kontrol       LowCardinality(String),
    tohum         UInt16,
    senaryo       LowCardinality(String),
    sim_saniye    Float64,
    olay_zamani   DateTime64(3),
    kavsak        LowCardinality(String),
    plan          LowCardinality(String),
    faz           UInt8,
    arac_sayisi   UInt16,
    kuyruk        UInt16,
    duran_arac    UInt16,
    ort_bekleme   Float32,
    ort_hiz       Float32,
    doluluk       Float32,
    yeni_durus    UInt16,
    gecen_arac    UInt16,
    gecen_yon     Map(String, UInt16),
    kuyruk_yon    Map(String, UInt16),
    uretim_ms     Int64,
    kayit_zamani  DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (deney_id, kavsak, sim_saniye);

CREATE TABLE IF NOT EXISTS trafik.olcum_kuyruk
(
    deney_id String, kontrol String, tohum UInt16, senaryo String, sim_saniye Float64,
    olay_zamani String, kavsak String, plan String, faz UInt8, arac_sayisi UInt16,
    kuyruk UInt16, duran_arac UInt16, ort_bekleme Float32, ort_hiz Float32, doluluk Float32,
    yeni_durus UInt16, gecen_arac UInt16, gecen_yon Map(String, UInt16),
    kuyruk_yon Map(String, UInt16), uretim_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'trafik.olcum',
         kafka_group_name = 'clickhouse_olcum',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS trafik.olcum_mv TO trafik.olcum AS
SELECT deney_id, kontrol, tohum, senaryo, sim_saniye,
       parseDateTime64BestEffort(olay_zamani, 3) AS olay_zamani,
       kavsak, plan, faz, arac_sayisi, kuyruk, duran_arac, ort_bekleme, ort_hiz, doluluk,
       yeni_durus, gecen_arac, gecen_yon, kuyruk_yon, uretim_ms,
       now64(3) AS kayit_zamani
FROM trafik.olcum_kuyruk;

------------------------------------------------------------------
-- 2. Pencere göstergeleri (topic: trafik.gosterge, gönderen: Spark)
------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trafik.gosterge
(
    deney_id         String,
    kontrol          LowCardinality(String),
    tohum            UInt16,
    kavsak           LowCardinality(String),
    senaryo          LowCardinality(String),
    plan             LowCardinality(String),
    pencere_bas      DateTime64(3),
    pencere_bit      DateTime64(3),
    son_sim_saniye   Float64,
    kayit_sayisi     UInt32,
    ort_kuyruk       Float32,
    max_kuyruk       UInt16,
    ort_kuyruk_ana   Float32,
    ort_kuyruk_yan   Float32,
    ort_bekleme      Float32,
    ort_hiz          Float32,
    ort_doluluk      Float32,
    gecen_arac       UInt32,
    gecen_ana        UInt32,
    gecen_yan        UInt32,
    durus_sayisi     UInt32,
    duzey            LowCardinality(String),
    baskin_yon       LowCardinality(String),
    ust_uste_yuksek  UInt16,
    ust_uste_dusuk   UInt16,
    oneri_plan       LowCardinality(String),
    son_uretim_ms    Int64,
    spark_ms         Int64,
    kayit_zamani     DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (deney_id, kavsak, pencere_bit);

CREATE TABLE IF NOT EXISTS trafik.gosterge_kuyruk
(
    deney_id String, kontrol String, tohum UInt16, kavsak String, senaryo String, plan String,
    pencere_bas String, pencere_bit String, son_sim_saniye Float64, kayit_sayisi UInt32,
    ort_kuyruk Float32, max_kuyruk UInt16, ort_kuyruk_ana Float32, ort_kuyruk_yan Float32,
    ort_bekleme Float32, ort_hiz Float32, ort_doluluk Float32, gecen_arac UInt32,
    gecen_ana UInt32, gecen_yan UInt32, durus_sayisi UInt32, duzey String, baskin_yon String, ust_uste_yuksek UInt16,
    ust_uste_dusuk UInt16, oneri_plan String, son_uretim_ms Int64, spark_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'trafik.gosterge',
         kafka_group_name = 'clickhouse_gosterge',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS trafik.gosterge_mv TO trafik.gosterge AS
SELECT deney_id, kontrol, tohum, kavsak, senaryo, plan,
       parseDateTime64BestEffort(pencere_bas, 3) AS pencere_bas,
       parseDateTime64BestEffort(pencere_bit, 3) AS pencere_bit,
       son_sim_saniye, kayit_sayisi, ort_kuyruk, max_kuyruk, ort_kuyruk_ana, ort_kuyruk_yan,
       ort_bekleme, ort_hiz, ort_doluluk, gecen_arac, gecen_ana, gecen_yan, durus_sayisi,
       duzey, baskin_yon,
       ust_uste_yuksek, ust_uste_dusuk, oneri_plan, son_uretim_ms, spark_ms,
       now64(3) AS kayit_zamani
FROM trafik.gosterge_kuyruk;

------------------------------------------------------------------
-- 3. Karar servisinin komutları (topic: sinyal.komut) - Parça 6
------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trafik.komut
(
    deney_id         String,
    kavsak           LowCardinality(String),
    eski_plan        LowCardinality(String),
    yeni_plan        LowCardinality(String),
    neden            String,
    son_sim_saniye   Float64,
    son_uretim_ms    Int64,
    spark_ms         Int64,
    karar_ms         Int64,
    kayit_zamani     DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (deney_id, kavsak, karar_ms);

CREATE TABLE IF NOT EXISTS trafik.komut_kuyruk
(
    deney_id String, kavsak String, eski_plan String, yeni_plan String, neden String,
    son_sim_saniye Float64, son_uretim_ms Int64, spark_ms Int64, karar_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'sinyal.komut',
         kafka_group_name = 'clickhouse_komut',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS trafik.komut_mv TO trafik.komut AS
SELECT *, now64(3) AS kayit_zamani FROM trafik.komut_kuyruk;

------------------------------------------------------------------
-- 4. SUMO'da uygulanan planlar (topic: sinyal.uygulama) - Parça 6
--    gecikme_ms: ölçümün üretilmesinden planın SUMO'da uygulanmasına kadar geçen süre
------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trafik.uygulama
(
    deney_id         String,
    kavsak           LowCardinality(String),
    plan             LowCardinality(String),
    sim_saniye       Float64,
    son_uretim_ms    Int64,
    spark_ms         Int64,
    karar_ms         Int64,
    uygulama_ms      Int64,
    gecikme_ms       Int64,
    kayit_zamani     DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (deney_id, kavsak, uygulama_ms);

CREATE TABLE IF NOT EXISTS trafik.uygulama_kuyruk
(
    deney_id String, kavsak String, plan String, sim_saniye Float64, son_uretim_ms Int64,
    spark_ms Int64, karar_ms Int64, uygulama_ms Int64, gecikme_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'sinyal.uygulama',
         kafka_group_name = 'clickhouse_uygulama',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS trafik.uygulama_mv TO trafik.uygulama AS
SELECT *, now64(3) AS kayit_zamani FROM trafik.uygulama_kuyruk;
