# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

İzmit merkezde birbirine bağlı üç ışıklı kavşağın trafiği SUMO ile simüle edilir. Ölçümler Kafka üzerinden Spark Structured Streaming'e akar, Spark kayan pencerelerde yoğunluğu hesaplar, ayrı bir karar servisi eşik kurallarına göre sinyal planını seçer ve plan TraCI ile SUMO'ya geri uygulanır. Sonuçlar ClickHouse'ta saklanır ve Grafana'da canlı izlenir. Sabit zamanlı ve eşik tabanlı adaptif kontrol aynı trafik altında karşılaştırılır.

Makine öğrenmesi kullanılmaz; kontrol, ölçülebilir göstergelere dayanan açıklanabilir bir eşik kuralıdır.

Proje raporu: [Proje Raporu.pdf](Proje%20Raporu.pdf). 
Deney sonuçları: [sonuclar/karsilastirma.md](sonuclar/karsilastirma.md).

## Mimari

```mermaid
flowchart LR
    SUMO["SUMO 1.29<br/>İzmit ağı, 3 kavşak"] <-->|TraCI| U["Üretici<br/>(Python)"]
    subgraph Docker Compose
        K[("Kafka")]
        S["Spark Structured Streaming<br/>90 sn pencere, 5 sn kayma"]
        KR["Karar servisi<br/>20 pencere kuralı"]
        CH[("ClickHouse")]
        G["Grafana"]
    end
    U -->|trafik.olcum| K
    K -->|trafik.olcum| S
    S -->|trafik.gosterge| K
    K -->|trafik.gosterge| KR
    KR -->|sinyal.komut| K
    K -->|sinyal.komut| U
    U -->|sinyal.uygulama| K
    K -->|4 topic| CH
    CH --> G
```

| Kafka topic | Yazan | Okuyan | İçerik |
| --- | --- | --- | --- |
| `trafik.olcum` | Üretici | Spark, ClickHouse | Her saniye, her kavşak: kuyruk (yön bazında), bekleme, hız, doluluk, duruş, yön bazında geçen araç |
| `trafik.gosterge` | Spark | Karar servisi, ClickHouse | Pencere ortalamaları, düşük/orta/yüksek düzey, art arda pencere sayaçları |
| `sinyal.komut` | Karar servisi | Üretici, ClickHouse | Plan değişikliği ve gerekçesi |
| `sinyal.uygulama` | Üretici | ClickHouse | Planın ışığa uygulandığı an ve uçtan uca gecikme |

Analiz (Spark) ve kontrol (karar servisi) ayrı servislerdir; Spark yalnızca gösterge üretir, plan değiştirmez.

## Çalışma alanı ve senaryolar

Üç ışıklı T kavşak, D100'ün kuzey yan yolu üzerindedir: K1 (Alemdar Caddesi), K2 (Leyla Atakan Caddesi), K3 (Adliye dönüş yolu). Yol ağı OpenStreetMap'ten alınmıştır.

Tek bir sentetik veri seti üç senaryoyu art arda içerir:

| Senaryo | Simülasyon zamanı | Durum |
| --- | --- | --- |
| S1 normal | 0–900 sn | Temel talep |
| S2 yoğun | 900–1800 sn | Yan yolda ani talep artışı, 1620. sn'den sonra normale dönüş |
| S3 bozulma | 1800–2700 sn | K1 batı girişinde tek şerit kapanması |

2700. saniyeden sonra yeni araç gelmez; deneylerde ağda kalan araçlar yolculuğunu bitirene kadar simülasyon sürer.

## Gereksinimler

| Yazılım | Sürüm | Not |
| --- | --- | --- |
| Docker Desktop | Compose v2 ile | En az 8 GB RAM ayrılmalı |
| SUMO | 1.29.0 | `SUMO_HOME` ortam değişkeni tanımlı olmalı |
| Python | 3.10 veya üstü | Üretici ve deney betiği için |
| Git | herhangi | |

Kurulumu denetlemek için (Windows, hiçbir şey kurmaz): `powershell -ExecutionPolicy Bypass -File scripts\kurulum-kontrol.ps1`

## Kurulum

```bash
git clone <depo-adresi>
cd Trafik-Kontrol-Projesi
python -m pip install -r servisler/uretici/requirements.txt -r deneyler/requirements.txt
```

Şifreleri değiştirmek isterseniz `.env.example` dosyasını `.env` adıyla kopyalayıp düzenleyin. Dosya yoksa varsayılanlar kullanılır.

## Çalıştırma

### Tek tıkla (Windows, sunum için)

Proje klasöründe `baslat.bat` dosyasına çift tıklayın. Docker servislerini başlatır, Spark'ın hazır olmasını bekler, Grafana'yı açar ve SUMO'yu ekranlı olarak adaptif kontrolle çalıştırır. Sabit zamanlı kontrol için komut satırında `baslat.bat sabit`.

### Adım adım

1. Tüm servisleri tek komutla başlatın:

   ```bash
   docker compose up -d
   ```

   Kafka topic'leri ve ClickHouse tabloları ilk açılışta kendiliğinden oluşur. Spark ilk açılışta Kafka bağlayıcısını indirir; `docker compose logs -f spark` çıktısında "Spark pencere analizi başladı" yazısını bekleyin.

2. Grafana'yı açın: <http://localhost:3000> (kullanıcı `admin`, şifre `admin123`). "Trafik" klasöründeki "Adaptif Trafik Sinyal Kontrolü" panosunda üstteki listeden deneyi seçin.

3. Simülasyonu başlatın:

   ```bash
   python servisler/uretici/uretici.py --gui --kontrol adaptif
   ```

   | Seçenek | Anlamı |
   | --- | --- |
   | `--gui` | SUMO'yu ekranlı açar |
   | `--kontrol sabit` / `adaptif` | Sabit zamanlı ya da eşik tabanlı adaptif kontrol |
   | `--tohum N` | Rastgele tohum (aynı tohum aynı trafiği üretir) |
   | `--hiz N` | Gerçek zamanın kaç katı hızda (0 = beklemesiz) |

   Simülasyon zamanı Grafana'da saat ekseninde gösterilir: 00:15 = S2'nin, 00:30 = S3'ün başlangıcı.

4. Durdurmak için `docker compose down`. Tüm veriyi silip sıfırdan başlamak için `docker compose down -v`.

## Deneyler

Sabit ve adaptif kontrol, aynı rota dosyası ve aynı 3 tohumla otomatik çalıştırılır (2 × 3 = 6 deney, yaklaşık 45 dakika):

```bash
docker compose up -d
python deneyler/deney_calistir.py
```

| Seçenek | Anlamı |
| --- | --- |
| `--tohumlar 1` | Yalnızca verilen tohumlar (hızlı deneme) |
| `--yalnizca-rapor` | Deney yapmadan, kayıtlı sonuçlardan raporu yeniden üretir |

Her deneyden önce Spark yeniden başlatılır. Trafik ölçütleri SUMO'nun araç bazlı tripinfo çıktısından, sistem ölçütleri ClickHouse'tan hesaplanır ve `trafik.deney_sonuc` tablosuna yazılır. Sonuçlar `sonuclar/` klasörüne yazılır:

- `karsilastirma.md` ve `karsilastirma.csv`: senaryo bazında sabit / adaptif değerleri ve yüzde değişim (3 tohum ortalaması)
- `grafik_*.png`: her ölçüt için karşılaştırma grafiği

| Ölçüt | Kaynak |
| --- | --- |
| Bekleme süresi, seyahat süresi (ağa giriş gecikmesi dahil), duruş sayısı, ortalama hız, throughput, araç başına CO2 | SUMO tripinfo |
| Kuyruk uzunluğu | ClickHouse, `trafik.olcum` |
| Uçtan uca gecikme (ölçümün üretilmesinden planın ışığa uygulanmasına) | ClickHouse, `trafik.uygulama` |
| İşlenen kayıt/sn, veri sürekliliği (kayıp kayıt oranı, en uzun ölçüm aralığı) | ClickHouse, `trafik.olcum` |

## Eşik mantığı

1. Spark her kavşak için 90 sn'lik, 5 sn'de bir kayan pencerelerde ortalama kuyruğu hesaplar ve düzey verir: 6 araçtan az düşük, 6–9 orta, 9 ve üstü yüksek.
2. Spark her kavşak için yüksek ve düşük düzeyin kaç pencere art arda sürdüğünü sayar ve ana yön (yan yol boyunca) ile yan yön kuyruğunu karşılaştırıp bir plan önerir.
3. Karar servisi, yüksek düzey 20 pencere art arda sürerse `ana_yogun` ya da `yan_yogun` plana, düşük düzey 20 pencere sürerse `sabit` plana geçer.
4. Bir kavşakta iki plan değişikliği arasında en az 120 sn geçer. Orta düzeyde plan değişmez (histerezis).

| Plan | Ana yön yeşili | Yan yön yeşili | Döngü |
| --- | --- | --- | --- |
| `sabit` | 41 sn | 41 sn | 90 sn (4 sn sarılarla) |
| `ana_yogun` | 59 sn | 23 sn | 90 sn |
| `yan_yogun` | 23 sn | 59 sn | 90 sn |

## Ayarlar

Kod içinde sabit değer yoktur; tüm parametreler `ayarlar/` ve `sumo/veri/` altındaki JSON dosyalarındadır.

| Dosya | İçerik |
| --- | --- |
| `ayarlar/uretici.json` | Kafka adresi, topic adları, kavşak giriş yönleri, simülasyon süresi ve hızı |
| `ayarlar/spark.json` | Pencere uzunluğu ve kayması, geç veri payı, düzey eşikleri, ana yönler |
| `ayarlar/karar.json` | Art arda pencere eşiği, minimum kontrol aralığı, planlar |
| `ayarlar/deney.json` | Tohumlar, kontrol yöntemleri, deney hızları |
| `sumo/veri/talep.json` | Senaryo zaman dilimleri, akışlar (araç/saat), kapanan şerit |
| `sumo/veri/planlar.json` | Kavşak ışık kimlikleri, plan yeşil süreleri |

`talep.json` veya `planlar.json` değiştirildiğinde SUMO dosyalarını yeniden üretin:

```bash
python sumo/veri/veri_uret.py
```

## Başka bir yol ağıyla kullanma

1. Yeni bölgeyi SUMO'nun OSM Web Wizard aracıyla indirip `sumo/ag/osm.net.xml.gz` olarak kaydedin.
2. Işıksız gelen kavşakları `sumo/ag/kavsak_yama.nod.xml` içinde ışıklı yapın ve `sumo/ag/ag_hazirla.ps1` ile `izmit.net.xml` dosyasını üretin (çıktı adını değiştirirseniz `sumo/izmit.sumocfg` ve `talep.json` içindeki yolu da değiştirin).
3. `planlar.json` içine yeni ışık kimliklerini ve faz dizilerini, `talep.json` içine akışları, `uretici.json` ve `spark.json` içine giriş yönlerini yazın.
4. `python sumo/veri/veri_uret.py` ile rota, plan ve kapanma dosyalarını üretin.

Spark, karar servisi ve ClickHouse ağdan bağımsızdır. Grafana panolarındaki kavşak başına çizgiler K1, K2, K3 adlarına göre yazılmıştır.

## Klasör yapısı

```
ayarlar/            Tüm servislerin ayar dosyaları (JSON)
clickhouse/         Tablo, Kafka motoru ve materialized view tanımları
deneyler/           Deney otomasyonu ve karşılaştırma raporu
grafana/            Veri kaynağı ve pano (dashboard) tanımları
scripts/            Kurulum denetimi
servisler/uretici/  SUMO -> Kafka üreticisi, komutları ışığa uygular
servisler/spark/    Spark Structured Streaming pencere analizi
servisler/karar/    Eşik tabanlı karar servisi (Docker imajı)
sonuclar/           Deney sonuç tabloları ve grafikleri
sumo/ag/            OpenStreetMap ağı, kavşak düzeltmeleri, ağ üretim betiği
sumo/veri/          Talep ve plan tanımları, üretilen SUMO dosyaları
baslat.bat          Sunum için tek tıkla başlatma (Windows)
docker-compose.yml  Kafka, ClickHouse, Grafana, Spark, karar servisi
```

## Adresler

| Servis | Adres |
| --- | --- |
| Grafana | <http://localhost:3000> |
| ClickHouse SQL ekranı | <http://localhost:8123/play> (kullanıcı `trafik`, şifre `trafik123`) |
| Spark arayüzü | <http://localhost:4040> |
| Kafka (bilgisayardan) | `localhost:29092` |

Şifreler yalnızca yerel deneme içindir.

## Sorun giderme

| Belirti | Çözüm |
| --- | --- |
| `SUMO_HOME tanımlı değil` | SUMO'yu yeniden kurun ya da ortam değişkenini ekleyip terminali yeniden açın |
| `No module named 'kafka'` | `python -m pip install -r servisler/uretici/requirements.txt` |
| `NoBrokersAvailable` | `docker compose ps -a` ile Kafka'nın `healthy` olduğunu denetleyin |
| Grafana panoları boş | İlk pencere 90 sn simülasyon zamanından sonra oluşur; üstteki listeden doğru deneyi seçin |
| Art arda iki çalıştırmada Spark sonuç üretmiyor | `docker compose up -d --force-recreate spark` |
| Tablo değişikliğinden sonra ClickHouse hatası | `docker compose down -v` ile veriyi silip yeniden başlatın |

## Kaynaklar

- Harita verisi © [OpenStreetMap katkıcıları](https://www.openstreetmap.org/copyright), ODbL lisansı
- [Eclipse SUMO](https://eclipse.dev/sumo/) 1.29.0, TraCI, netconvert, OSM Web Wizard
- [Apache Kafka](https://kafka.apache.org/) 3.9.1, [Apache Spark](https://spark.apache.org/) 4.0.1
- [ClickHouse](https://clickhouse.com/) 25.8, [Grafana](https://grafana.com/) 12.1 ve grafana-clickhouse-datasource
- [kafka-python](https://github.com/dpkp/kafka-python), [matplotlib](https://matplotlib.org/)
