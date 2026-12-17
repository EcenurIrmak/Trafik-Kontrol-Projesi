# İster kontrol listesi

Proje dokümanındaki bütün isterler. Bitirdikçe `[ ]` yerine `[x]` yazın.

## Harita ve senaryolar (bölüm 3)
- [ ] Gerçek konumdan, birbirini etkileyen en az 3 bağlantılı sinyalize kavşak
- [ ] Yol ağı (tercihen OpenStreetMap'ten) SUMO ağına dönüştürüldü
- [ ] 1 normal trafik senaryosu
- [ ] 2 yoğunluk/bozulma senaryosu
- [ ] Trafik talebi kontrollü ve tekrarlanabilir

## Mimari (bölüm 4)
- [ ] SUMO verisi TraCI ile okunuyor, Python üreticisi Kafka'ya yazıyor
- [ ] Spark Structured Streaming pencere tabanlı işliyor
- [ ] Karar servisi Spark'tan ayrı
- [ ] Karar SUMO'daki aktif sinyal planını değiştiriyor
- [ ] Temel servisler Docker Compose ile birlikte başlıyor
- [ ] Parametreler kodun içine gömülü değil
- [ ] Topic ve servis adları açık
- [ ] Farklı bir yol ağıyla da kullanılabiliyor

## Yöntem (bölüm 2 ve 5)
- [ ] Makine öğrenmesi / pekiştirmeli öğrenme YOK
- [ ] Kuyruk uzunluğu, ortalama bekleme, ortalama hız, doluluk hesaplanıyor
- [ ] Her kavşak için düşük / orta / yüksek düzey
- [ ] Yüksek yoğunluk ardışık pencerelerde sürerse önceden tanımlı plan seçiliyor
- [ ] (İsteğe bağlı) Hysteresis ve minimum kontrol aralığı

## Deney (bölüm 7)
- [ ] Sabit zamanlı ve adaptif kontrol aynı ağ, rota, süre ve başlangıçla çalıştı
- [ ] Her senaryo farklı tohumlarla en az 3 kez
- [ ] Sonuçlar ortalama değerlerle raporlandı

## Dashboard (bölüm 7)
- [ ] En az 3 kavşağın anlık durumu
- [ ] Seçili sinyal planı
- [ ] Kuyruk ve bekleme göstergeleri
- [ ] Kontrol değişikliklerinin zaman çizelgesi
- [ ] SUMO'dan kararın uygulanmasına kadar geçen gecikme kaydediliyor

## Metrikler (bölüm 8)
- [ ] Trafik: bekleme, kuyruk, seyahat süresi, throughput, ortalama hız, duruş sayısı
- [ ] Sistem: uçtan uca gecikme, kayıt/saniye, akışın sürekliliği
- [ ] Karşılaştırma: sabit ile adaptif arasındaki yüzde değişim

## Rapor ve teslim (bölüm 9-11)
- [ ] Problem tanımı, gerçek konum, veri/senaryo hazırlama
- [ ] Yazılım mimarisi, threshold mantığı, deneysel tasarım
- [ ] Sonuçlar ve kısa tartışma
- [ ] Mimari ve veri akışı ekip tarafından çizildi
- [ ] Harita, veri kaynağı ve üçüncü taraf kütüphaneler belirtildi
- [ ] Karşılaştırma tablosu ve grafikleri (yalnız ekran görüntüsü değil)
- [ ] README'de çalıştırma adımları var
- [ ] README'de isim ve öğrenci numarası YOK
- [ ] Başka bir bilgisayarda sıfırdan çalıştırıldı
- [ ] Commit'ler düzenli ve iki kişi arasında dengeli
- [ ] Teslim: 25 Aralık 2026, 17.00

## Hocanın derste anlattıkları (ses kaydı ve iki özet görsel)

### Veri seti ve senaryolar
- [ ] TEK sentetik veri seti, içinde 3 senaryo: S1 normal, S2 yüksek yoğunluk, S3 bozulma
- [ ] S3: şerit kapanması veya yan yoldan yüksek katılım
- [ ] Kavşaklar düz bir hat olmak zorunda değil (T veya L olabilir), ama en az 3 bağlantılı kavşak
- [ ] Her kavşakta yön bazında geçen araç sayısı tutuluyor

### Karar mantığı
- [ ] Bir veya birkaç gösterge seçilip eşik belirlendi
- [ ] Anlık aşım plan değiştirmiyor, ardışık pencerelerde sürmesi gerekiyor (hocanın örneği: 20 pencere)
- [ ] Ardışık pencere kontrolü Spark tarafında
- [ ] Planı seçip uygulayan karar servisi ayrı (doküman, bölüm 4)
- [ ] Sabit zamanlı başlıyor, eşik aşımı sürerse eşik tabanlı kontrole geçiyor

### Sunum
- [ ] Veri seti yükleniyor ve akış canlı başlatılıyor
- [ ] Grafana'da hangi senaryonun aktif olduğu görünüyor
- [ ] Grafana'da aktif kontrol yöntemi ve plan değişikliği görünüyor
- [ ] Sabit / adaptif performans karşılaştırması da Grafana'da

### Ek
- [ ] CO2 emisyonu (yalnızca özet görselde geçiyor)
- [ ] EK PUAN: MADQN, QMIX veya MAPPO'dan biri sonuçlara eklendi (zorunlu değil)
