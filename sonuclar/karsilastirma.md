# Sabit zamanlı / adaptif kontrol karşılaştırması

Değerler 3 tohumun ortalamasıdır. Değişim % = (adaptif - sabit) / sabit x 100. Negatif değer, bekleme, kuyruk, duruş ve CO2 için iyileşme; hız ve throughput için kötüleşme demektir.

## Trafik metrikleri

| Senaryo | Metrik | Sabit | Adaptif | Değişim % |
|---|---|---|---|---|
| S1 normal | Ort. bekleme (sn/araç) | 28.5 | 28.48 | -0.1 |
| S1 normal | Ort. seyahat süresi (sn) | 173.46 | 173.43 | -0.0 |
| S1 normal | Ort. kuyruk (araç) | 4.6 | 4.6 | 0.0 |
| S1 normal | Ort. duruş sayısı (araç başı) | 1.44 | 1.44 | -0.1 |
| S1 normal | Ort. hız (km/sa) | 30.68 | 30.68 | 0.0 |
| S1 normal | Throughput (araç/saat) | 1709.33 | 1709.33 | 0.0 |
| S1 normal | CO2 (g/araç) | 320.61 | 320.58 | -0.0 |
| S2 yoğun | Ort. bekleme (sn/araç) | 60.47 | 40.44 | -33.1 |
| S2 yoğun | Ort. seyahat süresi (sn) | 232.37 | 210.29 | -9.5 |
| S2 yoğun | Ort. kuyruk (araç) | 11.1 | 8.7 | -21.6 |
| S2 yoğun | Ort. duruş sayısı (araç başı) | 2.99 | 2.43 | -18.7 |
| S2 yoğun | Ort. hız (km/sa) | 26.68 | 27.05 | 1.4 |
| S2 yoğun | Throughput (araç/saat) | 2550.67 | 2712.0 | 6.3 |
| S2 yoğun | CO2 (g/araç) | 414.5 | 379.85 | -8.4 |
| S3 bozulma | Ort. bekleme (sn/araç) | 57.24 | 40.35 | -29.5 |
| S3 bozulma | Ort. seyahat süresi (sn) | 211.4 | 199.34 | -5.7 |
| S3 bozulma | Ort. kuyruk (araç) | 13.55 | 8.06 | -40.5 |
| S3 bozulma | Ort. duruş sayısı (araç başı) | 2.72 | 2.24 | -17.5 |
| S3 bozulma | Ort. hız (km/sa) | 27.6 | 27.8 | 0.7 |
| S3 bozulma | Throughput (araç/saat) | 2261.33 | 2498.67 | 10.5 |
| S3 bozulma | CO2 (g/araç) | 383.98 | 364.14 | -5.2 |
| Tümü | Ort. bekleme (sn/araç) | 49.36 | 36.83 | -25.4 |
| Tümü | Ort. seyahat süresi (sn) | 208.1 | 196.13 | -5.8 |
| Tümü | Ort. kuyruk (araç) | 9.76 | 7.13 | -27.0 |
| Tümü | Ort. duruş sayısı (araç başı) | 2.42 | 2.08 | -14.1 |
| Tümü | Ort. hız (km/sa) | 28.19 | 28.34 | 0.6 |
| Tümü | Throughput (araç/saat) | 2173.8 | 2306.67 | 6.1 |
| Tümü | CO2 (g/araç) | 376.56 | 357.63 | -5.0 |

## Sistem metrikleri (tüm simülasyon)

Sabit deneyde karar döngüsü olmadığı için uçtan uca gecikme ölçülmez ve simülasyon beklemesiz çalışır; adaptif deney 5 kat hızda çalışır. Bu yüzden kayıt/sn değerleri yöntemi değil çalışma hızını yansıtır.

| Metrik | Sabit | Adaptif |
|---|---|---|
| Uçtan uca gecikme (ms) | 0.0 | 3403.9 |
| İşlenen kayıt/sn | 112.2 | 15.0 |
| Plan değişikliği (deney başına) | 0.0 | 9.7 |
