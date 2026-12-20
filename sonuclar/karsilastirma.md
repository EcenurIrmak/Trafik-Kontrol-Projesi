# Sabit zamanlı / adaptif kontrol karşılaştırması

Değerler 3 tohumun ortalamasıdır. Değişim % = (adaptif - sabit) / sabit x 100. Negatif değer, bekleme, giriş gecikmesi, seyahat süresi, kuyruk, duruş ve CO2 için iyileşme; hız ve throughput için kötüleşme demektir. Bekleme ve seyahat süresine aracın ağa girmek için beklediği süre de dahildir.

## Trafik metrikleri

| Senaryo | Metrik | Sabit | Adaptif | Değişim % |
|---|---|---|---|---|
| S1 normal | Ort. bekleme (sn/araç) | 28.53 | 28.51 | -0.1 |
| S1 normal | Ort. ağa giriş gecikmesi (sn/araç) | 0.03 | 0.03 | 0.0 |
| S1 normal | Ort. seyahat süresi (sn) | 173.48 | 173.45 | -0.0 |
| S1 normal | Ort. kuyruk (araç) | 4.6 | 4.6 | 0.0 |
| S1 normal | Ort. duruş sayısı (araç başı) | 1.44 | 1.44 | -0.1 |
| S1 normal | Ort. hız (km/sa) | 30.68 | 30.68 | 0.0 |
| S1 normal | Throughput (araç/saat) | 1709.33 | 1709.33 | 0.0 |
| S1 normal | CO2 (g/araç) | 320.61 | 320.59 | -0.0 |
| S2 yoğun | Ort. bekleme (sn/araç) | 125.87 | 70.49 | -44.0 |
| S2 yoğun | Ort. ağa giriş gecikmesi (sn/araç) | 55.85 | 27.61 | -50.6 |
| S2 yoğun | Ort. seyahat süresi (sn) | 308.23 | 243.83 | -20.9 |
| S2 yoğun | Ort. kuyruk (araç) | 11.1 | 8.85 | -20.3 |
| S2 yoğun | Ort. duruş sayısı (araç başı) | 3.5 | 2.54 | -27.5 |
| S2 yoğun | Ort. hız (km/sa) | 25.32 | 26.49 | 4.6 |
| S2 yoğun | Throughput (araç/saat) | 2550.67 | 2704.0 | 6.0 |
| S2 yoğun | CO2 (g/araç) | 442.67 | 388.23 | -12.3 |
| S3 bozulma | Ort. bekleme (sn/araç) | 134.66 | 47.81 | -64.5 |
| S3 bozulma | Ort. ağa giriş gecikmesi (sn/araç) | 73.45 | 10.25 | -86.0 |
| S3 bozulma | Ort. seyahat süresi (sn) | 304.87 | 203.36 | -33.3 |
| S3 bozulma | Ort. kuyruk (araç) | 13.55 | 8.22 | -39.3 |
| S3 bozulma | Ort. duruş sayısı (araç başı) | 3.16 | 2.08 | -33.9 |
| S3 bozulma | Ort. hız (km/sa) | 26.03 | 28.54 | 9.7 |
| S3 bozulma | Throughput (araç/saat) | 2261.33 | 2485.33 | 9.9 |
| S3 bozulma | CO2 (g/araç) | 417.8 | 353.86 | -15.3 |
| Tümü | Ort. bekleme (sn/araç) | 100.4 | 51.71 | -48.5 |
| Tümü | Ort. ağa giriş gecikmesi (sn/araç) | 44.86 | 14.49 | -67.7 |
| Tümü | Ort. seyahat süresi (sn) | 268.37 | 211.57 | -21.2 |
| Tümü | Ort. kuyruk (araç) | 9.76 | 7.23 | -26.0 |
| Tümü | Ort. duruş sayısı (araç başı) | 2.8 | 2.09 | -25.6 |
| Tümü | Ort. hız (km/sa) | 27.05 | 28.29 | 4.6 |
| Tümü | Throughput (araç/saat) | 2173.8 | 2299.57 | 5.8 |
| Tümü | CO2 (g/araç) | 400.32 | 358.63 | -10.4 |

## Sistem metrikleri (tüm simülasyon)

Sabit deneyde karar döngüsü olmadığı için uçtan uca gecikme ölçülmez ve simülasyon beklemesiz çalışır; adaptif deney 5 kat hızda çalışır. Bu yüzden kayıt/sn değerleri yöntemi değil çalışma hızını yansıtır.

| Metrik | Sabit | Adaptif |
|---|---|---|
| Uçtan uca gecikme (ms) | ölçülmez | 3462.13 |
| İşlenen kayıt/sn | 135.83 | 15.03 |
| Plan değişikliği (deney başına) | 0.0 | 12.0 |
| Yolculuğunu tamamlayamayan araç | 0.0 | 0.0 |
| Veri sürekliliği: kayıp kayıt (%) | 0.0 | 0.0 |
| Veri sürekliliği: en uzun ölçüm aralığı (ms) | 67.67 | 263.33 |
