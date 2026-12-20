@echo off
rem Sunum için tek tıkla başlatma: Docker servisleri + SUMO (ekranlı) + adaptif kontrol.
rem Kullanım: proje klasöründe baslat.bat dosyasına çift tıklayın.
rem Sabit zamanlı kontrolü göstermek için: baslat.bat sabit
chcp 65001 >nul
cd /d "%~dp0"

set KONTROL=%1
if "%KONTROL%"=="" set KONTROL=adaptif

docker info >nul 2>&1
if errorlevel 1 (
    echo Docker Desktop açık değil. Açın, "Engine running" yazısını bekleyin ve tekrar deneyin.
    pause
    exit /b 1
)
if "%SUMO_HOME%"=="" (
    echo SUMO_HOME tanımlı değil. SUMO kurulumunu kontrol edin.
    pause
    exit /b 1
)
python -c "import kafka" >nul 2>&1
if errorlevel 1 (
    echo kafka-python kuruluyor...
    python -m pip install -r servisler\uretici\requirements.txt
)

echo [1/3] Docker servisleri başlatılıyor...
docker compose up -d --build
if errorlevel 1 (
    echo Docker servisleri başlatılamadı. Yukarıdaki hatayı okuyun.
    pause
    exit /b 1
)

rem Önceki bir çalıştırmanın pencere durumu karışmasın diye Spark temiz başlatılır
docker compose up -d --force-recreate spark >nul 2>&1

echo [2/3] Spark'ın hazır olması bekleniyor (ilk açılışta birkaç dakika sürebilir)...
:bekle
docker compose logs spark 2>nul | findstr /C:"pencere analizi ba" >nul
if errorlevel 1 (
    timeout /t 5 /nobreak >nul
    goto bekle
)

echo [3/3] Grafana açılıyor ve simülasyon başlıyor (kontrol: %KONTROL%)...
start "" "http://localhost:3000/d/trafik-kontrol"
python servisler\uretici\uretici.py --gui --kontrol %KONTROL%

echo.
echo Simülasyon bitti. Servisleri kapatmak için: docker compose down
pause
