# Kurulum kontrolü. Hiçbir şey kurmaz ve değiştirmez, yalnızca bakar.
# Çalıştırma: powershell -ExecutionPolicy Bypass -File scripts\kurulum-kontrol.ps1

$env:WSL_UTF8 = "1"
$script:satirlar = @()
$script:eksik = 0

function Yaz([string]$durum, [string]$ad, [string]$bilgi) {
    $renk = "Green"
    if ($durum -eq "EKSIK") { $renk = "Red"; $script:eksik++ }
    if ($durum -eq "DIKKAT") { $renk = "Yellow" }
    $satir = "[{0}] {1}: {2}" -f $durum, $ad, $bilgi
    Write-Host $satir -ForegroundColor $renk
    $script:satirlar += $satir
}

function Dene([string]$ad, [string]$komut, [string[]]$argumanlar, [string]$beklenen, [string]$cozum) {
    if (-not (Get-Command $komut -ErrorAction SilentlyContinue)) {
        Yaz "EKSIK" $ad $cozum
        return
    }
    $cikti = (& $komut @argumanlar 2>&1 | Out-String).Trim()
    if ($cikti -match $beklenen) {
        Yaz "TAMAM" $ad (($cikti -split "`r?`n")[0])
    } else {
        Yaz "EKSIK" $ad $cozum
    }
}

Write-Host ""
Write-Host "=== Kurulum kontrolü ===" -ForegroundColor Cyan

$pc = Get-CimInstance Win32_ComputerSystem
$os = Get-CimInstance Win32_OperatingSystem
$ram = [math]::Round($pc.TotalPhysicalMemory / 1GB)
$bos = [math]::Round((Get-PSDrive C).Free / 1GB)

Yaz "TAMAM" "Windows" ("{0} (yapı {1})" -f $os.Caption, $os.BuildNumber)
if ($ram -ge 12) { Yaz "TAMAM" "RAM" "$ram GB" } else { Yaz "DIKKAT" "RAM" "$ram GB, tüm sistem zorlanabilir" }
if ($bos -ge 30) { Yaz "TAMAM" "Boş disk" "$bos GB" } else { Yaz "DIKKAT" "Boş disk" "$bos GB, en az 30 GB açın" }

Dene "Git" "git" @("--version") "git version" "Adım 2'yi yapın, sonra PowerShell'i kapatıp açın"
if (Get-Command git -ErrorAction SilentlyContinue) {
    $posta = (& git config --global user.email | Out-String).Trim()
    if ($posta) { Yaz "TAMAM" "Git e-posta" "tanımlı" } else { Yaz "EKSIK" "Git e-posta" "Adım 2'deki git config satırlarını çalıştırın" }
}
Dene "Python" "python" @("--version") "Python 3" "Adım 2'yi yapın, sonra PowerShell'i kapatıp açın"
Dene "WSL" "wsl" @("--version") "\d+\.\d+\.\d+" "Adım 3'teki wsl komutlarını çalıştırın"
Dene "Docker" "docker" @("--version") "Docker version" "Adım 4'ü yapın"
Dene "Docker Compose" "docker" @("compose", "version") "version" "Docker Desktop'ı güncelleyin"
Dene "Docker motoru" "docker" @("info", "--format", "{{.ServerVersion}}") "^\d+\.\d+" "Docker Desktop'ı açıp 'Engine running' yazısını bekleyin"
Dene "SUMO" "sumo" @("--version") "SUMO" "Adım 5'i yapın, sonra PowerShell'i kapatıp açın"

if ($env:SUMO_HOME -and (Test-Path (Join-Path $env:SUMO_HOME "tools"))) {
    Yaz "TAMAM" "SUMO_HOME" $env:SUMO_HOME
} else {
    Yaz "EKSIK" "SUMO_HOME" "Tanımlı değil. Adım 5'e bakın"
}

Write-Host ""
if ($script:eksik -eq 0) {
    Write-Host "Her şey hazır." -ForegroundColor Green
} else {
    Write-Host ("{0} eksik var. Kırmızı satırlara bakın." -f $script:eksik) -ForegroundColor Red
}
$script:satirlar | Out-File -FilePath "kurulum-raporu.txt" -Encoding UTF8
Write-Host "Rapor: kurulum-raporu.txt"
