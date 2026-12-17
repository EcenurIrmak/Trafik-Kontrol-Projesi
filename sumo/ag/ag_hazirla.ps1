# osm.net.xml.gz + kavsak_yama.nod.xml  ->  izmit.net.xml
# Çalıştırma (proje klasöründe, PowerShell):
#   powershell -ExecutionPolicy Bypass -File sumo\ag\ag_hazirla.ps1

if (-not $env:SUMO_HOME) {
    Write-Host "SUMO_HOME tanımlı değil. SUMO kurulumunu kontrol edin." -ForegroundColor Red
    exit 1
}
$netconvert = Join-Path $env:SUMO_HOME "bin\netconvert.exe"
Set-Location $PSScriptRoot

$secenekler = @(
    "--sumo-net-file", "osm.net.xml.gz",
    "--node-files", "kavsak_yama.nod.xml",
    # D100 ve sahil yolu çalışma alanımızın dışında
    "--remove-edges.by-type", "highway.trunk,highway.trunk_link,highway.secondary,highway.secondary_link",
    "--keep-edges.components", "1",
    "--tls.default-type", "static",
    "--tls.rebuild", "true",
    "--output.street-names", "true",
    "--output-file", "izmit.net.xml"
)
& $netconvert @secenekler

if ($LASTEXITCODE -eq 0 -and (Test-Path "izmit.net.xml")) {
    Write-Host "Tamam: sumo\ag\izmit.net.xml oluştu." -ForegroundColor Green
} else {
    Write-Host "Olmadı. Yukarıdaki yazıları kopyalayıp gönderin." -ForegroundColor Red
}
