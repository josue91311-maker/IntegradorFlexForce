# =============================================================================
# Compila UN SOLO binario compartido para todas las empresas (Mixtos, VegaAllnes, etc.)
# Si los Servicios de Windows estan activos, los detiene antes de publicar (para no
# bloquear el .exe) y los vuelve a iniciar automaticamente al terminar.
# =============================================================================
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$nombresServicios = @("IntegradorForce_Mixtos", "IntegradorForce_VegaAllnes")
$serviciosEstabanCorriendo = @()

foreach ($srvName in $nombresServicios) {
    $srv = Get-Service -Name $srvName -ErrorAction SilentlyContinue
    if ($srv -and $srv.Status -eq 'Running') {
        Write-Host "Deteniendo temporalmente servicio $srvName para actualizar binario..." -ForegroundColor Yellow
        Stop-Service -Name $srvName -Force
        $serviciosEstabanCorriendo += $srvName
    }
}

if ($serviciosEstabanCorriendo.Count -gt 0) {
    Start-Sleep -Seconds 2
}

Write-Host "Compilando binario Release compartido en .\publish ..." -ForegroundColor Cyan
dotnet publish .\IntegradorFlexForce.csproj -c Release -o .\publish

Copy-Item .\iniciar-mixtos.bat -Destination .\publish\iniciar-mixtos.bat -Force
Copy-Item .\iniciar-vegaallnes.bat -Destination .\publish\iniciar-vegaallnes.bat -Force

foreach ($srvName in $serviciosEstabanCorriendo) {
    Write-Host "Reiniciando servicio $srvName ..." -ForegroundColor Cyan
    Start-Service -Name $srvName
}

Write-Host ""
Write-Host "Compilacion exitosa." -ForegroundColor Green
Write-Host "  1) GVD Mixtos  -> http://localhost:5050  (iniciar-mixtos.bat o servicio IntegradorForce_Mixtos)" -ForegroundColor Yellow
Write-Host "  2) VegaAllnes  -> http://localhost:5051  (iniciar-vegaallnes.bat o servicio IntegradorForce_VegaAllnes)" -ForegroundColor Cyan
