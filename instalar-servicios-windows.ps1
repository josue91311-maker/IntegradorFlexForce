# =============================================================================
# Registra e inicia los Servicios de Windows para GVD Mixtos (:5050) y VegaAllnes (:5051)
# IMPORTANTE: Ejecutar PowerShell como Administrador.
# =============================================================================
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$exePath = Join-Path $PSScriptRoot "publish\IntegradorFlexForce.exe"
if (-not (Test-Path $exePath)) {
    Write-Host "No existe .\publish\IntegradorFlexForce.exe. Compilando primero..." -ForegroundColor Yellow
    dotnet publish .\IntegradorFlexForce.csproj -c Release -o .\publish
}

$servicios = @(
    @{
        Name        = "IntegradorForce_Mixtos"
        DisplayName = "Integrador Flex-Force - GVD Mixtos (:5050)"
        Description = "Sincronizador ERP digalimenta41 -> BDForceGVD y TraddeUpdate MongoDB (Puerto 5050)"
        BinaryPath  = "`"$exePath`" --environment Production --urls `"http://*:5050`""
    },
    @{
        Name        = "IntegradorForce_VegaAllnes"
        DisplayName = "Integrador Flex-Force - VegaAllnes (:5051)"
        Description = "Sincronizador ERP VegaAllnes -> BDForceVEGALLNESS y TraddeUpdate MongoDB (Puerto 5051)"
        BinaryPath  = "`"$exePath`" --environment VegaAllnes --urls `"http://*:5051`""
    }
)

foreach ($s in $servicios) {
    $existente = Get-Service -Name $s.Name -ErrorAction SilentlyContinue
    if ($existente) {
        Write-Host "Deteniendo y actualizando servicio existente: $($s.Name) ..." -ForegroundColor Yellow
        if ($existente.Status -ne 'Stopped') {
            Stop-Service -Name $s.Name -Force
            Start-Sleep -Seconds 2
        }
        sc.exe delete $s.Name | Out-Null
        Start-Sleep -Seconds 1
    }

    Write-Host "Creando servicio: $($s.DisplayName) ..." -ForegroundColor Cyan
    New-Service -Name $s.Name `
                -BinaryPathName $s.BinaryPath `
                -DisplayName $s.DisplayName `
                -Description $s.Description `
                -StartupType Automatic | Out-Null

    Start-Service -Name $s.Name
    Write-Host "  [OK] $($s.Name) iniciado correctamente." -ForegroundColor Green
}

Write-Host ""
Get-Service IntegradorForce_* | Format-Table Name, Status, StartType, DisplayName -AutoSize
