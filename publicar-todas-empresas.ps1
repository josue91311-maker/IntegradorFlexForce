# =============================================================================
# Compila UN SOLO binario compartido para todas las empresas (Mixtos, VegaAllnes, etc.)
# Cualquier mejora o nuevo modulo se refleja inmediatamente en todas las instancias.
# =============================================================================
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "Compilando binario Release compartido en .\publish ..." -ForegroundColor Cyan
dotnet publish .\IntegradorFlexForce.csproj -c Release -o .\publish

Copy-Item .\iniciar-mixtos.bat -Destination .\publish\iniciar-mixtos.bat -Force
Copy-Item .\iniciar-vegaallnes.bat -Destination .\publish\iniciar-vegaallnes.bat -Force

Write-Host ""
Write-Host "Compilacion exitosa." -ForegroundColor Green
Write-Host "  1) GVD Mixtos  -> ejecuta iniciar-mixtos.bat     (http://localhost:5050)" -ForegroundColor Yellow
Write-Host "  2) VegaAllnes  -> ejecuta iniciar-vegaallnes.bat (http://localhost:5051)" -ForegroundColor Cyan
