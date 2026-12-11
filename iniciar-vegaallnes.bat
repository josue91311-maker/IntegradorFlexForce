@echo off
title Integrador Flex-Force [VEGAALLNES - Puerto 5051]
cd /d "%~dp0"
set ASPNETCORE_ENVIRONMENT=VegaAllnes
echo =====================================================================
echo   INTEGRADOR FLEX-FORCE  ^|  EMPRESA: VEGAALLNES
echo   Origen : 192.168.2.16 (VegaAllnes)
echo   Destino: 192.168.2.93 (BDForceVEGALLNESS)
echo   Portal : http://localhost:5051
echo =====================================================================

if exist "%~dp0publish\IntegradorFlexForce.exe" (
    cd /d "%~dp0publish"
    IntegradorFlexForce.exe --environment VegaAllnes --urls "http://*:5051"
) else if exist "%~dp0IntegradorFlexForce.exe" (
    IntegradorFlexForce.exe --environment VegaAllnes --urls "http://*:5051"
) else (
    dotnet run --no-build --project "%~dp0IntegradorFlexForce.csproj" -- --environment VegaAllnes --urls="http://*:5051"
)
pause
