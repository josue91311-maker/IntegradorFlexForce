@echo off
title Integrador Flex-Force [GVD MIXTOS - Puerto 5050]
cd /d "%~dp0"
set ASPNETCORE_ENVIRONMENT=Production
echo =====================================================================
echo   INTEGRADOR FLEX-FORCE  ^|  EMPRESA: GVD MIXTOS
echo   Origen : 192.168.2.16 (digalimenta41)
echo   Destino: 192.168.2.93 (BDForceGVD)
echo   Portal : http://localhost:5050
echo =====================================================================

if exist "%~dp0publish\IntegradorFlexForce.exe" (
    cd /d "%~dp0publish"
    IntegradorFlexForce.exe --environment Production --urls "http://*:5050"
) else if exist "%~dp0IntegradorFlexForce.exe" (
    IntegradorFlexForce.exe --environment Production --urls "http://*:5050"
) else (
    dotnet run --project "%~dp0IntegradorFlexForce.csproj" -- --environment Production --urls="http://*:5050"
)
pause
