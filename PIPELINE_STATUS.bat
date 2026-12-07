@echo off
setlocal
cd /d "%~dp0"
set "PYTHON_EXE=C:\Program Files\Python310\python.exe"

if not exist "%PYTHON_EXE%" (
    echo [FEHLER] Python wurde nicht gefunden:
    echo %PYTHON_EXE%
    echo.
    pause
    exit /b 1
)

"%PYTHON_EXE%" "%~dp0scripts\status_pipeline.py"
set "RC=%ERRORLEVEL%"

echo.
if not "%RC%"=="0" (
    echo [FEHLER] Die Statusabfrage ist fehlgeschlagen. Exit-Code: %RC%
    echo Starte den Dienst zuerst mit START_PIPELINE.bat und pruefe logs\launcher.log.
) else (
    echo Statusabfrage erfolgreich.
)
echo.
pause
exit /b %RC%
