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

echo Neutral Compute Pipeline - Hardware-Selbsttest
echo.
"%PYTHON_EXE%" "%~dp0scripts\self_test.py"
set "RC=%ERRORLEVEL%"

echo.
if not "%RC%"=="0" (
    echo [FEHLER] Der Pipeline-Selbsttest ist fehlgeschlagen. Exit-Code: %RC%
    echo Pruefe zuerst PIPELINE_STATUS.bat sowie:
    echo   logs\launcher.log
    echo   logs\worker_gpu0.log
    echo   logs\worker_gpu1.log
) else (
    echo Selbsttest erfolgreich abgeschlossen.
)
echo.
pause
exit /b %RC%
