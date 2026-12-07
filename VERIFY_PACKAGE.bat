@echo off
setlocal
cd /d "%~dp0"
"C:\Program Files\Python310\python.exe" "%~dp0verify_release.py"
endlocal
