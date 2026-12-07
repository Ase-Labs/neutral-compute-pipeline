@echo off
setlocal
cd /d "%~dp0"
"C:\Program Files\Python310\python.exe" "%~dp0scripts\stop_pipeline.py"
endlocal
