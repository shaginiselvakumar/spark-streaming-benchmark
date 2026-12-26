@echo off
setlocal
cd /d "%~dp0"
if not defined BD31_ROOT set "BD31_ROOT=%~dp0.."
if exist "..\src\bd31\engines.py" set "BD31_ROOT=%~dp0.."
echo Live Spark demo: automatic crash at 40,000 trips, then restart after 5 seconds. Leave this window open.
"%BD31_ROOT%\.venv\Scripts\python.exe" -B spark_demo.py
if errorlevel 1 pause
