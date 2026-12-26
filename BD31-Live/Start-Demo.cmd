@echo off
setlocal
cd /d "%~dp0"
if not defined BD31_ROOT set "BD31_ROOT=%~dp0.."
if exist "..\src\bd31\engines.py" set "BD31_ROOT=%~dp0.."
echo Loading taxi data. Leave this window open. Stop the run before pressing Ctrl+C.
"%BD31_ROOT%\.venv\Scripts\python.exe" -B app.py
if errorlevel 1 pause
