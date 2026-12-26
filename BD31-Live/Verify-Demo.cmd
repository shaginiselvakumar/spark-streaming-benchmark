@echo off
setlocal
cd /d "%~dp0"
if not defined BD31_ROOT set "BD31_ROOT=%~dp0.."
if exist "..\src\bd31\engines.py" set "BD31_ROOT=%~dp0.."
echo Starting Docker and checking four engines. Leave this window open until all eight tests finish.
"%BD31_ROOT%\.venv\Scripts\python.exe" -B -u verify.py
pause
