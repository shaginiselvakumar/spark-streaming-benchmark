# One-time setup on Windows 11 (PowerShell). Needs Python 3.10-3.12 and Docker Desktop (WSL2 backend).
$ErrorActionPreference = "Stop"
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Write-Host "Setup done. Activate with:  .\.venv\Scripts\Activate.ps1"
