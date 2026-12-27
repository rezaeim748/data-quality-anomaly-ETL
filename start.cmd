@echo off
cd /d "%~dp0"
echo Starting DataPulse-ETL Dashboard on http://127.0.0.1:8002 ...
.venv\Scripts\uvicorn.exe datapulse.api:app --host 127.0.0.1 --port 8002
