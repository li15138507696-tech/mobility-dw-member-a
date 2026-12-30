@echo off
cd /d "%~dp0"
".member-a-runtime\venv\Scripts\python.exe" dws_ads\render_dashboard.py
pause
