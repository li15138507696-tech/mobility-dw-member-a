@echo off
setlocal
cd /d "%~dp0"
set "PYCMD=python"
if exist "%~dp0.member-a-runtime\python-path.txt" set /p PYCMD=<"%~dp0.member-a-runtime\python-path.txt"
set "PYTHONPATH=%~dp0.member-a-runtime\verify;%PYTHONPATH%"
"%PYCMD%" tests\verify.py --output evidence\windows-verification.json
if errorlevel 1 exit /b 1
"%PYCMD%" tests\compare.py
exit /b %errorlevel%

