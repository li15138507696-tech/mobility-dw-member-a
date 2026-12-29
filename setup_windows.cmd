@echo off
setlocal
cd /d "%~dp0"
if not exist ".member-a-runtime" mkdir ".member-a-runtime"
if exist ".member-a-runtime\python-path.txt" (
 echo An interpreter is already configured. Run verify.cmd or run.cmd.
 exit /b 0
)
where py >nul 2>nul
if errorlevel 1 (
 python -m venv ".member-a-runtime\venv"
) else (
 py -3 -m venv ".member-a-runtime\venv"
)
if errorlevel 1 exit /b 1
set "PY=%CD%\.member-a-runtime\venv\Scripts\python.exe"
"%PY%" -m pip install -r requirements-windows.txt
if errorlevel 1 exit /b 1
> ".member-a-runtime\python-path.txt" echo %PY%
echo Ready. Run verify.cmd to verify delivered Parquet; run.cmd to regenerate the sample.
