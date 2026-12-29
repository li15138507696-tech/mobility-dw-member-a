@echo off
setlocal
cd /d "%~dp0"
set "PYCMD=python"
if exist "%~dp0.member-a-runtime\python-path.txt" set /p PYCMD=<"%~dp0.member-a-runtime\python-path.txt"
if exist "%~dp0.member-a-runtime\spark\pyspark\__init__.py" set "SPARK_HOME=%~dp0.member-a-runtime\spark\pyspark"
set "PYTHONPATH=%~dp0;%~dp0.member-a-runtime\spark;%~dp0.member-a-runtime\arrow;%PYTHONPATH%"
set "PYSPARK_PYTHON=%PYCMD%"
set "SPARK_LOCAL_IP=127.0.0.1"
if not defined PYSPARK_SUBMIT_ARGS set "PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory 2g --conf spark.task.maxFailures=1 --conf spark.speculation=false pyspark-shell"
if "%~1"=="" (
 "%PYCMD%" run_windows.py --dt 2026-12-01 --rows-per-day 10000 --root sample\data
) else (
 "%PYCMD%" run_windows.py %*
)
exit /b %errorlevel%
