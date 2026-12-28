@echo off
REM Starts the Trade Replicator Hub on Windows.
REM Double-click, or run from a command prompt. Ctrl+C stops it.
setlocal
cd /d "%~dp0.."

set "VENV=%LOCALAPPDATA%\trade-replicator\venv"

if not exist "%VENV%\Scripts\python.exe" (
  echo Creating the Python environment in %VENV% ...
  py -3 -m venv "%VENV%" 2>nul || python -m venv "%VENV%"
  if errorlevel 1 (
    echo Could not create the environment. Install Python 3.10+ from python.org and try again.
    pause
    exit /b 1
  )
)

"%VENV%\Scripts\python.exe" -c "import flask, yaml, requests, dotenv" 2>nul
if errorlevel 1 (
  echo Installing dependencies ...
  "%VENV%\Scripts\python.exe" -m pip install -q --disable-pip-version-check -r requirements.txt
  if errorlevel 1 (
    echo Dependency install failed.
    pause
    exit /b 1
  )
)

if not exist ".env" (
  copy ".env.example" ".env" >nul
  echo Created .env from .env.example — review it before trading.
)

for /f "tokens=2 delims==" %%p in ('findstr /b "HUB_PORT=" .env 2^>nul') do set "PORT=%%p"
if "%PORT%"=="" set "PORT=5001"

start "" "http://127.0.0.1:%PORT%"
echo Hub starting on http://127.0.0.1:%PORT% - press Ctrl+C to stop.
"%VENV%\Scripts\python.exe" -u -m hub.main
