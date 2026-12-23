@echo off
setlocal EnableExtensions
title Agent C1 - TradingView Webhook Collector
cd /d "%~dp0"
cls

echo ==================================================
echo       Agent C1 - TradingView Webhook Collector
echo ==================================================
echo.

rem --------------------------------------------------
rem Validate project files
rem --------------------------------------------------
if not exist "main.py" (
    echo ERROR: main.py was not found.
    echo Run this file from the Agent C1 project folder.
    pause
    exit /b 1
)

if not exist "requirements.txt" (
    echo ERROR: requirements.txt was not found.
    pause
    exit /b 1
)

rem Create a local environment file on first run.
if not exist ".env" (
    if exist ".env.example" (
        copy ".env.example" ".env" >nul
        echo Created .env from .env.example.
        echo Review MONGO_URL and other settings in .env before using the app.
        echo.
    ) else (
        echo WARNING: .env and .env.example were not found.
    )
)

rem --------------------------------------------------
rem Select Python interpreter
rem --------------------------------------------------
set "PYTHON_CMD="
where py >nul 2>nul
if not errorlevel 1 (
    py -3 --version >nul 2>nul
    if not errorlevel 1 set "PYTHON_CMD=py -3"
)

if not defined PYTHON_CMD (
    where python >nul 2>nul
    if not errorlevel 1 set "PYTHON_CMD=python"
)

if not defined PYTHON_CMD (
    echo ERROR: Python 3 was not found in PATH.
    echo Install Python 3 and enable the "Add Python to PATH" option.
    pause
    exit /b 1
)

rem --------------------------------------------------
rem Find or create the project virtual environment
rem --------------------------------------------------
set "VENV_PATH="

if exist ".venv\Scripts\python.exe" (
    set "VENV_PATH=%CD%\.venv"
    echo Using project virtual environment: .venv
) else if exist "myenv\Scripts\python.exe" (
    set "VENV_PATH=%CD%\myenv"
    echo Using project virtual environment: myenv
) else if exist "..\myenv\Scripts\python.exe" (
    set "VENV_PATH=%CD%\..\myenv"
    echo Using parent virtual environment: ..\myenv
) else (
    echo Creating project virtual environment: .venv
    %PYTHON_CMD% -m venv ".venv"
    if errorlevel 1 (
        echo ERROR: Could not create the virtual environment.
        pause
        exit /b 1
    )
    set "VENV_PATH=%CD%\.venv"
)

if not exist "%VENV_PATH%\Scripts\python.exe" (
    echo ERROR: Virtual environment Python was not found:
    echo %VENV_PATH%\Scripts\python.exe
    pause
    exit /b 1
)

set "VENV_PYTHON=%VENV_PATH%\Scripts\python.exe"

rem --------------------------------------------------
rem Install or update project dependencies
rem --------------------------------------------------
echo.
echo Installing project requirements...
"%VENV_PYTHON%" -m pip install --upgrade pip
if errorlevel 1 (
    echo ERROR: pip upgrade failed.
    pause
    exit /b 1
)

"%VENV_PYTHON%" -m pip install -r requirements.txt
if errorlevel 1 (
    echo ERROR: Dependency installation failed.
    pause
    exit /b 1
)

rem --------------------------------------------------
rem Read APP_PORT from .env (core/config.py default: 8000)
rem --------------------------------------------------
set "APP_PORT=8000"
if exist ".env" (
    for /f "usebackq tokens=1,* delims==" %%A in (".env") do (
        if "%%A"=="APP_PORT" set "APP_PORT=%%B"
    )
)

if not defined APP_PORT set "APP_PORT=8000"

echo.
echo ==================================================
echo Starting Agent C1
echo Dashboard: http://localhost:%APP_PORT%/
echo Health:    http://localhost:%APP_PORT%/health
echo Webhook:   http://localhost:%APP_PORT%/webhook/tradingview
echo ==================================================
echo.
echo Runtime logs are preserved in logs and logs_text.
echo Press CTRL+C to stop the server.
echo.

"%VENV_PYTHON%" -m uvicorn main:app --host 0.0.0.0 --port %APP_PORT%

set "SERVER_EXIT=%ERRORLEVEL%"
echo.
if not "%SERVER_EXIT%"=="0" (
    echo Agent C1 stopped with exit code %SERVER_EXIT%.
) else (
    echo Agent C1 stopped.
)
pause
exit /b %SERVER_EXIT%
