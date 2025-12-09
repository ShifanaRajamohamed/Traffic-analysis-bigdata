@echo off
REM ============================================================================
REM Traffic Accident Analysis - Automatic Setup Script (Windows)
REM ============================================================================
REM This script sets up the complete project environment

setlocal enabledelayedexpansion

echo.
echo ============================================================================
echo   Traffic Accident Analysis - Project Setup
echo ============================================================================
echo.

REM Check if Python is installed
python --version >nul 2>&1
if %errorlevel% neq 0 (
    echo [ERROR] Python is not installed or not in PATH
    echo.
    echo Please install Python 3.8+ from https://www.python.org/downloads/
    echo Make sure to check "Add Python to PATH" during installation
    pause
    exit /b 1
)

echo [✓] Python is installed

REM Create virtual environment
echo.
echo [*] Creating virtual environment...
python -m venv venv

REM Activate virtual environment
call venv\Scripts\activate.bat

echo [✓] Virtual environment created and activated

REM Upgrade pip
echo.
echo [*] Upgrading pip...
python -m pip install --upgrade pip -q

echo [✓] pip upgraded

REM Install requirements
echo.
echo [*] Installing project dependencies...
echo    This may take 2-3 minutes...
pip install -r requirements.txt -q

if %errorlevel% neq 0 (
    echo [ERROR] Failed to install dependencies
    pause
    exit /b 1
)

echo [✓] All dependencies installed successfully

REM Verify installation
echo.
echo [*] Verifying installation...
python -c "import pyspark; import streamlit; import pandas; import matplotlib" >nul 2>&1

if %errorlevel% neq 0 (
    echo [WARNING] Some dependencies may not be properly installed
) else (
    echo [✓] All packages verified
)

REM Create necessary directories
echo.
echo [*] Creating project directories...
if not exist "output_graphs" mkdir output_graphs
if not exist "logs" mkdir logs

echo [✓] Directories created

REM Summary
echo.
echo ============================================================================
echo   Setup Complete!
echo ============================================================================
echo.
echo Next steps:
echo.
echo 1. Run the web dashboard:
echo    streamlit run app.py
echo.
echo 2. Or run the standalone script:
echo    python traffic_accident_bigdata.py
echo.
echo 3. The dashboard will open at: http://localhost:8501
echo.
echo For more information, see QUICKSTART.md
echo.
echo ============================================================================
echo.

pause
