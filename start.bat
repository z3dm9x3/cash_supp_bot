@echo off
setlocal

cd /d "%~dp0"

if not exist ".env" (
    echo [ERROR] File .env not found.
    echo Copy .env.example to .env and fill in the values first.
    pause
    exit /b 1
)

if exist ".venv\Scripts\python.exe" (
    set "PYTHON=.venv\Scripts\python.exe"
) else (
    set "PYTHON=python"
)

echo Starting bot...
"%PYTHON%" bot.py

echo.
echo Bot stopped.
pause
