@echo off
echo Running DBT Branch Comparison Report (PowerShell Bypass Mode)...
echo.

REM Run PowerShell script with execution policy bypass
REM Get the directory where this batch file is located
set "SCRIPT_DIR=%~dp0"
powershell.exe -ExecutionPolicy Bypass -File "%SCRIPT_DIR%generate_branch_report.ps1"

echo.
echo Press any key to exit...
pause >nul
