@echo off
setlocal EnableExtensions
cd /d "%~dp0"
if not exist "myenv\Scripts\python.exe" (
    echo Please run run_it_first.bat first.
    pause
    exit /b 1
)
rem Detached console: the running BAT has finished before source replacement.
start "SeisWebLog Maintenance" "%~dp0myenv\Scripts\python.exe" "%~dp0restore_project.py" --pause %* & exit /b
