@echo off
setlocal EnableExtensions
cd /d "%~dp0.."
title SeisWebLog - viewer
if not exist "myenv\Scripts\python.exe" (
    echo Please run run_it_first.bat first.
    pause
    exit /b 1
)
"myenv\Scripts\python.exe" -m swl_admin.maintenance launch viewer %*
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" pause
exit /b %RC%
