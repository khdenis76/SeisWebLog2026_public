@echo off
setlocal EnableExtensions
cd /d "%~dp0"
title SeisWebLog Installer
echo ========================================
echo SeisWebLog - Install or Repair
echo ========================================
if not exist "manage.py" goto fail
if not exist "myenv\Scripts\python.exe" (
    where py >nul 2>nul
    if not errorlevel 1 (
        py -3.11 -c "import struct; assert struct.calcsize('P') == 8" >nul 2>nul
        if not errorlevel 1 (
            py -3.11 -m venv myenv
            if errorlevel 1 goto fail
            goto setup
        )
    )
    python -c "import sys,struct; assert sys.version_info[:2] == (3,11) and struct.calcsize('P') == 8" >nul 2>nul
    if errorlevel 1 goto python_missing
    python -m venv myenv
    if errorlevel 1 goto fail
)
:setup
"myenv\Scripts\python.exe" -c "import sys,struct; assert sys.version_info[:2] == (3,11) and struct.calcsize('P') == 8" >nul 2>nul
if errorlevel 1 goto broken_env
"myenv\Scripts\python.exe" -m swl_admin.maintenance setup %*
if errorlevel 1 goto fail
echo.
echo Ready. Start SeisWebLog.bat.
pause
exit /b 0
:python_missing
echo ERROR: Install Python 3.11 64-bit from https://www.python.org/downloads/release/python-3119/
goto fail
:broken_env
echo ERROR: The existing myenv is incompatible or damaged.
echo Close SWL and rename myenv to a backup folder; then rerun this installer.
echo Your project databases are not in myenv.
:fail
echo.
echo Installation stopped. Review messages and logs\installation.log if available.
pause
exit /b 1
