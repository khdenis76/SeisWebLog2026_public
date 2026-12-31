@echo off
setlocal EnableExtensions
set "SWL_ROOT=%~dp0"
cd /d "%SWL_ROOT%"
title SeisWebLog 2026
color 1F
:menu
cls
echo ======================================================
echo                    SEISWEBLOG 2026
echo        Seismic Data Management and QC Platform
echo ======================================================
if exist version.txt set /p "SWLVER="<version.txt
echo Version: %SWLVER%
echo.
echo   1. Start local web server
echo   2. Start network web server
echo   3. DataViewer2
echo   4. OCR Studio
echo   5. FTPSync
echo   6. Survey Optimizer
echo.
echo   7. Install / Repair Environment
echo   8. Check for and install updates
echo   9. Restore source version
echo   D. Diagnose installation
echo   X. Exit
echo.
choice /c 123456789DX /n /m "Select: "
if errorlevel 11 exit /b
if errorlevel 10 goto diagnose
if errorlevel 9 goto restore
if errorlevel 8 goto update
if errorlevel 7 goto setup
if errorlevel 6 goto optimizer
if errorlevel 5 goto ftp
if errorlevel 4 goto ocr
if errorlevel 3 goto viewer
if errorlevel 2 goto network
if errorlevel 1 goto local
goto menu
:local
call runlocal.bat
goto menu
:network
call runlocal.bat --network
goto menu
:viewer
call :launch_tool runviewer.bat
goto menu
:ocr
call :launch_tool ocr_studio.bat
goto menu
:ftp
call :launch_tool ftpsync.bat
goto menu
:optimizer
call :launch_tool run_survey_optimizer.bat
goto menu
:setup
call run_it_first.bat
goto menu
:diagnose
if not exist "myenv\Scripts\python.exe" (
    echo Run installation first.
    pause
    goto menu
)
"myenv\Scripts\python.exe" -m swl_admin.maintenance diagnose
pause
goto menu
:update
call update_project.bat
exit /b
:restore
call restore_project.bat
exit /b
:launch_tool
rem Prefer tools, then accept tool or older root layout.
set "TOOL_BAT="
if exist "%SWL_ROOT%tools\%~1" set "TOOL_BAT=%SWL_ROOT%tools\%~1"
if not defined TOOL_BAT if exist "%SWL_ROOT%tool\%~1" set "TOOL_BAT=%SWL_ROOT%tool\%~1"
if not defined TOOL_BAT if exist "%SWL_ROOT%%~1" set "TOOL_BAT=%SWL_ROOT%%~1"
if not defined TOOL_BAT (
    echo ERROR: Cannot find %~1 in tools, tool or project root.
    pause
    exit /b 1
)
call "%TOOL_BAT%"
exit /b %ERRORLEVEL%
