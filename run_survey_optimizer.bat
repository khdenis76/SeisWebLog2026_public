@echo off
setlocal
cd /d "%~dp0"
if exist "myenv\Scripts\python.exe" (
    "myenv\Scripts\python.exe" -m survey_optimizer_desktop.app %*
) else if exist ".optimizer_env\Scripts\python.exe" (
    ".optimizer_env\Scripts\python.exe" -m survey_optimizer_desktop.app %*
) else (
    py -3 -m survey_optimizer_desktop.app %*
)
if errorlevel 1 (
    echo.
    echo The optimizer could not start. Run install_survey_optimizer.bat to install dependencies.
    pause
    exit /b 1
)
endlocal
