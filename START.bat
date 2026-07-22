@echo off
title Grizzly SMS Hunter
cd /d "%~dp0"
color 0a

echo ================================================
echo    GRIZZLY SMS HUNTER - Apple / Turkey
echo ================================================
echo.

REM --- Pick the Python launcher (py preferred, else python) ---
set PY=python
where py >nul 2>nul && set PY=py

REM --- 1. Check Python is installed ---
%PY% --version >nul 2>nul
if errorlevel 1 (
  echo [!] Python is NOT installed.
  echo.
  echo     1. Download it here:  https://www.python.org/downloads/
  echo     2. Run the installer and TICK the box "Add python.exe to PATH".
  echo     3. Finish, then run this START file again.
  echo.
  pause
  exit /b
)

REM --- 2. Install the one dependency ---
echo Installing dependency (requests)...
%PY% -m pip install --quiet --disable-pip-version-check requests
echo Done.
echo.

REM --- 3. Ask for the API key the first time, then remember it ---
if not "%GRIZZLY_API_KEY%"=="" goto run
echo You need your GrizzlySMS API key (find it on your GrizzlySMS account page).
echo.
set /p KEY=Paste your API key here and press Enter:
if "%KEY%"=="" (
  echo No key entered. Closing.
  pause
  exit /b
)
setx GRIZZLY_API_KEY "%KEY%" >nul
set GRIZZLY_API_KEY=%KEY%
echo.
echo Key saved - you won't be asked again next time.
echo.

:run
echo Starting the hunter. Leave this window open.
echo When it catches a number it will BEEP and show it - type it into Apple.
echo (Close this window or press Ctrl+C to stop.)
echo.
%PY% grizzly_apple_sms.py

echo.
echo The hunter stopped. Press any key to close.
pause >nul
