@echo off
rem Query Engine Suite - setup wizard / configurazione guidata.
rem Opens the wizard in the browser (only on this computer, http://127.0.0.1:4999). Needs Node 18 or later.
title Query Engine Suite - setup
cd /d "%~dp0"
where node >nul 2>nul
if errorlevel 1 (
  echo.
  echo   Node.js is needed ^(version 18 or later^): https://nodejs.org
  echo   Serve Node.js ^(versione 18 o successiva^): https://nodejs.org
  echo.
  start "" "https://nodejs.org"
  pause
  exit /b 1
)
node setup\server.js %*
if errorlevel 1 pause
