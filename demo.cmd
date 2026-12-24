@echo off
rem Live demo on Windows: relay + ffmpeg publisher + viewer (joins mid-stream).
rem usage: demo.cmd <video-file> [--web]
rem   default player: mkviq view | mpv -
rem   --web: mkviq web-view (open the printed http://127.0.0.1:8765/<secret> in Chrome)
rem Use cmd.exe (not Windows PowerShell 5.1): piping native commands there
rem re-encodes stdio as text and corrupts the Matroska bytes.
setlocal
cd /d "%~dp0"
set "BIN=%~dp0target\x86_64-pc-windows-gnu\release\mkviq.exe"
if not exist "%BIN%" set "BIN=mkviq.exe"
set "FILE=%~1"
if "%FILE%"=="" (
  echo usage: demo.cmd ^<video-file^> [--web]
  exit /b 1
)
if not exist "%FILE%" (
  echo missing file: %FILE%
  exit /b 1
)
set "MODE=%~2"
where ffmpeg >nul 2>&1 || (echo ffmpeg not found in PATH & exit /b 1)
if /i not "%MODE%"=="--web" (
  where mpv >nul 2>&1 || (echo mpv not found in PATH ^(or use --web^) & exit /b 1)
)

start "mkviq relay" /min "%BIN%" serve 4433 demo
timeout /t 1 /nobreak >nul
start "mkviq pub" /min cmd /c ffmpeg -nostdin -hide_banner -loglevel error -re -i "%FILE%" -map 0:v:0 -map 0:a? -c copy -f matroska - ^| "%BIN%" publish localhost:4433 live demo
timeout /t 2 /nobreak >nul

if /i "%MODE%"=="--web" (
  "%BIN%" web-view localhost:4433 live demo
) else (
  "%BIN%" view localhost:4433 live demo | mpv -
)

taskkill /FI "WINDOWTITLE eq mkviq relay*" /T /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq mkviq pub*" /T /F >nul 2>&1
endlocal
