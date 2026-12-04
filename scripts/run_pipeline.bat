@echo off
REM Used by Windows Task Scheduler. Runs from the project folder (one level above this script).
cd /d "%~dp0.."
docker compose up -d postgres
docker compose run --rm pipeline >> logs\scheduler.log 2>&1
