@echo off
setlocal enabledelayedexpansion

cd /d "%~dp0"

echo Switching to dev branch...
git checkout -B dev
if errorlevel 1 goto :error

echo Staging changes...
git add .
if errorlevel 1 goto :error

git diff --cached --quiet
if errorlevel 1 (
    echo Creating commit...
    git commit -m "Update bot logic"
    if errorlevel 1 goto :error
) else (
    echo No staged changes to commit.
)

echo Pushing to origin/dev...
git push -u origin dev
if errorlevel 1 goto :error

echo Done.
exit /b 0

:error
echo Failed.
exit /b 1
