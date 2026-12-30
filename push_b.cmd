@echo off
cd /d "%~dp0"
rem 清除 WorkBuddy 会话里的 GIT_TERMINAL_PROMPT=0，让凭据管理器能弹出 GitHub 登录窗口
set "GIT_TERMINAL_PROMPT="
echo Pushing feat/member-b to https://github.com/li15138507696-tech/mobility-dw-member-a.git ...
echo If a GitHub sign-in window appears, finish the sign-in there.
echo.
git push -u origin feat/member-b
echo.
echo GitExitCode=%ERRORLEVEL%
pause
