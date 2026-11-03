@echo off
chcp 65001 >nul
setlocal EnableExtensions EnableDelayedExpansion

rem ================== 可配置区域 ==================
set "APP_NAME=jetty-core"
set "MAIN_PKG=./"
set "OUT_DIR=dist"
set "LDFLAGS=-s -w"
rem ================================================

where go >nul 2>&1
if errorlevel 1 (
    echo [错误] 未找到 go 命令，请先安装 Go 并加入 PATH。
    exit /b 1
)

if not exist "%OUT_DIR%" mkdir "%OUT_DIR%"

:menu
echo.
echo ==========================================
echo   Go 交叉编译菜单
echo ==========================================
echo   1. Windows amd64
echo   2. Windows arm64
echo   3. Linux   amd64
echo   4. Linux   arm64
echo   5. Linux   armv7  ^(GOARM=7, 如 Orange Pi / H3^)
echo   6. 全部编译（5 个组合）
echo   0. 退出
echo ==========================================
choice /c 0123456 /n /m "请选择: "

if errorlevel 7 goto build_all
if errorlevel 6 goto build_linux_armv7
if errorlevel 5 goto build_linux_arm64
if errorlevel 4 goto build_linux_amd64
if errorlevel 3 goto build_win_arm64
if errorlevel 2 goto build_win_amd64
if errorlevel 1 goto end
goto menu

:build_win_amd64
call :build windows amd64 || goto fail
goto done

:build_win_arm64
call :build windows arm64 || goto fail
goto done

:build_linux_amd64
call :build linux amd64 || goto fail
goto done

:build_linux_arm64
call :build linux arm64 || goto fail
goto done

:build_linux_armv7
call :build linux arm 7 || goto fail
goto done

:build_all
call :build windows amd64   || goto fail
call :build windows arm64   || goto fail
call :build linux   amd64   || goto fail
call :build linux   arm64   || goto fail
call :build linux   arm   7 || goto fail
goto done

rem :build <GOOS> <GOARCH> [GOARM]
:build
set "TARGET_OS=%~1"
set "TARGET_ARCH=%~2"
set "TARGET_GOARM=%~3"
set "EXE="
if /I "%TARGET_OS%"=="windows" set "EXE=.exe"

rem 若指定了 GOARM，文件名中带 v7 之类后缀，避免和将来 armv6 混淆
set "ARCH_TAG=%TARGET_ARCH%"
if not "%TARGET_GOARM%"=="" set "ARCH_TAG=%TARGET_ARCH%v%TARGET_GOARM%"

set "OUT_FILE=%APP_NAME%-%TARGET_OS%-%ARCH_TAG%%EXE%"
set "OUT_PATH=%OUT_DIR%\%OUT_FILE%"

echo.
echo [构建] GOOS=%TARGET_OS% GOARCH=%TARGET_ARCH% GOARM=%TARGET_GOARM%
echo        输出: %OUT_PATH%

set "GOOS=%TARGET_OS%"
set "GOARCH=%TARGET_ARCH%"
set "CGO_ENABLED=0"
rem GOARM 仅对 GOARCH=arm 生效；其它架构留空以避免残留
if not "%TARGET_GOARM%"=="" (
    set "GOARM=%TARGET_GOARM%"
) else (
    set "GOARM="
)

go build -trimpath -ldflags "%LDFLAGS%" -o "%OUT_PATH%" "%MAIN_PKG%"
if errorlevel 1 (
    echo [失败] %TARGET_OS%/%TARGET_ARCH% 构建失败。
    exit /b 1
)

echo [成功] %OUT_PATH%
exit /b 0

:fail
echo.
echo 构建失败，已退出。
exit /b 1

:done
echo.
echo 构建完成，输出目录: %CD%\%OUT_DIR%
echo.
dir /b "%OUT_DIR%"
echo.
pause
exit /b 0

:end
exit /b 0