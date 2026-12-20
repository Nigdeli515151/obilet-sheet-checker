@echo off
chcp 65001 >nul
title Obilet Telegram Bot
cls

echo ╔══════════════════════════════════════════════════════╗
echo ║          Obilet Telegram Bot - Başlatılıyor         ║
echo ╚══════════════════════════════════════════════════════╝
echo.

REM .env dosyasını kontrol et
if not exist ".env" (
    echo [HATA] .env dosyası bulunamadı!
    echo Lütfen .env.example dosyasını .env olarak kopyalayıp düzenleyin.
    pause
    exit /b 1
)

REM Node.js'i kontrol et
where node >nul 2>&1
if %errorlevel% neq 0 (
    echo [HATA] Node.js bulunamadı!
    echo Lütfen Node.js yükleyin: https://nodejs.org
    pause
    exit /b 1
)

REM npm paketlerini kontrol et
if not exist "node_modules" (
    echo [UYARI] node_modules bulunamadı, yükleniyor...
    echo.
    npm install
    if %errorlevel% neq 0 (
        echo [HATA] npm install başarısız!
        pause
        exit /b 1
    )
    echo.
)

echo [√] Tüm kontroller başarılı!
echo.
echo ═══════════════════════════════════════════════════════
echo Bot başlatılıyor... (Durdurmak için Ctrl+C)
echo ═══════════════════════════════════════════════════════
echo.

:RESTART
npm run bot
if %errorlevel% neq 0 (
    echo.
    echo [HATA] Bot beklenmedik şekilde kapandı! (exit code: %errorlevel%)
    echo 10 saniye sonra yeniden başlatılıyor...
    timeout /t 10 /nobreak >nul
    goto RESTART
)

echo.
echo Bot kapatıldı.
pause
