# Obilet Telegram Bot - PowerShell Başlatıcı
# UTF-8 encoding
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$Host.UI.RawUI.WindowTitle = "Obilet Telegram Bot"

Clear-Host

Write-Host "╔══════════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "║          Obilet Telegram Bot - Başlatılıyor         ║" -ForegroundColor Cyan
Write-Host "╚══════════════════════════════════════════════════════╝" -ForegroundColor Cyan
Write-Host ""

# .env dosyasını kontrol et
if (-not (Test-Path ".env")) {
    Write-Host "[HATA] .env dosyası bulunamadı!" -ForegroundColor Red
    Write-Host "Lütfen .env.example dosyasını .env olarak kopyalayıp düzenleyin." -ForegroundColor Yellow
    pause
    exit 1
}

# Node.js'i kontrol et
try {
    $null = Get-Command node -ErrorAction Stop
} catch {
    Write-Host "[HATA] Node.js bulunamadı!" -ForegroundColor Red
    Write-Host "Lütfen Node.js yükleyin: https://nodejs.org" -ForegroundColor Yellow
    pause
    exit 1
}

# npm paketlerini kontrol et
if (-not (Test-Path "node_modules")) {
    Write-Host "[UYARI] node_modules bulunamadı, yükleniyor..." -ForegroundColor Yellow
    Write-Host ""
    npm install
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[HATA] npm install başarısız!" -ForegroundColor Red
        pause
        exit 1
    }
    Write-Host ""
}

Write-Host "[√] Tüm kontroller başarılı!" -ForegroundColor Green
Write-Host ""
Write-Host "═══════════════════════════════════════════════════════" -ForegroundColor Cyan
Write-Host "Bot başlatılıyor... (Durdurmak için Ctrl+C)" -ForegroundColor White
Write-Host "═══════════════════════════════════════════════════════" -ForegroundColor Cyan
Write-Host ""

# Yeniden başlatma döngüsü
while ($true) {
    npm run bot
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host ""
        Write-Host "Bot normal şekilde kapatıldı." -ForegroundColor Green
        break
    } else {
        Write-Host ""
        Write-Host "[HATA] Bot beklenmedik şekilde kapandı! (exit code: $LASTEXITCODE)" -ForegroundColor Red
        Write-Host "10 saniye sonra yeniden başlatılıyor..." -ForegroundColor Yellow
        Start-Sleep -Seconds 10
    }
}

pause
