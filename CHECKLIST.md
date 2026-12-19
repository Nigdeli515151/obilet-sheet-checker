# GitHub ve Render Deployment Checklist

## ✅ Öncesi Hazırlık (Tamamlandı)

- [x] Playwright → Patchright geçişi
- [x] Cloudflare bypass test edildi ve çalışıyor
- [x] `browserSession.js` güncellendi
- [x] `probe.js` güncellendi
- [x] `Dockerfile` Patchright için güncellendi
- [x] `.github/workflows/run.yml` güncellendi
- [x] `.github/workflows/test.yml` güncellendi
- [x] `.gitignore` güncellendi
- [x] `README.md` güncellendi
- [x] `DEPLOYMENT.md` oluşturuldu

## 📋 GitHub'a Yükleme Adımları

### 1. Git Kurulumu
- [ ] Git for Windows'u indir: https://git-scm.com/download/win
- [ ] Kur ve PowerShell'i yeniden başlat

### 2. Repository Oluştur
```powershell
cd "c:\Users\onurc\OneDrive\Masaüstü\obilet"
git init
git add .
git commit -m "Patchright ile Cloudflare bypass eklendi"
```

### 3. GitHub'da Yeni Repo
- [ ] GitHub'da yeni repository oluştur (örnek: `obilet-checker`)
- [ ] Public veya Private seç
- [ ] README veya .gitignore ekleme (zaten var)

### 4. Remote Ekle ve Push Et
```powershell
git remote add origin https://github.com/KULLANICI_ADINIZ/obilet-checker.git
git branch -M main
git push -u origin main
```

## 🔐 GitHub Secrets Ayarlama

Repository Settings > Secrets and variables > Actions > New repository secret

- [ ] `SHEET_ID`: Google Sheets ID
- [ ] `GOOGLE_CREDENTIALS_JSON`: Google Service Account JSON (tüm dosya içeriği)
- [ ] `TELEGRAM_BOT_TOKEN`: Bot token
- [ ] `TELEGRAM_CHAT_ID`: Chat ID

## 🚀 Render Deployment

### 1. Render Hesabı
- [ ] https://render.com hesabı aç
- [ ] GitHub hesabını bağla

### 2. Yeni Web Service
- [ ] Dashboard > New > Web Service
- [ ] GitHub reposunu seç
- [ ] Ayarları yap:

**Basic:**
- Name: `obilet-sheet-checker`
- Region: `Frankfurt` (Europe)
- Branch: `main`
- Runtime: `Docker`
- Instance Type: `Free`

**Advanced:**
- [ ] Auto-Deploy: `No` (manual deploy tercih edilirse)
- [ ] Health Check Path: `/health`

### 3. Environment Variables
Render dashboard'da şu değişkenleri ekle:

**Temel:**
```
OBILET_PROVIDER=html
OBILET_WEB_ACCESS_ALLOWED=false
BROWSER_NAME=chromium
BROWSER_SESSION_MODE=fresh
BROWSER_DIAGNOSTICS=false
BROWSER_BLOCK_MEDIA=false
HEADLESS=true
PORT=10000
```

**Secrets (GitHub'dan farklı!):**
```
SHEET_ID=<your-sheet-id>
GOOGLE_CREDENTIALS_JSON=<your-json>
TELEGRAM_BOT_TOKEN=<your-token>
TELEGRAM_CHAT_ID=<your-chat-id>
```

- [ ] Tüm environment variables eklendi

### 4. Deploy
- [ ] "Create Web Service" butonuna tıkla
- [ ] İlk deploy başlar (~10-15 dakika)
- [ ] Deploy tamamlanana kadar bekle

## ✅ Deploy Sonrası Test

### 1. Health Check
```bash
curl https://your-app-name.onrender.com/health
```
Beklenen: `{"status":"ok",...}`

### 2. Probe Test (Opsiyonel)
```bash
curl https://your-app-name.onrender.com/probe
```

### 3. Logs Kontrol
- [ ] Render dashboard > Logs
- [ ] Hata mesajı var mı kontrol et
- [ ] Patchright kurulumu başarılı mı kontrol et

## 🤖 GitHub Actions Test

### Manuel Workflow Çalıştırma
- [ ] GitHub repo > Actions tab
- [ ] "Obilet Sheet Check" workflow seç
- [ ] "Run workflow" > "Run workflow"
- [ ] Logs'u izle
- [ ] Başarılı mı kontrol et

### Otomatik Scheduled Run
- [ ] `.github/workflows/run.yml` içindeki schedule ayarını kontrol et
- [ ] İlk scheduled run'ı bekle
- [ ] Telegram'a bildirim geldi mi kontrol et

## 🐛 Sorun Giderme

### Patchright hatası
```bash
npx patchright install chromium
```

### Docker build hatası
```bash
docker build -t obilet-test .
docker run -p 10000:10000 obilet-test
```

### Cloudflare 403
- Patchright kullanıldığından emin ol
- `webdriver: false` olduğunu doğrula
- Logs'da browser args kontrolü yap

### Memory/Timeout
- Render Free plan 512MB RAM
- Cold start 30-60 saniye sürebilir
- İlk istek sonrası ısınır

## 📊 Başarı Kriterleri

- [ ] ✅ GitHub'a push başarılı
- [ ] ✅ GitHub Actions çalışıyor
- [ ] ✅ Render deploy başarılı
- [ ] ✅ Health check 200 OK
- [ ] ✅ Patchright Chromium kurulu
- [ ] ✅ Cloudflare bypass çalışıyor
- [ ] ✅ Journey data geliyor
- [ ] ✅ Telegram bildirimleri çalışıyor
- [ ] ✅ Google Sheets güncelleniyor

## 🎯 Sonraki Adımlar

- [ ] Scheduled runs'ı izle
- [ ] Error rate'i kontrol et
- [ ] Performance metrikleri topla
- [ ] İhtiyaç halinde scale et

---

**Not:** Render Free plan 750 saat/ay ücretsiz. 15 dakika inactivity sonrası uyur (cold start).
