# 🚀 VDS Kurulum Rehberi

Obilet Telegram Bot'u Windows Server VDS'de çalıştırma talimatları.

---

## 📋 Gereksinimler

- Windows Server (2016+)
- Node.js v18+ ([İndir](https://nodejs.org))
- Git ([İndir](https://git-scm.com))
- Google Cloud Service Account (Sheets API için)
- Telegram Bot Token

---

## 1️⃣ Proje Kurulumu

### VDS'ye bağlan (RDP ile)

```powershell
# Git ile projeyi klonla
git clone https://github.com/Nigdeli515151/obilet-sheet-checker.git
cd obilet-sheet-checker

# NPM paketlerini yükle
npm install
```

---

## 2️⃣ Çevre Değişkenlerini Ayarla

`.env` dosyası oluştur:

```env
# Telegram Bot
TELEGRAM_BOT_TOKEN=your_bot_token_here
TELEGRAM_CHAT_ID=your_chat_id_here

# Google Sheets
SHEET_ID=your_sheet_id_here
GOOGLE_CREDENTIALS_JSON={"type":"service_account","project_id":"..."}

# Bot Sunucu
BOT_PORT=3000

# Obilet Provider
OBILET_PROVIDER=browser
BROWSER_NAME=chromium
HEADLESS=true
RESUME=false
```

### Telegram Bot Token Alma:
1. [@BotFather](https://t.me/BotFather) ile konuş
2. `/newbot` komutu ile bot oluştur
3. Token'ı kopyala

### Chat ID Alma:
1. [@userinfobot](https://t.me/userinfobot) ile konuş
2. ID'ni kopyala

### Google Sheets API:
1. [Google Cloud Console](https://console.cloud.google.com)
2. Yeni proje oluştur
3. Google Sheets API'yi etkinleştir
4. Service Account oluştur → JSON key indir
5. JSON içeriğini tek satıra düzelt (newline'ları kaldır)
6. Service Account email'ini Sheet'e Editor yetkisiyle ekle

---

## 3️⃣ Telegram Webhook Ayarla

```bash
# Bot komutlarını Telegram'a kaydet
npm run setup

# Webhook URL'i ayarla (HTTPS gerekli!)
# Seçenek 1: ngrok (geliştirme için)
ngrok http 3000
# → https://xxxx.ngrok.io'yu kopyala

# Seçenek 2: VDS public IP + HTTPS proxy (nginx)
# → https://your-vds-domain.com
```

**Webhook'u ayarla:**
```bash
curl -X POST "https://api.telegram.org/bot<TOKEN>/setWebhook" \
  -H "Content-Type: application/json" \
  -d '{"url": "https://your-domain.com/webhook"}'
```

---

## 4️⃣ Bot'u Başlat

### ✅ Önerilen Yöntem: CMD/PowerShell Script

**Komut Satırında (CMD):**
```cmd
start-bot.bat
```

**PowerShell'de:**
```powershell
.\start-bot.ps1
```

**Özellikler:**
- ✅ Otomatik restart (crash durumunda)
- ✅ Gereksinim kontrolleri (.env, node_modules)
- ✅ Renkli log çıktısı
- ✅ Basit kullanım

**NOT:** 
- Bot durdurmak için `Ctrl+C` basın
- VDS'yi restart ettiğinizde script'i manuel başlatın
- Uzun vadeli kullanım için Windows Task Scheduler ekleyin

### 🔄 Alternatif: Windows Task Scheduler (Opsiyonel)

Script'in VDS açıldığında otomatik başlaması için:

1. **Task Scheduler** aç
2. **Create Basic Task** → "Obilet Bot"
3. **Trigger:** "When the computer starts"
4. **Action:** "Start a program"
   - Program: `powershell.exe`
   - Arguments: `-File "C:\path\to\obilet\start-bot.ps1"`
   - Start in: `C:\path\to\obilet`
5. **Settings:**
   - ✅ "If task fails, restart every 1 minute"
   - ✅ "Stop task if runs longer than: 3 days" (OFF)

---

## 5️⃣ Test Etme

### Lokal Test (Telegram olmadan):
```bash
# Demo mode (mock Telegram WebApp)
npm run bot

# Tarayıcıda aç:
http://localhost:3000/demo
```

### Production Test (Telegram içinde):
1. Telegram'da bot'a git
2. `/start` komutu gönder
3. "🌐 Web Arayüzü Aç" butonuna tıkla
4. Tarama yap veya güzergah ekle

---

## 6️⃣ Google Sheets Yapısı

Bot otomatik şu yapıyı bekler:

### **Kontrol Verisi** sayfası:
| varis | varisId | referansFiyat | aktif |
|-------|---------|---------------|-------|
| Ankara | 1 | 200 | TRUE |
| İstanbul | 2 | 350 | FALSE |

- `varis`: Şehir adı
- `varisId`: Obilet şehir ID'si
- `referansFiyat`: Referans fiyat (TL)
- `aktif`: TRUE/FALSE

**NOT:** Web arayüzünden CRUD yapabilirsiniz, manuel Sheet düzenlemeye gerek yok!

---

## 7️⃣ Sorun Giderme

### "Tarayıcı başlatılamadı" hatası
```bash
# Chromium bağımlılıklarını yükle (Linux VDS için)
sudo apt-get install -y \
  libnss3 libatk1.0-0 libatk-bridge2.0-0 \
  libcups2 libdrm2 libxkbcommon0 libxcomposite1 \
  libxdamage1 libxrandr2 libgbm1 libpango-1.0-0 \
  libcairo2 libasound2
```

**Windows için:** Genelde sorun yok, eğer varsa Chromium'u manuel yükleyin.

### "HTTP 403 Cloudflare" hatası
Bot **patchright** kullanır (Cloudflare bypass). Sorun devam ederse:
- `HEADLESS=false` deneyin (görsel browser)
- VDS IP'si engellenmiş olabilir

### "SHEET_ID eksik" hatası
`.env` dosyasını kontrol edin, tüm değişkenler var mı?

### Bot mesaj göndermiyor
1. Webhook ayarını kontrol et:
   ```bash
   curl https://api.telegram.org/bot<TOKEN>/getWebhookInfo
   ```
2. `TELEGRAM_CHAT_ID` doğru mu?
3. Bot'a önce `/start` komutunu gönderdiyseniz

---

## 8️⃣ Güncelleme

```bash
# Yeni versiyonu çek
git pull origin main

# Paketleri güncelle
npm install

# Botu yeniden başlat
.\start-bot.ps1
```

---

## 📞 Destek

- **GitHub Issues:** [Proje Sayfası](https://github.com/Nigdeli515151/obilet-sheet-checker/issues)
- **Telegram:** Bot'ta `/yardim` komutu

---

## ✅ Checklist

- [ ] Node.js kurulu
- [ ] Git kurulu
- [ ] Proje klonlandı
- [ ] `.env` dosyası oluşturuldu
- [ ] Google Service Account ayarlandı
- [ ] Telegram Bot Token alındı
- [ ] Webhook ayarlandı
- [ ] `npm install` çalıştırıldı
- [ ] `start-bot.ps1` başlatıldı
- [ ] Telegram'da `/start` test edildi
- [ ] Web arayüzü açıldı
- [ ] İlk tarama başarılı

🎉 **Kurulum tamamlandı!**
