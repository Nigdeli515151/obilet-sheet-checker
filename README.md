# 🚌 Obilet Telegram Bot

Niğde çıkışlı otobüs seferlerini otomatik tarayan Telegram botu. Google Sheets ile senkronize çalışır, Telegram Web App üzerinden güzergah yönetimi sunar.

---

## ✨ Özellikler

- 🤖 **Telegram Bot Entegrasyonu** - Webhook tabanlı
- 🌐 **Web App UI** - 2 tab (Tarama + Güzergahlar)
- 📊 **Google Sheets Sync** - CRUD API
- 🔄 **Dinamik Şehir Listesi** - Hardcoded yok
- 🛡️ **Cloudflare Bypass** - Patchright ile
- 🔁 **Auto Restart** - Crash durumunda otomatik başlatma
- 🧪 **Demo Mode** - Telegram olmadan lokal test

---

## 🛠️ Kurulum

### 1️⃣ Gereksinimler
- Node.js v18+
- Google Cloud Service Account (Sheets API)
- Telegram Bot Token

### 2️⃣ Proje Kurulumu
```bash
git clone https://github.com/Nigdeli515151/obilet-sheet-checker.git
cd obilet-sheet-checker
npm install
```

### 3️⃣ .env Dosyası
```env
TELEGRAM_BOT_TOKEN=your_token_here
TELEGRAM_CHAT_ID=your_chat_id_here
SHEET_ID=your_sheet_id_here
GOOGLE_CREDENTIALS_JSON={"type":"service_account",...}
BOT_PORT=3000
OBILET_PROVIDER=browser
BROWSER_NAME=chromium
HEADLESS=true
RESUME=false
```

### 4️⃣ Bot Komutlarını Kaydet
```bash
npm run setup
```

---

## 🚀 Kullanım

### 🖥️ VDS'de Çalıştırma (Önerilen)

**Windows CMD:**
```cmd
start-bot.bat
```

**PowerShell:**
```powershell
.\start-bot.ps1
```

**Özellikler:**
- ✅ Otomatik restart (crash durumunda)
- ✅ Gereksinim kontrolleri
- ✅ Basit kullanım

**Detaylı kurulum:** [VDS-KURULUM.md](./VDS-KURULUM.md)

---

### 🧪 Yerel Test (Telegram olmadan)
```bash
npm start  # Bir kere çalışır (tarama testi)
npm run bot  # Webhook server başlatır
# http://localhost:3000/demo → Demo mode
```

---

## 📱 Telegram Komutları

| Komut | Açıklama |
|-------|----------|
| `/start` | Hoş geldin menüsü + Web App |
| `/tarama` | Hızlı tarama başlat |
| `/guzergahlar` | Güzergah yönetimi |
| `/durum` | Bot durumu + istatistikler |
| `/yardim` | Yardım mesajı |

---

## 🌐 Web App Arayüzü

### 🚀 Tarama Tab'ı
- 📅 Tarih seçimi
- 📍 Dinamik şehir listesi (güzergahlardan)
- 📊 Tarama özeti

### 📍 Güzergahlar Tab'ı
- ➕ Yeni güzergah ekle
- ✏️ Güzergah düzenle
- 🗑️ Güzergah sil
- ✅/❌ Aktif/Pasif durumu değiştir

---

## 📊 Google Sheets Yapısı

**Kontrol Verisi** sayfası:
| varis | varisId | referansFiyat | aktif |
|-------|---------|---------------|-------|
| Ankara | 1 | 200 | TRUE |
| İstanbul | 2 | 350 | FALSE |

**NOT:** Web arayüzünden CRUD yapabilirsiniz, manuel düzenlemeye gerek yok!

---

## 🔧 Geliştirme

### Proje Yapısı
```
obilet/
├── telegram-bot.js       # Webhook server + API
├── index.js              # Ana tarama scripti
├── obilet.js             # Obilet provider
├── journeys.js           # Sefer tarama
├── public/
│   └── index.html        # Web App UI
├── start-bot.bat         # Windows CMD başlatıcı
├── start-bot.ps1         # PowerShell başlatıcı
├── setup-bot-commands.js # Bot komut kaydı
├── .env                  # Çevre değişkenleri
└── package.json
```

### Teknolojiler
- **Node.js** - Runtime
- **Patchright** - Cloudflare bypass browser
- **Google Sheets API** - Veri depolama
- **Telegram Bot API** - Bot entegrasyonu
- **Telegram Web App** - UI

---

## 🐛 Sorun Giderme

### "npm start" lokal hatası
```
Gidis Niğde -> Aksaray | Hata | Tarayıcı, bağlantı veya ilerleme kaydı hatası
```
**Normal!** Windows'ta lokal Chromium hatası, VDS'de düzelir.

### "HTTP 403 Cloudflare"
Bot **patchright** kullanır. Sorun devam ederse `HEADLESS=false` deneyin.

### "SHEET_ID eksik"
`.env` dosyasını kontrol edin, tüm değişkenler eksiksiz olmalı.

---

## 📄 Lisans

MIT

---

## 🤝 Katkı

Pull request'ler kabul edilir. Büyük değişiklikler için önce issue açın.

---

## 📞 Destek

- **GitHub Issues:** [Proje Sayfası](https://github.com/Nigdeli515151/obilet-sheet-checker/issues)
- **Telegram:** Bot'ta `/yardim` komutu
