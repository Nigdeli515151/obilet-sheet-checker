# 🚌 Obilet Control Panel

Modern web arayüzü ile Niğde çıkışlı otobüs seferlerini otomatik tarayan sistem. Google Sheets senkronizasyonu ve Telegram bildirimleri.

---

## ✨ Özellikler

- 🌐 **Modern Web UI** - Emojisiz, iconlu, sade ve premium tasarım
- 🚀 **Otomatik Tarayıcı** - Bot başlatınca web arayüzü otomatik açılır
- 📊 **Google Sheets Sync** - CRUD API ile tam entegrasyon
- 🔔 **Telegram Bildirimleri** - Tarama sonuçları otomatik bildirim olarak gelir
- 🔄 **Dinamik Şehir Listesi** - Hardcoded yok, güzergahlardan otomatik
- 🛡️ **Cloudflare Bypass** - Patchright ile otomatik aşım
- 🔁 **Auto Restart** - Crash durumunda otomatik başlatma (start-bot.bat/ps1)
- 📱 **Responsive** - Mobil ve masaüstü uyumlu

---

## 🎨 Tasarım

- **Font:** Inter (Google Fonts)
- **İkonlar:** SVG inline (Feather Icons style)
- **Renkler:** Modern, sade, accessibility uyumlu
- **Layout:** Sidebar + Main content
- **Sayfalar:** Dashboard, Tarama, Güzergahlar, Ayarlar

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

### 🖥️ Bot Başlatma

**Windows CMD:**
```cmd
start-bot.bat
```

**PowerShell:**
```powershell
.\start-bot.ps1
```

**Manuel:**
```bash
npm run bot
```

**İşleyiş:**
1. ✅ Bot başlatılır
2. 🌐 2 saniye sonra tarayıcı otomatik açılır (`http://localhost:3000`)
3. 📊 Web arayüzünden tarama başlatılır
4. 🔔 Sonuçlar Telegram'a bildirim olarak gelir

**Özellikler:**
- ✅ Otomatik restart (crash durumunda)
- ✅ Gereksinim kontrolleri
- ✅ Basit kullanım
- ✅ Tarayıcı otomatik açılır

**Detaylı kurulum:** [VDS-KURULUM.md](./VDS-KURULUM.md)

---

### 🧪 Yerel Test
```bash
npm start  # Bir kere çalışır (tarama testi - lokal Chromium hatası normal)
npm run bot  # Web UI server başlatır + tarayıcı açar
```

**NOT:** `npm start` lokal Windows'ta Chromium hatası verecektir (normal), VDS'de çalışacaktır.

---

## 📱 Telegram Komutları

**Artık Telegram komutları yok!** Tüm işlemler web arayüzünden yapılır.

Telegram sadece **bildirim** için kullanılır:
- ✅ Tarama başladığında bildirim
- ✅ Tarama tamamlandığında bildirim
- ✅ Uygun fiyatlı sefer bulunduğunda bildirim
- ❌ Hata durumunda bildirim

---

## 🌐 Web Arayüzü

### Dashboard
- 📊 İstatistikler (Toplam/Aktif güzergah, son tarama)
- 🚀 Hızlı işlemler
- 📋 Son tarama sonuçları

### Tarama Sayfası
- 📅 Tarih seçimi
- 📍 Dinamik şehir listesi (güzergahlardan)
- 📊 Tarama özeti
- 🚀 Tek tıkla tarama başlat

### Güzergahlar Sayfası
- ➕ Yeni güzergah ekle
- ✏️ Güzergah düzenle
- 🗑️ Güzergah sil
- ✅/❌ Aktif/Pasif durumu değiştir
- 📋 Tablo görünümü

### Ayarlar Sayfası
- 📱 Telegram bildirim ayarları
- 💾 Google Sheets bilgisi
- ℹ️ Sistem bilgisi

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

### Web arayüzü açılmıyor
```bash
# Manuel olarak başlat
npm run bot

# Tarayıcıda aç
http://localhost:3000
```

### Telegram bildirimleri gelmiyor
1. `.env` dosyasında `TELEGRAM_BOT_TOKEN` ve `TELEGRAM_CHAT_ID` doğru mu?
2. Chat ID'nizi [@userinfobot](https://t.me/userinfobot) ile kontrol edin
3. Bot'a `/start` mesajı gönderin (ilk kurulumda gerekli)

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
