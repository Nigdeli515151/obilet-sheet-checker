# Obilet Bus Journey Price Checker

Telegram bot ile kontrol edilen, Google Sheets'e yazan Obilet otobüs seferi fiyat takip botu.

## 🎯 Özellikler

- **Telegram Bot:** Telegram'dan mesaj göndererek taramayı başlat
- **Web App UI:** Telegram içinde açılan modern arayüz (tarih/şehir seçimi)
- **Cloudflare Bypass:** Patchright ile Cloudflare korumasını aş
- **Google Sheets:** Sonuçları otomatik olarak Google Sheets'e kaydet
- **VDS Deployment:** Kendi sunucunda çalıştır, tam kontrol
- **Niğde Rotaları:** Niğde'den çıkış-dönüş rotalarını tara
- **Fiyat Filtresi:** Referans fiyatın altındaki seferleri bul

## 📋 Gereksinimler

- Ubuntu/Debian VDS (en az 2 GB RAM)
- Node.js 20+
- Chromium + sistem paketleri
- Google Cloud Service Account
- Telegram Bot Token

## 🚀 Hızlı Başlangıç

### 1. Proje Kurulumu

```bash
# Proje klasörünü oluştur
mkdir -p /opt/obilet-bot
cd /opt/obilet-bot

# Projeyi klonla
git clone https://github.com/Nigdeli515151/obilet-sheet-checker.git .

# Paketleri kur
npm install
```

### 2. Environment Variables

`.env` dosyası oluştur:

```bash
GOOGLE_CREDENTIALS_JSON='{"type":"service_account",...}'
SHEET_ID=your_google_sheet_id
TELEGRAM_BOT_TOKEN=your_telegram_bot_token
TELEGRAM_CHAT_ID=your_chat_id
BOT_PORT=3000
OBILET_PROVIDER=browser
BROWSER_NAME=chromium
HEADLESS=true
RESUME=false
```

### 3. Manuel Test

```bash
node index.js
```

### 4. Telegram Bot Başlat

```bash
# PM2 kur
npm install -g pm2

# Bot'u başlat
pm2 start telegram-bot.js --name obilet-bot
pm2 save

# Otomatik başlatma
pm2 startup
```

### 5. Telegram Webhook Ayarla

```bash
curl -X POST "https://api.telegram.org/bot<TOKEN>/setWebhook" \
  -d "url=http://YOUR_VDS_IP:3000/webhook"
```

## 📖 Detaylı Kurulum

Tüm adımlar için: [VDS-KURULUM.md](./VDS-KURULUM.md)

## 🏗️ Mimari

```
Telegram Kullanıcı
    ↓
VDS (telegram-bot.js)
    ↓
index.js (main tarama)
    ↓
Patchright (Chromium + stealth)
    ↓
Obilet.com
    ↓
Google Sheets API
```

## 📂 Dosya Yapısı

```
.
├── index.js              # Ana tarama scripti
├── telegram-bot.js       # Telegram webhook + Web App sunucusu
├── public/
│   └── index.html        # Web App arayüzü (Telegram içinde açılır)
├── obilet.js             # Obilet provider (browser/API)
├── browserSession.js     # Patchright browser session
├── journeys.js           # Sefer fetch ve parse
├── runtime.js            # Progress management
├── cache.js              # Journey cache
├── diagnostics.js        # Hata ayıklama
├── verify.js             # Test ve doğrulama
├── package.json          # npm bağımlılıkları
├── .env                  # Environment variables (kendin oluştur)
├── VDS-KURULUM.md        # Detaylı kurulum rehberi
├── WEB-APP-KURULUM.md    # Web App (HTTPS) kurulum rehberi
└── README.md             # Bu dosya
```

## 🔧 Kullanım

### Telegram Web App (Önerilen)

Telegram botunda `/start` yazın ve "🚀 Tarama Başlat" butonuna tıklayın.

Web App açılır:
- 📅 Tarih seçin (varsayılan: yarın)
- 📍 Şehir seçin (chip'lere tıklayarak, opsiyonel)
- 🚀 "Taramayı Başlat" butonuna basın

**Kurulum:** [WEB-APP-KURULUM.md](./WEB-APP-KURULUM.md)

### Hızlı Tarama (Mesaj ile)

Telegram botuna herhangi bir mesaj yaz:

```
test
```

Bot yanıt verir:

```
🚀 Başlatan: DEV | 7412439153

Tarama başlatılıyor...
```

Birkaç dakika sonra:

```
Kontrol bitti.
Tarih: 2026-12-21
Son kontrol: 20.12.2026 10:30:45

Metro Turizm
- Gidis | Niğde -> Ankara | 08:30 | 180 TL
- Donus | Ankara -> Niğde | 18:00 | 190 TL

Kamil Koç
- Gidis | Niğde -> Istanbul | 09:00 | 350 TL
```

### Manuel Çalıştır

```bash
node index.js
```

### Şehir Filtresi

Sadece belirli şehirleri tara:

```bash
export TARGET_CITY="ankara,istanbul"
node index.js
```

### Tarih Belirle

Farklı bir tarih için:

```bash
export TARGET_DATE="2026-12-25"
node index.js
```

## 🔍 Google Sheets Yapısı

### Guzergahlar Sayfası (Input)

| Varis | VarisID | ReferansFiyat | Aktif |
|-------|---------|---------------|-------|
| Ankara | 1 | 200 | true |
| İstanbul | 2 | 400 | true |
| İzmir | 60 | 350 | false |

### Farkli_Fiyatlar Sayfası (Output)

| Firma | Yon | Guzergah | Tarih | Saat | Fiyat | SonKontrol |
|-------|-----|----------|-------|------|-------|------------|
| Metro | Gidis | Niğde -> Ankara | 2026-12-21 | 08:30 | 180 | 20.12.2026... |

### Debug Sayfası

Tarama sürecinin gerçek zamanlı takibi.

## 🛠️ Bakım

### Logları İzle

```bash
pm2 logs obilet-bot
```

### Bot'u Yeniden Başlat

```bash
pm2 restart obilet-bot
```

### Proje Güncelle

```bash
cd /opt/obilet-bot
git pull
npm install
pm2 restart obilet-bot
```

## 🐛 Hata Ayıklama

### Bot yanıt vermiyor

```bash
pm2 logs obilet-bot --err
pm2 restart obilet-bot
```

### Chromium hatası

```bash
# Eksik bağımlılıkları kontrol et
apt install -y libnss3 libnspr4 libatk1.0-0 libatk-bridge2.0-0 \
  libcups2 libdrm2 libxkbcommon0 libxcomposite1 libxdamage1 \
  libxfixes3 libxrandr2 libgbm1 libpango-1.0-0 libasound2
```

### Google Sheets hatası

```bash
# Service account yetkilerini kontrol et
# Sheets'e Editor yetkisi gerekli
```

## 📊 Test

```bash
npm test
```

## 🔐 Güvenlik

- `.env` dosyasını **asla** git'e commit etme
- VDS firewall'unda sadece gerekli portları aç (3000, 22, 80, 443)
- SSH için key-based authentication kullan
- PM2'yi root yerine ayrı bir user ile çalıştır (opsiyonel)

## 📝 Lisans

MIT

## 🤝 Katkıda Bulunma

Pull request'ler kabul edilir. Büyük değişiklikler için önce issue açın.

## 💬 Destek

Sorunlar için GitHub Issues kullanın.

---

**Not:** Bu proje sadece fiyat takibi içindir. Obilet.com'un kullanım şartlarına uygun kullanın.
