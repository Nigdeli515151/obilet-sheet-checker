# VDS Kurulum Rehberi

Bu rehber, Obilet tarama botunu Ubuntu/Debian VDS üzerine kurmak için tüm adımları içerir.

## Sistem Gereksinimleri

- Ubuntu 20.04+ veya Debian 11+
- En az 2 GB RAM
- En az 10 GB disk alanı
- Root veya sudo yetkisi

---

## 1. VDS'e Bağlan

```bash
ssh root@YOUR_VDS_IP
```

---

## 2. Sistem Güncellemesi

```bash
apt update && apt upgrade -y
```

---

## 3. Node.js Kurulumu (v20)

```bash
# NodeSource repository ekle
curl -fsSL https://deb.nodesource.com/setup_20.x | bash -

# Node.js kur
apt install -y nodejs

# Versiyonu kontrol et
node --version  # v20.x.x olmalı
npm --version
```

---

## 4. Chromium ve Bağımlılıklar

Patchright için gerekli sistem paketleri:

```bash
apt install -y \
  chromium \
  chromium-driver \
  libnss3 \
  libnspr4 \
  libatk1.0-0 \
  libatk-bridge2.0-0 \
  libcups2 \
  libdrm2 \
  libdbus-1-3 \
  libxkbcommon0 \
  libxcomposite1 \
  libxdamage1 \
  libxfixes3 \
  libxrandr2 \
  libgbm1 \
  libpango-1.0-0 \
  libcairo2 \
  libasound2 \
  libatspi2.0-0 \
  libxshmfence1
```

---

## 5. Git Kurulumu

```bash
apt install -y git
```

---

## 6. Proje Klasörünü Oluştur

```bash
mkdir -p /opt/obilet-bot
cd /opt/obilet-bot
```

---

## 7. Projeyi GitHub'dan Klonla

```bash
git clone https://github.com/Nigdeli515151/obilet-sheet-checker.git .
```

Veya dosyaları manuel olarak yükle (SFTP ile).

---

## 8. npm Paketlerini Kur

```bash
npm install
```

**Önemli:** Patchright otomatik olarak Chromium'u indirecek. Bu 5-10 dakika sürebilir.

---

## 9. Environment Variables (.env)

`.env` dosyası oluştur:

```bash
nano .env
```

Aşağıdaki içeriği yapıştır ve değerleri doldur:

```bash
# Google Sheets API
GOOGLE_CREDENTIALS_JSON='{"type":"service_account","project_id":"...","private_key":"...","client_email":"..."}'
SHEET_ID=YOUR_GOOGLE_SHEET_ID

# Telegram Bot
TELEGRAM_BOT_TOKEN=7416878227:AAE...
TELEGRAM_CHAT_ID=7412439153

# Telegram Bot Webhook Port
BOT_PORT=3000

# Obilet Provider (browser kullan)
OBILET_PROVIDER=browser
OBILET_WEB_ACCESS_ALLOWED=true
BROWSER_NAME=chromium
HEADLESS=true

# Resume (ilerleme kaydı)
RESUME=false

# Target Date (boş = yarın)
TARGET_DATE=

# Target City (boş = tüm aktifler, virgülle ayır: "ankara,istanbul")
TARGET_CITY=
```

**Kaydet ve çık:** `CTRL+X`, `Y`, `ENTER`

---

## 10. Test: Manuel Çalıştır

```bash
node index.js
```

**Beklenen çıktı:**
```
Aktif şehirler: [ 'istanbul', 'ankara', ... ]
Taranacak rota sayısı: 350
...
Kontrol: 350/350
Tamamlandi.
```

**Hata varsa:**
- `.env` dosyasındaki değerleri kontrol et
- `GOOGLE_CREDENTIALS_JSON` doğru formatta mı?
- `SHEET_ID` doğru mu?

---

## 11. Telegram Bot Webhook Sunucusunu Başlat

### A. PM2 Kur (Process Manager)

```bash
npm install -g pm2
```

### B. Bot'u PM2 ile Başlat

```bash
pm2 start telegram-bot.js --name obilet-bot
```

### C. PM2 Otomatik Başlatma

```bash
pm2 startup
pm2 save
```

### D. Sunucuyu Kontrol Et

```bash
pm2 status
pm2 logs obilet-bot
```

**Çıktı:**
```
Telegram Bot Webhook Sunucusu Başladı
Port: 3000
Webhook URL: http://YOUR_VDS_IP:3000/webhook
```

---

## 12. Firewall Ayarları

Port 3000'i dışarıya aç:

```bash
# UFW kullanıyorsan
ufw allow 3000/tcp

# Veya VDS sağlayıcının firewall panelinden 3000 portunu aç
```

---

## 13. Telegram Webhook Ayarla

Webhook URL'ini Telegram'a kaydet:

```bash
curl -X POST "https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/setWebhook" \
  -d "url=http://YOUR_VDS_IP:3000/webhook"
```

**Başarılı yanıt:**
```json
{"ok":true,"result":true,"description":"Webhook was set"}
```

**Webhook kontrol:**
```bash
curl "https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/getWebhookInfo"
```

---

## 14. Test Et!

Telegram botuna herhangi bir mesaj yaz (örn: "test").

**VDS logları:**
```bash
pm2 logs obilet-bot
```

**Beklenen akış:**
1. Telegram mesajı gelir
2. `telegram-bot.js` mesajı alır
3. `index.js` çalışır
4. Patchright Obilet'i tarar
5. Sonuçlar Google Sheets'e yüklenir
6. Telegram'a bildirim gider

---

## 15. SSL/HTTPS (Opsiyonel ama Önerilen)

Telegram webhook'ları için HTTPS önerilir. Nginx + Let's Encrypt kullanabilirsiniz:

### A. Nginx Kur

```bash
apt install -y nginx certbot python3-certbot-nginx
```

### B. Domain'i VDS IP'sine Yönlendir

DNS ayarlarından `bot.yourdomain.com` → `YOUR_VDS_IP`

### C. Nginx Config

```bash
nano /etc/nginx/sites-available/obilet-bot
```

İçerik:
```nginx
server {
    listen 80;
    server_name bot.yourdomain.com;

    location / {
        proxy_pass http://localhost:3000;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection 'upgrade';
        proxy_set_header Host $host;
        proxy_cache_bypass $http_upgrade;
    }
}
```

Aktif et:
```bash
ln -s /etc/nginx/sites-available/obilet-bot /etc/nginx/sites-enabled/
nginx -t
systemctl reload nginx
```

### D. SSL Sertifikası Al

```bash
certbot --nginx -d bot.yourdomain.com
```

### E. Telegram Webhook'u HTTPS'e Güncelle

```bash
curl -X POST "https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/setWebhook" \
  -d "url=https://bot.yourdomain.com/webhook"
```

---

## 16. Bakım Komutları

### Bot'u Durdur
```bash
pm2 stop obilet-bot
```

### Bot'u Başlat
```bash
pm2 start obilet-bot
```

### Bot'u Yeniden Başlat
```bash
pm2 restart obilet-bot
```

### Logları İzle
```bash
pm2 logs obilet-bot --lines 100
```

### Proje Güncelleme
```bash
cd /opt/obilet-bot
git pull
npm install
pm2 restart obilet-bot
```

---

## 17. Hata Ayıklama

### Bot yanıt vermiyor:
```bash
pm2 logs obilet-bot --err
```

### Port zaten kullanılıyor:
```bash
# Hangi process 3000 portunu kullanıyor?
lsof -i :3000

# Process'i öldür
kill -9 <PID>

# PM2'yi yeniden başlat
pm2 restart obilet-bot
```

### Chromium çalışmıyor:
```bash
# Eksik bağımlılıkları kontrol et
ldd /root/.cache/ms-playwright/chromium-*/chrome-linux/chrome | grep "not found"

# Eksik paketleri kur
apt install -y <missing-package>
```

### Google Sheets hatası:
```bash
# GOOGLE_CREDENTIALS_JSON valid JSON mi?
node -e "console.log(JSON.parse(process.env.GOOGLE_CREDENTIALS_JSON))"

# Service account'a Sheets editör yetkisi verildi mi?
```

---

## Özet

| Özellik | Değer |
|---------|-------|
| **Platform** | VDS (Ubuntu/Debian) |
| **Port** | 3000 (değiştirilebilir) |
| **Process Manager** | PM2 |
| **Browser** | Patchright + Chromium |
| **Telegram** | Webhook (HTTP veya HTTPS) |
| **Maliyet** | VDS maliyeti (aylık ~$5-10) |

**Avantajlar:**
- ✅ Tamamen kontrol senin elinde
- ✅ Cloudflare bypass (Patchright)
- ✅ Sınırsız tarama
- ✅ Hızlı yanıt süreleri
- ✅ GitHub Actions veya Render'a bağımlı değil

**Telegram'dan mesaj at → 1 dakika sonra sonuçlar Google Sheets'te!** 🚀
