# Telegram Web App Kurulumu

Telegram içinde açılan, tarih ve şehir seçimi yapabileceğin sade bir Web UI.

## 🎨 Özellikler

- ✅ Telegram tema renkleri (Light/Dark mode otomatik)
- ✅ Tarih seçici (yarın ve sonrası)
- ✅ Şehir filtreleme (chip'lerle kolay seçim)
- ✅ Canlı özet (seçimlerin anlık önizlemesi)
- ✅ Telegram MainButton entegrasyonu
- ✅ Haptic feedback (titreşim)
- ✅ Güvenli (Telegram initData doğrulaması)

---

## 📦 Kurulum

### 1. HTTPS Gerekli!

Telegram Web App'ler **sadece HTTPS** ile çalışır. HTTP **çalışmaz!**

İki seçenek:

#### A. Cloudflare Tunnel (Ücretsiz, Kolay)

```bash
# Cloudflare Tunnel kur
wget https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64.deb
dpkg -i cloudflared-linux-amd64.deb

# Tunnel başlat (3000 portu)
cloudflared tunnel --url http://localhost:3000
```

Çıktıda şuna benzer bir URL göreceksin:
```
https://random-words-1234.trycloudflare.com
```

Bu URL'yi not al!

#### B. Domain + Let's Encrypt (Kalıcı)

```bash
# Domain'i VDS IP'sine yönlendir
# DNS: bot.yourdomain.com -> YOUR_VDS_IP

# Nginx + Certbot kur
apt install -y nginx certbot python3-certbot-nginx

# Nginx config
nano /etc/nginx/sites-available/obilet-bot
```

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
        proxy_set_header X-Real-IP $remote_addr;
        proxy_cache_bypass $http_upgrade;
    }
}
```

```bash
# Aktif et
ln -s /etc/nginx/sites-available/obilet-bot /etc/nginx/sites-enabled/
nginx -t
systemctl reload nginx

# SSL sertifikası al
certbot --nginx -d bot.yourdomain.com
```

HTTPS URL'in: `https://bot.yourdomain.com`

---

### 2. telegram-bot.js'i Güncelle

`telegram-bot.js` dosyasında şu satırı bul:

```javascript
const webAppUrl = `https://YOUR_DOMAIN_OR_IP:${PORT}`;
```

Değiştir:

```javascript
// Cloudflare Tunnel kullanıyorsan:
const webAppUrl = 'https://random-words-1234.trycloudflare.com';

// Veya kendi domain'in varsa:
const webAppUrl = 'https://bot.yourdomain.com';
```

**NOT:** Port numarası ekleme! Nginx/Cloudflare 443 portunu kullanır.

---

### 3. PM2'yi Yeniden Başlat

```bash
pm2 restart obilet-bot
pm2 logs obilet-bot
```

---

### 4. BotFather'da Web App Ayarla (Opsiyonel)

Telegram botuna menu button eklemek için:

1. [@BotFather](https://t.me/BotFather) aç
2. `/mybots` → Botunu seç → **Bot Settings** → **Menu Button**
3. **Configure menu button**
4. Button text: `🚀 Tarama Başlat`
5. URL: `https://bot.yourdomain.com` (senin HTTPS URL'in)

Şimdi botunda sol altta menu button göreceksin!

---

## 🧪 Test

### 1. Telegram Botunu Aç

```
/start
```

**Beklenen yanıt:**
```
Merhaba DEV! 👋

Obilet tarama botuna hoş geldiniz.

🎨 Web arayüzünü kullanmak için aşağıdaki butona tıklayın:
https://bot.yourdomain.com

Veya herhangi bir mesaj göndererek hızlı tarama başlatın.
```

### 2. Inline Button'a Tıkla

"🚀 Tarama Başlat" butonuna tıkla.

### 3. Web App Açılır

- 📅 Tarih seçicisi (varsayılan: yarın)
- 📍 Şehir chip'leri (Ankara, İstanbul, İzmir, ...)
- 📊 Tarama özeti (canlı güncellenir)

### 4. Şehir Seç (Opsiyonel)

İstediğin şehirlere tıkla. Tekrar tıklarsan seçim kaldırılır.

### 5. "🚀 Taramayı Başlat" Butonuna Bas

Telegram'ın ana butonu (altta mavi buton).

### 6. Sonuç

```
🚀 Başlatan: DEV | 7412439153

📅 Tarih: 21 Aralık 2026 Cumartesi
📍 Şehir: Ankara, İstanbul

Tarama başlatılıyor...
```

Birkaç dakika sonra:
```
Kontrol bitti.
Tarih: 2026-12-21
Sehir(ler): Ankara, İstanbul
...
```

---

## 🎨 Ekran Görüntüleri

### Light Mode
```
🚌 Obilet Tarama
Niğde çıkış/dönüş rotaları için fiyat taraması

📅 Tarih
[21 Ara 2026]

📍 Şehirler
[Ankara] [İstanbul] [İzmir] [Antalya] ...

📊 Tarama Özeti
Tarih: 21 Aralık 2026 Cumartesi
Şehir: Ankara, İstanbul
Referans: Google Sheets - Guzergahlar

[🚀 Taramayı Başlat]
```

### Dark Mode
Telegram'ın dark theme'ini otomatik kullanır.

---

## 🔧 Özelleştirme

### Şehir Listesini Değiştir

`public/index.html` dosyasında:

```javascript
const cities = [
    'Ankara', 'İstanbul', 'İzmir', 'Antalya', 'Bursa',
    // Buraya yeni şehirler ekle
    'Trabzon', 'Erzurum', 'Van'
];
```

### Renkleri Değiştir

Telegram tema değişkenlerini kullanıyor:

```css
background: var(--tg-theme-bg-color, #ffffff);
color: var(--tg-theme-text-color, #000000);
```

Manuel değiştirmek istersen:

```css
.chip.selected {
    background: #ff6600; /* Turuncu */
    color: white;
}
```

---

## 🐛 Hata Ayıklama

### Web App açılmıyor

```bash
# HTTPS çalışıyor mu?
curl https://bot.yourdomain.com/health

# Nginx logları
tail -f /var/log/nginx/error.log

# PM2 logları
pm2 logs obilet-bot --err
```

### "Unauthorized" hatası

Telegram initData doğrulaması başarısız. Şunları kontrol et:

1. `TELEGRAM_BOT_TOKEN` doğru mu?
2. Web App URL'si botla aynı domain'de mi?
3. HTTPS kullanılıyor mu?

### Tarama başlamıyor

```bash
# PM2 logları
pm2 logs obilet-bot

# index.js manuel test
node index.js
```

---

## 📱 Hızlı Tarama (Mesaj ile)

Web App kullanmak istemezsen, hala eski yöntemle çalışır:

```
test
```

Hızlı tarama başlar (yarın, tüm rotalar).

---

## 🔒 Güvenlik

- ✅ Telegram initData HMAC-SHA256 ile doğrulanır
- ✅ Sadece Telegram kullanıcıları erişebilir
- ✅ HTTPS zorunlu
- ✅ CORS yok (aynı domain)

---

## 🎯 Cloudflare Tunnel ile Hızlı Başlangıç

En basit yol (domain gerekmez):

```bash
# 1. Cloudflare Tunnel kur
wget https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64.deb
dpkg -i cloudflared-linux-amd64.deb

# 2. Tunnel başlat (arka planda)
nohup cloudflared tunnel --url http://localhost:3000 > cloudflare-tunnel.log 2>&1 &

# 3. URL'yi al
grep "https://" cloudflare-tunnel.log
# Çıktı: https://random-words-1234.trycloudflare.com

# 4. telegram-bot.js'e ekle
nano telegram-bot.js
# webAppUrl = 'https://random-words-1234.trycloudflare.com'

# 5. Restart
pm2 restart obilet-bot

# 6. Test et!
# Telegram'da /start
```

**Avantajlar:**
- ✅ Ücretsiz
- ✅ HTTPS otomatik
- ✅ Domain gerekmez
- ✅ 5 dakikada kurulum

**Dezavantajlar:**
- ❌ Tunnel her yeniden başlatmada farklı URL verir
- ❌ Kalıcı değil

Üretim için domain + Let's Encrypt önerilir.

---

## 📊 Karşılaştırma

| Yöntem | HTTPS | Domain Gerekli | Maliyet | Kalıcılık |
|--------|-------|----------------|---------|-----------|
| Cloudflare Tunnel | ✅ | ❌ | Ücretsiz | Geçici URL |
| Let's Encrypt | ✅ | ✅ | Domain (~$10/yıl) | Kalıcı |
| Self-signed SSL | ⚠️ | ❌ | Ücretsiz | Telegram reddeder |

---

## 🎉 Sonuç

Artık Telegram içinde güzel bir Web App arayüzün var!

**Eski:**
```
test
```

**Yeni:**
```
/start → 🚀 Tarama Başlat
→ Tarih seç
→ Şehir seç
→ Taramayı Başlat
```

Kullanıcılar için çok daha profesyonel! 🚀
