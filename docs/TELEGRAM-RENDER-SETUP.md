# Telegram → Render Direkt Tetikleme Kurulumu

**GitHub Actions'ı tamamen bypass eden, %100 ücretsiz çözüm.**

## Mimari

```
Telegram Kullanıcı
    ↓
Cloudflare Workers (ücretsiz)
    ↓
Render Web Service (ücretsiz)
    ↓
Obilet Scraper (Patchright + Chromium)
    ↓
Google Sheets
```

---

## 1. Render Environment Variables Ekle

Render Dashboard → `obilet-sheet-checker` → Environment → Add Environment Variable:

```bash
TRIGGER_SECRET=your-random-secret-token-here
```

**TRIGGER_SECRET oluştur:**
```bash
# Windows PowerShell
[System.Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes([System.Guid]::NewGuid().ToString()))

# Veya online: https://www.uuidgenerator.net/
```

**Mevcut değişkenler kontrol:**
- ✅ `GOOGLE_CREDENTIALS_JSON`
- ✅ `SHEET_ID`
- ✅ `TELEGRAM_BOT_TOKEN`
- ✅ `TELEGRAM_CHAT_ID`
- ✅ `OBILET_PROVIDER=browser`
- ✅ `OBILET_WEB_ACCESS_ALLOWED=true`
- ✅ `BROWSER_NAME=chromium`
- ✅ `HEADLESS=true`
- ✅ `RESUME=false`

---

## 2. Cloudflare Workers Güncelle

### A. Cloudflare Dashboard'a git
https://dash.cloudflare.com → Workers & Pages → `obilet-telegram-trigger`

### B. Worker kodunu değiştir

`docs/cloudflare-worker-render.js` dosyasındaki kodu kopyala ve yapıştır.

### C. Environment Variables ekle

**Settings → Variables → Add variable:**

| Variable Name | Value | Encrypt? |
|--------------|-------|----------|
| `TELEGRAM_BOT_TOKEN` | `7416878227:AAE...` (mevcut) | ✅ Yes |
| `RENDER_TRIGGER_URL` | `https://obilet-sheet-checker.onrender.com/trigger` | ❌ No |
| `RENDER_TRIGGER_SECRET` | Render'da oluşturduğun `TRIGGER_SECRET` | ✅ Yes |

**UYARI:** `RENDER_TRIGGER_SECRET`, Render'daki `TRIGGER_SECRET` ile aynı olmalı!

### D. Deploy et

**Save and Deploy**

---

## 3. Telegram Webhook Kontrol

Webhook zaten kurulu olmalı:
```
https://obilet-telegram-trigger.1kemalsenel.workers.dev/telegram-webhook
```

Kontrol:
```bash
curl https://api.telegram.org/bot<YOUR_BOT_TOKEN>/getWebhookInfo
```

Eğer webhook yok ise:
```bash
curl -X POST "https://api.telegram.org/bot<YOUR_BOT_TOKEN>/setWebhook" \
  -d "url=https://obilet-telegram-trigger.1kemalsenel.workers.dev/telegram-webhook"
```

---

## 4. Test Et

### Telegram'dan mesaj gönder:

```
Herhangi bir mesaj yaz (örn: "test")
```

### Beklenen akış:

1. **Telegram →** "🚀 Başlatan: ... Tarama başlatılıyor..."
2. **Cloudflare Workers →** Render `/trigger` endpoint'ini çağırır
3. **Render →** `index.js` main() fonksiyonunu çalıştırır
4. **Patchright →** Obilet'ten veri çeker (Cloudflare bypass)
5. **Google Sheets →** Sonuçları kaydeder
6. **Telegram →** "✅ Tarama başlatıldı! ... Sonuçlar birkaç dakika içinde yüklenecek"

### Render Logs:

```bash
# Render Dashboard → Logs sekmesinde şunları göreceksin:
{
  "event": "telegram_trigger",
  "runId": "...",
  "targetDate": "",
  "targetCity": "",
  "timestamp": "2026-12-19T..."
}

# Tarama başladığında:
Aktif şehirler: [ "istanbul", "ankara", ... ]
Taranacak rota sayısı: 350

# Sonuç:
Kontrol: 350/350
Toplam: 42 sefer
```

---

## 5. Hata Ayıklama

### "Unauthorized" hatası:
```bash
# Render'da TRIGGER_SECRET var mı?
# Cloudflare'de RENDER_TRIGGER_SECRET aynı değer mi?
```

### "Invalid JSON" hatası:
```bash
# Cloudflare Workers kodu doğru kopyalandı mı?
# Content-Type: application/json header var mı?
```

### Render uyuyor (Cold Start):
```bash
# İlk istek 15-30 saniye sürebilir (Render cold start)
# İkinci istekten itibaren anında yanıt verir
```

### Cloudflare IP blocked:
```bash
# Artık GitHub Actions kullanmıyoruz!
# Render'ın IP'si GitHub Actions'dan farklı
# Eğer Render de block olursa:
#   - HEADLESS=false dene
#   - Farklı stealth args ekle
```

---

## 6. GitHub Actions Durumu

GitHub Actions artık **kullanılmıyor**. İstersen:

### A. Workflow'u koru (manuel test için):
```bash
# GitHub Actions'da "Run workflow" butonuna tıklayarak
# hala manuel test yapabilirsin
```

### B. Cloudflare Workers'tan tamamen kaldır:
```bash
# Artık GitHub PAT token'a ihtiyaç yok
# Cloudflare'den GITHUB_PAT, GITHUB_OWNER, GITHUB_REPO,
# GITHUB_WORKFLOW_FILE değişkenlerini silebilirsin
```

---

## Avantajlar

✅ **%100 Ücretsiz:** Render Cron Job yok, sadece Web Service (ücretsiz)  
✅ **GitHub Actions Bypass:** Cloudflare IP block sorunu yok  
✅ **Anında Tetikleme:** Telegram mesajı → 1-2 saniye sonra Render başlar  
✅ **Cold Start OK:** İlk istek yavaş olsa da sonraki istekler hızlı  
✅ **Patchright:** Cloudflare bypass için stealth browser  

---

## Özet

| Eski Yöntem | Yeni Yöntem |
|-------------|-------------|
| Telegram → Cloudflare → GitHub Actions → Render | Telegram → Cloudflare → **Render** |
| GitHub Actions IP blocked (403) | ✅ Render IP farklı |
| Render Cron Job (ücretli) | ✅ Web Service (ücretsiz) |
| Karmaşık token yönetimi | ✅ Basit Bearer token |

**Telegram'dan mesaj at → 1 dakika sonra Google Sheets'te sonuçlar!** 🚀
