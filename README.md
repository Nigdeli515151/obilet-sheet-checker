# Obilet sefer denetimi
Telegram → GitHub Actions → Render akışı korunur. GitHub, Google Sheets'teki etkin Niğde rotalarını okur; Render yalnız tarihli sefer sorgusunu yapar. Sheets ve Telegram kimlik bilgileri GitHub Secrets içinde kalır. Mevcut webhook değiştirilmez.

**Durum:** Bu proje **Patchright** kullanarak Cloudflare bypass yapıyor. Playwright → Patchright geçişi tamamlandı. Chromium tarayıcısı ile `webdriver: false` sağlanarak Cloudflare challenge başarıyla aşılıyor. Test sonuçları: 200 OK, 44 journey card, `liveData: true`. [Araştırma ve test raporu](docs/REVIEW.md), [ölçüm JSON'u](docs/live-results.json).
## İzin ve sağlayıcı seçimi
Obilet'in [kullanım koşulları](https://www.obilet.com/otobus-kullanim-sartlari) 3.4–3.6 maddeleri verilerin başka sistemlerde işlenmesi ve saklanması için yazılı onay şartları içerir. HTTP 200 bu iznin yerine geçmez. Bu nedenle `OBILET_WEB_ACCESS_ALLOWED=false` varsayılandır; web sağlayıcısı izin yapılandırılana kadar ağ isteği yapmadan `WEB_PERMISSION_REQUIRED` döndürür. Bu ayar izin sağlamaz; Obilet'ten alınan iznin uygulama yapılandırmasındaki karşılığıdır.
| Mod | Davranış |
| --- | --- |
| `api` | Tercih edilen gelecekteki entegrasyon. Henüz uygulanmadı; `API_NOT_CONFIGURED` döner. Uydurma/örnek endpoint veya üçüncü kişilerin anahtarları kullanılmaz. |
| `html` | Varsayılan düşük kaynaklı Fetch + Cheerio yolu. Yalnız tarihli sayfanın gerçek sefer kartlarını kabul eder. Mevcut canlı ölçüm 403; JS ile dolan boş HTML başarı sayılmaz. |
| `browser` | Açıkça seçilirse Playwright kullanır. Cloudflare/401/403/429 durumunda durur. Otomatik tarayıcı veya proxy değişimi yoktur. |
Resmî API çalışması için Obilet'ten yetkili base URL, sürüm, kimlik doğrulama ve oturum sözleşmesi, lokasyon/sefer endpoint'leri, alan şeması, hata kodları, kota ve veri saklama izinleri alınmalıdır. Web sitesinin gözlenen dahili JSON adresi resmî partner API değildir; doğrudan çağıran bir adaptör eklenmedi.
## Dosyalar ve akış
- `index.js`, `client.js`, `verify.js`, `.github/workflows/run.yml`: mevcut Sheets/Telegram iş akışı ve GitHub OIDC istemcisi.
- `server.js`: OIDC doğrulama, JSON `/scan`, tek eşzamanlı sorgu, istek sınırları, soğuma süresi, önbellek ve JSON loglar.
- `obilet.js`: sağlayıcı seçimi, tarihli HTML ayrıştırma, genişletilmiş veri modeli.
- `journeys.js`: tarayıcıdaki gerçek listeyi bekleme, ana belge ve sefer XHR hata kontrolü.
- `browserSession.js`: mevcut tarayıcı oturum yardımcısı ayrı dosyaya taşındı; Playwright yalnız gerektiğinde yüklenir. `runtime.js` eski import yolunu destekler.
- `cache.js`: başarılı sonuçlar için TTL/LRU ve boyut sınırı.
- `diagnostics.js`: HTTP sınıflandırması, Retry-After, sınırlı yanıt okuma, TLS/ağ ayrımı.
- `probe.js`: sınırlı, salt okunur yöntem karşılaştırması; tanılama amaçlıdır, üretim tarayıcısı değildir.
`GET /health` sürecin çalıştığını gösterir; Obilet erişimi, yetki veya veri güncelliği garantisi değildir. `POST /scan` yalnız mevcut depoya ve izin verilen iş akışına ait kısa ömürlü GitHub OIDC kimliğini kabul eder. Kimlik tekrar kullanımı reddedilir. Yerel canlı sunucu başlatma koruması korunur; testler mock sunucu kullanır.
İstek gövdesi: `{"from":"393","to":"349","date":"2030-01-01"}`. Bu örnek tarih test içindir. `393` Kahramanmaraş, `349` İstanbul Avrupa seçimi canlı sayfada doğrulandı; İstanbul Anadolu aynı seçim değildir. Eski Niğde zorunluluğu sunucu doğrulamasından kaldırıldı; Sheets iş akışındaki Niğde rotaları değişmedi.
Yanıt: `{journeys: [...], meta: {runId, provider, cached, fetchedAt}}`. Önceki `partner-name`, `journey.departure`, `journey.internet-price` alanları korunur. Her kaydın `details` nesnesi:
| Alan | Kaynak/durum |
| --- | --- |
| originId, destinationId, date | Doğrulanmış sorgu |
| originCity, destinationCity | ID ile eşleşen seçili lokasyon etiketi |
| originStation, destinationStation | Sefer kartındaki otogar metni |
| company, journeyId, departureTime, price, currency | Karttaki firma, `journey-...` ID, saat ve TL fiyatı |
| durationMinutes, durationEstimated | Kartta verilen tahmini süre; gerçek varış garantisi değildir |
| seatLayout, features | Kartta mevcutsa koltuk düzeni ve özellik başlıkları |
| arrivalTime, availableSeats | Güvenilir kaynak doğrulanmadığı için `null`; indirimli koltuk sayısı toplam boş koltuk sayılmaz |
| url | Tarihli sefer arama bağlantısı; tek bileti satın alma bağlantısı değildir |
Olmayan bilgi `null` kalır. Şu an desteklenen HTML para birimi TRY'dir; farklı para birimi sessizce TL'ye çevrilmez. Dolu/ertesi gün kartları önceki davranış gibi dışarıda tutulur. Liste yokluğu, tanıtım sayfası ve bozuk fiyat boş başarıya dönüştürülmez. Tüm kartlar gerçekten dolu/ertesi gün ise filtre sonucu boş olabilir.
## Kaynak ve hata yönetimi
- Varsayılan HTTP modu tarayıcı başlatmaz. Cheerio üretim HTML ayrıştırıcısıdır; ayrıca eklenen doğrudan Undici bağımlılığı yalnız tanılama için devDependency'dir.
- Tek aktif sorgu, sorgular arasında 60 saniye; fazlası kuyrukta birikmek yerine 429 ve Retry-After alır.
- Başarılı sorgu önbelleği: 60 saniye, en fazla 50 kayıt / yaklaşık 4 MiB serileştirilmiş veri. Hatalar ve süresi dolmuş sonuçlar sunulmaz. Bellek önbelleği yeniden başlatmada silinir; çoklu instance için dağıtık önbellek uygulanmadı.
- HTTP yanıtı en fazla 4 MiB; HTTP zaman aşımı 30 saniye, tarayıcı navigasyonu 45 saniye, liste bekleme 15 saniye. Gelen istek gövdesi 512 byte ve 15 saniye ile sınırlıdır.
- 401/403/429/challenge tekrar denenmez. Bazı geçici ağ/502/503/504 hatalarında en fazla iki ek deneme (15/45 saniye). Uzun Retry-After erken tekrar yapılmadan üst katmana taşınır.
- 403/challenge sonrası 15 dakika soğuma. Bu bellek içindedir; yeniden başlatmalar arasında kalıcı değildir. Restart, erişim engelini aşmak için kullanılmamalıdır.
- Her taramada UUID; süre, Node RSS/heap, güvenli HTTP başlıkları ve hata kodları JSON loglanır. Node RSS tarayıcı alt süreçlerinin toplam belleği değildir.
- `BROWSER_SESSION_MODE=fresh` varsayılanı her seferinde geçici profil açar/siler. `persistent` yalnız belirlenen profil dizininde kalır; Render kalıcı diski olmadan deploy/restart sonrası kalıcılık garanti edilmez.
- `BROWSER_DIAGNOSTICS=true` fingerprint teşhis raporunu açar; fingerprint değiştirilmez. `BROWSER_BLOCK_MEDIA=true` isteğe bağlı resim/font/medya azaltımıdır; JS/XHR engellenmez. Canlı etkisi ölçülmedi, varsayılan kapalıdır.
- Profiller, oturumlar, ekran görüntüleri, yerel raporlar ve sırlar git dışında tutulur. JSON loglarına cookie, Authorization veya yanıt gövdesi yazılmaz.
## Kurulum ve test
Node.js 22.19 veya üstü:
```sh
npm ci --ignore-scripts --no-audit --no-fund
npm test
npx patchright install chromium
```
**Not:** Playwright yerine **Patchright** kullanılmaktadır. Patchright, Cloudflare bypass için gerekli stealth özelliklerini içerir. Sadece Chromium desteklenmektedir.

Testler için `TEST_BROWSERS=chromium` ve `HEADLESS=true` ortam değişkenlerini ayarlayıp `npm test` çalıştırın. Testler gerçek Obilet, Sheets veya Telegram'a bağlanmaz. `.github/workflows/test.yml` Linux/Node 22 testlerini ve Docker build/import kontrolünü çalıştırır.
Tanılama komutu, yalnız bu araştırma için doğrulanmış rotayı kabul eder:
```sh
npm run probe -- https://www.obilet.com/seferler/393-349/2026-12-20
```
Tarihi geçerli bir seyahat tarihiyle değiştirin. `PROBE_METHODS` virgülle ayrılmış yöntem listesidir. Örnek: `Firefox,WebKit`. Her yöntem bir kez çalışır; challenge çözme veya retry yapmaz. Sonuçlar `reports/` altında JSON'dur ve git dışında kalır. Cheerio bir HTTP istemcisi değildir; karşılaştırmada Fetch ile alınan HTML'i ayrıştırır. Yerel sonuçlar Render/GitHub IP sonuçları olarak etiketlenmez.
## Render
Dockerfile Node 22 kullanır, root olmayan kullanıcıyla `server.js` başlatır. **Patchright** Chromium kurulur ve çalışır. Sadece Chromium desteklenmektedir. İzinli HTTP/API modunda tarayıcı başlatılmaz.
`.env.example` açıklamaları içerir, otomatik okunmaz. Render env ayarları kullanılır. `render.yaml` otomatik deploy'u kapalı tutar ve web kullanım iznini kapalı başlatır. Yeni ayarlar mevcut servise bu PR ile otomatik uygulanmaz.
İnceleme sırasında gerçek servis `codex/obilet-chrome` dalının `61a8a8c` commit'ini kullanıyordu; `main` üzerindeki kod aynı değildi. Bu PR `main` hedeflidir. İnceleme/izin sonrası dağıtımda seçilecek dal ve commit açıkça doğrulanmalıdır. Bu çalışma servisi dağıtmadı, yeniden başlatmadı veya ortam değişkenlerini değiştirmedi.


---

## 🚀 Render Deployment

### Gereksinimler
- GitHub repo: https://github.com/Nigdeli515151/obilet-sheet-checker
- Render hesabı: https://dashboard.render.com
- Google Service Account credentials
- Telegram Bot token

### Deployment Adımları

1. **Render Dashboard'a gidin**: https://dashboard.render.com

2. **Mevcut servisi bulun**: `obilet-sheet-checker`

3. **Settings sekmesinde kontrol edin**:
   - **Branch**: `main` olmalı
   - **Dockerfile Path**: `./Dockerfile`
   - **Auto-Deploy**: İstediğiniz ayar (Manuel veya Otomatik)

4. **Environment Variables ekleyin/güncelleyin** (Environment sekmesi):
   ```
   GOOGLE_CREDENTIALS_JSON=<Google Service Account JSON - tam içerik>
   SHEET_ID=<Google Sheets ID>
   TELEGRAM_BOT_TOKEN=<Bot token>
   TELEGRAM_CHAT_ID=<Chat ID>
   ```

5. **Manuel Deploy**:
   - Ana sayfada **"Manual Deploy"** butonuna tıklayın
   - **"Deploy latest commit"** seçin
   - Build sürecini **Logs** sekmesinden takip edin

6. **Build Süresi**: İlk deploy ~5-10 dakika sürebilir
   - Chromium indirme
   - Sistem kütüphaneleri kurulumu
   - Node dependencies

7. **Health Check**: Deploy tamamlandıktan sonra test edin
   ```bash
   curl https://your-app-name.onrender.com/health
   ```

### Sorun Giderme

**Build hatası alırsanız**:
- Logs'da `npx patchright install chromium` başarılı mı?
- Sistem kütüphaneleri kuruldu mu? (libnss3, libnspr4, vb.)

**401 hatası alırsanız**:
- Environment variables eksiksiz mi kontrol edin
- Google credentials JSON tek satırda mı?

**Out of Memory hatası**:
- Render Free tier 512MB RAM
- Chromium + Node.js ~400-500MB kullanıyor
- Plan upgrade gerekebilir

### GitHub Actions için Secrets

GitHub repo → Settings → Secrets and variables → Actions:
- `GOOGLE_CREDENTIALS_JSON`
- `SHEET_ID`
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`

**NOT**: GitHub Secrets ve Render Environment Variables ayrıdır, her ikisine de eklenmeli!
