# Web JSON canlı test sonucu — 19 Aralık 2026

## Uygulama ve çevrimdışı doğrulama

- Dal: `codex/obilet-web-json`; test edilen commit: `e4e73787ecc8c53d11170c659c7e32740386d325`.
- `web-json` sağlayıcısı Node Fetch ile POST, application/json ve `{}` gövdesini kullanır.
- Yalnız istenen kalkış günündeki seferler döner. Gece yolculuklarının ertesi gün varışı korunur.
- Oturum cookie/token bilgileri kopyalanmaz. 403/429/challenge sonrasında farklı istemciye geçilmez.
- Tam paket: 30/30 test (Chromium, Firefox, WebKit fixture testleri dahil).
- Son sağlayıcı/log değişikliği: Node 22 ile 23/23 sağlayıcı testi.
- Ozon koruma denetimi: 48 öğe, 0 sorun. Yeni bağımlılık yok.

## Tarayıcı sonucu

Kahramanmaraş–İstanbul Avrupa, 20 Aralık 2026:
`POST /json/journeys/393-349/2026-12-20`, gövde `{}`.
Chrome Console: HTTP 200, 598 ms, 44 kayıt. Yanıt 20 ve 21 Aralık kalkışlarını
birlikte içerdiğinden tarih filtresi gereklidir. Bu mevcut tarayıcı oturumu
sonucudur; resmî B2B API veya Render erişimi kanıtı değildir.

## Render sonucu

- Test deploy: `dep-dcjdu4l6e07s73ck1s80`, canlıya geçiş 19:47:10 UTC.
- Sağlık: HTTP 200, 406 ms.
- Mevcut main iş akışının salt okunur `verify_only` çalışması kullanıldı:
  https://github.com/Nigdeli515151/obilet-sheet-checker/actions/runs/50529968479
- Test işi: `155919667754`. Telegram ve Sheets bağlantıları başarılı; mesaj ve tablo yazması yapılmadı.
- Bu iş akışı Sheets'teki ilk rotayı seçti: `POST /json/journeys/398-414/2026-12-20`.
  Kahramanmaraş rotası Render'da ayrıca test edilmedi; kimlik doğrulama izinleri değiştirilmedi.
- 19:47:30 UTC: HTTP 403, `ACCESS_DENIED`, `content-type: application/json`,
  `server: cloudflare`, `cf-ray: a6c8eb64bcaaafea-FRA`, `cf-mitigated` yok.
- Challenge ve CAPTCHA işaretleri görülmedi. Bu nedenle kesin IP kısıtlaması,
  oturum eksikliği veya WAF kuralı teşhisi konulamaz.
- Toplam tarama süresi 527 ms; Node RSS 83.931.136 byte (yaklaşık 80 MiB).
- Başarılı JSON veri alımı olmadı; tek istekten sonra duruldu.

Çalışma koşulu karşılanmadığından PR açılmadı. Render kaynak dalı tekrar main,
sağlayıcı ayarı tekrar html yapıldı; önceki sürüme dönüş dağıtımı başlatıldı.
Web kullanım izni ayarı kullanıcının önceki onayı doğrultusunda açık kaldı.

