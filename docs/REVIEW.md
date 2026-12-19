# İnceleme ve ölçüm raporu — 19 Aralık 2026

## Sonuç

Yerel isteklere gelen 403 için doğrudan kanıt `server: cloudflare`, `cf-mitigated: challenge` ve challenge HTML'idir. Bu kanıt Cloudflare doğrulamasını gösterir; hangi WAF/bot kuralının tetiklendiğini veya Render IP blok listesini kanıtlamaz. Firefox/WebKit'in tek ölçümde başarılı olması üretimde sürdürülebilirlik garantisi değildir: sonraki Firefox denemesi de 403 aldı.

API/B2B erişimi olmadığı kullanıcı tarafından doğrulandı. Kullanım izni ve güncel resmî API sözleşmesi olmadan çalışır partner API entegrasyonu iddia edilmiyor. PR erişim tanılamasını, veri modelini, sağlayıcı ayrımını, testleri ve güvenli hata davranışını hazırlar; canlı üretim erişimi çözülmüş değildir.

## İncelenen proje

Başlangıç main commit: `9c5895e3ff05a160b8a5fffb3ebe2c64ecdaff73`.
Kökteki tüm kaynak dosyaları, package/lock, Dockerfile, render.yaml, ignore dosyaları, README ve `.github/workflows/run.yml` incelendi.

Akış: Telegram tetikleyicisi → GitHub Actions → OIDC kimlikli Render `/scan` → Chromium ile Obilet sayfası → GitHub'da fiyat filtresi, Sheets ve Telegram.

Bulgular:

1. Render main'i değil `codex/obilet-chrome` dalındaki `61a8a8c` sürümünü çalıştırıyor. Otomatik deploy kapalı. Dolayısıyla main'e eklenmiş tanılama kodu canlıda yok.
2. Render kaydı 2026-12-19 18:31:47 UTC'de `Sefer sorgusu tamamlanamadı 403 Error` içeriyor; ayrıntılı başlık/gövde yok. Render'daki bu olayın spesifik WAF nedeni kesinleştirilemedi.
3. Önceki sunucu `398` (Niğde) içermeyen rotaları 400 ile reddediyordu. Kahramanmaraş–İstanbul testi bu yüzden ayrı tanılama ile yapıldı; yeni doğrulama genel rotaları kabul eder.
4. browserSession içindeki kapsamlı `goto` analizi gerçek sorgu yolunda kullanılmıyordu. Gerçek `fetchJourneys` yoluna ana belge, JSON yanıtı ve JS/ağ yükleme teşhisi eklendi.
5. İmza/issuer/audience/repository/workflow/ref doğrulaması, tek kullanımlık kimlik, Sheets fiyat filtresi, geçici ilerleme ve hata halinde eski fiyat tablosunu koruma davranışı korundu.
6. Mevcut Sheets yazımı clear + update olarak iki ayrı işlemdir; atomik değildir. Bu PR bu bağımsız davranışı değiştirmedi. Sheets/Telegram gerçek hesaplarıyla uçtan uca test yapılmadı.

## Canlı karşılaştırma

Ortam: yerel Windows, Node v26.13.0, Playwright 1.66.1. Tarih: 20 Aralık 2026. Rota: Kahramanmaraş (`393`) → İstanbul Avrupa (`349`). ID ve etiketler Obilet'in [güzergâh sayfasındaki](https://www.obilet.com/otobus-bileti/kahramanmaras-istanbul) seçili alanlarda doğrulandı.

| Yöntem | HTTP | Süre | Sonuç |
| --- | --- | --- | --- |
| Node Fetch | 403 | 255 ms | Cloudflare challenge; sefer yok |
| Undici | 403 | 81 ms | Cloudflare challenge; sefer yok |
| Cheerio + Fetch | 403 | 71 ms | Challenge HTML; sefer yok |
| Yetkili JSON API | — | — | API/B2B yetkisi ve teknik sözleşme yok; çalıştırılmadı |
| Chromium | 403 | 3179 ms | Cloudflare challenge; sefer yok |
| Firefox | 200 | 7082 ms | Liste beklenince 44 DOM kartı |
| WebKit | 200 | 4757 ms | Liste beklenince 44 DOM kartı |

HTTP süreleri ağ + gövde + ayrıştırma; tarayıcı süreleri başlatma + navigasyon + liste bekleme dahil toplamdır. Bunlar tekil ölçümlerdir; istatistiksel hız kıyaslaması değildir. İlk Firefox/WebKit denemeleri load olayı anında kart bulamadı; gerçek liste koşulunu bekleyince bulundu. 19:05 UTC'deki sonraki Firefox browserSession denemesi 403/challenge verdi; yeniden denenmedi. Yeni parser ile canlı normalize fiyat doğrulaması tamamlanamadı. Sentetik kart testleri geçti. Ham araştırma raporlarının yalnız hassas olmayan özeti [live-results.json](live-results.json) dosyasındadır.

## Web mimarisi ve adresler

[SEO güzergâh sayfası](https://www.obilet.com/otobus-bileti/kahramanmaras-istanbul), geçmiş fiyat ve sefer özetini HTML'de sunuyor. Sayfa, fiyatların son 24 saat içindeki görüntülemelere dayandığını belirtir; bu veri tarihli canlı fiyat yerine kullanılmaz.

Tarihli sayfanın ilk HTML'inde `#list` boş, sefer şablonları mevcut. `Mobile/dist/pages/common.js` ve `journey-index.js` yükleniyor. JavaScript çalıştıktan sonra seferler XHR/Fetch JSON yanıtıyla DOM'a ekleniyor. SSR görülebilen kabuk ve tanıtım içeriği vardır; canlı listenin SSR'de hazır olduğu doğrulanmadı.

| Gözlenen yol | Metot / parametre | Yanıt / statü |
| --- | --- | --- |
| `/otobus-bileti/kahramanmaras-istanbul` | GET; slug | HTML; tanıtım/geçmiş fiyatlar |
| `/seferler/393-349/2026-12-20` | GET; kalkış-varış ID ve ISO tarih path içinde | HTML kabuk veya Cloudflare challenge |
| `/json/journeys/393-349/2026-12-20` | Tarayıcının doğal POST isteği; aynı ID/tarih path içinde, gözlemde body boş | `application/json`; üstte `journeys` dizisi (44), `sunDirections`, `flightSummary`, `seaSummary`, `alternate-routes`, `banners`, `suggested-journeys`, `carPoolingSummary`, `listing-popups` |

Son satır sadece tarayıcı ağ gözlemidir; açık, belgelenmiş, kullanım yetkisi verilmiş API olarak kabul edilmez. İstek cookie değerleri/kimlikleri saklanmadı; endpoint doğrudan replay edilmedi. Kullanımına izin verilmiş resmî partner endpoint/metot/parametre/yanıt sözleşmesi bu araştırmada doğrulanamadı.

## API/B2B ve açık kaynak araştırması

[Rekabet Kurumu açıklaması](https://www.rekabet.gov.tr/Dosya/obilet-nihai-karar-20230817165114087.pdf), API bağlantısı/teknik hizmet ve B2B dağıtım modellerine ilişkin taahhütleri açıklar. Bu bir API teknik dokümanı ya da erişim izni değildir. Partnerlikte güncel sözleşme, ilgili taşıyıcı kapsamı, kimlik doğrulama ve kota Obilet'ten doğrulanmalıdır.

[Tomakin/OBilet](https://github.com/Tomakin/OBilet) bir case study; backend oturum/device ID yönetimi ve getbuslocations/getbusjourneys akışını anlatır. [ardansisman/BasicJourneyQueryObiletAPI](https://github.com/ardansisman/BasicJourneyQueryObiletAPI), .NET 5/Redis örneğidir. Bunlar üretim erişimi ve güncel endpoint geçerliliğini kanıtlamaz; URL veya anahtarları projeye taşınmadı. Güncel resmî doküman yerine üçüncü taraf örneğine dayanılmadı.

Obilet'in [kullanım koşulları](https://www.obilet.com/otobus-kullanim-sartlari) 3.4–3.6 maddelerinde yazılı veri kullanım izni koşulları yer alır. Bu sebeple yeni üretim sağlayıcısı izin tanımı olmadan dış istek yapmaz. B2B erişimi sağlandığında API adaptörü gerçek dokümana göre ayrıca tamamlanmalıdır.

## Olası nedenlerin ayrı değerlendirmesi

| Etken | Kanıt / sonuç |
| --- | --- |
| Cloudflare | Yerelde kesin: cf-mitigated=challenge, cf-ray, server ve challenge sayfası |
| WAF/bot kuralı | Kural ID'si ve sağlayıcı olay kaydı yok; spesifik tetikleyici doğrulanmadı |
| CAPTCHA | Etkileşimli CAPTCHA gözlenmedi; challenge CAPTCHA ile eş anlamlı sayılmadı |
| HTTP 429 | Canlı örneklerde görülmedi; mock testte Retry-After ve erken tekrar etmeme doğrulandı |
| Render IP kısıtı | Render'da 403 logu var; IP'ye özgü blok kanıtı yok. Yerelde de 403 olduğundan yalnız Render'a bağlanamaz |
| GitHub Actions | Mevcut tasarım Obilet'e Render'dan gider, Actions OIDC/Sheets/Telegram tarafıdır. Actions IP'sinden canlı Obilet matrisi çalıştırılmadı |
| Yetkilendirme | Partner API/B2B yetkisi yok. Render'ın kendi yetkisiz çağrısı 401, Obilet 403 olayıyla karıştırılmamalı |
| Cookie/oturum | Temiz tarayıcı bağlamları kullanıldı; başarılı Firefox/WebKit oturumlarında cookie sayısı gözlendi. Değerler saklanmadı; hangi cookie'nin gerekli olduğu doğrulanmadı |
| Tarayıcı uyumluluğu | Firefox/WebKit bir ölçümde liste yükledi; Chromium challenge aldı, sonraki Firefox da challenge aldı. Motor seçimi kalıcı çözüm değil |
| JavaScript | İlk HTML'de liste yok; load olayından sonra da beklemek gerekiyor. Başarılı ölçümlerde pageerror=0; JS çalıştırmadan canlı liste mevcut değildi |
| TLS | Testlerin HTTP yanıtı aldığı bağlantılarda TLS kurulmuştu; 403'ün TLS hatası olduğu söylenemez. Sertifika doğrulaması kapatılmadı |

## Testler ve sınırlar

Başlangıçta mevcut 4 test geçti. Geliştirme sırasında Node 26 ve Node 22.24.0 üzerinde Chromium/Firefox/WebKit fixture testleri dahil test paketi çalıştırıldı. Son test sayısı ve GitHub CI sonucu PR'da belirtilir. Testler fiyat/şema doğrulama, tarih, auth replay, cache TTL/LRU/boyut, tek eşzamanlı çağrı, 403/429/challenge durma, Retry-After, yanıt boyutu ve izin eksikliğinde dış istek yapmama davranışlarını kapsar.

Yerelde Docker kurulu değil; Docker build yerelde çalıştırılamadı. Linux Docker ve tarayıcı kontrolleri PR CI iş akışına eklendi. Render servisinin yeni sürümü dağıtılmadı; Render üzerinde yeni üç tarayıcı matrisi veya düşük RAM kapasite testi yapılmadı. Logdaki RSS yalnız Node sürecini kapsar; toplam browser belleği/üretim tepe RAM'i ölçülmedi. Kalıcı disk, kaynak engelleme optimizasyonu, gerçek Sheets/Telegram entegrasyonu ve API canlı erişimi doğrulanmadı.

[Render deploy belgesi](https://render.com/docs/deploys) dal/commit ve manuel deploy davranışını açıklar. [Health check belgesi](https://render.com/docs/health-checks) uygulama erişilebilirliği içindir; `/health` yanıtı Obilet erişimi kanıtı değildir. Mevcut servis ve gizli değerler değiştirilmedi.
