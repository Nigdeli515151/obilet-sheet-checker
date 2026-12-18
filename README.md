# Niğde otobüs fiyat kontrolü

Telegram komutunu alan mevcut uygulama GitHub Actions üzerinde run.yml iş akışını başlatır. GitHub, Guzergahlar sayfasındaki etkin rotaları okur. Her yön için Render'a yalnızca durak numaralarını ve gidiş tarihini gönderir. Render üzerindeki Chromium, Obilet seferlerini okur. Fiyat sınırı, sonuç tablosu ve Telegram bildirimleri GitHub tarafında kalır.

## Ayarlar

GitHub Actions gizli değerleri SHEET_ID, GOOGLE_CREDENTIALS_JSON, TELEGRAM_BOT_TOKEN ve TELEGRAM_CHAT_ID olarak kalır. Render bu değerleri kullanmaz. Mevcut Telegram webhook adresini değiştirmeyin.

Render Free web servisi Dockerfile ile kurulur. /health durumu kimlik bilgisi gerektirmez. /scan sadece bu depodaki beklenen iş akışının imzalı GitHub kimliğini kabul eder. Hizmet adresi değişirse client.js ve server.js içindeki adresler birlikte güncellenmelidir. Otomatik dağıtım kapalıdır.

## Kullanım

Mevcut Telegram menüsü veya GitHub Actions üzerinden tarih ve şehir seçilir. Boş tarih İstanbul saatine göre yarın, boş şehir listesi tüm etkin rotalar demektir. Gidiş ve dönüş aynı tarihte sorgulanır. Guzergahlar sekmesi A–D sütunları varış adı, Obilet nokta numarası, TL üst sınırı ve etkinlik işaretidir. Fiyatı sınıra eşit olan seferler dahil edilmez.

Debug ve Farkli_Fiyatlar mevcut çıktı sekmeleridir. Bir saat içinde aynı tarama yeniden başlatılırsa _ObiletProgress_v1 gizli sekmesinde kaydedilen tamamlanmış yönler kullanılır. Başarılı taramanın ardından geçici kayıt temizlenir.

403 ve 429 taramayı durdurur. Eksik taramada eski fiyat tablosu korunur. Geçici bağlantı hataları veya tarayıcı çökmesinde iki ek deneme yapılabilir. Ücretsiz servis boştayken uyuyabilir.

## Deneme

Node.js 22 ile npm ci ve node --test check.test.js çalıştırın. İsteğe bağlı TEST_BROWSERS değişkeni kurulu tarayıcıların listesidir. Testler gerçek hesaplara bağlanmaz. verify.js yalnızca yetkili GitHub iş akışı içinde Telegram ve Sheets bağlantılarını salt okunur kontrol eder ve ilk aktif rotayı sorgular.
