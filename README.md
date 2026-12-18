# Obilet fiyat kontrolü

Bu sürüm tek bir Render web servisinde çalışmak üzere hazırlandı. GitHub yalnızca kodu saklar. Yerel çalıştırma ve önizleme servisinde canlı tarama kapalıdır. Obilet erişimi garanti edilmez.

## Kurulum

Ödeme yöntemi olmayan bir çalışma alanında yalnızca Free planını kullanın. Kart istenirse kurulumu durdurun. Ücretsiz hizmet uyuyabilir, aylık kota bittiğinde durabilir ve uzun taramalar kesilebilir. https://render.com/docs/free

render.yaml tanımı Docker imajını kaynaktan derler. Otomatik dağıtım kapalıdır. Yalnızca Chromium imaja kurulur. Kaynak kodun desteklediği diğer tarayıcılar ayrı ayrı çevrimdışı denenebilir.

Render ortam ayarlarına SHEET_ID, GOOGLE_CREDENTIALS_JSON (tek satır JSON), TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID (özel sohbetinizin pozitif sayısal kimliği) ve WEBHOOK_SECRET (rastgele 32–256 harf, rakam, tire veya alt çizgi) girilir. Değerler projeye eklenmez. Önce /health adresinin ok döndürdüğünü doğrulayın.

Telegram botunun mevcut bağlantısını getWebhookInfo ile kontrol edin. Telegram tek bir webhook kullanır. Önceki bağlantı ve geri dönüş yolu belirlenmeden değiştirmeyin. Geçişte setWebhook ile HTTPS servisinin /telegram yolunu ve aynı WEBHOOK_SECRET değerini secret_token olarak kullanın. Önceki bot farklı komutlar veya kullanıcılar destekliyorsa bu sürüm bunların yerini otomatik olarak almaz.

## Kullanım

- /liste aktif güzergâhları ve fiyatları gösterir.
- /tara 2027-01-25 Ankara,İzmir seçili şehirleri tarar. Şehir girilmezse tüm aktif rotalar kullanılır.
- /devam 2027-01-25 Ankara,İzmir aynı liste ve tarihle bir saat içinde yarım kalan taramayı sürdürür. Yeni /tara baştan başlar.

Guzergahlar sekmesindeki A–D sütunları varış adı, Obilet nokta numarası, TL üst sınırı ve etkinlik işaretidir. Niğde çıkışlı gidiş ve dönüş aynı tarih ve üst sınırla değerlendirilir. Sınıra eşit biletler alınmaz. Debug ve Farkli_Fiyatlar mevcut çıktı sekmeleridir. _ObiletProgress_v1 gizli sekmesi geçici kayıt için ilk çalıştırmada eklenir.

Bağlantı kopması, zaman aşımı, 502–504 ve tarayıcı çökmesinde en fazla iki ek deneme yapılır. 403 veya 429 yanıtında tarama durur. Yönler arasında 60 saniye beklenir. Eksik taramada eski sonuç tablosu korunur.

## Test

Node.js 22 ile npm ci ve node --test check.test.js çalıştırın. TEST_BROWSERS değişkenine kurulu tarayıcıları virgülle ayırarak girin (chrome,msedge,chromium,firefox,webkit). Sayfa yanıtları test içinde üretilir. Gerçek Telegram, Sheets veya Obilet erişimi gerekmez.
