/**
 * Cloudflare Workers: Telegram → Render Direct Trigger
 * 
 * Bu worker GitHub Actions'ı bypass eder ve direkt Render'ı tetikler.
 * 
 * Gerekli Environment Variables (Cloudflare Workers Dashboard):
 * - TELEGRAM_BOT_TOKEN: Telegram bot token
 */

// Render endpoint ve secret (statik)
const RENDER_TRIGGER_URL = 'https://obilet-sheet-checker.onrender.com/trigger';
const RENDER_TRIGGER_SECRET = 'de4cff41df9e8fddc36d0f6835c93c3f';

export default {
  async fetch(request, env) {
    // Sadece POST metoduna izin ver
    if (request.method !== 'POST') {
      return new Response('Method Not Allowed', { status: 405 });
    }

    try {
      // Telegram webhook'undan gelen veriyi al
      const update = await request.json();
      
      // Mesaj kontrolü
      if (!update.message || !update.message.text) {
        return new Response('OK', { status: 200 });
      }

      const chatId = update.message.chat.id;
      const messageText = update.message.text.trim();
      const userName = update.message.from.first_name || 'User';

      // /start komutu
      if (messageText === '/start') {
        await sendTelegramMessage(
          env.TELEGRAM_BOT_TOKEN,
          chatId,
          `Merhaba ${userName}! 👋\n\n` +
          `Obilet tarama botuna hoş geldiniz.\n\n` +
          `Kullanım: Herhangi bir mesaj gönderin, bot otomatik olarak taramayı başlatır.\n\n` +
          `Bot, yarın için aktif rotaları tarar ve sonuçları Google Sheets'e kaydeder.`
        );
        return new Response('OK', { status: 200 });
      }

      // Render'ı tetikle
      console.log('Render tetikleniyor...', {
        chatId,
        userName,
        message: messageText
      });

      // Telegram'a "başlatılıyor" mesajı gönder
      await sendTelegramMessage(
        env.TELEGRAM_BOT_TOKEN,
        chatId,
        `🚀 Başlatan: ${userName} | ${chatId}\n\n` +
        `Tarama başlatılıyor...`
      );

      // Render'ı çağır
      const renderResponse = await fetch(RENDER_TRIGGER_URL, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Authorization': `Bearer ${RENDER_TRIGGER_SECRET}`
        },
        body: JSON.stringify({
          targetDate: '', // Boş = yarın (default)
          targetCity: '', // Boş = tüm aktifler (default)
          triggeredBy: `${userName} | ${chatId}`,
          triggeredAt: new Date().toISOString()
        })
      });

      if (!renderResponse.ok) {
        const errorText = await renderResponse.text();
        console.error('Render tetikleme hatası:', {
          status: renderResponse.status,
          error: errorText
        });
        
        await sendTelegramMessage(
          env.TELEGRAM_BOT_TOKEN,
          chatId,
          `❌ Hata: Tarama başlatılamadı.\n\n` +
          `HTTP ${renderResponse.status}: ${errorText.substring(0, 100)}`
        );
        
        return new Response('OK', { status: 200 });
      }

      const renderData = await renderResponse.json();
      
      // Başarılı tetikleme mesajı
      await sendTelegramMessage(
        env.TELEGRAM_BOT_TOKEN,
        chatId,
        `✅ Tarama başlatıldı!\n\n` +
        `📅 Tarih: ${renderData.targetDate}\n` +
        `📍 Şehir: ${renderData.targetCity}\n\n` +
        `Sonuçlar birkaç dakika içinde Google Sheets'e yüklenecek.`
      );

      return new Response('OK', { status: 200 });

    } catch (error) {
      console.error('Worker hatası:', error);
      
      // Hata durumunda kullanıcıya bilgi ver (mümkünse)
      try {
        const update = await request.clone().json();
        if (update.message?.chat?.id) {
          await sendTelegramMessage(
            env.TELEGRAM_BOT_TOKEN,
            update.message.chat.id,
            `❌ Sistem hatası: ${error.message}`
          );
        }
      } catch {}

      return new Response('OK', { status: 200 });
    }
  }
};

/**
 * Telegram mesajı gönder
 */
async function sendTelegramMessage(botToken, chatId, text) {
  const url = `https://api.telegram.org/bot${botToken}/sendMessage`;
  
  const response = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      chat_id: chatId,
      text: text,
      parse_mode: 'HTML'
    })
  });

  if (!response.ok) {
    const errorText = await response.text();
    console.error('Telegram mesaj gönderme hatası:', errorText);
    throw new Error(`Telegram API hatası: ${response.status}`);
  }

  return response.json();
}
