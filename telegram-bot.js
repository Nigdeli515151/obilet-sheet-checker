/**
 * Telegram Bot - VDS için basit webhook sunucusu
 * 
 * Bu dosya VDS'de çalışır ve Telegram'dan gelen mesajları alır.
 * Her mesajda index.js'teki main() fonksiyonunu çalıştırır.
 */

import http from 'node:http';

const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const PORT = Number(process.env.BOT_PORT || 3000);

if (!TELEGRAM_BOT_TOKEN) {
  console.error('HATA: TELEGRAM_BOT_TOKEN environment variable tanımlı değil!');
  process.exit(1);
}

/**
 * Telegram mesajı gönder
 */
async function sendTelegramMessage(chatId, text) {
  const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
  
  const response = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      chat_id: chatId,
      text: text,
      link_preview_options: { is_disabled: true }
    })
  });

  if (!response.ok) {
    const errorText = await response.text();
    console.error('Telegram mesaj gönderme hatası:', errorText);
  }
}

/**
 * Webhook sunucusu
 */
const server = http.createServer(async (req, res) => {
  // Health check endpoint
  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, status: 'running' }));
    return;
  }

  // Telegram webhook endpoint
  if (req.method === 'POST' && req.url === '/webhook') {
    let body = '';
    
    for await (const chunk of req) {
      body += chunk.toString();
    }

    try {
      const update = JSON.parse(body);
      
      // Mesaj kontrolü
      if (!update.message || !update.message.text) {
        res.writeHead(200);
        res.end('OK');
        return;
      }

      const chatId = update.message.chat.id;
      const messageText = update.message.text.trim();
      const userName = update.message.from.first_name || 'User';
      const userId = update.message.from.id;

      console.log(`\n[${new Date().toISOString()}] Telegram mesajı alındı`);
      console.log(`Kullanıcı: ${userName} (${userId})`);
      console.log(`Chat ID: ${chatId}`);
      console.log(`Mesaj: ${messageText}`);

      // /start komutu
      if (messageText === '/start') {
        await sendTelegramMessage(
          chatId,
          `Merhaba ${userName}! 👋\n\n` +
          `Obilet tarama botuna hoş geldiniz.\n\n` +
          `Kullanım: Herhangi bir mesaj gönderin, bot otomatik olarak taramayı başlatır.\n\n` +
          `Bot, yarın için aktif rotaları tarar ve sonuçları Google Sheets'e kaydeder.`
        );
        
        res.writeHead(200);
        res.end('OK');
        return;
      }

      // Taramayı başlat
      await sendTelegramMessage(
        chatId,
        `🚀 Başlatan: ${userName} | ${chatId}\n\n` +
        `Tarama başlatılıyor...`
      );

      // Environment değişkenlerini set et
      process.env.TRIGGER_CHAT_ID = String(chatId);
      process.env.TRIGGER_USER_LABEL = `${userName} | ${chatId}`;

      // index.js'teki main() fonksiyonunu çalıştır (arka planda)
      setImmediate(async () => {
        try {
          console.log('index.js main() çalıştırılıyor...');
          
          const { main } = await import(`./index.js?t=${Date.now()}`);
          
          if (typeof main === 'function') {
            await main();
            console.log('Tarama tamamlandı!');
          } else {
            console.error('index.js main() fonksiyonu bulunamadı!');
            await sendTelegramMessage(
              chatId,
              '❌ Hata: Tarama fonksiyonu bulunamadı.'
            );
          }
        } catch (error) {
          console.error('Tarama hatası:', error);
          await sendTelegramMessage(
            chatId,
            `❌ Tarama hatası: ${error.message}`
          );
        }
      });

      res.writeHead(200);
      res.end('OK');

    } catch (error) {
      console.error('Webhook işleme hatası:', error);
      res.writeHead(500);
      res.end('Internal Server Error');
    }
    
    return;
  }

  // 404 for other routes
  res.writeHead(404);
  res.end('Not Found');
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`\n========================================`);
  console.log(`Telegram Bot Webhook Sunucusu Başladı`);
  console.log(`========================================`);
  console.log(`Port: ${PORT}`);
  console.log(`Webhook URL: http://YOUR_VDS_IP:${PORT}/webhook`);
  console.log(`Health Check: http://YOUR_VDS_IP:${PORT}/health`);
  console.log(`========================================\n`);
});

// Graceful shutdown
const shutdown = () => {
  console.log('\nSunucu kapatılıyor...');
  server.close(() => {
    console.log('Sunucu kapatıldı.');
    process.exit(0);
  });
  
  setTimeout(() => {
    console.error('Zorla kapatılıyor...');
    process.exit(1);
  }, 10000);
};

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
