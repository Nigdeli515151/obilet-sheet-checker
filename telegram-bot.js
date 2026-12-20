/**
 * Telegram Bot - VDS için webhook sunucusu + Web App
 * 
 * Bu dosya VDS'de çalışır ve:
 * 1. Telegram webhook'larını alır
 * 2. Web App arayüzünü serve eder
 * 3. index.js'teki main() fonksiyonunu çalıştırır
 */

import 'dotenv/config';
import http from 'node:http';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import crypto from 'node:crypto';
import { getSheetsClient } from './index.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const SHEET_ID = process.env.SHEET_ID;
const SHEET_INPUT_NAME = 'Guzergahlar';
const PORT = Number(process.env.BOT_PORT || 3000);

if (!TELEGRAM_BOT_TOKEN) {
  console.error('HATA: TELEGRAM_BOT_TOKEN environment variable tanımlı değil!');
  process.exit(1);
}

/**
 * Telegram mesajı gönder
 */
async function sendTelegramMessage(chatId, text, options = {}) {
  const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
  
  const response = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      chat_id: chatId,
      text: text,
      link_preview_options: { is_disabled: true },
      ...options
    })
  });

  if (!response.ok) {
    const errorText = await response.text();
    console.error('Telegram mesaj gönderme hatası:', errorText);
  }

  return response.json();
}

/**
 * Telegram initData doğrula
 */
function validateTelegramWebAppData(initData) {
  if (!initData) return null;

  try {
    const urlParams = new URLSearchParams(initData);
    const hash = urlParams.get('hash');
    urlParams.delete('hash');

    const dataCheckString = Array.from(urlParams.entries())
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([key, value]) => `${key}=${value}`)
      .join('\n');

    const secretKey = crypto
      .createHmac('sha256', 'WebAppData')
      .update(TELEGRAM_BOT_TOKEN)
      .digest();

    const calculatedHash = crypto
      .createHmac('sha256', secretKey)
      .update(dataCheckString)
      .digest('hex');

    if (calculatedHash !== hash) {
      console.warn('Invalid Telegram WebApp hash');
      return null;
    }

    const userParam = urlParams.get('user');
    if (userParam) {
      return JSON.parse(userParam);
    }

    return null;
  } catch (error) {
    console.error('Telegram WebApp data validation error:', error);
    return null;
  }
}

/**
 * Google Sheets'ten güzergahları oku
 */
async function readRoutesFromSheets() {
  const sheets = await getSheetsClient();
  const res = await sheets.spreadsheets.values.get({
    spreadsheetId: SHEET_ID,
    range: `${SHEET_INPUT_NAME}!A:D`
  });
  
  const rows = res.data.values || [];
  if (rows.length <= 1) return [];
  
  return rows.slice(1).map((row, index) => {
    const aktifRaw = String(row[3] || '').trim().toLowerCase();
    return {
      index,
      varis: String(row[0] || '').trim(),
      varisId: String(row[1] || '').trim(),
      referansFiyat: Number(row[2] || 0),
      aktif:
        aktifRaw === 'true' ||
        aktifRaw === 'evet' ||
        aktifRaw === '1' ||
        aktifRaw === 'x' ||
        aktifRaw === 'aktif'
    };
  });
}

/**
 * Google Sheets'e güzergahları yaz
 */
async function writeRoutesToSheets(routes) {
  const sheets = await getSheetsClient();
  
  const rows = [
    ['Varis', 'VarisID', 'ReferansFiyat', 'Aktif'],
    ...routes.map(r => [
      r.varis,
      r.varisId,
      r.referansFiyat,
      r.aktif ? 'true' : 'false'
    ])
  ];
  
  await sheets.spreadsheets.values.clear({
    spreadsheetId: SHEET_ID,
    range: `${SHEET_INPUT_NAME}!A:D`
  });
  
  await sheets.spreadsheets.values.update({
    spreadsheetId: SHEET_ID,
    range: `${SHEET_INPUT_NAME}!A1`,
    valueInputOption: 'RAW',
    requestBody: { values: rows }
  });
}

/**
 * Static dosya serve et
 */
async function serveStaticFile(res, filePath, contentType) {
  try {
    const content = await fs.readFile(filePath);
    res.writeHead(200, { 'Content-Type': contentType });
    res.end(content);
  } catch (error) {
    res.writeHead(404);
    res.end('Not Found');
  }
}

/**
 * Tarama başlat
 */
async function startScan(targetDate, targetCity, chatId, userName) {
  // Environment değişkenlerini set et
  if (targetDate) process.env.TARGET_DATE = targetDate;
  if (targetCity) process.env.TARGET_CITY = targetCity;
  process.env.TRIGGER_CHAT_ID = String(chatId);
  process.env.TRIGGER_USER_LABEL = `${userName} | ${chatId}`;

  console.log(`\n[${new Date().toISOString()}] Tarama başlatılıyor`);
  console.log(`Kullanıcı: ${userName} (${chatId})`);
  console.log(`Tarih: ${targetDate || 'yarın'}`);
  console.log(`Şehir: ${targetCity || 'tüm aktifler'}`);

  // index.js'i arka planda çalıştır
  setImmediate(async () => {
    try {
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
    } finally {
      // Environment temizle
      delete process.env.TARGET_DATE;
      delete process.env.TARGET_CITY;
    }
  });
}

/**
 * HTTP Sunucu
 */
const server = http.createServer(async (req, res) => {
  // Health check
  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, status: 'running' }));
    return;
  }

  // Web App ana sayfa
  if (req.method === 'GET' && req.url === '/') {
    await serveStaticFile(res, path.join(__dirname, 'public', 'index.html'), 'text/html');
    return;
  }

  // Demo mode (Telegram olmadan test için)
  if (req.method === 'GET' && req.url === '/demo') {
    const demoHtml = await fs.readFile(path.join(__dirname, 'public', 'index.html'), 'utf-8');
    
    // Telegram WebApp script'ini mock'la
    const demoScript = `
      <script>
        // Mock Telegram WebApp for demo
        window.Telegram = {
          WebApp: {
            initData: 'query_id=demo&user=%7B%22id%22%3A123456789%2C%22first_name%22%3A%22Demo%22%2C%22last_name%22%3A%22User%22%2C%22username%22%3A%22demo_user%22%7D&auth_date=1234567890&hash=demo_hash',
            initDataUnsafe: {
              query_id: 'demo',
              user: {
                id: 123456789,
                first_name: 'Demo',
                last_name: 'User',
                username: 'demo_user'
              },
              auth_date: 1234567890
            },
            version: '6.0',
            platform: 'web',
            colorScheme: 'light',
            themeParams: {},
            isExpanded: true,
            viewportHeight: 600,
            viewportStableHeight: 600,
            headerColor: '#ffffff',
            backgroundColor: '#ffffff',
            expand: function() { console.log('WebApp.expand()'); },
            close: function() { console.log('WebApp.close()'); },
            enableClosingConfirmation: function() { console.log('WebApp.enableClosingConfirmation()'); },
            disableClosingConfirmation: function() { console.log('WebApp.disableClosingConfirmation()'); },
            onEvent: function(eventType, callback) { console.log('WebApp.onEvent:', eventType); },
            offEvent: function(eventType, callback) { console.log('WebApp.offEvent:', eventType); },
            sendData: function(data) { console.log('WebApp.sendData:', data); },
            ready: function() { console.log('WebApp.ready()'); },
            MainButton: {
              text: 'CONTINUE',
              color: '#3390ec',
              textColor: '#ffffff',
              isVisible: false,
              isActive: true,
              isProgressVisible: false,
              setText: function(text) { this.text = text; console.log('MainButton.setText:', text); },
              onClick: function(callback) { 
                this._callback = callback;
                console.log('MainButton.onClick registered'); 
              },
              show: function() { this.isVisible = true; console.log('MainButton.show()'); },
              hide: function() { this.isVisible = false; console.log('MainButton.hide()'); },
              enable: function() { this.isActive = true; console.log('MainButton.enable()'); },
              disable: function() { this.isActive = false; console.log('MainButton.disable()'); },
              showProgress: function() { this.isProgressVisible = true; console.log('MainButton.showProgress()'); },
              hideProgress: function() { this.isProgressVisible = false; console.log('MainButton.hideProgress()'); }
            },
            HapticFeedback: {
              impactOccurred: function(style) { console.log('HapticFeedback.impactOccurred:', style); },
              notificationOccurred: function(type) { console.log('HapticFeedback.notificationOccurred:', type); },
              selectionChanged: function() { console.log('HapticFeedback.selectionChanged'); }
            },
            showAlert: function(message, callback) {
              alert(message);
              if (callback) callback();
            },
            showConfirm: function(message, callback) {
              const result = confirm(message);
              if (callback) callback(result);
            }
          }
        };
        console.log('%c🎭 DEMO MODE ACTIVE', 'color: #ff6600; font-size: 20px; font-weight: bold;');
        console.log('Telegram WebApp API mocked for local testing');
      </script>
    `;
    
    const modifiedHtml = demoHtml.replace('</head>', demoScript + '</head>');
    
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(modifiedHtml);
    return;
  }

  // API: Tarama başlat (Web App'den)
  if (req.method === 'POST' && req.url === '/api/scan') {
    let body = '';
    
    for await (const chunk of req) {
      body += chunk.toString();
    }

    try {
      const data = JSON.parse(body);
      const initData = req.headers['x-telegram-init-data'];

      // Telegram WebApp verilerini doğrula
      const user = validateTelegramWebAppData(initData);
      
      if (!user) {
        res.writeHead(401, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Unauthorized' }));
        return;
      }

      const chatId = user.id;
      const userName = user.first_name || 'User';
      const targetDate = data.targetDate || '';
      const targetCity = data.targetCity || '';

      // Başlatılıyor mesajı
      await sendTelegramMessage(
        chatId,
        `🚀 Başlatan: ${userName} | ${chatId}\n\n` +
        `📅 Tarih: ${targetDate || 'yarın'}\n` +
        `📍 Şehir: ${targetCity || 'tüm aktifler'}\n\n` +
        `Tarama başlatılıyor...`
      );

      // Taramayı başlat
      await startScan(targetDate, targetCity, chatId, userName);

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        ok: true,
        message: 'Tarama başlatıldı',
        targetDate: targetDate || 'yarın',
        targetCity: targetCity || 'tüm aktifler'
      }));

    } catch (error) {
      console.error('API scan error:', error);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Internal server error' }));
    }
    
    return;
  }

  // API: Şehir listesi (GET) - Güzergahlardan benzersiz şehirleri al
  if (req.method === 'GET' && req.url === '/api/cities') {
    try {
      const initData = req.headers['x-telegram-init-data'];
      
      // Demo mode: initData 'demo' ise bypass et
      if (initData !== 'demo') {
        const user = validateTelegramWebAppData(initData);
        
        if (!user) {
          res.writeHead(401, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
      }

      const routes = await readRoutesFromSheets();
      
      // Benzersiz şehir listesi
      const cities = [...new Set(routes.map(r => r.varis))].sort((a, b) => 
        a.toLocaleLowerCase('tr-TR').localeCompare(b.toLocaleLowerCase('tr-TR'), 'tr-TR')
      );

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, cities }));

    } catch (error) {
      console.error('API cities GET error:', error);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Şehirler yüklenemedi' }));
    }
    
    return;
  }

  // API: Güzergahları oku (GET)
  if (req.method === 'GET' && req.url === '/api/routes') {
    try {
      const initData = req.headers['x-telegram-init-data'];
      
      // Demo mode: initData 'demo' ise bypass et
      if (initData !== 'demo') {
        const user = validateTelegramWebAppData(initData);
        
        if (!user) {
          res.writeHead(401, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
      }

      const routes = await readRoutesFromSheets();

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, routes }));

    } catch (error) {
      console.error('API routes GET error:', error);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Güzergahlar okunamadı' }));
    }
    
    return;
  }

  // API: Güzergah ekle (POST)
  if (req.method === 'POST' && req.url === '/api/routes') {
    let body = '';
    
    for await (const chunk of req) {
      body += chunk.toString();
    }

    try {
      const data = JSON.parse(body);
      const initData = req.headers['x-telegram-init-data'];
      
      // Demo mode: initData 'demo' ise bypass et
      if (initData !== 'demo') {
        const user = validateTelegramWebAppData(initData);
        
        if (!user) {
          res.writeHead(401, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
      }

      const routes = await readRoutesFromSheets();
      
      // Yeni güzergah ekle
      routes.push({
        varis: data.varis,
        varisId: data.varisId,
        referansFiyat: data.referansFiyat,
        aktif: data.aktif
      });

      await writeRoutesToSheets(routes);

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, message: 'Güzergah eklendi' }));

    } catch (error) {
      console.error('API routes POST error:', error);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Güzergah eklenemedi' }));
    }
    
    return;
  }

  // API: Güzergah güncelle (PUT)
  if (req.method === 'PUT' && req.url === '/api/routes') {
    let body = '';
    
    for await (const chunk of req) {
      body += chunk.toString();
    }

    try {
      const data = JSON.parse(body);
      const initData = req.headers['x-telegram-init-data'];
      
      // Demo mode: initData 'demo' ise bypass et
      if (initData !== 'demo') {
        const user = validateTelegramWebAppData(initData);
        
        if (!user) {
          res.writeHead(401, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
      }

      const routes = await readRoutesFromSheets();
      
      if (data.index >= 0 && data.index < routes.length) {
        routes[data.index] = {
          varis: data.varis,
          varisId: data.varisId,
          referansFiyat: data.referansFiyat,
          aktif: data.aktif
        };

        await writeRoutesToSheets(routes);

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, message: 'Güzergah güncellendi' }));
      } else {
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Güzergah bulunamadı' }));
      }

    } catch (error) {
      console.error('API routes PUT error:', error);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Güzergah güncellenemedi' }));
    }
    
    return;
  }

  // API: Güzergah sil (DELETE)
  if (req.method === 'DELETE' && req.url === '/api/routes') {
    let body = '';
    
    for await (const chunk of req) {
      body += chunk.toString();
    }

    try {
      const data = JSON.parse(body);
      const initData = req.headers['x-telegram-init-data'];
      
      // Demo mode: initData 'demo' ise bypass et
      if (initData !== 'demo') {
        const user = validateTelegramWebAppData(initData);
        
        if (!user) {
          res.writeHead(401, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
      }

      const routes = await readRoutesFromSheets();
      
      if (data.index >= 0 && data.index < routes.length) {
        routes.splice(data.index, 1);
        await writeRoutesToSheets(routes);

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, message: 'Güzergah silindi' }));
      } else {
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Güzergah bulunamadı' }));
      }

    } catch (error) {
      console.error('API routes DELETE error:', error);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Güzergah silinemedi' }));
    }
    
    return;
  }

  // Telegram webhook
  if (req.method === 'POST' && req.url === '/webhook') {
    let body = '';
    
    for await (const chunk of req) {
      body += chunk.toString();
    }

    try {
      const update = JSON.parse(body);
      
      // Callback query (inline button tıklamaları)
      if (update.callback_query) {
        const callbackQuery = update.callback_query;
        const chatId = callbackQuery.message.chat.id;
        const data = callbackQuery.data;
        const userName = callbackQuery.from.first_name || 'User';

        // Callback'i acknowledge et
        await fetch(`https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/answerCallbackQuery`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ callback_query_id: callbackQuery.id })
        });

        // "help" butonu
        if (data === 'help') {
          const webAppUrl = `https://YOUR_DOMAIN_OR_IP:${PORT}`;
          
          await sendTelegramMessage(
            chatId,
            `❓ <b>Yardım Menüsü</b>\n\n` +
            `<b>📱 Komutlar:</b>\n` +
            `/start - Ana menü\n` +
            `/tarama - Hızlı tarama başlat\n` +
            `/guzergahlar - Güzergah listesi\n` +
            `/durum - Bot durumu\n` +
            `/yardim - Bu menü\n\n` +
            `<b>🎨 Web Arayüzü:</b>\n` +
            `• <b>Tarama Tab:</b> Tarih ve şehir seçerek tarama\n` +
            `• <b>Güzergahlar Tab:</b> Ekle/düzenle/sil\n\n` +
            `<b>📊 Google Sheets:</b>\n` +
            `• <b>Guzergahlar:</b> Taranacak rotalar\n` +
            `• <b>Farkli_Fiyatlar:</b> Bulunan ucuz seferler\n` +
            `• <b>Debug:</b> Tarama detayları\n\n` +
            `<b>💡 İpucu:</b>\n` +
            `Herhangi bir mesaj yazarak hızlı tarama başlatabilirsiniz!`,
            {
              parse_mode: 'HTML',
              reply_markup: {
                inline_keyboard: [
                  [{ text: '🚀 Tarama Başlat', web_app: { url: webAppUrl } }],
                  [{ text: '📍 Güzergahlar', web_app: { url: webAppUrl } }]
                ]
              }
            }
          );
        }

        // "start" butonu
        if (data === 'start') {
          const webAppUrl = `https://YOUR_DOMAIN_OR_IP:${PORT}`;
          
          await sendTelegramMessage(
            chatId,
            `🚌 <b>Obilet Fiyat Takip Botu</b>\n\n` +
            `Merhaba ${userName}! 👋\n\n` +
            `Bu bot Niğde çıkış/dönüş otobüs seferlerini tarar ve referans fiyatın altındaki seferleri bildirir.\n\n` +
            `<b>📱 Kullanım Yöntemleri:</b>\n\n` +
            `<b>1️⃣ Web Arayüzü (Önerilen)</b>\n` +
            `Aşağıdaki butona tıklayarak modern web arayüzünü açın:\n` +
            `• Tarih seçin\n` +
            `• Şehir filtreleyin\n` +
            `• Güzergahları yönetin\n\n` +
            `<b>2️⃣ Hızlı Tarama</b>\n` +
            `Herhangi bir mesaj yazın → Yarın için tüm rotalar taranır\n\n` +
            `<b>3️⃣ Komutlar</b>\n` +
            `/tarama - Tarama başlat\n` +
            `/guzergahlar - Güzergah listesi\n` +
            `/durum - Bot durumu\n` +
            `/yardim - Yardım menüsü\n\n` +
            `<b>📊 Google Sheets</b>\n` +
            `Sonuçlar otomatik olarak Google Sheets'e kaydedilir.\n\n` +
            `<i>Telegram arayüzünü kullanmak için butona tıklayın:</i>`,
            {
              parse_mode: 'HTML',
              reply_markup: {
                inline_keyboard: [
                  [{ text: '🚀 Tarama Başlat', web_app: { url: webAppUrl } }],
                  [{ text: '📍 Güzergahları Yönet', web_app: { url: webAppUrl } }],
                  [
                    { text: '📊 Google Sheets', url: `https://docs.google.com/spreadsheets/d/${process.env.SHEET_ID || 'your-sheet-id'}` },
                    { text: '❓ Yardım', callback_data: 'help' }
                  ]
                ]
              }
            }
          );
        }

        res.writeHead(200);
        res.end('OK');
        return;
      }
      
      // Mesaj kontrolü
      if (!update.message || !update.message.text) {
        res.writeHead(200);
        res.end('OK');
        return;
      }

      const chatId = update.message.chat.id;
      const messageText = update.message.text.trim();
      const userName = update.message.from.first_name || 'User';

      console.log(`\n[${new Date().toISOString()}] Telegram mesajı alındı`);
      console.log(`Kullanıcı: ${userName} (${chatId})`);
      console.log(`Mesaj: ${messageText}`);

      // /start komutu
      if (messageText === '/start') {
        const webAppUrl = `https://YOUR_DOMAIN_OR_IP:${PORT}`;
        
        await sendTelegramMessage(
          chatId,
          `🚌 <b>Obilet Fiyat Takip Botu</b>\n\n` +
          `Merhaba ${userName}! 👋\n\n` +
          `Bu bot Niğde çıkış/dönüş otobüs seferlerini tarar ve referans fiyatın altındaki seferleri bildirir.\n\n` +
          `<b>📱 Kullanım Yöntemleri:</b>\n\n` +
          `<b>1️⃣ Web Arayüzü (Önerilen)</b>\n` +
          `Aşağıdaki butona tıklayarak modern web arayüzünü açın:\n` +
          `• Tarih seçin\n` +
          `• Şehir filtreleyin\n` +
          `• Güzergahları yönetin\n\n` +
          `<b>2️⃣ Hızlı Tarama</b>\n` +
          `Herhangi bir mesaj yazın → Yarın için tüm rotalar taranır\n\n` +
          `<b>3️⃣ Komutlar</b>\n` +
          `/tarama - Tarama başlat\n` +
          `/guzergahlar - Güzergah listesi\n` +
          `/durum - Bot durumu\n` +
          `/yardim - Yardım menüsü\n\n` +
          `<b>📊 Google Sheets</b>\n` +
          `Sonuçlar otomatik olarak Google Sheets'e kaydedilir.\n\n` +
          `<i>Telegram arayüzünü kullanmak için butona tıklayın:</i>`,
          {
            parse_mode: 'HTML',
            reply_markup: {
              inline_keyboard: [
                [
                  {
                    text: '🚀 Tarama Başlat',
                    web_app: { url: webAppUrl }
                  }
                ],
                [
                  {
                    text: '📍 Güzergahları Yönet',
                    web_app: { url: webAppUrl }
                  }
                ],
                [
                  { text: '📊 Google Sheets', url: `https://docs.google.com/spreadsheets/d/${process.env.SHEET_ID || 'your-sheet-id'}` },
                  { text: '❓ Yardım', callback_data: 'help' }
                ]
              ],
              resize_keyboard: true
            }
          }
        );
        
        res.writeHead(200);
        res.end('OK');
        return;
      }

      // /tarama komutu
      if (messageText === '/tarama') {
        await sendTelegramMessage(
          chatId,
          `🚀 <b>Tarama Başlatılıyor</b>\n\n` +
          `Yarın için tüm aktif rotalar taranacak.\n` +
          `Sonuçlar birkaç dakika içinde gelecek.`,
          { parse_mode: 'HTML' }
        );
        await startScan('', '', chatId, userName);
        res.writeHead(200);
        res.end('OK');
        return;
      }

      // /guzergahlar komutu
      if (messageText === '/guzergahlar') {
        try {
          const routes = await readRoutesFromSheets();
          const aktifRoutes = routes.filter(r => r.aktif);
          const pasifRoutes = routes.filter(r => !r.aktif);
          
          let message = `📍 <b>Güzergah Listesi</b>\n\n`;
          
          if (aktifRoutes.length > 0) {
            message += `<b>✅ Aktif Güzergahlar (${aktifRoutes.length})</b>\n`;
            aktifRoutes.forEach(r => {
              message += `• ${r.varis} (ID: ${r.varisId}) - ${r.referansFiyat} TL\n`;
            });
            message += `\n`;
          }
          
          if (pasifRoutes.length > 0) {
            message += `<b>❌ Pasif Güzergahlar (${pasifRoutes.length})</b>\n`;
            pasifRoutes.forEach(r => {
              message += `• ${r.varis} (ID: ${r.varisId}) - ${r.referansFiyat} TL\n`;
            });
          }
          
          if (routes.length === 0) {
            message += `<i>Henüz güzergah eklenmemiş.</i>\n\n`;
          }
          
          message += `\n<i>Güzergahları web arayüzünden yönetebilirsiniz.</i>`;
          
          const webAppUrl = `https://YOUR_DOMAIN_OR_IP:${PORT}`;
          
          await sendTelegramMessage(chatId, message, {
            parse_mode: 'HTML',
            reply_markup: {
              inline_keyboard: [[
                { text: '📍 Güzergahları Yönet', web_app: { url: webAppUrl } }
              ]]
            }
          });
        } catch (error) {
          await sendTelegramMessage(
            chatId,
            `❌ Güzergahlar yüklenemedi: ${error.message}`
          );
        }
        
        res.writeHead(200);
        res.end('OK');
        return;
      }

      // /durum komutu
      if (messageText === '/durum') {
        try {
          const routes = await readRoutesFromSheets();
          const aktifCount = routes.filter(r => r.aktif).length;
          const pasifCount = routes.filter(r => !r.aktif).length;
          
          const message = `📊 <b>Bot Durumu</b>\n\n` +
            `✅ Aktif Güzergahlar: ${aktifCount}\n` +
            `❌ Pasif Güzergahlar: ${pasifCount}\n` +
            `📍 Toplam Güzergah: ${routes.length}\n\n` +
            `🔄 Bot Durumu: Çalışıyor\n` +
            `🌐 Web Arayüzü: Aktif\n` +
            `📊 Google Sheets: Bağlı\n\n` +
            `<i>Son güncelleme: ${new Date().toLocaleString('tr-TR')}</i>`;
          
          await sendTelegramMessage(chatId, message, { parse_mode: 'HTML' });
        } catch (error) {
          await sendTelegramMessage(
            chatId,
            `❌ Durum bilgisi alınamadı: ${error.message}`
          );
        }
        
        res.writeHead(200);
        res.end('OK');
        return;
      }

      // /yardim komutu
      if (messageText === '/yardim') {
        const webAppUrl = `https://YOUR_DOMAIN_OR_IP:${PORT}`;
        
        await sendTelegramMessage(
          chatId,
          `❓ <b>Yardım Menüsü</b>\n\n` +
          `<b>📱 Komutlar:</b>\n` +
          `/start - Ana menü\n` +
          `/tarama - Hızlı tarama başlat\n` +
          `/guzergahlar - Güzergah listesi\n` +
          `/durum - Bot durumu\n` +
          `/yardim - Bu menü\n\n` +
          `<b>🎨 Web Arayüzü:</b>\n` +
          `• <b>Tarama Tab:</b> Tarih ve şehir seçerek tarama\n` +
          `• <b>Güzergahlar Tab:</b> Ekle/düzenle/sil\n\n` +
          `<b>📊 Google Sheets:</b>\n` +
          `• <b>Guzergahlar:</b> Taranacak rotalar\n` +
          `• <b>Farkli_Fiyatlar:</b> Bulunan ucuz seferler\n` +
          `• <b>Debug:</b> Tarama detayları\n\n` +
          `<b>💡 İpucu:</b>\n` +
          `Herhangi bir mesaj yazarak hızlı tarama başlatabilirsiniz!`,
          {
            parse_mode: 'HTML',
            reply_markup: {
              inline_keyboard: [
                [{ text: '🚀 Tarama Başlat', web_app: { url: webAppUrl } }],
                [{ text: '📍 Güzergahlar', web_app: { url: webAppUrl } }],
                [{ text: '🏠 Ana Menü', callback_data: 'start' }]
              ]
            }
          }
        );
        
        res.writeHead(200);
        res.end('OK');
        return;
      }

      // Hızlı tarama (mesaj ile)
      await sendTelegramMessage(
        chatId,
        `🚀 Başlatan: ${userName} | ${chatId}\n\n` +
        `Hızlı tarama başlatılıyor (yarın, tüm rotalar)...`
      );

      await startScan('', '', chatId, userName);

      res.writeHead(200);
      res.end('OK');

    } catch (error) {
      console.error('Webhook işleme hatası:', error);
      res.writeHead(500);
      res.end('Internal Server Error');
    }
    
    return;
  }

  // 404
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
