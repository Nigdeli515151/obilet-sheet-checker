/**
 * Obilet Control Panel - Web Server
 * 
 * Bu dosya:
 * 1. Modern web arayüzünü serve eder
 * 2. API endpoint'leri sağlar
 * 3. Tarama işlemini tetikler
 * 4. Sonuçları Telegram'a bildirir
 * 5. Başlatıldığında otomatik tarayıcı açar
 */

import 'dotenv/config';
import http from 'node:http';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { exec } from 'node:child_process';
import { getSheetsClient } from './index.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const SHEET_ID = process.env.SHEET_ID;
const SHEET_INPUT_NAME = 'Kontrol Verisi';
const PORT = Number(process.env.BOT_PORT || 3000);

if (!TELEGRAM_BOT_TOKEN) {
  console.log('⚠️  TELEGRAM_BOT_TOKEN tanımlı değil - Bildirimler gönderilemeyecek');
}

if (!TELEGRAM_CHAT_ID) {
  console.log('⚠️  TELEGRAM_CHAT_ID tanımlı değil - Bildirimler gönderilemeyecek');
}

/**
 * Telegram mesajı gönder
 */
async function sendTelegramMessage(text) {
  if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID) {
    console.log('📱 [TELEGRAM DEVRE DIŞI]:', text);
    return;
  }

  const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
  
  try {
    const response = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        chat_id: TELEGRAM_CHAT_ID,
        text: text,
        link_preview_options: { is_disabled: true },
        parse_mode: 'HTML'
      })
    });

    if (!response.ok) {
      const errorText = await response.text();
      console.error('❌ Telegram mesaj gönderme hatası:', errorText);
    } else {
      console.log('✅ Telegram bildirimi gönderildi');
    }
  } catch (error) {
    console.error('❌ Telegram bağlantı hatası:', error.message);
  }
}

/**
 * Google Sheets'ten güzergahları oku
 */
async function readRoutesFromSheets() {
  try {
    const sheets = await getSheetsClient();
    const response = await sheets.spreadsheets.values.get({
      spreadsheetId: SHEET_ID,
      range: `${SHEET_INPUT_NAME}!A2:D`
    });

    const rows = response.data.values || [];
    return rows.map(row => ({
      varis: row[0] || '',
      varisId: row[1] || '',
      referansFiyat: Number(row[2]) || 0,
      aktif: (row[3] || '').toLowerCase() === 'true'
    }));
  } catch (error) {
    console.error('Sheets okuma hatası:', error);
    return [];
  }
}

/**
 * Google Sheets'e güzergahları yaz
 */
async function writeRoutesToSheets(routes) {
  const sheets = await getSheetsClient();
  
  const rows = [
    ['varis', 'varisId', 'referansFiyat', 'aktif'],
    ...routes.map(r => [
      r.varis,
      r.varisId,
      r.referansFiyat,
      r.aktif ? 'TRUE' : 'FALSE'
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
 * Tarama başlat (arka planda)
 */
async function startScan(targetDate, targetCity) {
  // Environment değişkenlerini set et
  if (targetDate) process.env.TARGET_DATE = targetDate;
  if (targetCity) process.env.TARGET_CITY = targetCity;

  console.log(`\n🔍 Tarama başlatılıyor...`);
  console.log(`📅 Tarih: ${targetDate || 'yarın'}`);
  console.log(`📍 Şehir: ${targetCity || 'tüm aktifler'}`);

  // Telegram bildirim gönder
  await sendTelegramMessage(
    `🚀 <b>Tarama Başlatıldı</b>\n\n` +
    `📅 Tarih: ${targetDate || 'yarın'}\n` +
    `📍 Şehir: ${targetCity || 'tüm aktifler'}`
  );

  // index.js'i arka planda çalıştır
  setImmediate(async () => {
    try {
      const { main } = await import(`./index.js?t=${Date.now()}`);
      
      if (typeof main === 'function') {
        await main();
        console.log('✅ Tarama tamamlandı!');
        await sendTelegramMessage('✅ <b>Tarama Tamamlandı</b>');
      } else {
        console.error('❌ index.js main() fonksiyonu bulunamadı!');
        await sendTelegramMessage('❌ <b>Hata:</b> Tarama fonksiyonu bulunamadı');
      }
    } catch (error) {
      console.error('❌ Tarama hatası:', error);
      await sendTelegramMessage(`❌ <b>Tarama Hatası:</b> ${error.message}`);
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
  // CORS headers
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(200);
    res.end();
    return;
  }

  // Health check
  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, status: 'running', port: PORT }));
    return;
  }

  // Web App ana sayfa
  if (req.method === 'GET' && req.url === '/') {
    await serveStaticFile(res, path.join(__dirname, 'public', 'index.html'), 'text/html');
    return;
  }

  // Static files (images, css, js etc.)
  if (req.method === 'GET' && req.url.startsWith('/') && !req.url.startsWith('/api/')) {
    const staticPath = path.join(__dirname, 'public', req.url);
    const ext = path.extname(req.url).toLowerCase();
    const contentTypes = {
      '.webp': 'image/webp',
      '.png': 'image/png',
      '.jpg': 'image/jpeg',
      '.jpeg': 'image/jpeg',
      '.gif': 'image/gif',
      '.svg': 'image/svg+xml',
      '.css': 'text/css',
      '.js': 'text/javascript',
      '.json': 'application/json'
    };
    const contentType = contentTypes[ext] || 'application/octet-stream';
    
    try {
      const content = await fs.readFile(staticPath);
      res.writeHead(200, { 'Content-Type': contentType });
      res.end(content);
      return;
    } catch (error) {
      // File not found, continue to next handler
    }
  }

  // API: Şehir listesi (güzergahlardan)
  if (req.method === 'GET' && req.url === '/api/cities') {
    try {
      const routes = await readRoutesFromSheets();
      const cities = [...new Set(routes.map(r => r.varis))];
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ cities }));
    } catch (error) {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: error.message }));
    }
    return;
  }

  // API: Güzergahları getir
  if (req.method === 'GET' && req.url === '/api/routes') {
    try {
      const routes = await readRoutesFromSheets();
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ routes }));
    } catch (error) {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: error.message }));
    }
    return;
  }

  // API: Yeni güzergah ekle
  if (req.method === 'POST' && req.url === '/api/routes') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', async () => {
      try {
        const newRoute = JSON.parse(body);
        const routes = await readRoutesFromSheets();
        routes.push(newRoute);
        await writeRoutesToSheets(routes);
        
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: true }));
      } catch (error) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: error.message }));
      }
    });
    return;
  }

  // API: Güzergah güncelle
  if (req.method === 'PUT' && req.url === '/api/routes') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', async () => {
      try {
        const { index, ...updatedRoute } = JSON.parse(body);
        const routes = await readRoutesFromSheets();
        
        if (index >= 0 && index < routes.length) {
          routes[index] = updatedRoute;
          await writeRoutesToSheets(routes);
          
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: true }));
        } else {
          res.writeHead(404, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Güzergah bulunamadı' }));
        }
      } catch (error) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: error.message }));
      }
    });
    return;
  }

  // API: Güzergah sil
  if (req.method === 'DELETE' && req.url === '/api/routes') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', async () => {
      try {
        const { index } = JSON.parse(body);
        const routes = await readRoutesFromSheets();
        
        if (index >= 0 && index < routes.length) {
          routes.splice(index, 1);
          await writeRoutesToSheets(routes);
          
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: true }));
        } else {
          res.writeHead(404, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Güzergah bulunamadı' }));
        }
      } catch (error) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: error.message }));
      }
    });
    return;
  }

  // API: Tarama başlat
  if (req.method === 'POST' && req.url === '/api/scan') {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', async () => {
      try {
        const { targetDate, targetCity } = JSON.parse(body);
        
        // Taramayı başlat (arka planda)
        startScan(targetDate, targetCity);
        
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ 
          success: true, 
          message: 'Tarama başlatıldı! Sonuçlar Telegram\'a bildirim olarak gelecek.' 
        }));
      } catch (error) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: error.message }));
      }
    });
    return;
  }

  // 404
  res.writeHead(404);
  res.end('Not Found');
});

/**
 * Tarayıcıyı aç
 */
function openBrowser(url) {
  const platform = process.platform;
  const command = platform === 'darwin' 
    ? `open ${url}` 
    : platform === 'win32' 
    ? `start ${url}` 
    : `xdg-open ${url}`;

  exec(command, (error) => {
    if (error) {
      console.error('❌ Tarayıcı açılamadı:', error.message);
      console.log(`🌐 Manuel olarak açın: ${url}`);
    } else {
      console.log(`🌐 Tarayıcı açıldı: ${url}`);
    }
  });
}

/**
 * Server başlat
 */
server.listen(PORT, () => {
  console.log('\n╔══════════════════════════════════════════════════╗');
  console.log('║       Obilet Control Panel - Başlatıldı         ║');
  console.log('╚══════════════════════════════════════════════════╝\n');
  console.log(`✅ Server çalışıyor: http://localhost:${PORT}`);
  console.log(`📊 Dashboard: http://localhost:${PORT}`);
  console.log(`💾 Google Sheets ID: ${SHEET_ID || 'Tanımlı değil'}`);
  console.log(`📱 Telegram Bildirimleri: ${TELEGRAM_BOT_TOKEN && TELEGRAM_CHAT_ID ? 'Aktif' : 'Devre dışı'}`);
  console.log('\n───────────────────────────────────────────────────');
  console.log('Durdurmak için: Ctrl+C\n');

  // 2 saniye sonra tarayıcı aç
  setTimeout(() => {
    openBrowser(`http://localhost:${PORT}`);
  }, 2000);
});

// Graceful shutdown
process.on('SIGINT', () => {
  console.log('\n\n🛑 Server kapatılıyor...');
  server.close(() => {
    console.log('✅ Server kapatıldı');
    process.exit(0);
  });
});

process.on('SIGTERM', () => {
  console.log('\n\n🛑 Server kapatılıyor...');
  server.close(() => {
    console.log('✅ Server kapatıldı');
    process.exit(0);
  });
});
