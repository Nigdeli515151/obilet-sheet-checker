/**
 * Telegram Bot Komutlarını Ayarlama Scripti
 * 
 * Bu script BotFather'da bot komutlarını otomatik olarak ayarlar.
 * 
 * Kullanım:
 * node setup-bot-commands.js
 */

import 'dotenv/config';

const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;

if (!TELEGRAM_BOT_TOKEN) {
  console.error('❌ TELEGRAM_BOT_TOKEN tanımlı değil!');
  process.exit(1);
}

const commands = [
  {
    command: 'start',
    description: '🏠 Ana menü ve hoş geldin mesajı'
  },
  {
    command: 'tarama',
    description: '🚀 Hızlı tarama başlat (yarın, tüm rotalar)'
  },
  {
    command: 'guzergahlar',
    description: '📍 Aktif ve pasif güzergah listesi'
  },
  {
    command: 'durum',
    description: '📊 Bot durumu ve istatistikler'
  },
  {
    command: 'yardim',
    description: '❓ Yardım ve komut listesi'
  }
];

async function setupCommands() {
  console.log('🔧 Bot komutları ayarlanıyor...\n');

  try {
    const response = await fetch(
      `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/setMyCommands`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ commands })
      }
    );

    const result = await response.json();

    if (result.ok) {
      console.log('✅ Bot komutları başarıyla ayarlandı!\n');
      console.log('📱 Ayarlanan komutlar:\n');
      commands.forEach(cmd => {
        console.log(`   /${cmd.command} - ${cmd.description}`);
      });
      console.log('\n💡 Telegram\'da bota / yazarak komutları görebilirsin!');
    } else {
      console.error('❌ Hata:', result.description);
      process.exit(1);
    }

  } catch (error) {
    console.error('❌ Bağlantı hatası:', error.message);
    process.exit(1);
  }
}

// Bot bilgilerini göster
async function showBotInfo() {
  try {
    const response = await fetch(
      `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/getMe`
    );
    const result = await response.json();

    if (result.ok) {
      const bot = result.result;
      console.log('\n🤖 Bot Bilgileri:');
      console.log(`   İsim: ${bot.first_name}`);
      console.log(`   Kullanıcı Adı: @${bot.username}`);
      console.log(`   ID: ${bot.id}`);
      console.log('');
    }
  } catch (error) {
    // Sessizce devam et
  }
}

// Ana fonksiyon
async function main() {
  console.log('═══════════════════════════════════════');
  console.log('  Telegram Bot Komutları Kurulum');
  console.log('═══════════════════════════════════════\n');

  await showBotInfo();
  await setupCommands();

  console.log('\n═══════════════════════════════════════');
  console.log('  Kurulum Tamamlandı!');
  console.log('═══════════════════════════════════════\n');
}

main();
