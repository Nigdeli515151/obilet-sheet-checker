// Telegram webhook bilgisini kontrol et
// Kullanim: TELEGRAM_BOT_TOKEN=your_token node check-webhook.js

const TOKEN = "8791408163:AAHpERdCCIiqzC1ZbvuusWeFd2zw_3VYd0s";

if (!TOKEN) {
  console.error("TELEGRAM_BOT_TOKEN eksik!");
  console.error("Kullanim: TELEGRAM_BOT_TOKEN=your_token node check-webhook.js");
  process.exit(1);
}

async function checkWebhook() {
  const res = await fetch(`https://api.telegram.org/bot${TOKEN}/getWebhookInfo`);
  const data = await res.json();
  
  if (!data.ok) {
    console.error("Hata:", data);
    process.exit(1);
  }
  
  console.log("\n=== TELEGRAM WEBHOOK INFO ===\n");
  console.log("URL:", data.result.url || "(webhook yok)");
  console.log("Has Custom Certificate:", data.result.has_custom_certificate);
  console.log("Pending Update Count:", data.result.pending_update_count);
  console.log("Max Connections:", data.result.max_connections);
  console.log("IP Address:", data.result.ip_address || "(yok)");
  
  if (data.result.last_error_date) {
    console.log("\n=== SON HATA ===");
    console.log("Tarih:", new Date(data.result.last_error_date * 1000));
    console.log("Mesaj:", data.result.last_error_message);
  }
  
  if (data.result.url) {
    console.log("\n=== ÖNEMLİ ===");
    console.log("Webhook aktif! Yukarıdaki URL'yi kontrol edin.");
    console.log("Bu URL muhtemelen GitHub Actions'ı tetikliyor.");
  } else {
    console.log("\n=== ÖNEMLİ ===");
    console.log("Webhook YOK! Telegram bot polling modunda mı?");
    console.log("Veya webhook başka bir bot token ile kurulmuş olabilir.");
  }
  
  console.log("\n");
}

checkWebhook().catch(err => {
  console.error("Hata:", err.message);
  process.exit(1);
});
