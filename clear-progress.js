// Progress sayfasını temizle
// Kullanim: node clear-progress.js

import { getSheetsClient } from "./index.js";

const SHEET_ID = process.env.SHEET_ID;
const PROGRESS_SHEET = "_ObiletProgress_v1";

async function clearProgress() {
  if (!SHEET_ID) {
    console.error("SHEET_ID environment variable eksik!");
    process.exit(1);
  }

  try {
    console.log("Sheets client aliniyor...");
    const sheets = await getSheetsClient();
    
    console.log("Progress sayfasi temizleniyor...");
    await sheets.spreadsheets.values.clear({
      spreadsheetId: SHEET_ID,
      range: `${PROGRESS_SHEET}!A2:D`
    });
    
    console.log("\n✅ Progress sayfasi temizlendi!");
    console.log("Simdi Telegram'dan tekrar test edebilirsiniz.\n");
  } catch (error) {
    console.error("Hata:", error.message);
    process.exit(1);
  }
}

clearProgress();
