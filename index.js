import { pathToFileURL } from "node:url";
import { progress, scanKey } from "./runtime.js";
import { isValidDateString } from "./journeys.js";
import { remoteJourneys } from "./client.js";
import { google } from "googleapis";

const SHEET_ID = process.env.SHEET_ID;
const SHEET_INPUT_NAME = "Guzergahlar";
const SHEET_OUTPUT_NAME = "Farkli_Fiyatlar";
const SHEET_DEBUG_NAME = "Debug";
const SHEET_SETTINGS_NAME = "Ayarlar";

const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const TARGET_DATE = process.env.TARGET_DATE;
const TARGET_CITY = process.env.TARGET_CITY;
const TRIGGER_CHAT_ID = process.env.TRIGGER_CHAT_ID;
const TRIGGER_USER_LABEL = process.env.TRIGGER_USER_LABEL;

const NIGDE_ID = 398;
const NIGDE_NAME = "Niğde";

const MIN_ROUTE_INTERVAL_MS = 60_000;
const SYNC_EVERY_N_UPDATES = 4;
export function getTomorrowDateTR() {
  const trNow = new Date(
    new Date().toLocaleString("en-US", { timeZone: "Europe/Istanbul" })
  );

  trNow.setDate(trNow.getDate() + 1);

  const y = trNow.getFullYear();
  const m = String(trNow.getMonth() + 1).padStart(2, "0");
  const d = String(trNow.getDate()).padStart(2, "0");

  return `${y}-${m}-${d}`;
}

function resolveTargetDateTR() {
  const manual = String(TARGET_DATE || "").trim();
  if (manual && isValidDateString(manual)) return manual;
  return getTomorrowDateTR();
}

function getNowTR() {
  return new Date().toLocaleString("tr-TR", { timeZone: "Europe/Istanbul" });
}

function parseGoogleCredentials() {
  const raw = process.env.GOOGLE_CREDENTIALS_JSON;
  if (!raw) throw new Error("GOOGLE_CREDENTIALS_JSON eksik.");
  return JSON.parse(raw);
}

export async function getSheetsClient() {
  const credentials = parseGoogleCredentials();
  const auth = new google.auth.GoogleAuth({
    credentials,
    scopes: ["https://www.googleapis.com/auth/spreadsheets"]
  });
  return google.sheets({ version: "v4", auth });
}

export async function readRoutes(sheets) {
  const res = await sheets.spreadsheets.values.get({
    spreadsheetId: SHEET_ID,
    range: `${SHEET_INPUT_NAME}!A:D`
  });

  const rows = res.data.values || [];
  if (rows.length <= 1) return [];

  return rows.slice(1).map((row, index) => {
    const aktifRaw = String(row[3] || "").trim().toLowerCase();

    return {
      index,
      varis: String(row[0] || "").trim(),
      varisId: String(row[1] || "").trim(),
      referansFiyat: Number(row[2] || 0),
      aktif:
        aktifRaw === "true" ||
        aktifRaw === "evet" ||
        aktifRaw === "1" ||
        aktifRaw === "x" ||
        aktifRaw === "aktif"
    };
  });
}

async function readSortMode(sheets) {
  try {
    const res = await sheets.spreadsheets.values.get({
      spreadsheetId: SHEET_ID,
      range: `${SHEET_SETTINGS_NAME}!A:B`
    });

    const rows = res.data.values || [];
    for (const row of rows) {
      const key = String(row[0] || "").trim().toLowerCase();
      const value = String(row[1] || "").trim().toLowerCase();

      if (key === "siralama" && ["firma", "sehir", "fiyat"].includes(value)) {
        return value;
      }
    }
  } catch {
    console.log("Ayarlar sayfasi okunamadi, varsayilan siralama kullanilacak.");
  }

  return "firma";
}

function formatHour(value) {
  if (!value) return "";
  const s = String(value);
  const m = s.match(/T(\d{2}):(\d{2})/);
  if (m) return `${m[1]}:${m[2]}`;
  return s;
}

function normalizeJourneys(journeys) {
  const seen = new Set();
  const out = [];

  for (const item of journeys) {
    const company = String(item["partner-name"] || "").trim();
    const price = Number(item?.journey?.["internet-price"]);
    const departureRaw = item?.journey?.departure || "";
    const hour = formatHour(departureRaw);

    if (!company || !Number.isFinite(price) || !hour) continue;

    const key = `${company}|${hour}|${price}`;
    if (seen.has(key)) continue;
    seen.add(key);

    out.push({ company, price, departureRaw, hour });
  }

  out.sort((a, b) => a.hour.localeCompare(b.hour));
  return out;
}

async function clearAndWriteRange(sheets, range, values) {
  await sheets.spreadsheets.values.clear({
    spreadsheetId: SHEET_ID,
    range
  });

  await sheets.spreadsheets.values.update({
    spreadsheetId: SHEET_ID,
    range: range.split("!")[0] + "!A1",
    valueInputOption: "RAW",
    requestBody: { values }
  });
}

async function scanSequentially(jobs, runJob, sleep, saved) {
  let completed = 0;
  for (const job of jobs) {
    if (completed > 0 && !saved(job)) await sleep(MIN_ROUTE_INTERVAL_MS);
    try {
      await runJob(job);
    } catch (error) {
      return { completed, error };
    }
    completed++;
  }
  return { completed, error: null };
}

function sortResultRows(rows, mode) {
  rows.sort((a, b) => {
    if (mode === "sehir") {
      const cityCmp = String(a[2]).localeCompare(String(b[2]), "tr");
      if (cityCmp !== 0) return cityCmp;
      const firmaCmp = String(a[0]).localeCompare(String(b[0]), "tr");
      if (firmaCmp !== 0) return firmaCmp;
      return String(a[4]).localeCompare(String(b[4]));
    }

    if (mode === "fiyat") {
      const fiyatCmp = Number(a[5]) - Number(b[5]);
      if (fiyatCmp !== 0) return fiyatCmp;
      const firmaCmp = String(a[0]).localeCompare(String(b[0]), "tr");
      if (firmaCmp !== 0) return firmaCmp;
      return String(a[4]).localeCompare(String(b[4]));
    }

    const firma = String(a[0]).localeCompare(String(b[0]), "tr");
    if (firma !== 0) return firma;
    const yon = String(a[1]).localeCompare(String(b[1]), "tr");
    if (yon !== 0) return yon;
    const guzergah = String(a[2]).localeCompare(String(b[2]), "tr");
    if (guzergah !== 0) return guzergah;
    return String(a[4]).localeCompare(String(b[4]));
  });
}

function parseCityFilterList(raw) {
  const text = String(raw || "").trim();
  if (!text) return [];
  return text
    .split(",")
    .map(x => x.trim())
    .filter(Boolean)
    .map(x => x.toLocaleLowerCase("tr-TR"));
}

export function buildJobs(routes) {
  const cityFilterList = parseCityFilterList(TARGET_CITY);
  const useCityFilter = cityFilterList.length > 0;
  const citySet = new Set(cityFilterList);

  const jobs = [];
  let jobIndex = 0;

  for (const route of routes) {
    if (!route.aktif) continue;

    if (useCityFilter) {
      const routeCity = String(route.varis || "").trim().toLocaleLowerCase("tr-TR");
      if (!citySet.has(routeCity)) continue;
    }

    if (!route.varis || !route.varisId || !Number.isFinite(route.referansFiyat) || route.referansFiyat <= 0) {
      continue;
    }

    jobs.push({
      queueIndex: jobIndex++,
      routeName: route.varis,
      routeId: route.varisId,
      referansFiyat: route.referansFiyat,
      direction: "Gidis",
      originId: NIGDE_ID,
      originName: NIGDE_NAME,
      destinationId: route.varisId,
      destinationName: route.varis,
      pass: 1
    });

    jobs.push({
      queueIndex: jobIndex++,
      routeName: route.varis,
      routeId: route.varisId,
      referansFiyat: route.referansFiyat,
      direction: "Donus",
      originId: route.varisId,
      originName: route.varis,
      destinationId: NIGDE_ID,
      destinationName: NIGDE_NAME,
      pass: 1
    });
  }

  return jobs;
}

function groupRowsByCompany(rows) {
  const map = new Map();

  for (const row of rows) {
    const [firma, yon, guzergah, tarih, saat, fiyat] = row;
    if (!map.has(firma)) map.set(firma, []);
    map.get(firma).push({ yon, guzergah, tarih, saat, fiyat });
  }

  for (const [, items] of map) {
    items.sort((a, b) => {
      const routeCmp = String(a.guzergah).localeCompare(String(b.guzergah), "tr");
      if (routeCmp !== 0) return routeCmp;
      return String(a.saat).localeCompare(String(b.saat));
    });
  }

  return map;
}

function splitLongTelegramText(text, maxLen = 3500) {
  if (text.length <= maxLen) return [text];

  const lines = text.split("\n");
  const out = [];
  let current = "";

  for (const line of lines) {
    const candidate = current ? `${current}\n${line}` : line;

    if (candidate.length > maxLen) {
      if (current) {
        out.push(current);
        current = line;
      } else {
        let start = 0;
        while (start < line.length) {
          out.push(line.slice(start, start + maxLen));
          start += maxLen;
        }
        current = "";
      }
    } else {
      current = candidate;
    }
  }

  if (current) out.push(current);
  return out;
}

function buildTelegramMessages(resultRows, sonKontrol, tarih) {
  const cityText = TARGET_CITY ? `\nSehir(ler): ${TARGET_CITY}` : "";

  if (!resultRows.length) {
    return [`Kontrol bitti.\nTarih: ${tarih}${cityText}\nUygun fiyat bulunamadi.\nSon kontrol: ${sonKontrol}`];
  }

  const grouped = groupRowsByCompany(resultRows);
  const messages = [];

  let current = `Kontrol bitti.\nTarih: ${tarih}${cityText}\nSon kontrol: ${sonKontrol}\n`;

  for (const [firma, items] of grouped.entries()) {
    let section = `\n${firma}\n`;

    for (const item of items) {
      section += `- ${item.yon} | ${item.guzergah} | ${item.saat} | ${item.fiyat} TL\n`;
    }

    if ((current + section).length > 3200) {
      messages.push(...splitLongTelegramText(current.trim(), 3500));
      current = section;
    } else {
      current += section;
    }
  }

  if (current.trim()) {
    messages.push(...splitLongTelegramText(current.trim(), 3500));
  }

  return messages;
}

function prependTriggerInfo(messages) {
  const who = String(TRIGGER_USER_LABEL || "").trim() || `Chat ${TRIGGER_CHAT_ID || "-"}`;
  return messages.map((msg, i) => i === 0 ? `Baslatan: ${who}\n\n${msg}` : msg);
}

export async function sendTelegramMessageTo(chatId, text) {
  if (!TELEGRAM_BOT_TOKEN || !chatId) {
    console.log("Telegram bilgileri eksik, mesaj gonderilmedi.");
    return;
  }

  const res = await fetch(`https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ chat_id: chatId, text, link_preview_options: { is_disabled: true } })
  });

  if (!res.ok) {
    throw new Error(`Telegram gonderim hatasi: ${res.status}`);
  }
}

async function sendTelegramMessages(messages) {
  messages = prependTriggerInfo(messages);

  const targets = new Set();
  if (TRIGGER_CHAT_ID) targets.add(String(TRIGGER_CHAT_ID));
  if (TELEGRAM_CHAT_ID) targets.add(String(TELEGRAM_CHAT_ID));

  for (const target of targets) {
    for (const msg of messages) {
      await sendTelegramMessageTo(target, msg);
    }
  }
}

async function main() {
  if (process.env.GITHUB_ACTIONS !== "true") throw new Error("GitHub Actions kimliği gerekli.");
  if (!SHEET_ID) throw new Error("SHEET_ID eksik.");

  const sheets = await getSheetsClient();
  const routes = await readRoutes(sheets);
  const sortMode = await readSortMode(sheets);
  const tarih = resolveTargetDateTR();
  const sonKontrol = getNowTR();

  const jobs = buildJobs(routes);
  if (!jobs.length) {
    throw new Error("Kontrol edilecek aktif guzergah yok. Sehir filtresini ve Guzergahlar sayfasini kontrol edin.");
  }


  const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
  let checkpoint;
  try {
    checkpoint = await progress(sheets, SHEET_ID, scanKey(tarih, jobs), process.env.RESUME !== "false");
  } catch (error) {
    const reason = error.message.startsWith("Obilet bekleme") ? error.message : "İlerleme sayfası açılamadı.";
    await sendTelegramMessages([reason]);
    process.exitCode = 2;
    return;
  }
  let reused = 0;
  const debugMap = new Map();
  for (const j of jobs) {
    debugMap.set(j.queueIndex, [
      j.routeName,
      j.routeId,
      j.referansFiyat,
      `${j.direction} | ${j.originName} -> ${j.destinationName}`,
      0,
      "Sirada"
    ]);
  }

  const resultRows = [];
  let sheetSyncFailed = false;
  let writeChain = Promise.resolve();
  let pendingSyncCounter = 0;

  const syncSheets = async () => {
    const debugRows = Array.from(debugMap.entries())
      .sort((a, b) => a[0] - b[0])
      .map(([, row]) => row);
    await clearAndWriteRange(sheets, `${SHEET_DEBUG_NAME}!A:Z`, [
      ["Varis", "VarisID", "ReferansFiyat", "YonGuzergah", "SeferSayisi", "Durum"],
      ...debugRows
    ]);
  };

  const queueSync = (force = false) => {
    pendingSyncCounter += 1;

    if (!force && pendingSyncCounter < SYNC_EVERY_N_UPDATES) {
      return writeChain;
    }

    pendingSyncCounter = 0;

    writeChain = writeChain.then(async () => {
      try {
        await syncSheets();
        sheetSyncFailed = false;
      } catch (error) {
        sheetSyncFailed = true;
        const status = error?.response?.status;
        console.error(`Sheets cikti yazma hatasi${status ? ` | HTTP ${status}` : ""}`);
      }
    });

    return writeChain;
  };

  async function runJob(job) {
    const { queueIndex, routeName, routeId, referansFiyat, direction,
      originId, originName, destinationId, destinationName } = job;
    const routeLabel = `${originName} -> ${destinationName}`;
    const setDebug = async (status, count = 0) => {
      debugMap.set(queueIndex, [routeName, routeId, referansFiyat,
        `${direction} | ${routeLabel}`, count, status]);
      console.log(`${direction} ${routeLabel} | ${status}`);
      await queueSync();
    };
    try {
      let record = checkpoint.load(queueIndex);
      if (record) {
        reused++;
      } else {
        const raw = await remoteJourneys(originId, destinationId, tarih);
        const normalized = normalizeJourneys(raw);
        record = {
          time: getNowTR(), count: normalized.length,
          items: normalized.filter(item => item.price < referansFiyat)
            .map(({ company, price, hour }) => ({ company, price, hour }))
        };
        await checkpoint.save(queueIndex, record);
      }
      for (const item of record.items) {
        if (item.price < referansFiyat) resultRows.push([item.company, direction,
          routeLabel, tarih, item.hour, item.price, record.time]);
      }
      await setDebug("OK " + record.time, record.count);
    } catch (error) {
      const message = /^(Obilet|Render) /.test(error.message) ? error.message.split("\n")[0] :
        "Tarayıcı, bağlantı veya ilerleme kaydı hatası";
      if (error.status === 429) {
        await checkpoint.pause(error.waitUntil ? Date.parse(error.waitUntil) : Date.now() + 60000)
          .catch(() => console.error("Bekleme süresi kaydedilemedi."));
      }
      await setDebug("Hata | " + message);
      throw Object.assign(new Error(message), { temporary: error.temporary });
    }
  }

  await queueSync(true);
  const scan = await scanSequentially(jobs, runJob, sleep, job => checkpoint.load(job.queueIndex));
  await queueSync(true);

  if (scan.error) {
    const detail = `Tarama durduruldu. Kontrol: ${scan.completed}/${jobs.length}. ${scan.error.message}`;
    const notices = [detail + "\nÖnceki fiyat tablosu değiştirilmedi."];
    if (scan.error.message === "Obilet HTTP 403") {
      const job = jobs[scan.completed];
      const base = "https://www.obilet.com/seferler/";
      notices.push("Obilet erişimi reddetti. Tarayıcıda kontrol edebilirsiniz.\n" +
        job.routeName + " · " + tarih + " · " + job.referansFiyat + " TL altı\n" +
        "Gidiş " + base + NIGDE_ID + "-" + job.routeId + "/" + tarih + "\n" +
        "Dönüş " + base + job.routeId + "-" + NIGDE_ID + "/" + tarih);
    }
    try {
      await sendTelegramMessages(notices);
    } catch (error) {
      console.error(`Telegram durum bildirimi başarısız: ${error.message}`);
    }
    process.exitCode = 2;
    return;
  }
  if (sheetSyncFailed) {
    throw new Error("Sheets Debug sayfası yazılamadı. Sonuclar Telegram'a gonderilmedi.");
  }
  sortResultRows(resultRows, sortMode);
  await clearAndWriteRange(sheets, `${SHEET_OUTPUT_NAME}!A:Z`, [
    ["Firma", "Yon", "Guzergah", "Tarih", "Saat", "Fiyat", "SonKontrol"],
    ...(resultRows.length ? resultRows : [["-", "-", "-", tarih, "-", "-", sonKontrol]])
  ]);
  const messages = buildTelegramMessages(resultRows, sonKontrol, tarih);
  if (reused) messages.unshift(reused + " yön için son bir saat içindeki kayıt kullanıldı. Saatler Sheets’te.");
  await checkpoint.clear();
  await sendTelegramMessages(messages);

  console.log("Tamamlandi.");
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) main().catch((err) => {
  const status = err?.response?.status;
  // Google client errors may contain request headers; do not dump their objects.
  console.error(`Kontrol basarisiz: ${status ? `HTTP ${status}` : (err?.message || "Bilinmeyen hata")}`);
  process.exit(1);
});
