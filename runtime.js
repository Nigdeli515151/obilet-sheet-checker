import { chromium, firefox, webkit } from "playwright";
import { createHash } from "node:crypto";

const engines = new Map([
  ["chrome", [chromium, "chrome"]],
  ["msedge", [chromium, "msedge"]],
  ["chromium", [chromium]],
  ["firefox", [firefox]],
  ["webkit", [webkit]]
]);

export function requireCloud(env) {
  if (env.RENDER !== "true" || !env.RENDER_SERVICE_ID || env.IS_PULL_REQUEST === "true") {
    throw new Error("Canlı sorgu yalnızca Render bulut servisinde çalışır.");
  }
}

export function browserSession(name) {
  const spec = engines.get(name);
  if (!spec) throw new Error("Desteklenmeyen tarayıcı.");
  let browser, context, page;
  async function close() {
    await context?.close().catch(() => {});
    await browser?.close().catch(() => {});
    browser = context = page = undefined;
  }
  async function open() {
    if (!browser?.isConnected() || !page || page.isClosed()) {
      await close();
      const [engine, channel] = spec;
      const isChromium = engine === chromium;
      browser = await engine.launch({
        channel,
        headless: process.env.RENDER === "true",
        args: isChromium
          ? [
              "--disable-blink-features=AutomationControlled",
              "--no-sandbox",
              "--disable-setuid-sandbox",
              "--disable-dev-shm-usage"
            ]
          : []
      });
      context = await browser.newContext({
        locale: "tr-TR",
        timezoneId: "Europe/Istanbul",
        viewport: { width: 1366, height: 768 },
        userAgent: isChromium
          ? "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36"
          : undefined,
        extraHTTPHeaders: {
          "Accept-Language": "tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7"
        }
      });
      if (isChromium) {
        await context.addInitScript(() => {
          Object.defineProperty(navigator, "webdriver", {
            get: () => undefined
          });
        });
      }
      page = await context.newPage();
    }
    return page;
  }
  return { open, close };
}

export async function withRecovery(session, read, sleep) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await read(await session.open());
    } catch (error) {
      const msg = String(error.message);
      const crash = /page crashed|target crashed|target page, context or browser has been closed|browser disconnected/i.test(msg);
      const network = /ERR_(CONNECTION_RESET|CONNECTION_TIMED_OUT|NETWORK_CHANGED|TIMED_OUT)|NS_ERROR_NET_(RESET|TIMEOUT)|ECONNRESET|HTTP (502|503|504)\b/.test(msg);
      if ([403, 429].includes(error.status) || /HTTP (403|429)\b/.test(msg)) throw error;
      if (!(network || crash || error.name === "TimeoutError")) throw error;
      if (attempt >= 2) throw Object.assign(error, { temporary: true });
      if (crash) await session.close();
      await sleep([15000, 45000][attempt]);
    }
  }
}

const title = "_ObiletProgress_v1";
const marker = "obilet-sheet-checker:v1";
export function scanKey(date, jobs) {
  return createHash("sha256").update(JSON.stringify([date, jobs])).digest("hex");
}

export async function progress(sheets, spreadsheetId, key, resume) {
  const api = sheets.spreadsheets;
  const meta = await api.get({ spreadsheetId, fields: "sheets(properties(title))" });
  const exists = meta.data.sheets.some(s => s.properties.title === title);
  const update = (cells, values) => api.values.update({
    spreadsheetId, range: title + "!" + cells, valueInputOption: "RAW", requestBody: { values }
  });
  let rows = [];
  if (!exists) {
    await api.batchUpdate({ spreadsheetId, requestBody: { requests: [
      { addSheet: { properties: { title, hidden: true } } }
    ] } });
    await update("A1", [[marker]]);
  } else {
    const res = await api.values.get({ spreadsheetId, range: title + "!A:D", valueRenderOption: "UNFORMATTED_VALUE" });
    rows = res.data.values || [];
    if (rows[0]?.[0] !== marker) throw new Error("İlerleme sayfası başka amaçla kullanılıyor.");
  }
  const clear = () => api.values.clear({ spreadsheetId, range: title + "!A2:D" });
  const now = Date.now();
  if (rows[1]?.[2] > now) throw new Error("Obilet bekleme süresi devam ediyor. " + new Date(rows[1][2]).toISOString());
  if (!resume || rows[1]?.[0] !== key || !(now - rows[1]?.[1] < 3600000)) {
    await clear();
    await update("A2:B2", [[key, now]]);
    rows = [];
  }
  return {
    load(i) {
      const record = rows[i + 2];
      if (record?.[0] !== key || record[1] !== i) return null;
      try {
        const data = JSON.parse(record[2]);
        if (Number.isInteger(data.count) && typeof data.time === "string" &&
            Array.isArray(data.items) && data.items.every(x => typeof x.company === "string" &&
              Number.isFinite(x.price) && x.price > 0 && /^\d\d:\d\d$/.test(x.hour))) return data;
      } catch {}
      return null;
    },
    save(i, data) {
      return update("A" + (i + 3) + ":C" + (i + 3), [[key, i, JSON.stringify(data)]]);
    },
    pause(until) { return update("C2", [[until]]); },
    clear
  };
}
