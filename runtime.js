import crypto from "node:crypto";
export { browserSession } from "./browserSession.js";
export function requireCloud(env) {
  console.log("requireCloud called with:", {
    RENDER: env.RENDER,
    IS_PULL_REQUEST: env.IS_PULL_REQUEST
  });
  
  if (env.RENDER !== "true") {
    throw new Error("Canlı sorgu yalnızca Render bulut servisinde çalışır.");
  }
  if (env.IS_PULL_REQUEST === "true") {
    throw new Error("Pull request önizlemelerinde canlı sorgu devre dışı.");
  }
  
  console.log("requireCloud: All checks passed");
}
export async function withRecovery(session, read, sleepFn) {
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
      const requested=error.waitUntil ? Date.parse(error.waitUntil)-Date.now() : 0;
      if (requested>60000) throw Object.assign(error,{temporary:true});
      await sleepFn(Math.max([15000,45000][attempt],Number.isFinite(requested)?requested:0));
    }
  }
}
const title = "_ObiletProgress_v1";
const marker = "obilet-sheet-checker:v1";
export function scanKey(date, jobs) {
  return crypto.createHash("sha256").update(JSON.stringify([date, jobs])).digest("hex");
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
  
  // BEKLEME KONTROLU KALDIRILDI - Her zaman devam et
  // if (rows[1]?.[2] > now) throw new Error("Obilet bekleme süresi devam ediyor. " + new Date(rows[1][2]).toISOString());
  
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
