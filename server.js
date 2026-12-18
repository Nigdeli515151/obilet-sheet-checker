import http from "node:http";
import { spawn } from "node:child_process";
import { timingSafeEqual } from "node:crypto";
import { pathToFileURL } from "node:url";
import { isValidDateString, getSheetsClient, readRoutes, sendTelegramMessageTo } from "./index.js";
import { requireCloud } from "./runtime.js";

export function parseCommand(text, today) {
  const [cmd, date, ...cities] = text.trim().split(/\s+/);
  if (cmd === "/liste") return { list: true };
  if (!["/tara", "/devam"].includes(cmd)) return { help: true };
  if (!isValidDateString(date) || date < today) return { invalid: true };
  return { date, cities: cities.join(" "), resume: cmd === "/devam" };
}

export function authenticated(provided, expected) {
  if (!expected || !provided || expected.length < 32) return false;
  const a = Buffer.from(provided);
  const b = Buffer.from(expected);
  return a.length === b.length && timingSafeEqual(a, b);
}

async function handle(command, reply) {
  if (command.help || command.invalid) {
    await reply("Rotalar ve sınırlar için /liste\nÖrnek: /tara 2027-01-25 Ankara,İzmir\nTüm aktif rotalar için sadece tarih girin. Yarım kalan sorgu için aynı tarih ve şehirlerle /devam kullanın.");
    return;
  }
  if (command.list) {
    const lines = (await readRoutes(await getSheetsClient())).filter(r => r.aktif)
      .map(r => "Niğde ⇄ " + r.varis + " · " + r.referansFiyat + " TL altı");
    if (!lines.length) await reply("Aktif rota yok.");
    for (let i=0; i<lines.length; i+=25) await reply(lines.slice(i,i+25).join("\n"));
    return;
  }
  await reply("Gidiş ve dönüş taraması başlıyor. " + command.date);
  const env = {...process.env, TARGET_DATE:command.date, TARGET_CITY:command.cities,
    RESUME:String(command.resume), TRIGGER_CHAT_ID:"", TRIGGER_USER_LABEL:""};
  delete env.WEBHOOK_SECRET;
  const code = await new Promise((resolve,reject)=>{
    const child=spawn(process.execPath,["index.js"],{env,stdio:"inherit"});
    child.once("error",reject);
    child.once("close",resolve);
  });
  if (code !== 0 && code !== 2) throw new Error("Tarama tamamlanamadı.");
}

export function createBot(env, run=handle, send=sendTelegramMessageTo) {
  const owner=env.TELEGRAM_CHAT_ID;
  const reply=text=>send(owner,text);
  let busy=false, last=-1;
  return http.createServer(async(req,res)=>{
    if (req.method==="GET" && req.url==="/health") return res.end("ok");
    if (req.method!=="POST" || req.url!=="/telegram" ||
        !authenticated(req.headers["x-telegram-bot-api-secret-token"],env.WEBHOOK_SECRET)) {
      res.writeHead(403).end();
      return;
    }
    let update;
    try {
      let body="";
      req.setEncoding("utf8");
      for await (const part of req) {
        body+=part;
        if (body.length>65536) return res.writeHead(413).end();
      }
      update=JSON.parse(body);
    } catch { return res.writeHead(400).end(); }
    res.end("ok");
    const msg=update?.message;
    if (!Number.isSafeInteger(update?.update_id) || update.update_id<=last ||
        msg?.chat?.type!=="private" || String(msg.chat.id)!==owner ||
        String(msg.from?.id)!==owner || typeof msg.text!=="string") return;
    last=update.update_id;
    if (busy) return reply("Tarama sürüyor.").catch(()=>{});
    busy=true;
    try {
      const today=new Intl.DateTimeFormat("sv-SE",{timeZone:"Europe/Istanbul"}).format(new Date());
      await run(parseCommand(msg.text,today),reply);
    } catch {
      await reply("İşlem tamamlanamadı. Sheets bağlantısını ve seçili rotaları kontrol edin.").catch(()=>{});
    } finally {busy=false;}
  });
}

if (process.argv[1] && import.meta.url===pathToFileURL(process.argv[1]).href) {
  requireCloud(process.env);
  const service = configured(process.env) ? createBot(process.env) : pendingService();
  service.listen(Number(process.env.PORT || 10000),"0.0.0.0");
}

export function configured(env) {
  if (!/^[0-9]+$/.test(env.TELEGRAM_CHAT_ID || "") ||
      !/^[a-zA-Z0-9_-]{32,256}$/.test(env.WEBHOOK_SECRET || "") ||
      !env.SHEET_ID || !env.TELEGRAM_BOT_TOKEN) return false;
  try {
    const auth = JSON.parse(env.GOOGLE_CREDENTIALS_JSON);
    return Boolean(auth?.client_email && auth.private_key);
  } catch { return false; }
}

export function pendingService() {
  console.log("Telegram ve Sheets ayarları bekleniyor. Tarama kapalı.");
  return http.createServer((req,res)=>{
    if (req.method === "GET" && req.url === "/health") return res.end("setup-pending");
    res.writeHead(503).end();
  });
}
