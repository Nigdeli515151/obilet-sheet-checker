import {randomUUID} from "node:crypto";
import {createProvider} from "./obilet.js";
import {JourneyCache} from "./cache.js";
import http from "node:http";
import { pathToFileURL } from "node:url";
import { createRemoteJWKSet, jwtVerify } from "jose";
import { requireCloud, withRecovery } from "./runtime.js";
import { fetchJourneys, isValidDateString } from "./journeys.js";
const issuer = "https://token.actions.githubusercontent.com";
const audience = "https://obilet-sheet-checker.onrender.com";
const repo = "Nigdeli515151/obilet-sheet-checker";
let keys = null;
function getKeys() {
  if (!keys) {
    keys = createRemoteJWKSet(new URL(issuer + "/.well-known/jwks"));
  }
  return keys;
}
export async function authenticate(token, keySet) {
  const ks = keySet || getKeys();
  const {payload:p} = await jwtVerify(token, ks, {
    algorithms:["RS256"], issuer, audience, maxTokenAge:"5m",
    requiredClaims:["exp","iat","jti","repository_id","ref","workflow_ref","event_name"]
  });
  const production=p.ref==="refs/heads/main" && p.event_name==="workflow_dispatch";
  const check=p.ref==="refs/heads/codex/obilet-chrome" && p.event_name==="push";
  const workflowOk = p.workflow_ref===repo+"/.github/workflows/run.yml@"+p.ref ||
                     p.workflow_ref===repo+"/.github/workflows/obilet-check.yml@"+p.ref;
  if (p.repository_id!=="1214895172" || p.repository!==repo || !workflowOk || !(production || check))
    throw new Error("Unauthorized");
  return p;
}
export function createScanner(auth=authenticate, session=null, read=null, options={}) {
  const provider=options.provider || createProvider();
  const cache=options.cache || new JourneyCache();
  const now=options.now || Date.now;
  let busy=false, until=0;
  const seen=new Map();
  const app=http.createServer(async(req,res)=>{
    const runId=randomUUID(), start=performance.now();
    const send=(code,data)=>{
      if (res.destroyed) return;
      const headers={"Content-Type":"application/json","Cache-Control":"no-store"};
      if ([429,503].includes(code) && data.waitUntil) headers["Retry-After"]=String(Math.max(1,Math.ceil((Date.parse(data.waitUntil)-now())/1000)));
      res.writeHead(code,headers); res.end(JSON.stringify(data));
    };
    if(req.method==="GET" && req.url==="/health") return send(200,{ok:true,mode:"oidc"});
    
    // Telegram trigger endpoint (GitHub Actions bypass)
    if(req.method==="POST" && req.url==="/trigger") {
      const authHeader = req.headers.authorization;
      const expectedToken = process.env.TRIGGER_SECRET || "change-me";
      
      if(authHeader !== `Bearer ${expectedToken}`) {
        return send(401, {error: "Unauthorized"});
      }
      
      // Telegram'dan gelen parametreleri al
      let triggerData;
      try {
        let input = "";
        for await(const chunk of req) {
          input += chunk;
        }
        triggerData = JSON.parse(input);
      } catch {
        return send(400, {error: "Invalid JSON"});
      }
      
      const targetDate = triggerData.targetDate || process.env.TARGET_DATE || "";
      const targetCity = triggerData.targetCity || process.env.TARGET_CITY || "";
      
      console.log(JSON.stringify({
        event: "telegram_trigger",
        runId,
        targetDate,
        targetCity,
        timestamp: new Date().toISOString()
      }));
      
      // index.js'i çalıştır (async olarak, arka planda)
      setImmediate(async () => {
        try {
          // Environment değişkenlerini geçici olarak set et
          const originalDate = process.env.TARGET_DATE;
          const originalCity = process.env.TARGET_CITY;
          
          if (targetDate) process.env.TARGET_DATE = targetDate;
          if (targetCity) process.env.TARGET_CITY = targetCity;
          
          const { main } = await import(`./index.js?t=${Date.now()}`);
          if (typeof main === "function") {
            await main();
          }
          
          // Geri yükle
          if (originalDate !== undefined) process.env.TARGET_DATE = originalDate;
          else delete process.env.TARGET_DATE;
          if (originalCity !== undefined) process.env.TARGET_CITY = originalCity;
          else delete process.env.TARGET_CITY;
          
          console.log(JSON.stringify({
            event: "telegram_trigger_complete",
            runId,
            timestamp: new Date().toISOString()
          }));
        } catch (error) {
          console.error(JSON.stringify({
            event: "telegram_trigger_error",
            runId,
            error: error.message,
            stack: error.stack
          }));
        }
      });
      
      return send(202, {
        ok: true,
        message: "Tarama başlatıldı",
        targetDate: targetDate || "yarın",
        targetCity: targetCity || "tüm aktifler"
      });
    }
    
    if(req.method!=="POST" || req.url!=="/scan") return send(404,{});
    let identity;
    try {
      const token=req.headers.authorization?.match(/^Bearer (\S+)$/)?.[1];
      if(!token) return send(401,{});
      identity=await auth(token);
    } catch {return send(401,{})}
    for (const [id,expires] of seen) if(expires<now()) seen.delete(id);
    if(seen.has(identity.jti)) return send(401,{});
    if(seen.size>=10000) return send(503,{code:"CAPACITY_LIMIT"});
    seen.set(identity.jti,identity.exp*1000);
    let data;
    try {
      let input="", size=0;
      for await(const chunk of req) {
        size+=Buffer.byteLength(chunk);
        if(size>512) return send(413,{});
        input+=chunk;
      }
      data=JSON.parse(input);
    } catch {return send(400,{})}
    const {from,to,date}=data||{};
    if(![from,to].every(v=>typeof v==="string" && /^[1-9]\d{0,8}$/.test(v)) ||
       from===to || typeof date!=="string" || !isValidDateString(date)) return send(400,{});
    const key=JSON.stringify([provider.mode,from,to,date]);
    const saved=cache.get(key);
    if(saved) return send(200,{...saved,meta:{...saved.meta,cached:true,runId}});
    if(busy || now()<until) return send(429,{source:"render",waitUntil:new Date(Math.max(now()+60000,until)).toISOString()});
    busy=true; until=now()+60000;
    try {
      const journeys=read
        ? await withRecovery(session,p=>read(p,from,to,date),ms=>new Promise(r=>setTimeout(r,ms)))
        : await provider.read(from,to,date);
      const payload={journeys,meta:{runId,cached:false,fetchedAt:new Date(now()).toISOString(),provider:provider.mode}};
      cache.set(key,payload);
      send(200,payload);
    } catch(e) {
      const status=[400,401,403,429,502,503,504].includes(e.status)?e.status:502;
      if(e.waitUntil && Number.isFinite(Date.parse(e.waitUntil))) until=Math.max(until,Date.parse(e.waitUntil));
      if(status===403 || e.diagnostic?.challenge) until=Math.max(until,now()+15*60000);
      console.log(JSON.stringify({event:"scan_error",runId,status,code:e.code||null,diagnostic:e.diagnostic||null}));
      const source=['WEB_PERMISSION_REQUIRED','API_NOT_CONFIGURED'].includes(e.code)?'render':'obilet';
      send(status,{source,runId,code:e.code||e.diagnostic?.type||"UPSTREAM_ERROR",waitUntil:e.waitUntil||null});
    } finally {
      try {if(session) await session.close();else await provider.close();}
      catch {console.error(JSON.stringify({event:"close_error",runId}));}
      busy=false;
      console.log(JSON.stringify({event:"scan_complete",runId,elapsedMs:Math.round(performance.now()-start),nodeMemory:process.memoryUsage()}));
    }
  });
  app.requestTimeout=15000;
  app.headersTimeout=10000;
  return app;
}
if(process.argv[1] && import.meta.url===pathToFileURL(process.argv[1]).href) {
  console.log("=== SERVER STARTUP DEBUG ===");
  console.log("ENV CHECK:", {
    RENDER: process.env.RENDER,
    IS_PULL_REQUEST: process.env.IS_PULL_REQUEST,
    PORT: process.env.PORT,
    OBILET_PROVIDER: process.env.OBILET_PROVIDER,
    BROWSER_NAME: process.env.BROWSER_NAME,
    HAS_GOOGLE_CREDS: !!process.env.GOOGLE_CREDENTIALS_JSON,
    HAS_SHEET_ID: !!process.env.SHEET_ID,
    HAS_TELEGRAM_TOKEN: !!process.env.TELEGRAM_BOT_TOKEN
  });
  
  try {
    console.log("Step 1: Calling requireCloud...");
    requireCloud(process.env);
    console.log("Step 1: requireCloud OK");
    
    console.log("Step 2: Creating scanner...");
    const app=createScanner();
    console.log("Step 2: Scanner created OK");
    
    console.log("Step 3: Starting server on port", Number(process.env.PORT||10000));
    app.listen(Number(process.env.PORT||10000),"0.0.0.0", () => {
      console.log("=== SERVER STARTED SUCCESSFULLY ===");
    });
    
    const stop=()=>{app.close(()=>process.exit(0));setTimeout(()=>process.exit(1),10000).unref();};
    process.once('SIGTERM',stop); process.once('SIGINT',stop);
  } catch (error) {
    console.error("=== SERVER STARTUP FAILED ===");
    console.error("Error:", error);
    console.error("Stack:", error.stack);
    process.exit(1);
  }
}
