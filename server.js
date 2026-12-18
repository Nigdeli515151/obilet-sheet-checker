import http from "node:http";
import { pathToFileURL } from "node:url";
import { createRemoteJWKSet, jwtVerify } from "jose";
import { browserSession, requireCloud, withRecovery } from "./runtime.js";
import { fetchJourneys, isValidDateString } from "./journeys.js";

const issuer = "https://token.actions.githubusercontent.com";
const keys = createRemoteJWKSet(new URL(issuer + "/.well-known/jwks"));
const audience = "https://obilet-sheet-checker.onrender.com";
const repo = "Nigdeli515151/obilet-sheet-checker";

export async function authenticate(token, keySet=keys) {
  const {payload:p} = await jwtVerify(token,keySet,{
    algorithms:["RS256"], issuer, audience, maxTokenAge:"5m",
    requiredClaims:["exp","iat","jti","repository_id","ref","workflow_ref","event_name"]
  });
  const production=p.ref==="refs/heads/main" && p.event_name==="workflow_dispatch";
  const check=p.ref==="refs/heads/codex/obilet-chrome" && p.event_name==="push";
  if (p.repository_id!=="1214895172" || p.repository!==repo ||
      p.workflow_ref!==repo+"/.github/workflows/run.yml@"+p.ref || !(production || check))
    throw new Error("Unauthorized");
  return p;
}

export function createScanner(auth=authenticate, session=browserSession("chromium"), read=fetchJourneys) {
  let busy=false, until=0;
  const seen=new Map();
  return http.createServer(async(req,res)=>{
    const send=(code,data)=>{
      res.writeHead(code,{"Content-Type":"application/json","Cache-Control":"no-store"});
      res.end(JSON.stringify(data));
    };
    if(req.method==="GET" && req.url==="/health") return send(200,{ok:true,mode:"oidc"});
    if(req.method!=="POST" || req.url!=="/scan") return send(404,{});
    let identity;
    try {
      const token=req.headers.authorization?.match(/^Bearer (\S+)$/)?.[1];
      if(!token) return send(401,{});
      identity=await auth(token);
    } catch {return send(401,{})}
    for (const [id,expires] of seen) if(expires<Date.now()) seen.delete(id);
    if(seen.has(identity.jti)) return send(401,{});
    seen.set(identity.jti,identity.exp*1000);
    let data;
    try {
      let input="";
      for await(const chunk of req) {
        input+=chunk;
        if(input.length>512) return send(413,{});
      }
      data=JSON.parse(input);
    } catch {return send(400,{})}
    const {from,to,date}=data||{};
    if(![from,to].every(v=>typeof v==="string" && /^[1-9]\d{0,8}$/.test(v)) ||
       ![from,to].includes("398") || from===to || typeof date!=="string" || !isValidDateString(date))
      return send(400,{});
    if(busy || Date.now()<until) return send(429,{waitUntil:new Date(Math.max(Date.now()+60000,until)).toISOString()});
    busy=true;
    until=Date.now()+60000;
    try {
      const journeys=await withRecovery(session,p=>read(p,from,to,date),ms=>new Promise(r=>setTimeout(r,ms)));
      send(200,{journeys});
    } catch(e) {
      const status=[403,429,502,503,504].includes(e.status)?e.status:502;
      if(status===429 && e.waitUntil) until=Math.max(until,Date.parse(e.waitUntil));
      console.log("Sefer sorgusu tamamlanamadı", status, e.name);
      send(status,{source:"obilet",waitUntil:e.waitUntil||null});
    } finally {
      await session.close();
      busy=false;
    }
  });
}

if(process.argv[1] && import.meta.url===pathToFileURL(process.argv[1]).href) {
  requireCloud(process.env);
  createScanner().listen(Number(process.env.PORT||10000),"0.0.0.0");
}
