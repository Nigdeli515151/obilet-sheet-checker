import {readRoutes, getSheetsClient, buildJobs, getTomorrowDateTR} from "./index.js";
import {remoteJourneys} from "./client.js";
async function telegram(method,body={}) {
  const res=await fetch("https://api.telegram.org/bot"+process.env.TELEGRAM_BOT_TOKEN+"/"+method,{
    method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify(body),signal:AbortSignal.timeout(15000)
  });
  const data=await res.json();
  if (!data.ok) throw new Error("Telegram "+res.status);
  return data.result;
}

async function verify() {
  try {
    await telegram("getMe");
    console.log("CHECK Telegram bot OK");
    if(process.env.TELEGRAM_CHAT_ID) {
      await telegram("getChat",{chat_id:process.env.TELEGRAM_CHAT_ID});
      console.log("CHECK Telegram chat OK");
    }
    const hook=await telegram("getWebhookInfo");
    console.log("CHECK webhook",hook.url?"active":"none");
  } catch {console.log("CHECK Telegram failed");process.exitCode=1}
  let jobs;
  try {
    jobs=buildJobs(await readRoutes(await getSheetsClient()));
    if(!jobs.length) throw new Error();
    console.log("CHECK Sheets OK");
  } catch {console.log("CHECK Sheets failed");process.exitCode=1;return}
  const date=getTomorrowDateTR();
  for(const [i,job] of jobs.slice(0,2).entries()){
    if(i) await new Promise(r=>setTimeout(r,61000));
    try {
      const rows=await remoteJourneys(job.originId,job.destinationId,date);
      console.log("CHECK Render",i===0?"outbound":"return","OK",rows.length);
    } catch(err) {
      console.log("CHECK scan failed",/^(Render|Obilet) HTTP \d+$/.test(err.message)?err.message:err.name);
      process.exitCode=1;return;
    }
  }
}
await verify();
