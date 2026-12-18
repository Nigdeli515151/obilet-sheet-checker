import test from "node:test";
import assert from "node:assert/strict";
import { browserSession, withRecovery, requireCloud, progress, scanKey } from "./runtime.js";
import { fetchJourneys } from "./index.js";

test("yerel ve kişisel sunucularda canlı tarama kapalı", () => {
  assert.throws(() => requireCloud({}));
  assert.throws(() => requireCloud({GITHUB_ACTIONS:"true", RUNNER_ENVIRONMENT:"self-hosted"}));
  requireCloud({RENDER:"true", RENDER_SERVICE_ID:"test"});
});

test("geçici arıza, tarayıcı çökmesi ve yedek sunucu kararı", async () => {
  const waits=[];
  let resets=0;
  const session={open:async()=>({}),close:async()=>resets++};
  const fail=async()=>{throw new Error("page crashed")};
  await assert.rejects(withRecovery(session,fail,n=>waits.push(n)),e=>e.temporary===true);
  assert.equal(resets,2);
  assert.deepEqual(waits,[15000,45000]);
  for(const code of [403,429,502,503,504]) {
    let attempts=0;
    const read=async()=>{attempts++; throw new Error("HTTP "+code)};
    await assert.rejects(withRecovery(session,read,async()=>{}), e=>Boolean(e.temporary)===(code>=500));
    assert.equal(attempts,code>=500?3:1);
  }
});

test("başarılı yön saklanır, fiyat değişimi kaydı geçersiz kılar",async()=>{
  let rows=[], exists=false;
  const api={
    get:async()=>({data:{sheets:exists?[{properties:{title:"_ObiletProgress_v1"}}]:[]}}),
    batchUpdate:async()=>{exists=true},
    values:{
      clear:async()=>{rows=rows.slice(0,1)},
      update:async({range,requestBody})=>{
        const i=Number(range.split("!")[1].match(/\d+/)[0])-1;
        if(range.endsWith("!C2")) rows[i][2]=requestBody.values[0][0];
        else rows[i]=requestBody.values[0];
      },
      get:async()=>({data:{values:structuredClone(rows)}})
    }
  };
  const open=price=>progress({spreadsheets:api},"test",scanKey("2030-01-01",[{price}]),true);
  let p=await open(800);
  const result={time:"10:00",count:1,items:[{company:"Test",price:700,hour:"15:00"}]};
  await p.save(0,result);
  p=await open(800);
  assert.deepEqual(p.load(0),result);
  assert.equal(p.load(1),null);
  p=await open(700);
  assert.equal(p.load(0),null);
  await p.pause(Date.now()+60000);
  await assert.rejects(open(900),/bekleme/);
});

for(const name of (process.env.TEST_BROWSERS||"").split(",").filter(Boolean)) {
  test(name+" çevrimdışı sefer kartları", async()=>{
    const session=browserSession(name);
    try {
      const page=await session.open();
      let status=200;
      const card=cls=>'<li class="journey '+cls+'"><div class="main"><i class="partner-logo" data-name="Test"></i><span class="departure">12:30</span><span class="price">1.250,50 TL</span></div></li>';
      await page.route("**/*",r=>r.fulfill({status,contentType:"text/html; charset=utf-8",body:'<ul id="list">'+card("")+card("full")+card("next-day")+"</ul>"}));
      const read=()=>fetchJourneys(page,398,356,"2030-01-01");
      const rows=await read();
      assert.equal(rows.length,1);
      assert.equal(rows[0].journey["internet-price"],1250.5);
      for(status of [403,429]) await assert.rejects(read,e=>e.status===status);
    } finally {await session.close()}
  });
}
import { createBot, parseCommand } from "./server.js";
test("özel sohbet, doğrulama ve tekrar engeli",async()=>{
  const events=[];
  const env={TELEGRAM_CHAT_ID:"42",WEBHOOK_SECRET:"x".repeat(40)};
  const app=createBot(env, async c=>events.push(c), async()=>{});
  await new Promise(resolve=>app.listen(0,"127.0.0.1",resolve));
  try {
    const call=async (id,token=env.WEBHOOK_SECRET)=>fetch("http://127.0.0.1:"+app.address().port+"/telegram",{
      method:"POST",headers:{"x-telegram-bot-api-secret-token":token},
      body:JSON.stringify({update_id:22,message:{chat:{id,type:"private"},from:{id},text:"/devam 2099-01-02 Ankara,İzmir"}})
    });
    assert.equal((await call(42,"fake")).status,403);
    await call(7);
    assert.equal(events.length,0);
    await call(42);
    await call(42);
    assert.deepEqual(events,[{date:"2099-01-02",cities:"Ankara,İzmir",resume:true}]);
    assert.equal(parseCommand("/tara 2027-02-29","2026-01-01").invalid,true);
  } finally {app.close()}
});
import {configured,pendingService} from "./server.js";
test("eksik ayarla yalnızca sağlık denetimi açık",async()=>{
  assert.equal(configured({}),false);
  const app=pendingService();
  await new Promise(resolve=>app.listen(0,"127.0.0.1",resolve));
  const url="http://127.0.0.1:"+app.address().port;
  try {
    assert.equal(await (await fetch(url+"/health")).text(),"setup-pending");
    assert.equal((await fetch(url+"/telegram",{method:"POST"})).status,503);
  } finally {app.close()}
});
