import test from 'node:test';
import assert from 'node:assert/strict';
import {JourneyCache} from './cache.js';
import {createProvider as makeProvider,parseJourneys,parseJsonJourneys,journeyUrl} from './obilet.js';
import {inspectHttp,retryAfterTime,boundedText,networkCode} from './diagnostics.js';
import {createScanner} from './server.js';
import {remoteJourneys} from './client.js';

const query={from:'393',to:'349',date:'2030-01-01'};
const jsonRow=(departure='2030-01-01T23:30:00')=>({id:123,'partner-name':'Test','bus-type':'2+1','available-seats':7,
  journey:{kind:'Bus',departure,arrival:'2030-01-02T13:45:00',origin:'Kalkis',destination:'Varis',duration:'14:15:00',
    currency:'TRY','internet-price':1250.5,features:['WiFi']}});

test('JSON yalniz istenen kalkis gununu tutar; ertesi gun varisini korur',()=>{
  const rows=parseJsonJourneys({journeys:[jsonRow('2029-12-31T23:00:00'),jsonRow(),jsonRow('2030-01-02T01:00:00')]},query);
  assert.equal(rows.length,1);assert.equal(rows[0].journey.departure,'2030-01-01T23:30:00');
  assert.equal(rows[0].details.arrivalDate,'2030-01-02');assert.equal(rows[0].details.arrivalTime,'13:45');
  assert.equal(rows[0].details.availableSeats,7);assert.equal(rows[0].details.durationMinutes,855);
  assert.equal(rows[0].details.currency,'TRY');assert.equal(rows[0].details.price,1250.5);
  assert.deepEqual(rows[0].details.features,['WiFi']);assert.equal(rows[0].details.seatLayout,'2+1');
  assert.equal(parseJsonJourneys({journeys:[jsonRow('2030-01-01T00:00:00+03:00')]},query).length,1);
});
test('JSON dolu seferleri eler, bos sonuc ile bozuk semayi ayirir',()=>{
  const full=jsonRow();full['available-seats']=0;
  assert.deepEqual(parseJsonJourneys({journeys:[full,jsonRow('2030-01-02T00:00:00')]},query),[]);
  assert.deepEqual(parseJsonJourneys({journeys:[]},query),[]);
  for(const data of [{},null,{journeys:null},{journeys:[null]}]) assert.throws(()=>parseJsonJourneys(data,query),{code:'SCHEMA_UNVERIFIED'});
  for(const patch of [{departure:'2030-02-30T12:00:00'},{departure:'2030-01-01T22:00:00Z'},{'internet-price':'1250'},{currency:'USD'},{arrival:'bad'}]) {
    const row=jsonRow();Object.assign(row.journey,patch);
    assert.throws(()=>parseJsonJourneys({journeys:[row]},query),{code:'SCHEMA_UNVERIFIED'});
  }
});
test('JSON POST istegi gozlenen govdeyle, cookiesiz ve tarayicisiz yapilir',async()=>{
  let calls=0;
  const p=makeProvider({mode:'web-json',webAccess:true,fetcher:async(url,opts)=>{
    calls++;assert.equal(url,'https://www.obilet.com/json/journeys/393-349/2030-01-01');
    assert.equal(opts.method,'POST');assert.equal(opts.body,'{}');assert.equal(opts.redirect,'error');
    assert.equal(opts.headers['content-type'],'application/json');assert.equal(opts.headers.cookie,undefined);
    return Response.json({journeys:[jsonRow()]});
  }});
  assert.equal((await p.read(...Object.values(query))).length,1);assert.equal(calls,1);
});
test('JSON izin, challenge, oran siniri ve bozuk yanit korumalari',async()=>{
  await assert.rejects(makeProvider({mode:'web-json',webAccess:false,fetcher:async()=>assert.fail('network')}).read(...Object.values(query)),{code:'WEB_PERMISSION_REQUIRED'});
  for(const response of [new Response('challenge',{status:403,headers:{'cf-mitigated':'challenge'}}),
    new Response('rate',{status:429,headers:{'retry-after':'120'}}),new Response('<html>login</html>'),
    new Response('{bad',{headers:{'content-type':'application/json'}})]) {
    let calls=0;
    const p=makeProvider({mode:'web-json',webAccess:true,fetcher:async()=>{calls++;return response;},sleep:async()=>assert.fail('retry')});
    await assert.rejects(p.read(...Object.values(query)));assert.equal(calls,1);
  }
});
const createProvider=options=>makeProvider({webAccess:true,...options});
const card=(cls='',price='1.250,50 TL')=>`<li id="journey-123" class="journey ${cls}"><div class="main"><i class="partner-logo" data-name="Test"></i><span class="departure">12:30</span><span class="price">${price}</span><span class="duration">(16 Saat 30 Dakika)*</span><span class="type">2+1</span><span class="origin location">Test kalkis</span><span class="destination location">Test varis</span></div><ul class="features"><li><img title="WiFi"></li></ul></li>`;
const html=`<select><option value="393" selected>Kahramanmaras</option></select><select><option value="349" selected>Istanbul Avrupa</option></select><ul id="list">${card()}${card('full')}${card('next-day')}</ul>`;

test('tarih ve guzergah dogrulamasi',()=>{
  for(const date of ['2030-02-30','bad','2030-01-01/../../']) assert.throws(()=>journeyUrl('393','349',date));
  assert.throws(()=>journeyUrl('393','393','2030-01-01'));
  assert.throws(()=>journeyUrl('https://evil','349','2030-01-01'));
});
test('HTML alanlari, fiyat ve belirsiz alanlar',()=>{
  const rows=parseJourneys(html,query);assert.equal(rows.length,1);
  assert.equal(rows[0].journey['internet-price'],1250.5);
  const d=rows[0].details;
  assert.equal(d.journeyId,'123');assert.equal(d.originCity,'Kahramanmaras');
  assert.equal(d.durationMinutes,990);assert.equal(d.durationEstimated,true);
  assert.equal(d.originStation,'Test kalkis');assert.equal(d.seatLayout,'2+1');
  assert.deepEqual(d.features,['WiFi']);assert.equal(d.availableSeats,null);assert.equal(d.arrivalTime,null);
});
test('bos, tanitim ve bozuk fiyat basarili sefer sayilmaz',()=>{
  for(const body of ['<ul id="list"></ul>',html+'son 24 saat içerisinde',`<ul id="list">${card('','FREE')}</ul>`]) assert.throws(()=>parseJourneys(body,query));
});
test('Cloudflare basligi tek basina engel degildir; challenge 200 de yakalanir',()=>{
  assert.equal(inspectHttp(200,{server:'cloudflare'}).type,'SUCCESS');
  assert.equal(inspectHttp(403,{'cf-mitigated':'challenge'}).type,'SECURITY_CHALLENGE');
  assert.equal(inspectHttp(200,{},'<title>Just a moment</title>').type,'SECURITY_CHALLENGE');
  assert.equal(inspectHttp(401).type,'AUTH_REQUIRED');assert.equal(inspectHttp(429).type,'RATE_LIMIT');
});
test('Retry-After saniye ve HTTP tarihi',()=>{
  const now=Date.parse('2030-01-01T00:00:00Z');
  assert.equal(retryAfterTime('120',now),'2030-01-01T00:02:00.000Z');
  assert.equal(retryAfterTime('Tue, 01 Jan 2030 00:02:00 GMT',now),'2030-01-01T00:02:00.000Z');
  for(const value of ['bad','-1','999999999999999999999']) assert.equal(retryAfterTime(value,now),null);
});
test('TLS, baglanti ve zaman asimi ayri',()=>{
  assert.equal(networkCode({cause:{code:'CERT_HAS_EXPIRED'}}),'TLS_ERROR');
  assert.equal(networkCode({name:'TimeoutError'}),'TIMEOUT');
  assert.equal(networkCode({cause:{code:'ECONNRESET'}}),'ECONNRESET');
});
test('yanit boyutu sinirli',async()=>{
  await assert.rejects(boundedText(new Response('12345'),4),/boyut/);
  assert.equal(await boundedText(new Response('1234'),4),'1234');
});
test('HTML yolu tarayici gerektirmeden calisir',async()=>{
  let calls=0;
  const p=createProvider({fetcher:async(url,opts)=>{calls++;assert.equal(url,journeyUrl(...Object.values(query)));assert.equal(opts.redirect,'error');return new Response(html);}});
  assert.equal((await p.read(...Object.values(query))).length,1);assert.equal(calls,1);
});
test('403, 429, 401 ve 200 challenge yeniden denenmez',async()=>{
  for(const status of [403,429,401,200]) {
    let calls=0;const waits=[];
    const p=createProvider({fetcher:async()=>{calls++;return new Response('<title>Just a moment</title>',{status,headers:{'retry-after':'120'}});},sleep:async ms=>waits.push(ms)});
    await assert.rejects(p.read(...Object.values(query)),e=>e.status===status);
    assert.equal(calls,1);assert.deepEqual(waits,[]);
  }
});
test('503 sinirli denenir, kalici hatalar denenmez',async()=>{
  let calls=0;const waits=[];
  const p=createProvider({fetcher:async()=>{calls++;return new Response('unavailable',{status:503});},sleep:async ms=>waits.push(ms)});
  await assert.rejects(p.read(...Object.values(query)),e=>e.temporary===true);
  assert.equal(calls,3);assert.deepEqual(waits,[15000,45000]);
  for(const status of [404,400]) {
    calls=0;const q=createProvider({fetcher:async()=>{calls++;return new Response('error',{status});},sleep:async()=>assert.fail('retry')});
    await assert.rejects(q.read(...Object.values(query)));assert.equal(calls,1);
  }
});
test('API yetkisi yokken hicbir uca istek gonderilmez',async()=>{
  const p=createProvider({mode:'api',fetcher:async()=>assert.fail('network')});
  await assert.rejects(p.read(...Object.values(query)),e=>e.code==='API_NOT_CONFIGURED');
});
test('503 uzun Retry-After istegi erken yinelenmez',async()=>{
  let calls=0;
  const p=createProvider({fetcher:async()=>{calls++;return new Response('wait',{status:503,headers:{'retry-after':'120'}});},sleep:async()=>assert.fail('early retry')});
  await assert.rejects(p.read(...Object.values(query)),e=>e.temporary===true && Boolean(e.waitUntil));
  assert.equal(calls,1);
});
test('web izni yokken uretim saglayicisi ag kullanmaz',async()=>{
  const p=makeProvider({webAccess:false,fetcher:async()=>assert.fail('network')});
  await assert.rejects(p.read(...Object.values(query)),e=>e.code==='WEB_PERMISSION_REQUIRED');
});
test('TTL, LRU, boyut siniri ve kopya yalitimi',()=>{
  let now=0;const c=new JourneyCache({ttlMs:10,maxEntries:2,maxBytes:100,now:()=>now});
  c.set('a',{n:1});c.set('b',{n:2});c.get('a').n=7;c.set('c',{n:3});
  assert.equal(c.get('b'),null);assert.equal(c.get('a').n,1);
  c.set('large','x'.repeat(200));assert.equal(c.get('large'),null);
  now=10;assert.equal(c.get('a'),null);assert.equal(c.get('c'),null);assert.equal(c.bytes,0);
});

async function withServer(provider,callback) {
  let id=0;
  const app=createScanner(async()=>({jti:String(++id),exp:Date.now()/1000+300}),null,null,{provider});
  await new Promise(r=>app.listen(0,'127.0.0.1',r));
  const request=(body=query)=>fetch(`http://127.0.0.1:${app.address().port}/scan`,{method:'POST',headers:{authorization:'Bearer test'},body:typeof body==='string'?body:JSON.stringify(body)});
  try{await callback(request);}finally{app.closeAllConnections();await new Promise(r=>app.close(r));}
}
test('Nigde disi rota, cache ve 429 Retry-After',async()=>{
  let calls=0;const provider={mode:'html',read:async()=>{calls++;return parseJourneys(html,query);},close:async()=>{}};
  await withServer(provider,async request=>{
    const r=await request();assert.equal(r.status,200);assert.equal((await r.json()).meta.cached,false);
    const cached=await request();assert.equal((await cached.json()).meta.cached,true);assert.equal(calls,1);
    const busy=await request({...query,to:'350'});assert.equal(busy.status,429);assert.ok(Number(busy.headers.get('retry-after'))>0);
  });
});
test('istek boyutu ve yanlis rota saglayiciya ulasmaz',async()=>{
  await withServer({mode:'html',read:async()=>assert.fail('provider'),close:async()=>{}},async request=>{
    assert.equal((await request('x'.repeat(513))).status,413);
    assert.equal((await request({...query,date:'2030-02-30'})).status,400);
    assert.equal((await request('bad json')).status,400);
  });
});
test('upstream Retry-After korunur ve hata cachelenmez',async()=>{
  let count=0;const waitUntil=new Date(Date.now()+120000).toISOString();
  await withServer({mode:'html',read:async()=>{count++;throw Object.assign(new Error('rate'),{status:429,waitUntil});},close:async()=>{}},async request=>{
    const r=await request();assert.equal(r.status,429);assert.equal((await r.json()).waitUntil,waitUntil);
    assert.equal((await request()).status,429);assert.equal(count,1);
  });
});
test('ayni anda tek saglayici cagrisi',async()=>{
  let release,entered;const started=new Promise(r=>entered=r);const hold=new Promise(r=>release=r);
  await withServer({mode:'html',read:async()=>{entered();await hold;return [];},close:async()=>{}},async request=>{
    const first=request();await started;
    try {assert.equal((await request()).status,429);}finally{release();}
    assert.equal((await first).status,200);
  });
});
test('istemci izin eksikligini Obilet 503 olarak sunmaz',async t=>{
  const oldFetch=globalThis.fetch;
  const key='ACTIONS_ID_TOKEN_REQUEST_URL', previous=process.env[key];
  t.after(()=>{globalThis.fetch=oldFetch;if(previous===undefined)delete process.env[key];else process.env[key]=previous;});
  process.env[key]='https://oidc.example.test/token';
  let calls=0;
  globalThis.fetch=async()=>++calls===1?Response.json({value:'fixture'}):Response.json({source:'render',code:'WEB_PERMISSION_REQUIRED'},{status:503});
  await assert.rejects(remoteJourneys(...Object.values(query)),e=>e.code==='WEB_PERMISSION_REQUIRED'&&e.message.startsWith('Render yapilandirmasi'));
});
