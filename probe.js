import {fetch as undiciFetch} from 'undici';
import {load} from 'cheerio';
import {chromium, firefox} from 'patchright';
import {mkdir, writeFile} from 'node:fs/promises';
import {randomUUID} from 'node:crypto';
import {inspectHttp, boundedText, networkCode} from './diagnostics.js';
const url = process.argv[2];
if (!url || !/^https:\/\/www\.obilet\.com\/(?:otobus-bileti\/kahramanmaras-istanbul|seferler\/393-349\/\d{4}-\d{2}-\d{2})$/.test(url)) {
  throw new Error('Dogrulanmis Kahramanmaras-Istanbul URL gerekli.');
}
const report = {runId: randomUUID(), timestamp: new Date().toISOString(), url,
  environment: {node: process.version, platform: process.platform,
    render: process.env.RENDER === 'true', github: process.env.GITHUB_ACTIONS === 'true'}, results: []};
const selected = process.env.PROBE_METHODS?.split(',');
const structure = html => {
  const $ = load(html);
  return {journeyCards: $('#list li.journey').length, jsonLd: $('script[type="application/ld+json"]').length,
    scripts: $('script[src]').map((_,e) => {try {const u=new URL($(e).attr('src'),url);return u.origin+u.pathname;}catch{return '';}}).get().slice(0,30),
    selectedLocations: $('select option[selected]').map((_,e)=>({id:$(e).attr('value'),name:$(e).text().trim()})).get(),
    historicalPriceNotice: /son 24 saat|last 24 hours/i.test($.text())};
};
for (const [method, fetcher] of [['Node Fetch',fetch],['Undici',undiciFetch],['Cheerio + Fetch',fetch]]) {
  if (selected && !selected.includes(method)) continue;
  const start = performance.now();
  try {
    const response = await fetcher(url,{signal:AbortSignal.timeout(30000),redirect:'error'});
    const html=await boundedText(response);
    const diagnostic=inspectHttp(response.status,Object.fromEntries(response.headers),html);
    const data=structure(html);
    report.results.push({method,ms:Math.round(performance.now()-start),...diagnostic,...data,
      liveData: diagnostic.type === 'SUCCESS' && data.journeyCards>0 && !data.historicalPriceNotice});
  } catch(error) {report.results.push({method,ms:Math.round(performance.now()-start),status:null,error:networkCode(error),liveData:false});}
}
report.results.push({method:'Authorized JSON API',status:null,ms:null,liveData:false,skipped:'API/B2B yetkisi ve guncel resmi sozlesme/dokuman yok.'});
for (const [method,engine] of [['Chromium',chromium],['Firefox',firefox]]) {
  if (selected && !selected.includes(method)) continue;
  const start=performance.now(); let browser;
  try {
    browser=await engine.launch({
      headless: true,
      args: method === 'Chromium' ? [
        '--disable-blink-features=AutomationControlled',
        '--no-sandbox',
        '--disable-setuid-sandbox',
        '--disable-dev-shm-usage',
        '--disable-accelerated-2d-canvas',
        '--no-first-run',
        '--no-zygote',
        '--disable-gpu'
      ] : []
    });
    const context=await browser.newContext({
      locale:'tr-TR',
      timezoneId:'Europe/Istanbul',
      ignoreHTTPSErrors:false,
      viewport: {width: 1920, height: 1080},
      userAgent: method === 'Chromium' 
        ? 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
        : undefined
    });
    const page=await context.newPage();
    const xhr=[]; const failed=[]; let jsErrors=0;
    page.on('pageerror',()=>jsErrors++);
    page.on('requestfailed',r=>{if(failed.length<30) failed.push({type:r.resourceType(),code:networkCode({message:r.failure()?.errorText})});});
    page.on('response',r=>{if(['xhr','fetch'].includes(r.request().resourceType()) && xhr.length<30) {const u=new URL(r.url());xhr.push({method:r.request().method(),url:u.origin+u.pathname,status:r.status(),contentType:r.headers()['content-type']});}});
    const response=await page.goto(url,{waitUntil:'domcontentloaded',timeout:45000});
    const diagnostic=inspectHttp(response?.status()||0,response?.headers()||{},await page.content());
    let listWaitTimedOut=false;
    if (diagnostic.type==='SUCCESS') {
      await page.waitForLoadState('load',{timeout:10000}).catch(()=>{});
      await page.locator('#list li.journey').first().waitFor({state:'attached',timeout:15000}).catch(()=>{listWaitTimedOut=true;});
    }
    const data=structure(await page.content());
    const fingerprint=await page.evaluate(()=>({userAgent:navigator.userAgent,webdriver:navigator.webdriver,languages:navigator.languages,timezone:Intl.DateTimeFormat().resolvedOptions().timeZone}));
    report.results.push({method,ms:Math.round(performance.now()-start),...diagnostic,...data,xhr,failed,jsErrors,listWaitTimedOut,
      cookieCount:(await context.cookies()).length,fingerprint,liveData:diagnostic.type==='SUCCESS'&&data.journeyCards>0&&!data.historicalPriceNotice});
  } catch(error) {report.results.push({method,ms:Math.round(performance.now()-start),status:null,error:networkCode(error),liveData:false});}
  finally {await browser?.close();}
}
report.nodeMemory=process.memoryUsage();
await mkdir('reports',{recursive:true});
await writeFile('reports/probe-'+report.runId+'.json',JSON.stringify(report,null,2));
console.log(JSON.stringify(report,null,2));
