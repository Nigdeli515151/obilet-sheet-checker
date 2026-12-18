import fs from "node:fs";
import { chromium } from 'playwright';
const s=fs.readFileSync('index.js','utf8')
const fetchJourneys=Function("OBILET_ORIGIN","PAGE_TIMEOUT_MS","RESPONSE_TIMEOUT_MS",s.slice(s.indexOf("function retryAfterTime"),s.indexOf("async function scanSequentially"))+";return fetchJourneys")("https://www.obilet.com",45000,15000);
const b=await chromium.launch({channel:'chrome',headless:false})
try {
const p=await b.newPage({locale:'tr-TR',timezoneId:'Europe/Istanbul'})
const date=new Date(Date.now()+3*86400000).toISOString().slice(0,10)
const rows=await fetchJourneys(p,398,356,date)
console.log("Okunan sefer",rows.length)
} finally {await b.close()}