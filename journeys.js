import {inspectHttp, assertResponse} from "./diagnostics.js";
const RESPONSE_TIMEOUT_MS = 15000;
const PAGE_TIMEOUT_MS = 45000;
const OBILET_ORIGIN = "https://www.obilet.com";
export function isValidDateString(value) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(String(value || ""))) return false;
  const d = new Date(`${value}T00:00:00`);
  if (Number.isNaN(d.getTime())) return false;
  const [y, m, day] = String(value).split("-").map(Number);
  return d.getFullYear() === y && d.getMonth() + 1 === m && d.getDate() === day;
}
async function checkResponse(response, stage, page) {
  if (!response) throw new Error(`Obilet ${stage} | HTTP yaniti yok`);
  const diagnostic=inspectHttp(response.status(),response.headers(),await page.content());
  if (diagnostic.type !== 'SUCCESS') console.error('OBILET_HTTP_DIAGNOSTIC',JSON.stringify({stage,...diagnostic}));
  assertResponse(diagnostic);
}
export async function fetchJourneys(page, originId, destinationId, dateStr) {
  if (!isValidDateString(dateStr) || String(originId) === String(destinationId) || ![originId, destinationId].every(id => /^[1-9]\d{0,8}$/.test(String(id)))) {
    throw new Error("Obilet nokta numarasi gecersiz.");
  }
  const url = `${OBILET_ORIGIN}/seferler/${originId}-${destinationId}/${dateStr}`;
  let documentResponse, journeyResponse;
  let jsErrors=0, failedRequests=0;
  const onError=()=>jsErrors++;
  const onFailed=()=>failedRequests++;
  const track = response => {
    if (response.url().split(/[?#]/)[0]===`${OBILET_ORIGIN}/json/journeys/${originId}-${destinationId}/${dateStr}`) journeyResponse=response;
    if (response.request().isNavigationRequest() && response.frame() === page.mainFrame()) {
      documentResponse = response;
    }
  };
  page.on("response", track);
  page.on('pageerror',onError);
  page.on('requestfailed',onFailed);
  try {
    const navigation = await page.goto(url, {
      waitUntil: "domcontentloaded", timeout: PAGE_TIMEOUT_MS
    });
    
    // Cloudflare challenge için ekstra bekleme
    await page.waitForTimeout(5000);
    
    await checkResponse(navigation, "arama sayfasi", page);
    const cards = page.locator("#list li.journey");
    try {
      await cards.first().waitFor({ state: "attached", timeout: RESPONSE_TIMEOUT_MS });
    } catch {
      if (journeyResponse) await checkResponse(journeyResponse, 'sefer JSON', page);
      await checkResponse(documentResponse || navigation, "arama sayfasi", page);
      console.error('OBILET_LOAD_DIAGNOSTIC',JSON.stringify({jsErrors,failedRequests,journeyResponseStatus:journeyResponse?.status()||null}));
      throw new Error("Obilet sefer listesi dogrulanamadi.");
    }
    if (journeyResponse) await checkResponse(journeyResponse, 'sefer JSON', page);
    await checkResponse(documentResponse || navigation, "arama sayfasi", page);
    if (page.url().split(/[?#]/)[0].replace(/\/$/, "") !== url) {
      throw new Error("Obilet tarih veya guzergah degisti.");
    }
    const {parseJourneys}=await import('./obilet.js');
    return parseJourneys(await page.content(),{from:originId,to:destinationId,date:dateStr});
  } finally {
    page.off("response", track);
    page.off('pageerror',onError);
    page.off('requestfailed',onFailed);
  }
}
