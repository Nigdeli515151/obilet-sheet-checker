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

function retryAfterTime(value, now = Date.now()) {
  if (!value) return null;
  const time = /^\d+$/.test(value) ? now + Number(value) * 1000 : Date.parse(value);
  return Number.isFinite(time) && time >= now && time <= 8_640_000_000_000_000
    ? new Date(time).toISOString() : null;
}

function checkResponse(response, stage) {
  if (!response) throw new Error(`Obilet ${stage} | HTTP yaniti yok`);
  const status = response.status();
  if (status >= 200 && status < 300) return;
  const headers = response.headers();
  console.error("OBILET_HTTP_DIAGNOSTIC", JSON.stringify({
    stage,
    status,
    url: response.url().split(/[?#]/)[0],
    server: headers["server"] || null,
    cfRay: headers["cf-ray"] || null,
    cfMitigated: headers["cf-mitigated"] || null,
    cfCacheStatus: headers["cf-cache-status"] || null,
    retryAfter: headers["retry-after"] || null,
    contentType: headers["content-type"] || null
  }));
  const waitUntil = status === 429 ? retryAfterTime(headers["retry-after"]) : null;
  const waitText = waitUntil ? ` | Retry-After: ${waitUntil}` : "";
  throw Object.assign(new Error(`Obilet ${stage} | HTTP ${status}${waitText}`), { status, waitUntil });
}

export async function fetchJourneys(page, originId, destinationId, dateStr) {
  if (![originId, destinationId].every(id => /^\d+$/.test(String(id)))) {
    throw new Error("Obilet nokta numarasi gecersiz.");
  }
  const url = `${OBILET_ORIGIN}/seferler/${originId}-${destinationId}/${dateStr}`;
  let documentResponse;
  const track = response => {
    if (response.request().isNavigationRequest() && response.frame() === page.mainFrame()) {
      documentResponse = response;
    }
  };
  page.on("response", track);
  try {
    const navigation = await page.goto(url, {
      waitUntil: "domcontentloaded", timeout: PAGE_TIMEOUT_MS
    });
    checkResponse(navigation, "arama sayfasi");
    const cards = page.locator("#list li.journey");
    try {
      await cards.first().waitFor({ state: "attached", timeout: RESPONSE_TIMEOUT_MS });
    } catch {
      checkResponse(documentResponse || navigation, "arama sayfasi");
      throw new Error("Obilet sefer listesi dogrulanamadi.");
    }
    checkResponse(documentResponse || navigation, "arama sayfasi");
    if (page.url().split(/[?#]/)[0].replace(/\/$/, "") !== url) {
      throw new Error("Obilet tarih veya guzergah degisti.");
    }
    const rows = await cards.evaluateAll(elements => elements.map(el => {
      const text = selector => el.querySelector(selector)?.innerText.trim() || "";
      return {
        skip: el.matches(".next-day, .full"),
        company: el.querySelector(".partner-logo")?.dataset.name?.trim(),
        time: text(".main .departure"),
        price: text(".main .price")
      };
    }));
    if (!rows.length) throw new Error("Obilet sefer listesi bosaldi.");
    return rows.filter(row => !row.skip).map(({ company, time, price }) => {
      const amount = price.match(/^([0-9]+(?:\.[0-9]{3})*(?:,[0-9]{1,2})?)\s*(?:TL|₺)$/);
      const value = amount && Number(amount[1].replaceAll(".", "").replace(",", "."));
      if (!company || !/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(time) || !(value > 0)) {
        throw new Error("Obilet sefer saati, firma veya fiyat okunamadi.");
      }
      return { "partner-name": company, journey: {
        departure: `${dateStr}T${time}:00`, "internet-price": value
      }};
    });
  } finally {
    page.off("response", track);
  }
}
