export function retryAfterTime(value, now = Date.now()) {
  if (!value) return null;
  const time = /^\d+$/.test(value) ? now + Number(value) * 1000 : Date.parse(value);
  return Number.isFinite(time) && time >= now && time <= 8_640_000_000_000_000
    ? new Date(time).toISOString() : null;
}

export function inspectHttp(status, headers = {}, text = '') {
  headers = Object.fromEntries(Object.entries(headers).map(([k,v]) => [k.toLowerCase(), v]));
  const sample = text.slice(0, 65536).toLowerCase();
  const challenge = headers['cf-mitigated'] === 'challenge' || /<title>\s*(just a moment|attention required)|verify you are human|checking your browser/.test(sample);
  const captcha = /(?:g-recaptcha|h-captcha|cf-turnstile|captcha challenge)/.test(sample);
  const cloudflare = Boolean(headers['cf-ray'] || /cloudflare/i.test(headers.server || ''));
  const type = status === 429 ? 'RATE_LIMIT' : status === 401 ? 'AUTH_REQUIRED' :
    challenge ? 'SECURITY_CHALLENGE' : status === 403 ? 'ACCESS_DENIED' :
    status >= 500 ? 'SERVER_ERROR' : status >= 400 ? 'HTTP_ERROR' : status ? 'SUCCESS' : 'NO_RESPONSE';
  return {status, type, cloudflare, challenge, captcha,
    server: headers.server || null, cfRay: headers['cf-ray'] || null,
    cfMitigated: headers['cf-mitigated'] || null,
    contentType: headers['content-type'] || null,
    retryAfter: headers['retry-after'] || null};
}

export function assertResponse(diagnostic) {
  if (diagnostic.type === 'SUCCESS' && diagnostic.status >= 200 && diagnostic.status < 300) return;
  throw Object.assign(new Error(`Obilet HTTP ${diagnostic.status}`), {
    status: diagnostic.status || 502, diagnostic,
    waitUntil: retryAfterTime(diagnostic.retryAfter)
  });
}

export function networkCode(error) {
  const code = error?.cause?.code || error?.code || '';
  if (/CERT|TLS|SSL/.test(code + ' ' + error?.message)) return 'TLS_ERROR';
  if (/Timeout/.test(error?.name || '') || /TIMEOUT|TIMED_OUT/.test(code)) return 'TIMEOUT';
  return code || error?.name || 'NETWORK_ERROR';
}

export async function boundedText(response, limit = 4 * 1024 * 1024) {
  const reader = response.body?.getReader();
  if (!reader) return '';
  const parts = []; let size = 0;
  try {
    while (true) {
      const {done, value} = await reader.read();
      if (done) break;
      size += value.length;
      if (size > limit) throw new Error('Obilet yaniti boyut sinirini asti.');
      parts.push(value);
    }
  } finally { await reader.cancel().catch(() => {}); }
  return Buffer.concat(parts).toString('utf8');
}
