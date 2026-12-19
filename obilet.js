import { load } from 'cheerio'
import { isValidDateString, fetchJourneys } from './journeys.js'
import {
  inspectHttp,
  assertResponse,
  boundedText,
  networkCode
} from './diagnostics.js'
import { withRecovery } from './runtime.js'
export function journeyUrl (from, to, date) {
  if (
    ![from, to].every(v => /^[1-9]\d{0,8}$/.test(String(v))) ||
    String(from) === String(to) ||
    !isValidDateString(date)
  ) {
    throw Object.assign(new Error('Guzergah veya tarih gecersiz.'), {
      status: 400
    })
  }
  return `https://www.obilet.com/seferler/${from}-${to}/${date}`
}
export function parseJourneys (html, { from, to, date }) {
  const url = journeyUrl(from, to, date)
  const $ = load(html)
  const cards = $('#list li.journey')
  if (!cards.length || /son 24 saat içerisinde|last 24 hours/i.test($.text())) {
    throw Object.assign(
      new Error('Obilet tarihli sefer listesi dogrulanamadi.'),
      { code: 'SCHEMA_UNVERIFIED' }
    )
  }
  return cards
    .toArray()
    .filter(el => !$(el).is('.full, .next-day'))
    .map(el => {
      const card = $(el)
      const company = card.find('.partner-logo').attr('data-name')?.trim()
      const hour = card.find('.main .departure').text().trim()
      const priceText = card.find('.main .price').text().trim()
      const amount = priceText.match(
        /^([0-9]+(?:\.[0-9]{3})*(?:,[0-9]{1,2})?)\s*(?:TL|₺)$/
      )
      const price =
        amount && Number(amount[1].replaceAll('.', '').replace(',', '.'))
      if (
        !company ||
        !/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(hour) ||
        !(price > 0)
      ) {
        throw Object.assign(new Error('Obilet sefer alanlari dogrulanamadi.'), {
          code: 'SCHEMA_UNVERIFIED'
        })
      }
      const city = id =>
        $('select option[selected]')
          .filter((_, e) => $(e).attr('value') === String(id))
          .first()
          .text()
          .trim() || null
      const duration = card
        .find('.main .duration')
        .text()
        .match(/(?:(\d+)\s*Saat)?\s*(?:(\d+)\s*Dakika)?/g)
        ?.find(x => /\d/.test(x))
      const hours = duration?.match(/(\d+)\s*Saat/),
        minutes = duration?.match(/(\d+)\s*Dakika/)
      const layout =
        card
          .find('.main .type')
          .text()
          .match(/\b[12]\+[12]\b/)?.[0] || null
      const features = card
        .find('.features img[title]')
        .map((_, e) => $(e).attr('title').trim())
        .get()
      return {
        'partner-name': company,
        journey: { departure: `${date}T${hour}:00`, 'internet-price': price },
        details: {
          originId: String(from),
          destinationId: String(to),
          originCity: city(from),
          destinationCity: city(to),
          originStation:
            card.find('.main .origin.location').text().trim() || null,
          destinationStation:
            card.find('.main .destination.location').text().trim() || null,
          company,
          journeyId: card.attr('id')?.match(/^journey-(\d+)$/)?.[1] || null,
          date,
          departureTime: hour,
          arrivalTime: null,
          durationMinutes:
            hours || minutes
              ? Number(hours?.[1] || 0) * 60 + Number(minutes?.[1] || 0)
              : null,
          durationEstimated: hours || minutes ? true : null,
          price,
          currency: 'TRY',
          seatLayout: layout,
          availableSeats: null,
          features: features.length ? features : null,
          url
        }
      }
    })
}
export function createProvider ({
  mode = process.env.OBILET_PROVIDER || 'html',
  webAccess = process.env.OBILET_WEB_ACCESS_ALLOWED === 'true',
  fetcher = fetch,
  sleep = ms => new Promise(r => setTimeout(r, ms))
} = {}) {
  console.log("createProvider called with:", { mode, webAccess });
  
  if (!['html', 'browser', 'api'].includes(mode))
    throw new Error('OBILET_PROVIDER gecersiz.')
  let session
  return {
    mode,
    async read (from, to, date) {
      const url = journeyUrl(from, to, date)
      if (mode === 'api')
        throw Object.assign(
          new Error(
            'Obilet API/B2B yetkisi ve dogrulanmis entegrasyon sozlesmesi gerekli.'
          ),
          { status: 503, code: 'API_NOT_CONFIGURED' }
        )
      if (!webAccess)
        throw Object.assign(
          new Error('Obilet yazili web veri kullanim izni gerekli.'),
          { status: 503, code: 'WEB_PERMISSION_REQUIRED' }
        )
      if (mode === 'browser') {
        const { browserSession } = await import('./browserSession.js')
        session ||= browserSession(process.env.BROWSER_NAME || 'chromium')
        try {
          const rows = await withRecovery(
            session,
            p => fetchJourneys(p, from, to, date),
            sleep
          )
          if (process.env.BROWSER_DIAGNOSTICS === 'true')
            await session.exportReport()
          return rows
        } finally {
          await session.close()
        }
      }
      return withRecovery(
        { open: async () => null, close: async () => {} },
        async () => {
          let response, html
          try {
            response = await fetcher(url, {
              redirect: 'error',
              signal: AbortSignal.timeout(30000),
              headers: { accept: 'text/html' }
            })
            html = await boundedText(response)
          } catch (error) {
            const code = networkCode(error)
            const failure = Object.assign(new Error(code), { code })
            if (code === 'TIMEOUT') failure.name = 'TimeoutError'
            throw failure
          }
          const diagnostic = inspectHttp(
            response.status,
            Object.fromEntries(response.headers),
            html
          )
          assertResponse(diagnostic)
          if (response.url && response.url !== url)
            throw new Error('Obilet tarih veya guzergah degisti.')
          return parseJourneys(html, { from, to, date })
        },
        sleep
      )
    },
    async close () {
      await session?.close()
    }
  }
}
