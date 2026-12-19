import { chromium, firefox, webkit } from "playwright";
import fs from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import crypto from "node:crypto";

const engines = new Map([
  ["chrome", [chromium, "chrome"]],
  ["edge", [chromium, "msedge"]],
  ["msedge", [chromium, "msedge"]],
  ["chromium", [chromium, undefined]],
  ["firefox", [firefox, undefined]],
  ["webkit", [webkit, undefined]]
]);

const activeProfiles = new Set();

export function requireCloud(env) {
  if (env.RENDER !== "true" || !env.RENDER_SERVICE_ID || env.IS_PULL_REQUEST === "true") {
    throw new Error("Canlı sorgu yalnızca Render bulut servisinde çalışır.");
  }
}

export function browserSession(name = "chromium", options = {}) {

  name = String(name).toLowerCase();

  const spec = engines.get(name);

  if (!spec) {
    throw new Error(`Desteklenmeyen tarayıcı: ${name}`);
  }

  const isGitHub = process.env.GITHUB_ACTIONS === "true";
  const isRender = process.env.RENDER === "true";

  const config = {
    sessionMode: process.env.BROWSER_SESSION_MODE || "fresh",

    profileId: "default",

    profileDir: "./browser-profiles",
    logDir: "./browser-logs",
    screenshotDir: "./screenshots",
    videoDir: "./videos",
    traceDir: "./traces",
    reportDir: "./browser-reports",

    headless:
      isGitHub ||
      isRender ||
      process.env.HEADLESS === "true",

    locale: "tr-TR",
    timezoneId: "Europe/Istanbul",

    width: 1366,
    height: 768,

    deviceScaleFactor: 1,
    colorScheme: "light",
    reducedMotion: "no-preference",

    timeout: 60000,
    navigationTimeout: 90000,

    proxy: undefined,
    geolocation: undefined,
    permissions: [],

    recordVideo: false,
    recordTrace: false,

    networkLogging: false,
    consoleLogging: true,

    acceptDownloads: true,
    ignoreHTTPSErrors: false,

    cleanupProfile: true,

    ...options
  };

  if (!["fresh", "persistent"].includes(config.sessionMode)) {
    throw new Error("Geçersiz oturum modu.");
  }

  const runId = crypto.randomUUID();

  const profileKey = crypto
    .createHash("sha256")
    .update(`${name}:${config.profileId}`)
    .digest("hex")
    .slice(0, 24);

  let profilePath;
  let context;
  let page;
  let opening;
  let closing;
  let tracing = false;
  let ownsProfile = false;

  const attachedPages = new WeakSet();

  const statistics = {
    startedAt: null,
    requests: 0,
    responses: 0,
    failedRequests: 0,
    pageErrors: 0,
    crashes: 0,
    restarts: 0
  };

  function timestamp() {
    return new Date()
      .toISOString()
      .replace(/[:.]/g, "-");
  }

  function hash(value) {
    return crypto
      .createHash("sha256")
      .update(value)
      .digest("hex");
  }

  function safeUrl(value) {
    try {
      const url = new URL(value);
      return url.origin + url.pathname;
    } catch {
      return "";
    }
  }

  async function prepareDirectories() {
    await Promise.all([
      config.profileDir,
      config.logDir,
      config.screenshotDir,
      config.videoDir,
      config.traceDir,
      config.reportDir
    ].map(dir =>
      fs.mkdir(dir, { recursive: true })
    ));
  }

  async function log(level, message, details = {}) {
    const entry = {
      time: new Date().toISOString(),
      runId,
      browser: name,
      level,
      message,
      details
    };

    try {
      await fs.mkdir(config.logDir, {
        recursive: true
      });

      await fs.appendFile(
        path.join(config.logDir, `${runId}.jsonl`),
        JSON.stringify(entry) + "\n"
      );
    } catch (error) {
      console.warn("Log hatası:", error.message);
    }

    if (config.consoleLogging) {
      console.log(`[${level.toUpperCase()}] ${message}`);
    }
  }

  function attachPageEvents(activePage) {
    if (attachedPages.has(activePage)) return;

    attachedPages.add(activePage);

    activePage.on("request", request => {
      statistics.requests++;

      if (config.networkLogging) {
        void log("request", request.method(), {
          url: safeUrl(request.url())
        });
      }
    });

    activePage.on("response", response => {
      statistics.responses++;

      if (config.networkLogging) {
        void log("response", "HTTP yanıtı", {
          url: safeUrl(response.url()),
          status: response.status()
        });
      }
    });

    activePage.on("requestfailed", request => {
      statistics.failedRequests++;

      void log("warning", "İstek başarısız", {
        url: safeUrl(request.url()),
        error: request.failure()?.errorText
      });
    });

    activePage.on("pageerror", error => {
      statistics.pageErrors++;

      void log("error", "Sayfa hatası", {
        error: error.message
      });
    });

    activePage.on("crash", () => {
      statistics.crashes++;

      if (page === activePage) {
        page = undefined;
      }

      void log("error", "Sayfa çöktü");
    });

    activePage.on("close", () => {
      if (page === activePage) {
        page = undefined;
      }
    });
  }

  async function cleanup() {
    const currentProfile = profilePath;

    if (ownsProfile && currentProfile) {
      activeProfiles.delete(currentProfile);
      ownsProfile = false;
    }

    if (
      currentProfile &&
      config.sessionMode === "fresh" &&
      config.cleanupProfile
    ) {
      await fs.rm(currentProfile, {
        recursive: true,
        force: true,
        maxRetries: 3,
        retryDelay: 500
      }).catch(error => {
        console.warn("Profil temizleme hatası:", error.message);
      });
    }

    profilePath = undefined;
  }

  async function shutdown() {
    const currentContext = context;

    context = undefined;
    page = undefined;

    try {
      if (currentContext && tracing) {
        await currentContext.tracing.stop({
          path: path.join(
            config.traceDir,
            `${runId}-${timestamp()}.zip`
          )
        }).catch(() => {});
      }

      await currentContext?.close().catch(() => {});
    } finally {
      tracing = false;

      await cleanup();
    }
  }

  async function launch() {
    await prepareDirectories();

    if (config.sessionMode === "persistent") {
      profilePath = path.resolve(
        config.profileDir,
        `${name}-${profileKey}`
      );
    } else {
      profilePath = await fs.mkdtemp(
        path.join(
          path.resolve(config.profileDir),
          `${name}-`
        )
      );
    }

    if (activeProfiles.has(profilePath)) {
      profilePath = undefined;

      throw new Error("Tarayıcı profili zaten kullanımda.");
    }

    activeProfiles.add(profilePath);
    ownsProfile = true;

    const [engine, channel] = spec;

    try {
      context = await engine.launchPersistentContext(
        profilePath,
        {
          ...(channel ? { channel } : {}),

          headless: config.headless,

          locale: config.locale,
          timezoneId: config.timezoneId,

          viewport: {
            width: config.width,
            height: config.height
          },

          screen: {
            width: config.width,
            height: config.height
          },

          deviceScaleFactor: config.deviceScaleFactor,
          colorScheme: config.colorScheme,
          reducedMotion: config.reducedMotion,

          acceptDownloads: config.acceptDownloads,
          ignoreHTTPSErrors: config.ignoreHTTPSErrors,

          permissions: config.permissions,
          timeout: config.timeout,

          ...(config.proxy
            ? { proxy: config.proxy }
            : {}),

          ...(config.geolocation
            ? { geolocation: config.geolocation }
            : {}),

          ...(config.recordVideo
            ? {
                recordVideo: {
                  dir: config.videoDir,
                  size: {
                    width: config.width,
                    height: config.height
                  }
                }
              }
            : {})
        }
      );

      context.setDefaultTimeout(config.timeout);

      context.setDefaultNavigationTimeout(
        config.navigationTimeout
      );

      context.on("page", attachPageEvents);

      const launchedContext = context;

      context.on("close", () => {
        if (context === launchedContext) {
          context = undefined;
          page = undefined;
          tracing = false;
        }
      });

      if (config.recordTrace) {
        await context.tracing.start({
          screenshots: true,
          snapshots: true,
          sources: true
        });

        tracing = true;
      }

      page = context.pages().find(
        item => !item.isClosed()
      ) || await context.newPage();

      attachPageEvents(page);

      statistics.startedAt = Date.now();

      await log("info", "Tarayıcı başlatıldı", {
        sessionMode: config.sessionMode,
        github: isGitHub,
        render: isRender,
        headless: config.headless
      });

      return page;
    } catch (error) {
      await shutdown();

      throw error;
    }
  }

  async function open() {
    if (closing) {
      await closing;
    }

    if (context && page && !page.isClosed()) {
      return page;
    }

    if (!opening) {
      opening = (async () => {
        if (context) {
          try {
            page = await context.newPage();

            attachPageEvents(page);

            return page;
          } catch {
            await shutdown();
          }
        } else if (profilePath) {
          await shutdown();
        }

        return launch();
      })().finally(() => {
        opening = undefined;
      });
    }

    return opening;
  }

  async function close() {
    if (closing) return closing;

    closing = (async () => {
      if (opening) {
        await opening.catch(() => {});
      }

      await shutdown();

      await log("info", "Tarayıcı kapatıldı");
    })().finally(() => {
      closing = undefined;
    });

    return closing;
  }

  async function restart() {
    statistics.restarts++;

    await close();

    return open();
  }

  async function goto(url, navigationOptions = {}) {
    const activePage = await open();

    return activePage.goto(url, {
      waitUntil: "domcontentloaded",
      timeout: config.navigationTimeout,
      ...navigationOptions
    });
  }

  async function screenshot(filename) {
    const activePage = await open();

    const file = path.join(
      config.screenshotDir,
      path.basename(
        filename || `${runId}-${timestamp()}.png`
      )
    );

    await activePage.screenshot({
      path: file,
      fullPage: true
    });

    return file;
  }

  async function cookies() {
    await open();

    return context.cookies();
  }

  async function clearCookies() {
    await open();

    await context.clearCookies();
  }

  async function saveSession(filename) {
    await open();

    const file = path.join(
      config.reportDir,
      path.basename(
        filename || `${runId}-storage.json`
      )
    );

    const state = await context.storageState({
      indexedDB: true
    });

    await fs.writeFile(
      file,
      JSON.stringify(state, null, 2),
      { mode: 0o600 }
    );

    return file;
  }

  async function fingerprint() {
    const activePage = await open();

    const result = await activePage.evaluate(async () => {
      const nav = navigator;

      let canvas = null;
      let webgl = null;
      let audio = null;
      let clientHints = null;
      let fonts = [];

      // Canvas analizi
      try {
        const element = document.createElement("canvas");

        element.width = 400;
        element.height = 120;

        const ctx = element.getContext("2d");

        ctx.fillStyle = "#f5f5f5";
        ctx.fillRect(0, 0, 400, 120);

        ctx.font = "18px Arial";
        ctx.fillStyle = "#123456";

        ctx.fillText(
          "Browser Fingerprint Analysis",
          10,
          30
        );

        ctx.beginPath();
        ctx.arc(80, 75, 25, 0, Math.PI * 2);
        ctx.fill();

        canvas = element.toDataURL();
      } catch {}

      // WebGL ve GPU analizi
      try {
        const element = document.createElement("canvas");

        const gl =
          element.getContext("webgl2") ||
          element.getContext("webgl");

        if (gl) {
          const debug = gl.getExtension(
            "WEBGL_debug_renderer_info"
          );

          webgl = {
            vendor: gl.getParameter(gl.VENDOR),
            renderer: gl.getParameter(gl.RENDERER),
            version: gl.getParameter(gl.VERSION),

            shadingLanguageVersion: gl.getParameter(
              gl.SHADING_LANGUAGE_VERSION
            ),

            gpuVendor: debug
              ? gl.getParameter(
                  debug.UNMASKED_VENDOR_WEBGL
                )
              : null,

            gpuRenderer: debug
              ? gl.getParameter(
                  debug.UNMASKED_RENDERER_WEBGL
                )
              : null,

            maxTextureSize: gl.getParameter(
              gl.MAX_TEXTURE_SIZE
            ),

            maxRenderbufferSize: gl.getParameter(
              gl.MAX_RENDERBUFFER_SIZE
            ),

            extensions: (
              gl.getSupportedExtensions() || []
            ).sort()
          };
        }
      } catch {}

      // AudioContext analizi
      try {
        const OfflineAudio =
          window.OfflineAudioContext ||
          window.webkitOfflineAudioContext;

        if (OfflineAudio) {
          const audioContext = new OfflineAudio(
            1,
            44100,
            44100
          );

          const oscillator =
            audioContext.createOscillator();

          oscillator.type = "triangle";
          oscillator.frequency.value = 1000;

          oscillator.connect(
            audioContext.destination
          );

          oscillator.start(0);

          const buffer =
            await audioContext.startRendering();

          const samples = buffer.getChannelData(0);

          audio = {
            sampleRate: buffer.sampleRate,
            length: buffer.length,

            checksum: Array.from(
              samples.slice(4000, 5000)
            ).reduce(
              (sum, value) => sum + Math.abs(value),
              0
            )
          };
        }
      } catch {}

      // Client Hints analizi
      try {
        if (nav.userAgentData) {
          clientHints =
            await nav.userAgentData.getHighEntropyValues([
              "architecture",
              "bitness",
              "model",
              "platform",
              "platformVersion",
              "fullVersionList"
            ]);
        }
      } catch {}

      // Font ölçüm analizi
      try {
        const candidates = [
          "Arial",
          "Verdana",
          "Tahoma",
          "Times New Roman",
          "Courier New",
          "Georgia",
          "Trebuchet MS",
          "Segoe UI",
          "Roboto",
          "Calibri",
          "Helvetica",
          "Ubuntu",
          "DejaVu Sans",
          "Noto Sans"
        ];

        const element = document.createElement("canvas");
        const ctx = element.getContext("2d");

        const sample = "mmmmmmmmmmWWWWW123456789";

        fonts = candidates.map(font => {
          ctx.font = "24px monospace";

          const baseline = ctx.measureText(sample).width;

          ctx.font = `24px "${font}", monospace`;

          return {
            name: font,
            differentMetrics:
              ctx.measureText(sample).width !== baseline
          };
        });
      } catch {}

      return {
        browser: {
          userAgent: nav.userAgent,
          platform: nav.platform,
          vendor: nav.vendor,
          webdriver: nav.webdriver,
          clientHints
        },

        hardware: {
          cpuCores: nav.hardwareConcurrency,
          deviceMemory: nav.deviceMemory ?? null,
          maxTouchPoints: nav.maxTouchPoints
        },

        language: {
          language: nav.language,
          languages: nav.languages
        },

        timezone: {
          name: Intl.DateTimeFormat()
            .resolvedOptions().timeZone,

          offset: new Date().getTimezoneOffset()
        },

        screen: {
          width: screen.width,
          height: screen.height,
          availableWidth: screen.availWidth,
          availableHeight: screen.availHeight,
          colorDepth: screen.colorDepth,
          pixelDepth: screen.pixelDepth,
          devicePixelRatio: window.devicePixelRatio
        },

        viewport: {
          width: window.innerWidth,
          height: window.innerHeight
        },

        storage: {
          cookieEnabled: nav.cookieEnabled,
          indexedDB: typeof indexedDB !== "undefined"
        },

        connection: nav.connection
          ? {
              effectiveType: nav.connection.effectiveType,
              downlink: nav.connection.downlink,
              rtt: nav.connection.rtt,
              saveData: nav.connection.saveData
            }
          : null,

        plugins: Array.from(
          nav.plugins || []
        ).map(plugin => ({
          name: plugin.name,
          filename: plugin.filename
        })),

        media: {
          touch: "ontouchstart" in window,

          darkMode: matchMedia(
            "(prefers-color-scheme: dark)"
          ).matches,

          reducedMotion: matchMedia(
            "(prefers-reduced-motion: reduce)"
          ).matches
        },

        fonts,
        canvas,
        webgl,
        audio
      };
    });

    if (result.canvas) {
      result.canvas = hash(result.canvas);
    }

    const fingerprintId = hash(
      JSON.stringify(result)
    );

    return {
      runId,

      fingerprintId,

      capturedAt: new Date().toISOString(),

      environment: {
        github: isGitHub,
        render: isRender,
        platform: os.platform(),
        architecture: os.arch(),
        nodeVersion: process.version,
        headless: config.headless
      },

      ...result
    };
  }

  async function exportFingerprint(filename) {
    const data = await fingerprint();

    const file = path.join(
      config.reportDir,
      path.basename(
        filename || `${runId}-fingerprint.json`
      )
    );

    await fs.writeFile(
      file,
      JSON.stringify(data, null, 2),
      { mode: 0o600 }
    );

    return file;
  }

  function status() {
    return {
      runId,
      browser: name,
      profileId: config.profileId,
      profilePath,
      sessionMode: config.sessionMode,

      active: Boolean(
        context && page && !page.isClosed()
      ),

      headless: config.headless,

      github: isGitHub,
      render: isRender,

      statistics: {
        ...statistics
      }
    };
  }

  async function exportReport() {
    const data = {
      status: status(),
      fingerprint: await fingerprint()
    };

    const file = path.join(
      config.reportDir,
      `${runId}-report.json`
    );

    await fs.writeFile(
      file,
      JSON.stringify(data, null, 2),
      { mode: 0o600 }
    );

    return file;
  }

  return {
    open,
    close,
    restart,
    goto,
    screenshot,
    cookies,
    clearCookies,
    saveSession,
    fingerprint,
    exportFingerprint,
    exportReport,
    status
  };
}

export async function withRecovery(session, read, sleep) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await read(await session.open());
    } catch (error) {
      const msg = String(error.message);
      const crash = /page crashed|target crashed|target page, context or browser has been closed|browser disconnected/i.test(msg);
      const network = /ERR_(CONNECTION_RESET|CONNECTION_TIMED_OUT|NETWORK_CHANGED|TIMED_OUT)|NS_ERROR_NET_(RESET|TIMEOUT)|ECONNRESET|HTTP (502|503|504)\b/.test(msg);
      if ([403, 429].includes(error.status) || /HTTP (403|429)\b/.test(msg)) throw error;
      if (!(network || crash || error.name === "TimeoutError")) throw error;
      if (attempt >= 2) throw Object.assign(error, { temporary: true });
      if (crash) await session.close();
      await sleep([15000, 45000][attempt]);
    }
  }
}

const title = "_ObiletProgress_v1";
const marker = "obilet-sheet-checker:v1";
export function scanKey(date, jobs) {
  return crypto.createHash("sha256").update(JSON.stringify([date, jobs])).digest("hex");
}

export async function progress(sheets, spreadsheetId, key, resume) {
  const api = sheets.spreadsheets;
  const meta = await api.get({ spreadsheetId, fields: "sheets(properties(title))" });
  const exists = meta.data.sheets.some(s => s.properties.title === title);
  const update = (cells, values) => api.values.update({
    spreadsheetId, range: title + "!" + cells, valueInputOption: "RAW", requestBody: { values }
  });
  let rows = [];
  if (!exists) {
    await api.batchUpdate({ spreadsheetId, requestBody: { requests: [
      { addSheet: { properties: { title, hidden: true } } }
    ] } });
    await update("A1", [[marker]]);
  } else {
    const res = await api.values.get({ spreadsheetId, range: title + "!A:D", valueRenderOption: "UNFORMATTED_VALUE" });
    rows = res.data.values || [];
    if (rows[0]?.[0] !== marker) throw new Error("İlerleme sayfası başka amaçla kullanılıyor.");
  }
  const clear = () => api.values.clear({ spreadsheetId, range: title + "!A2:D" });
  const now = Date.now();
  if (rows[1]?.[2] > now) throw new Error("Obilet bekleme süresi devam ediyor. " + new Date(rows[1][2]).toISOString());
  if (!resume || rows[1]?.[0] !== key || !(now - rows[1]?.[1] < 3600000)) {
    await clear();
    await update("A2:B2", [[key, now]]);
    rows = [];
  }
  return {
    load(i) {
      const record = rows[i + 2];
      if (record?.[0] !== key || record[1] !== i) return null;
      try {
        const data = JSON.parse(record[2]);
        if (Number.isInteger(data.count) && typeof data.time === "string" &&
            Array.isArray(data.items) && data.items.every(x => typeof x.company === "string" &&
              Number.isFinite(x.price) && x.price > 0 && /^\d\d:\d\d$/.test(x.hour))) return data;
      } catch {}
      return null;
    },
    save(i, data) {
      return update("A" + (i + 3) + ":C" + (i + 3), [[key, i, JSON.stringify(data)]]);
    },
    pause(until) { return update("C2", [[until]]); },
    clear
  };
}
