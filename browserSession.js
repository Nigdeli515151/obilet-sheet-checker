import fs from "node:fs/promises";
import path from "node:path";
import crypto from "node:crypto";
import os from "node:os";
const engines = new Map([
  ["chrome", ["chromium", "chrome"]],
  ["edge", ["chromium", "msedge"]],
  ["msedge", ["chromium", "msedge"]],
  ["chromium", ["chromium", undefined]]
]);
const sleep = ms =>
  new Promise(resolve => setTimeout(resolve, ms));
export function browserSession(
  name = "chromium",
  options = {}
) {
  name = String(name).toLowerCase();
  const spec = engines.get(name);
  if (!spec) {
    throw new Error(`Desteklenmeyen tarayıcı: ${name}`);
  }
  const config = {
    headless:
      process.env.HEADLESS !== "false",
    locale: "tr-TR",
    timezoneId: "Europe/Istanbul",
    width: 1366,
    height: 768,
    timeout: 60000,
    navigationTimeout: 90000,
    maxRetries: 3,
    retryDelay: 5000,
    maxRetryWait: 60000,
    sessionMode:
      process.env.BROWSER_SESSION_MODE || "fresh",
    profileId: "default",
    profileDir: process.env.BROWSER_PROFILE_DIR || "./browser-profiles",
    reportDir: "./browser-reports",
    screenshotDir: "./screenshots",
    proxy: undefined,
    ...options
  };
  if (!["fresh", "persistent"].includes(config.sessionMode)) {
    throw new Error("Geçersiz oturum modu.");
  }
  const runId = crypto.randomUUID();
  let context;
  let page;
  let profilePath;
  let opening;
  let closing;
  let lastResult = null;
  const stats = {
    requests: 0,
    responses: 0,
    failedRequests: 0,
    blockedRequests: 0,
    retries: 0,
    crashes: 0
  };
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
  async function prepare() {
    await Promise.all([
      config.profileDir,
      config.reportDir,
      config.screenshotDir
    ].map(dir =>
      fs.mkdir(dir, { recursive: true })
    ));
  }
  async function log(level, message, details = {}) {
    const data = {
      time: new Date().toISOString(),
      runId,
      browser: name,
      level,
      message,
      details
    };
    console.log(JSON.stringify(data));
    await fs.mkdir(config.reportDir, {
      recursive: true
    });
    await fs.appendFile(
      path.join(config.reportDir, `${runId}.jsonl`),
      JSON.stringify(data) + "\n"
    ).catch(() => {});
  }
  function attachEvents(activePage) {
    activePage.on("request", () => {
      stats.requests++;
    });
    activePage.on("response", response => {
      stats.responses++;
      if (response.status() === 403) {
        stats.blockedRequests++;
      }
    });
    activePage.on("requestfailed", () => {
      stats.failedRequests++;
    });
    activePage.on("crash", () => {
      stats.crashes++;
      if (page === activePage) {
        page = undefined;
      }
    });
    activePage.on("close", () => {
      if (page === activePage) {
        page = undefined;
      }
    });
  }
  async function shutdown() {
    const oldContext = context;
    const oldProfile = profilePath;
    context = undefined;
    page = undefined;
    profilePath = undefined;
    await oldContext?.close().catch(() => {});
    if (
      oldProfile &&
      config.sessionMode === "fresh"
    ) {
      await fs.rm(oldProfile, {
        recursive: true,
        force: true,
        maxRetries: 3,
        retryDelay: 500
      }).catch(() => {});
    }
  }
  async function launch() {
    await prepare();
    const [engineName, channel] = spec;
    const engine = (await import("patchright"))[engineName];
    if (config.sessionMode === "fresh") {
      profilePath = await fs.mkdtemp(
        path.join(
          path.resolve(config.profileDir),
          `${name}-`
        )
      );
    } else {
      profilePath = path.resolve(
        config.profileDir,
        `${name}-${hash(config.profileId).slice(0, 20)}`
      );
    }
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
          deviceScaleFactor: 1,
          colorScheme: "light",
          ignoreHTTPSErrors: false,
          acceptDownloads: false,
          timeout: config.timeout,
          // Patchright stealth - Cloudflare bypass
          args: [
            '--disable-blink-features=AutomationControlled',
            '--disable-features=IsolateOrigins,site-per-process',
            '--disable-site-isolation-trials',
            '--no-first-run',
            '--no-service-autorun',
            '--password-store=basic',
            '--use-mock-keychain',
            '--disable-dev-shm-usage',
            '--disable-accelerated-2d-canvas',
            '--disable-gpu'
          ],
          ...(config.proxy
            ? { proxy: config.proxy }
            : {})
        }
      );
      if (process.env.BROWSER_BLOCK_MEDIA === "true") {
        await context.route("**/*", route =>
          ["image", "media", "font"].includes(route.request().resourceType())
            ? route.abort() : route.continue());
      }
      context.setDefaultTimeout(config.timeout);
      context.setDefaultNavigationTimeout(
        config.navigationTimeout
      );
      context.on("page", attachEvents);
      const currentContext = context;
      context.on("close", () => {
        if (context === currentContext) {
          context = undefined;
          page = undefined;
        }
      });
      page = context.pages()[0];
      if (!page) {
        page = await context.newPage();
      } else {
        attachEvents(page);
      }
      await log("info", "Tarayıcı başlatıldı", {
        headless: config.headless,
        sessionMode: config.sessionMode
      });
      return page;
    } catch (error) {
      await shutdown();
      throw error;
    }
  }
  async function open() {
    if (closing) await closing;
    if (context && page && !page.isClosed()) {
      return page;
    }
    if (!opening) {
      opening = (async () => {
        if (context) {
          try {
            page = await context.newPage();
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
    })().finally(() => {
      closing = undefined;
    });
    return closing;
  }
  async function restart() {
    await close();
    return open();
  }
  async function inspectResponse(response) {
    const activePage = await open();
    const status = response?.status() || 0;
    const headers = response?.headers() || {};
    const title = await activePage.title()
      .catch(() => "");
    const body = await activePage.locator("body")
      .innerText({ timeout: 5000 })
      .catch(() => "");
    const text = `${title}\n${body}`
      .slice(0, 30000)
      .toLowerCase();
    const cloudflare = Boolean(
      headers["cf-ray"] ||
      headers["server"]?.includes("cloudflare")
    );
    const challenge = Boolean(
      headers["cf-mitigated"] === "challenge" ||
      text.includes("checking your browser") ||
      text.includes("verify you are human") ||
      text.includes("just a moment") ||
      text.includes("attention required")
    );
    const captcha = Boolean(
      text.includes("captcha") ||
      text.includes("подтвердите, что вы не робот")
    );
    const accessDenied = Boolean(
      status === 403 ||
      text.includes("access denied") ||
      text.includes("доступ ограничен") ||
      text.includes("доступ запрещен")
    );
    let type = "SUCCESS";
    if (challenge || captcha) {
      type = "SECURITY_CHALLENGE";
    } else if (accessDenied) {
      type = "ACCESS_DENIED";
    } else if (status === 401) {
      type = "AUTH_REQUIRED";
    } else if (status === 429) {
      type = "RATE_LIMIT";
    } else if (status >= 500) {
      type = "SERVER_ERROR";
    } else if (status >= 400) {
      type = "HTTP_ERROR";
    } else if (!response) {
      type = "NO_RESPONSE";
    }
    return {
      status,
      type,
      success:
        status >= 200 &&
        status < 400 &&
        type === "SUCCESS",
      cloudflare,
      challenge,
      captcha,
      accessDenied,
      title,
      url: safeUrl(activePage.url()),
      server: headers["server"] || null,
      cfRay: headers["cf-ray"] || null,
      retryAfter: headers["retry-after"] || null,
      timestamp: new Date().toISOString()
    };
  }
  function retryWait(retryAfter, attempt) {
    if (retryAfter) {
      const seconds = Number(retryAfter);
      if (Number.isFinite(seconds)) {
        return Math.max(0, seconds * 1000);
      }
      const date = Date.parse(retryAfter);
      if (Number.isFinite(date)) {
        return Math.max(0, date - Date.now());
      }
    }
    return Math.min(
      config.maxRetryWait,
      config.retryDelay * Math.pow(2, attempt)
    );
  }
  async function screenshot(filename) {
    const activePage = await open();
    const file = path.join(
      config.screenshotDir,
      path.basename(
        filename || `${runId}.png`
      )
    );
    await activePage.screenshot({
      path: file,
      fullPage: true,
      timeout: 15000
    });
    return file;
  }
  async function saveError(result) {
    const file = path.join(
      config.reportDir,
      `${runId}-error.json`
    );
    await fs.writeFile(
      file,
      JSON.stringify(result, null, 2)
    );
    await screenshot(
      `${runId}-error.png`
    ).catch(() => {});
    return file;
  }
  async function goto(url, navigationOptions = {}) {
    for (
      let attempt = 0;
      attempt <= config.maxRetries;
      attempt++
    ) {
      let response;
      try {
        const activePage = await open();
        response = await activePage.goto(url, {
          waitUntil: "domcontentloaded",
          timeout: config.navigationTimeout,
          ...navigationOptions
        });
      } catch (error) {
        await log("error", "Bağlantı hatası", {
          attempt,
          error: error.message
        });
        if (attempt >= config.maxRetries) {
          throw error;
        }
        stats.retries++;
        await sleep(retryWait(null, attempt));
        continue;
      }
      lastResult = await inspectResponse(response);
      await log("info", "HTTP analizi", lastResult);
      if (lastResult.success) {
        return response;
      }
      if ([
        "ACCESS_DENIED",
        "SECURITY_CHALLENGE",
        "AUTH_REQUIRED",
        "RATE_LIMIT"
      ].includes(lastResult.type)) {
        await saveError(lastResult);
        const error = new Error(
          `${lastResult.type}: HTTP ${lastResult.status}`
        );
        error.details = lastResult;
        throw error;
      }
      if (
        [
          "SERVER_ERROR",
          "RATE_LIMIT",
          "NO_RESPONSE"
        ].includes(lastResult.type) &&
        attempt < config.maxRetries
      ) {
        const delay = retryWait(
          lastResult.retryAfter,
          attempt
        );
        if (delay <= config.maxRetryWait) {
          stats.retries++;
          await sleep(delay);
          continue;
        }
      }
      await saveError(lastResult);
      const error = new Error(
        `${lastResult.type}: HTTP ${lastResult.status}`
      );
      error.details = lastResult;
      throw error;
    }
  }
  async function fingerprint() {
    const activePage = await open();
    const data = await activePage.evaluate(() => {
      let webgl = null;
      let canvas = null;
      try {
        const element =
          document.createElement("canvas");
        element.width = 320;
        element.height = 100;
        const ctx = element.getContext("2d");
        ctx.font = "18px Arial";
        ctx.fillText("Browser diagnostics", 10, 30);
        canvas = element.toDataURL();
      } catch {}
      try {
        const element =
          document.createElement("canvas");
        const gl =
          element.getContext("webgl2") ||
          element.getContext("webgl");
        if (gl) {
          webgl = {
            vendor: gl.getParameter(gl.VENDOR),
            renderer: gl.getParameter(gl.RENDERER),
            version: gl.getParameter(gl.VERSION)
          };
        }
      } catch {}
      return {
        userAgent: navigator.userAgent,
        platform: navigator.platform,
        vendor: navigator.vendor,
        webdriver: navigator.webdriver,
        languages: navigator.languages,
        cpu: navigator.hardwareConcurrency,
        memory: navigator.deviceMemory ?? null,
        screen: {
          width: screen.width,
          height: screen.height,
          colorDepth: screen.colorDepth,
          pixelRatio: devicePixelRatio
        },
        timezone:
          Intl.DateTimeFormat()
            .resolvedOptions().timeZone,
        canvas,
        webgl
      };
    });
    if (data.canvas) {
      data.canvas = hash(data.canvas);
    }
    return {
      runId,
      fingerprintId: hash(JSON.stringify(data)),
      environment: {
        github:
          process.env.GITHUB_ACTIONS === "true",
        render:
          process.env.RENDER === "true",
        platform: os.platform(),
        architecture: os.arch(),
        nodeVersion: process.version
      },
      ...data
    };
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
  async function exportFingerprint(filename) {
    const file = path.join(
      config.reportDir,
      path.basename(
        filename || `${runId}-fingerprint.json`
      )
    );
    await fs.writeFile(
      file,
      JSON.stringify(
        await fingerprint(),
        null,
        2
      ),
      { mode: 0o600 }
    );
    return file;
  }
  function status() {
    return {
      runId,
      browser: name,
      sessionMode: config.sessionMode,
      headless: config.headless,
      active: Boolean(
        context && page && !page.isClosed()
      ),
      statistics: { ...stats },
      lastResult
    };
  }
  async function exportReport() {
    const file = path.join(
      config.reportDir,
      `${runId}-report.json`
    );
    await fs.writeFile(
      file,
      JSON.stringify({
        status: status(),
        fingerprint: await fingerprint()
      }, null, 2),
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
