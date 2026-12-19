FROM node:22-bookworm
RUN apt-get update && apt-get install -y \
    libnss3 \
    libnspr4 \
    libatk1.0-0 \
    libatk-bridge2.0-0 \
    libcups2 \
    libdrm2 \
    libxkbcommon0 \
    libxcomposite1 \
    libxdamage1 \
    libxfixes3 \
    libxrandr2 \
    libgbm1 \
    libasound2 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY package.json package-lock.json ./
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN npm ci --omit=dev --ignore-scripts && \
    npx patchright install chromium && \
    chmod -R a+rX /ms-playwright
COPY server.js runtime.js journeys.js obilet.js browserSession.js cache.js diagnostics.js ./
RUN mkdir -p browser-profiles browser-reports screenshots && chown node:node browser-profiles browser-reports screenshots
USER node
ENV BROWSER_NAME=chromium
# Geçici: Sadece health check için basit server
CMD ["node", "-e", "require('http').createServer((req,res)=>{res.writeHead(200);res.end(JSON.stringify({ok:true,test:true}))}).listen(10000,'0.0.0.0')"]
