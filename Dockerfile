FROM node:22-bookworm
WORKDIR /app
COPY package.json package-lock.json ./
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN npm ci --omit=dev --ignore-scripts && \
    npx patchright install chromium && \
    mkdir -p /ms-playwright && \
    cp -r /root/.cache/ms-playwright/* /ms-playwright/ && \
    chmod -R a+rX /ms-playwright
COPY server.js runtime.js journeys.js obilet.js browserSession.js cache.js diagnostics.js ./
RUN mkdir -p browser-profiles browser-reports screenshots && chown node:node browser-profiles browser-reports screenshots
USER node
ENV BROWSER_NAME=chromium
CMD ["node","server.js"]
