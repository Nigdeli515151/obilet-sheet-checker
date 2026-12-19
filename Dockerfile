FROM node:22-bookworm
WORKDIR /app
COPY package.json package-lock.json ./
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN npm ci --omit=dev --ignore-scripts && npx playwright install --with-deps chromium && chmod -R a+rX /ms-playwright
COPY server.js runtime.js journeys.js obilet.js browserSession.js cache.js diagnostics.js ./
USER node
ENV BROWSER_NAME=chromium
CMD ["node","server.js"]
