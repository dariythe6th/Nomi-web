# syntax=docker/dockerfile:1
# Verify that the pinned tag exists on Docker Hub for your date; keep the version fixed.
FROM node:22.12.0-alpine3.21 AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev

FROM node:22.12.0-alpine3.21
ENV NODE_ENV=production PORT=3000
WORKDIR /app
# runtime image: only the server package (no tests, docs, dev tools)
COPY --from=deps /app/node_modules ./node_modules
COPY package.json ./
COPY shared ./shared
COPY server ./server
COPY public ./public
USER node
EXPOSE 3000
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s CMD wget -qO- http://127.0.0.1:3000/healthz || exit 1
CMD ["node", "server/server.js"]
