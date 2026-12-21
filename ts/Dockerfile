FROM node:20-alpine AS builder
WORKDIR /app
COPY ts/package*.json ./
RUN npm ci --no-audit --no-fund || npm install --no-audit --no-fund
COPY ts/tsconfig.json ./
COPY ts/index.ts ts/server.ts ts/auth.ts ts/otlp.ts ./
COPY ts/orchestrator ./orchestrator
COPY ts/service-map ./service-map
COPY ts/glue ./glue
RUN npm run build

FROM node:20-alpine
WORKDIR /app
ENV NODE_ENV=production
RUN addgroup -S -g 10001 itom && adduser -S -D -u 10001 -G itom itom && mkdir -p /app/data && chown -R itom:itom /app/data
USER itom
COPY --from=builder /app/package.json ./package.json
COPY --from=builder /app/dist ./dist
EXPOSE 8081
ENTRYPOINT ["node", "dist/server.js"]
