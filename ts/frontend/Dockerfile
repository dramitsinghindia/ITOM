FROM node:20-alpine AS builder
WORKDIR /app
COPY ts/frontend/package*.json ./
RUN npm install --no-audit --no-fund
COPY ts/frontend/tsconfig.json ts/frontend/postcss.config.js ts/frontend/tailwind.config.js ./
COPY ts/frontend/public ./public
COPY ts/frontend/src ./src
RUN CI=true npm run build

FROM nginx:alpine
COPY ts/frontend/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=builder /app/build /usr/share/nginx/html
EXPOSE 80
