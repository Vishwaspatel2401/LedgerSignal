# The public front door: Caddy, with the built dashboard inside. Its
# configuration is deploy/Caddyfile, mounted by deploy/docker-compose.yml.
FROM node:22-alpine AS build
WORKDIR /src
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
# Caddy serves the page and both services from one address, so the page calls
# paths on its own site. Empty means "this site", not "the default".
ENV VITE_API_URL=/api VITE_INGESTION_URL=
RUN npm run build

FROM caddy:2-alpine
COPY --from=build /src/dist /srv
