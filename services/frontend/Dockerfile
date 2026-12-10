# Web client (P1-4), image drawguess/frontend (P1-5). Multi-stage: Vite builds static files,
# nginx serves them on 8080 as uid 1000 with a read-only root filesystem (contracts/services.md).
# The page opens the same-origin /ws, which the Ingress routes to game-server, not to nginx.

FROM node:24.22.3-alpine3.24 AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tsconfig.json vite.config.ts index.html ./
COPY src ./src
RUN npm run build

FROM nginx:1.30.8-alpine3.24
COPY nginx.conf /etc/nginx/nginx.conf
COPY --from=build /app/dist /usr/share/nginx/html
USER 1000:1000
EXPOSE 8080
# Skip the image's entrypoint scripts: they rewrite /etc/nginx, which is read-only here.
ENTRYPOINT []
# /version.json for the UI (demo 4): VERSION is the image tag (contracts/services.md), kept to
# tag characters so it is safe inside JSON; "unknown" when unset. /tmp is the writable emptyDir.
CMD ["sh", "-c", "v=$(printf %s \"${VERSION:-unknown}\" | tr -cd 'A-Za-z0-9._-'); printf '{\"version\":\"%s\"}\\n' \"${v:-unknown}\" > /tmp/version.json && exec nginx -g 'daemon off;'"]
