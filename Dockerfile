# syntax=docker/dockerfile:1

# --- build stage: install pure-JS deps (no native addons) --------------------
FROM node:24-alpine AS builder
WORKDIR /app

ARG ASTRO_SDK_CHANNEL=latest

COPY package.json ./
RUN if [ "$ASTRO_SDK_CHANNEL" != "latest" ]; then \
      node -e 'const fs=require("fs");const c=process.env.ASTRO_SDK_CHANNEL;const p=JSON.parse(fs.readFileSync("package.json","utf8"));for(const d of Object.keys(p.dependencies||{}))if(d.startsWith("@astropods/"))p.dependencies[d]=c;fs.writeFileSync("package.json",JSON.stringify(p,null,2)+"\n")'; \
    fi
RUN npm install --omit=dev --no-audit --no-fund

# --- runtime stage -----------------------------------------------------------
FROM node:24-alpine AS runtime
WORKDIR /app

RUN apk upgrade --no-cache

ENV NODE_ENV=production

COPY --from=builder /app/node_modules ./node_modules
COPY package.json ./
COPY agent ./agent
COPY AGENT.md ./AGENT.md

# Do NOT set USER and do NOT chown /data: production forces a fixed non-root
# user, and /data is mounted and owned by the platform. Write only to /data.
CMD ["node", "--experimental-sqlite", "agent/index.ts"]
