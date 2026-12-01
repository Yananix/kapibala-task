FROM node:22-alpine AS builder
WORKDIR /app

COPY package.json package-lock.json tsconfig.base.json ./
COPY packages/shared/package.json packages/shared/
COPY packages/backend/package.json packages/backend/
COPY packages/mock-gateway/package.json packages/mock-gateway/
COPY packages/mock-agent/package.json packages/mock-agent/
COPY packages/frontend/package.json packages/frontend/

RUN npm ci

COPY packages/shared packages/shared
COPY packages/frontend packages/frontend

RUN npm --workspace=@kapibala/shared run build \
  && npm --workspace=@kapibala/frontend run build

FROM nginx:1.27-alpine AS runtime
COPY packages/frontend/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=builder /app/packages/frontend/dist /usr/share/nginx/html
EXPOSE 80
CMD ["nginx", "-g", "daemon off;"]
