FROM node:18-alpine AS builder
WORKDIR /app

COPY package.json ./

# 1. Normal install
# 2. Force-add ajv@^8 at the root level so ajv-keywords can resolve
#    ajv/dist/compile/codegen — this is a known react-scripts@5 / webpack
#    conflict where two incompatible ajv majors end up in node_modules.
RUN npm install --legacy-peer-deps --no-audit --no-fund && \
    npm install ajv@^8 --legacy-peer-deps --no-audit --no-fund

COPY . .

ARG REACT_APP_API_URL=http://localhost:8000
ENV REACT_APP_API_URL=$REACT_APP_API_URL

# Stop CRA from failing the build on ESLint warnings
ENV CI=false

RUN npm run build

# ── Production image ──────────────────────────────────────────
FROM nginx:alpine
COPY --from=builder /app/build /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 3000
CMD ["nginx", "-g", "daemon off;"]