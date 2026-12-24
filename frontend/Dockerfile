# Stage 1: Build the React application
FROM node:18-alpine AS builder

WORKDIR /app

# Copy package files and config files first
COPY package*.json ./
COPY craco.config.js ./
COPY tsconfig.json ./
COPY tailwind.config.js ./
COPY postcss.config.js ./

# Install dependencies
RUN npm install --legacy-peer-deps

# Copy source code
COPY src/ ./src/
COPY public/ ./public/

# Build args for environment variables
ARG REACT_APP_API_URL
ARG REACT_APP_WS_URL
ENV REACT_APP_API_URL=$REACT_APP_API_URL
ENV REACT_APP_WS_URL=$REACT_APP_WS_URL

# Build the app
RUN npm run build

# Stage 2: Serve with nginx
FROM nginx:alpine

# Remove default nginx config
RUN rm /etc/nginx/conf.d/default.conf

# Copy built files from builder stage
COPY --from=builder /app/build /usr/share/nginx/html

# Create nginx config
RUN printf 'map $sent_http_content_type $expires {\n\
    default    off;\n\
    ~text/html -1;\n\
}\n\
server {\n\
    listen 8080;\n\
    root /usr/share/nginx/html;\n\
    index index.html;\n\
    # Revalidate HTML (index.html / SPA routes) via ETag on every navigation so deploys take effect immediately.\n\
    expires $expires;\n\
    # Security headers (OWASP Secure Headers Project). always keeps them on error responses too.\n\
    add_header X-Content-Type-Options "nosniff" always;\n\
    add_header Content-Security-Policy "frame-ancestors \047none\047" always;\n\
    add_header X-Frame-Options "DENY" always;\n\
    add_header Referrer-Policy "no-referrer" always;\n\
    location / {\n\
        try_files $uri $uri/ /index.html;\n\
    }\n\
}\n' > /etc/nginx/conf.d/default.conf && nginx -t

EXPOSE 8080

CMD ["nginx", "-g", "daemon off;"]
