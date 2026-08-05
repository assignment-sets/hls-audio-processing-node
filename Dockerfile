# ==========================================
# STAGE 1: Build Dependencies & Compile TS
# ==========================================
FROM node:22-alpine AS builder

WORKDIR /usr/src/app

# Copy package files first to leverage Docker layer caching
COPY package*.json ./

# Install all dependencies (including devDependencies needed for build)
RUN npm ci

# Copy tsconfig and source code
COPY tsconfig.json ./
COPY src ./src

# Compile TypeScript to JavaScript (outputs to dist/)
RUN npm run build

# Remove non-production dependencies to keep runtime node_modules clean
RUN npm prune --production


# ==========================================
# STAGE 2: Production Execution Environment
# ==========================================
FROM node:22-alpine AS runner

# Install system FFmpeg (ensures native code execution support)
RUN apk add --no-cache ffmpeg

WORKDIR /usr/src/app

# Set node environment to production
ENV NODE_ENV=production

# Copy production node_modules from builder stage
COPY --from=builder /usr/src/app/node_modules ./node_modules

# Copy compiled JavaScript output
COPY --from=builder /usr/src/app/dist ./dist

# Copy package.json for runtime metadata
COPY package.json ./

# Create temporary directory for audio chunk processing and set permissions
RUN mkdir -p /tmp && chmod 777 /tmp

# Run as non-root user for security
USER node

# Execute entrypoint script
CMD ["node", "dist/index.js"]