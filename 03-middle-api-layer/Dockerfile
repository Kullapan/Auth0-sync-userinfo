# ─── Stage 1: Build ───────────────────────────────────────────────────────
FROM gradle:8-jdk17 AS builder

WORKDIR /workspace

# Copy gradle wrapper and dependency declarations first for layer caching
COPY settings.gradle.kts build.gradle.kts ./
COPY gradle ./gradle

# Download dependencies (cached if build files unchanged)
RUN gradle dependencies --no-daemon || true

# Copy source and build
COPY src ./src
RUN gradle bootJar --no-daemon -x test

# ─── Stage 2: Runtime ─────────────────────────────────────────────────────
FROM eclipse-temurin:17-jre-alpine AS runtime

WORKDIR /app

# Create a non-root user for security
RUN addgroup -S appgroup && adduser -S appuser -G appgroup

# Copy the built jar from the builder stage
COPY --from=builder /workspace/build/libs/app.jar /app/app.jar

# Set ownership
RUN chown -R appuser:appgroup /app
USER appuser

# Default environment: offline mock mode enabled
ENV MOCK_AUTH0=true
ENV EMAIL_LOG_PATH=/app/email-notifications.log
ENV AUTH0_DOMAIN=your-tenant.auth0.com
ENV AUTH0_CLIENT_ID=your-client-id
ENV AUTH0_CLIENT_SECRET=your-client-secret
ENV AUTH0_AUDIENCE=https://your-tenant.auth0.com/api/v2/
ENV AUTH0_MANAGEMENT_API_BASE_URL=https://your-tenant.auth0.com

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
