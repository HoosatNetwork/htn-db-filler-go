# HTN Database Filler Go Version
FROM golang:1.26-alpine AS builder

# Set necessary environment variables
ENV GO111MODULE=on \
    CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64

# Install dependencies
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN go build -o /htn-db-filler main.go

# Final stage
FROM alpine:3.18

# Install CA certificates for HTTPS
RUN apk --no-cache add ca-certificates tzdata postgresql-client

# Create non-root user
RUN addgroup -S -g 55746 api && \
    adduser -h /app -S -D -g '' -G api -u 55746 api

# Copy binary from builder
COPY --from=builder /htn-db-filler /usr/local/bin/htn-db-filler

# Copy configuration files
WORKDIR /app
COPY --chown=api:api . .

# Switch to non-root user
USER api

# Expose port (optional, for health checks)
EXPOSE 8000

# Set environment variables
# NOTE: The SQL_URI password must be URL-encoded if it contains special characters!
# For password "S98wc92123#" use "S98wc92123%23"
ENV HTND_HOSTS_1=127.0.0.1:42420 \
    SQL_URI=postgresql://htn_user:password@127.0.0.1:5432/htn_database?sslmode=disable \
    VERSION=1.0 \
    BATCH_PROCESSING=true \
    BALANCE_ENABLED=true \
    FIND_START_BLOCK=true

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -q --spider http://localhost:8000/health || exit 1

# Run the application
ENTRYPOINT ["/usr/local/bin/htn-db-filler"]
CMD ["--config", "/app/config.yaml"]
