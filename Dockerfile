# Build stage
FROM golang:1.25-alpine AS builder

WORKDIR /build

# Install dependencies
RUN apk add --no-cache git ca-certificates

# Copy go mod files
COPY go.mod go.sum* ./

# Download dependencies
RUN go mod download

# Copy source
COPY *.go ./

# Resolve/verify module requirements and build binary
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o telepi_bot main_forcejoin.go backupUsers.go pgstore.go

# Runtime stage
FROM alpine:latest

WORKDIR /app

# Install ca-certificates for HTTPS
RUN apk --no-cache add ca-certificates

# Copy binary from builder
COPY --from=builder /build/telepi_bot .

# Copy legacy admin seed data
COPY data/ ./data/

# Create necessary directories
RUN mkdir -p session data

# Run bot
CMD ["./telepi_bot"]
