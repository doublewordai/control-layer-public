# Node.js for the dashboard build, copied into the builder below.
FROM node:20.20.2-bookworm-slim@sha256:2cf067cfed83d5ea958367df9f966191a942351a2df77d6f0193e162b5febfc0 AS node

# Dependency planner stage
FROM lukemathwalker/cargo-chef:0.1.78-rust-1.99.0-slim@sha256:bcda2cef02bedabfaf433379d82fecd02c0a428fb66fe28ab2d65c25c3db3b5e AS chef
WORKDIR /app

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY dwctl/ dwctl/
COPY fusillade/ fusillade/
COPY fusillade-core/ fusillade-core/
COPY fusillade-arsenal/ fusillade-arsenal/
COPY onwards/ onwards/
COPY openai-reassembler/ openai-reassembler/
RUN cargo chef prepare --recipe-path recipe.json

# Backend build stage
FROM chef AS builder

# Install build dependencies including Node.js.
# `make` is required by tikv-jemalloc-sys, which builds jemalloc from its C
# sources via autotools rather than shipping a prebuilt library.
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    make \
    curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/npm
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
    && npm install -g pnpm@10.34.7

# Build dependencies (cached unless Cargo.toml/Cargo.lock change)
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json

# Build frontend
COPY dashboard/package.json dashboard/pnpm-lock.yaml dashboard/
WORKDIR /app/dashboard
RUN pnpm install --frozen-lockfile
COPY dashboard/ /app/dashboard/
RUN pnpm run build
WORKDIR /app

# Copy source and build
COPY Cargo.toml Cargo.lock ./
COPY .sqlx/ .sqlx/
COPY crates/ crates/
COPY dwctl/ dwctl/
COPY fusillade/ fusillade/
COPY fusillade-core/ fusillade-core/
COPY fusillade-arsenal/ fusillade-arsenal/
COPY onwards/ onwards/
COPY openai-reassembler/ openai-reassembler/
RUN rm -rf dwctl/static && cp -r dashboard/dist dwctl/static
ENV SQLX_OFFLINE=true
RUN cargo build --release -p dwctl

# Runtime stage
FROM ubuntu:26.04 AS runtime

# Install runtime dependencies.
#
# The ca-certificates version guard fails the build if the apt mirror would
# install a CA bundle older than USN-8944-1 (October 2026), which removed the
# "emSign ECC Root CA - G3" root after eMudhra intermediate CA keys were
# compromised. Every outbound TLS connection from this image (model providers,
# webhooks, object storage, OTLP) trusts this bundle, so shipping an older one
# must not be possible. Newer versions pass the check unchanged.
RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    libxml2-16 \
    tzdata \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge 20260816ubuntu0.26.04.1 \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy the binary from builder stage (frontend is already embedded in the binary)
COPY --from=builder /app/target/release/dwctl /app/dwctl
COPY --from=builder /app/target/release/dwctl-model-provisioning /app/dwctl-model-provisioning

# Copy default email templates (can be overridden via volume mount)
COPY dwctl/default_templates/ /app/default_templates/

# Change ownership of the app directory to the ubuntu user
RUN chown -R ubuntu:ubuntu /app

# Switch to non-root user
USER ubuntu

# Expose port (app uses 3001 by default)
EXPOSE 3001

# Run the application
ENTRYPOINT ["./dwctl"]
CMD []
