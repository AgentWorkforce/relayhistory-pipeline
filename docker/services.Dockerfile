# 96bulls services image: one image, SERVICE= picks the entry point.
# The pipeline framework and object store are workspace packages in this repo
# (packages/pipeline, packages/object-store); no vendored sources are needed.
FROM oven/bun:1.4.2-slim AS base
# Receiver ownership uses kernel directory locks, never an unlinkable lockfile.
RUN test -x /usr/bin/flock
WORKDIR /app
COPY LICENSE NOTICE ./
COPY package.json bun.lock tsconfig.json ./
COPY packages/pipeline/package.json packages/pipeline/
COPY packages/object-store/package.json packages/object-store/
RUN bun install --frozen-lockfile --ignore-scripts --no-progress
COPY packages packages
RUN bun run --filter @relayhistory/object-store build
COPY supabase supabase
COPY certs certs
# Cache the CLI layer independently from other service source changes.
COPY src/amp src/amp
COPY scripts/sync-amp-provider.mjs scripts/sync-amp-provider.mjs
COPY scripts/install-amp-cli.ts scripts/install-amp-cli.ts
RUN bun scripts/sync-amp-provider.mjs --check
# Install and execute the pinned native binary once, as an image-build check.
RUN bun scripts/install-amp-cli.ts
COPY src src
COPY stacks stacks
COPY docker/entrypoint.sh /entrypoint.sh
# Dev dependencies (tsc) are needed for the object-store build above; production mode starts here.
ENV NODE_ENV=production
RUN chmod +x /entrypoint.sh && mkdir -p /telemetry /concourse && chown -R bun:bun /app /telemetry /concourse
USER bun
ENV OTEL_EXPORTER_OTLP_ENDPOINT=http://96b-otel-collector:4318
ENTRYPOINT ["/entrypoint.sh"]
