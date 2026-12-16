FROM oven/bun:1.4.5-alpine
# Alpine drops superseded package versions, so an apk pin breaks the build; the base image tag pins the release.
# hadolint ignore=DL3018
RUN apk add --no-cache util-linux
WORKDIR /app
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile
COPY src ./src
COPY test ./test
COPY scripts ./scripts
COPY tsconfig.json bunfig.toml .fallowrc.json fallow-baseline.json fallow-health-baseline.json .oxfmtrc.json ./
CMD ["bun", "run", "check"]
