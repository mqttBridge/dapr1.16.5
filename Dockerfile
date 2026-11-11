# Builds the customized Dapr 1.16.5 runtime + control plane from source,
# compiling in the customized components-contrib from the same repo.
# Everything runs inside Docker; nothing is installed on the host.
#
# Repo layout (abb.genix.edgeai.dapr):
#   ./dapr                  dapr v1.16.5 (customized)
#   ./components-contrib    components-contrib v1.16.5 (customized)
#   ./Dockerfile            <- this file (repo root)
#
# 1) Bump brotli inside Docker and write the updated go.mod/go.sum
#    back into the repo, ready to commit:
#      docker build --target gomod --build-arg BROTLI_VERSION=v1.2.7 --output type=local,dest=. .
#
# 2) Build an image:
#      docker build --target daprd --build-arg GIT_COMMIT=$(git rev-parse --short HEAD) \
#        -t padidev.azurecr.io/edge/dapr/daprd:1.16.5-custom .
#
# Targets: gomod, daprd (default), placement, operator, injector, sentry, scheduler

# Must be >= the "go" / "toolchain" line in dapr/go.mod and components-contrib/go.mod
ARG GO_VERSION=1.24
ARG BASE_IMAGE=gcr.io/distroless/static:nonroot

###############################################################################
# deps: sources + dependency changes (brotli bump) + module download
###############################################################################
FROM golang:${GO_VERSION} AS deps

# Optional: bump brotli in BOTH modules (e.g. v1.2.7 or latest).
ARG BROTLI_VERSION=""
# Optional: any other module bumps, space separated, applied to BOTH modules
#   e.g. "github.com/choleraehyq/pid@v0.0.24"
ARG EXTRA_GO_GET=""

# Use exactly the Go in this image; never auto-download another toolchain.
ENV GOTOOLCHAIN=local

# Optional corporate root CA (TLS-inspecting proxy), passed as a build secret:
#   --secret id=corp_ca,src=/path/to/corp-root-ca.crt
# Only the build stages trust it; the final daprd/control-plane images don't contain it.
RUN --mount=type=secret,id=corp_ca \
    if [ -s /run/secrets/corp_ca ]; then \
      cp /run/secrets/corp_ca /usr/local/share/ca-certificates/corp-ca.crt && \
      update-ca-certificates; \
    fi

WORKDIR /src
COPY components-contrib ./components-contrib
COPY dapr ./dapr

# daprd must compile the LOCAL components-contrib, not the upstream module.
RUN if ! grep -Eq 'github.com/dapr/components-contrib[[:space:]].*=>[[:space:]]*\.\./components-contrib' dapr/go.mod; then \
      echo "ERROR: dapr/go.mod is missing:"; \
      echo "  replace github.com/dapr/components-contrib => ../components-contrib"; \
      exit 1; \
    fi

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    go version; \
    MODS="${EXTRA_GO_GET}"; \
    if [ -n "${BROTLI_VERSION}" ]; then MODS="${MODS} github.com/andybalholm/brotli@${BROTLI_VERSION}"; fi; \
    if [ -n "$(echo ${MODS})" ]; then \
      for d in /src/components-contrib /src/dapr; do \
        cd $d; \
        go get ${MODS}; \
        go mod tidy; \
      done; \
    fi; \
    cd /src/dapr; \
    go mod download; \
    echo "---- versions in use ----"; \
    go list -m github.com/andybalholm/brotli github.com/choleraehyq/pid 2>/dev/null || true

###############################################################################
# gomod: export the updated go.mod/go.sum back to the host (--output)
###############################################################################
FROM scratch AS gomod
COPY --from=deps /src/components-contrib/go.mod /components-contrib/go.mod
COPY --from=deps /src/components-contrib/go.sum /components-contrib/go.sum
COPY --from=deps /src/dapr/go.mod              /dapr/go.mod
COPY --from=deps /src/dapr/go.sum              /dapr/go.sum

###############################################################################
# build: compile binaries
###############################################################################
FROM deps AS build

ARG DAPR_VERSION=1.16.5
ARG GIT_COMMIT=unknown
# DEBUG=1 -> no optimizations/inlining, symbols kept (for dlv)
ARG DEBUG=0
ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG BINARIES="daprd placement operator injector sentry scheduler"

ENV CGO_ENABLED=0 \
    GOOS=${TARGETOS} \
    GOARCH=${TARGETARCH}

WORKDIR /src/dapr

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    if [ "${DEBUG}" = "1" ]; then GCFLAGS='all=-N -l'; STRIP=''; \
    else GCFLAGS=''; STRIP='-s -w'; fi; \
    LDFLAGS="${STRIP} \
      -X github.com/dapr/dapr/pkg/buildinfo.gitcommit=${GIT_COMMIT} \
      -X github.com/dapr/dapr/pkg/buildinfo.gitversion=v${DAPR_VERSION} \
      -X github.com/dapr/dapr/pkg/buildinfo.version=${DAPR_VERSION} \
      -X github.com/dapr/kit/logger.DaprVersion=${DAPR_VERSION}"; \
    mkdir -p /out; \
    for b in ${BINARIES}; do \
      go build -trimpath -tags=allcomponents \
        -gcflags="${GCFLAGS}" -ldflags="${LDFLAGS}" \
        -o /out/${b} ./cmd/${b}; \
    done

# Show what went into daprd: local contrib replace + brotli version
RUN go version -m /out/daprd | grep -E 'components-contrib|andybalholm/brotli' || true

###############################################################################
# Runtime images (same layout as upstream: binary at /<name>)
###############################################################################
FROM ${BASE_IMAGE} AS placement
COPY --from=build /out/placement /placement
ENTRYPOINT ["/placement"]

FROM ${BASE_IMAGE} AS operator
COPY --from=build /out/operator /operator
ENTRYPOINT ["/operator"]

FROM ${BASE_IMAGE} AS injector
COPY --from=build /out/injector /injector
ENTRYPOINT ["/injector"]

FROM ${BASE_IMAGE} AS sentry
COPY --from=build /out/sentry /sentry
ENTRYPOINT ["/sentry"]

FROM ${BASE_IMAGE} AS scheduler
COPY --from=build /out/scheduler /scheduler
ENTRYPOINT ["/scheduler"]

# Default target (last stage)
FROM ${BASE_IMAGE} AS daprd
COPY --from=build /out/daprd /daprd
ENTRYPOINT ["/daprd"]
