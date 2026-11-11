#!/usr/bin/env bash
#
# Build helper for the customized Dapr 1.16.5 + components-contrib.
# Everything runs in Docker. Run from the repo root (abb.genix.edgeai.dapr).
#
# Usage:  ./build-dapr.sh <command> [args]
#
#   check-ca            Test if this host can reach sum.golang.org (200 = OK)
#   get-ca              Extract the corporate proxy root CA -> corp-root-ca.crt
#   gomod               Bump brotli/pid inside Docker, write go.mod/go.sum back
#   build [target|all]  Build image(s): daprd (default), placement, operator,
#                       injector, sentry, scheduler, or all
#   verify [target]     Show brotli + components-contrib versions inside daprd
#   push [target|all]   Push image(s) to the registry
#
# Builds are DEBUG by default (no optimizations, symbols kept, for dlv).
# Release build:  DEBUG=0 ./build-dapr.sh build all
#
# Override any setting below via environment, e.g.:
#   TAG=1.16.5-custom-brotli2 ./build-dapr.sh build all

set -euo pipefail

REGISTRY="${REGISTRY:-padidev.azurecr.io/edge/dapr}"
TAG="${TAG:-1.16.5-custom-brotli}"
GO_VERSION="${GO_VERSION:-1.23.6}"
BROTLI_VERSION="${BROTLI_VERSION:-v1.2.7}"
EXTRA_GO_GET="${EXTRA_GO_GET:-github.com/choleraehyq/pid@v0.0.24}"
DEBUG="${DEBUG:-1}"
ALL_TARGETS="daprd placement operator injector sentry scheduler"

cd "$(dirname "$0")"
[ -f Dockerfile ] && [ -d dapr ] && [ -d components-contrib ] || {
  echo "ERROR: run from the repo root (needs Dockerfile, dapr/, components-contrib/)"; exit 1; }

# CA file: corp-root-ca.crt if present, else the host's CA bundle
if [ -z "${CA_FILE:-}" ]; then
  if [ -s "$PWD/corp-root-ca.crt" ]; then CA_FILE="$PWD/corp-root-ca.crt"
  else CA_FILE="/etc/ssl/certs/ca-certificates.crt"; fi
fi

targets() { if [ "${1:-daprd}" = "all" ]; then echo "$ALL_TARGETS"; else echo "${1:-daprd}"; fi; }

# Show module versions inside an image's binary; fail if brotli < BROTLI_VERSION
verify_image() {
  local t="$1" id out have
  id="$(docker create "$REGISTRY/$t:$TAG")"
  docker cp "$id:/$t" "./$t-check" >/dev/null
  docker rm "$id" >/dev/null
  out="$(docker run --rm -v "$PWD/$t-check":/bin-check:ro "golang:$GO_VERSION" go version -m /bin-check)"
  rm -f "./$t-check"
  echo "$out" | grep -E 'andybalholm/brotli|choleraehyq/pid|components-contrib' || true
  have="$(echo "$out" | awk '$2=="github.com/andybalholm/brotli"{print $3}')"
  if [ -z "$have" ]; then echo "OK: brotli not in $t"; return 0; fi
  if [ "$(printf '%s\n%s\n' "$BROTLI_VERSION" "$have" | sort -V | head -1)" != "$BROTLI_VERSION" ]; then
    echo "FAIL: $REGISTRY/$t:$TAG has brotli $have, expected >= $BROTLI_VERSION"
    exit 1
  fi
  echo "OK: $REGISTRY/$t:$TAG has brotli $have"
}

cmd="${1:-help}"; shift || true

case "$cmd" in
  check-ca)
    curl -sS -o /dev/null -w '%{http_code}\n' \
      https://sum.golang.org/lookup/github.com/andybalholm/brotli@v1.2.7
    ;;

  get-ca)
    openssl s_client -showcerts -connect sum.golang.org:443 </dev/null 2>/dev/null \
      | awk '/BEGIN CERT/{c=""} {c=c $0 "\n"} /END CERT/{last=c} END{printf "%s", last}' \
      > corp-root-ca.crt
    echo "Saved corp-root-ca.crt — should name your company/proxy:"
    openssl x509 -in corp-root-ca.crt -noout -subject -issuer
    ;;

  gomod)
    echo "Using CA: $CA_FILE"
    docker build --target gomod \
      --secret id=corp_ca,src="$CA_FILE" \
      --build-arg GO_VERSION="$GO_VERSION" \
      --build-arg BROTLI_VERSION="$BROTLI_VERSION" \
      --build-arg EXTRA_GO_GET="$EXTRA_GO_GET" \
      --output type=local,dest=. .
    echo; git diff --stat
    grep -H -E 'andybalholm/brotli|choleraehyq/pid' components-contrib/go.mod dapr/go.mod || true
    ;;

  build)
    echo "Using CA: $CA_FILE"
    if [ -n "$(git status --porcelain -- dapr components-contrib 2>/dev/null)" ]; then
      echo "WARNING: uncommitted changes in dapr/ or components-contrib/ will go into the image"
    fi
    echo "go.mod versions being built:"
    grep -H -E 'andybalholm/brotli|choleraehyq/pid' dapr/go.mod components-contrib/go.mod || true
    commit="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
    if [ "$DEBUG" = "1" ]; then echo "Build mode: DEBUG (-N -l, symbols kept)"
    else echo "Build mode: RELEASE (optimized, stripped)"; fi
    for t in $(targets "${1:-}"); do
      echo "=== building $REGISTRY/$t:$TAG ==="
      docker build --target "$t" \
        --secret id=corp_ca,src="$CA_FILE" \
        --build-arg GO_VERSION="$GO_VERSION" \
        --build-arg GIT_COMMIT="$commit" \
        --build-arg DEBUG="$DEBUG" \
        -t "$REGISTRY/$t:$TAG" .
    done
    ;;

  verify)
    verify_image "${1:-daprd}"
    ;;

  push)
    # never push images that don't contain the expected brotli version
    verify_image daprd
    for t in $(targets "${1:-}"); do
      docker push "$REGISTRY/$t:$TAG"
    done
    ;;

  help|*)
    awk 'NR>1 && /^#/{sub(/^# ?/,""); print; next} NR>1{exit}' "$0"
    ;;
esac
