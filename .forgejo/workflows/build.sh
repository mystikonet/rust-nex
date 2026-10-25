#!/usr/bin/env bash
set -e

export EDITION=$1
source /etc/environment 2>/dev/null || true

source ./buildscripts/common.sh

COMMIT_SHA="$CI_COMMIT_SHA}"
export SHORT_SHA="${COMMIT_SHA:0:6}"
export CI_COMMIT_SHORT_SHA="${CI_COMMIT_SHORT_SHA:-$SHORT_SHA}"

echo "building $EDITION"
export TARGET_DIR="target/release"
./build-edition.sh

mkdir -p dist/
cp "$TARGET_DIR/rnex-server-backend-auth" dist/
cp "$TARGET_DIR/rnex-server-backend-secure" dist/

if [[ ",$EDITION_FEATURES," == *,nx,* ]]; then
    cp "$TARGET_DIR/proxy_lite" dist/
    TARGETS=("proxy-lite" "backend-auth" "backend-secure")
    DOCKERFILE=Dockerfile.nx
elif [[ ",$EDITION_FEATURES," == *,prudpv1,* || ",$EDITION_FEATURES," == *,prudpv0,* || ",$EDITION_FEATURES," == *,friends,* ]]; then
    cp "$TARGET_DIR/proxy_insecure" dist/
    cp "$TARGET_DIR/proxy_secure" dist/
    TARGETS=("proxy-secure" "proxy-insecure" "backend-auth" "backend-secure")
    DOCKERFILE=Dockerfile
else
    TARGETS=("backend-auth" "backend-secure")
    DOCKERFILE=Dockerfile
fi

for TARGET in "${TARGETS[@]}"; do
    docker build \
        -f "$DOCKERFILE" \
        --target="$TARGET" \
        -t "$CI_REGISTRY_IMAGE/$EDITION/$TARGET:$CI_COMMIT_SHORT_SHA" .
    docker push "$CI_REGISTRY_IMAGE/$EDITION/$TARGET:$CI_COMMIT_SHORT_SHA"
done