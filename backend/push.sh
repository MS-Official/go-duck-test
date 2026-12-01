#!/usr/bin/env bash
# Exit immediately if a command exits with a non-zero status
set -e

if [ -f .env ]; then
    set -o allexport
    source .env
    set +o allexport
fi

# --- CONFIGURATION ---
# Edit these variables to hardcode your values, or leave them to fallback to environment variables.
DOCKER_USER="${DOCKER_USER:-your-dockerhub-username}"
IMAGE_NAME="${IMAGE_NAME:-go-duck-hybrid-test}"
VERSION="${VERSION:-1.0.0}"
# ---------------------

normalize_docker_repository() {
    printf '%s' "$1" |
        sed -E 's/([a-z0-9])([A-Z])/\1-\2/g' |
        tr '[:upper:]' '[:lower:]' |
        sed -E 's/[^a-z0-9._\/-]+/-/g; s#/{2,}#/#g; s#(^|/)[._-]+#\1#g; s#[._-]+($|/)#\1#g'
}

DOCKER_USER="$(normalize_docker_repository "$DOCKER_USER")"
IMAGE_NAME="$(normalize_docker_repository "$IMAGE_NAME")"

if [ -z "$DOCKER_USER" ] || [ -z "$IMAGE_NAME" ]; then
    echo "ERROR: DOCKER_USER and IMAGE_NAME must contain valid Docker repository characters." >&2
    exit 1
fi

# Build the full image tag
TAG="${DOCKER_USER}/${IMAGE_NAME}:${VERSION}"

echo "========================================="
echo "Building Docker image: $TAG"
echo "========================================="
docker build -f devops/Dockerfile -t "$TAG" .

echo "========================================="
echo "Pushing Docker image: $TAG"
echo "========================================="
docker push "$TAG"

echo "========================================="
echo "Successfully built and published $TAG"
echo "========================================="
