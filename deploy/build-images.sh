#!/usr/bin/env bash
# Build the three AeroQuanta service images  [US3]
# Run from anywhere:  ./deploy/build-images.sh        (optional: TAG=0.3.1 ./deploy/build-images.sh)
set -euo pipefail

cd "$(dirname "$0")/.."          # repo root = build context
TAG="${TAG:-0.3.0}"

build() {                         # build <image name> <Dockerfile>
  echo "==> aeroquanta/$1:$TAG"
  docker build -f "$2" -t "aeroquanta/$1:$TAG" .
}

build fleet-state-manager cloud/ingestion/Dockerfile
build drone-sim           edge/drone_node/Dockerfile
build vertiport-sim       edge/vertiport_node/Dockerfile
build control-center      ui/Dockerfile

echo
docker image ls "aeroquanta/*"
