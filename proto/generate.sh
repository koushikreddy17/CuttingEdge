#!/usr/bin/env bash
# Regenerate the Python gRPC code from proto/aeroquanta.proto  [US7]
# Run from anywhere (needs grpcio-tools:  pip install grpcio-tools).
# The output is committed (common/rpc/), so images and tests do not need protoc.
set -euo pipefail
cd "$(dirname "$0")/.."
python -m grpc_tools.protoc -Icommon/rpc=proto --python_out=. --pyi_out=. --grpc_python_out=. common/rpc/aeroquanta.proto
echo "generated: $(ls common/rpc/aeroquanta_pb2*.py* | tr '\n' ' ')"
