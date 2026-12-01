#!/bin/bash
# GO-DUCK Protos Generator
set -e

# 1. Detect Path
export GOBIN=$(go env GOPATH)/bin
export PATH=$PATH:$GOBIN

if ! command -v protoc-gen-go &> /dev/null; then
    echo "📦 Installing protoc-gen-go..."
    go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
fi
if ! command -v protoc-gen-go-grpc &> /dev/null; then
    echo "📦 Installing protoc-gen-go-grpc..."
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
fi

if [ ! -f "third_party/google/api/annotations.proto" ] || [ ! -f "third_party/google/api/http.proto" ]; then
    echo "❌ Error: third_party/google/api/*.proto is missing. These ship with every"
    echo "   go-duck create / import-gdl run -- if this is a fresh checkout, make sure"
    echo "   third_party/ was committed, or re-run the generator."
    exit 1
fi

echo "🏗️ Compiling API Layer..."
if ! command -v protoc &> /dev/null; then
    echo "❌ Error: 'protoc' not found. Please install: brew install protobuf"
    exit 1
fi

find api -name "*.proto" -exec protoc --proto_path=. \
        --proto_path=./api \
        --proto_path=./third_party \
        --go_out=paths=source_relative:. \
        --go-grpc_out=paths=source_relative:. \
        {} +

echo "✅ Protos compiled successfully!"
