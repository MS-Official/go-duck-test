
# ---- Build Stage ----
FROM golang:alpine AS builder
WORKDIR /app

# Install dependencies for protoc and Kratos
RUN apk add --no-cache protoc git make protobuf-dev

# Install Kratos and Protoc plugins
RUN go install github.com/go-kratos/kratos/cmd/kratos/v2@fe4e85fa4663a8331b34ea2a6da62477d0a2529e
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
RUN go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
RUN go install github.com/go-kratos/kratos/cmd/protoc-gen-go-http/v2@fe4e85fa4663a8331b34ea2a6da62477d0a2529e
RUN go install github.com/go-kratos/kratos/cmd/protoc-gen-go-errors/v2@fe4e85fa4663a8331b34ea2a6da62477d0a2529e
RUN go install github.com/google/gnostic/cmd/protoc-gen-openapi@latest

COPY go.mod go.sum* ./
RUN go mod download
COPY . .

# third_party/google/api/*.proto ship as part of the generated project itself
# (bundled in the CLI, written at generation time -- see generators/kratos.js),
# so COPY . . above already brought them in. This used to instead curl them
# from raw.githubusercontent.com at build time with no -f/--fail flag, which
# silently wrote GitHub's rate-limit response body into the .proto file on any
# HTTP error and failed deep inside protoc with a confusing, disconnected
# error. Fail loudly here instead, in case a project predates this fix or the
# files were hand-removed.
RUN test -f third_party/google/api/annotations.proto && test -f third_party/google/api/http.proto || \
    (echo "third_party/google/api/*.proto missing -- re-run go-duck create/import-gdl" && exit 1)

# Generate gRPC and HTTP client/server code
RUN find api -name "*.proto" -exec protoc --proto_path=. \
        --proto_path=./api \
        --proto_path=./third_party \
        --proto_path=/usr/include \
        --go_out=paths=source_relative:. \
        --go-grpc_out=paths=source_relative:. \
        --go-http_out=paths=source_relative:. \
        {} +

# The go.mod written at generation time is a best-effort snapshot -- it can't
# know which feature flags a downstream generator run will enable, and the
# freshly-generated .proto-derived Go code above isn't visible to it either.
# go build refuses to reconcile that gap itself (Go >=1.16 default), so
# without this the image fails at the last possible step with "go: updates
# to go.mod needed" instead of self-healing. Network-independent: go.sum
# already pins every version, so this only adds/removes require lines to
# match actual imports, it doesn't re-resolve anything.
RUN go mod tidy
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/server .

# ---- Final Stage ----
FROM gcr.io/distroless/static-debian12
WORKDIR /app

COPY --from=builder /app/server .

COPY --from=builder /app/application.yml .
COPY --from=builder /app/application-dev.yml .
COPY --from=builder /app/application-prod.yml .
COPY --from=builder /app/docs/ /app/docs/

# config/ always exists (config.go is generated there for every app), and for
# apps using local credential files -- an SFTP key-file, a GCS service
# account JSON -- this is the only thing that gets that file into the
# running container at all. Without it, storage.sftp.key-file (or any other
# config/-relative path) silently 404s inside the container even though the
# file is committed to the repo and present in the build context: the
# builder stage's COPY . . sees it, but the final distroless stage was never
# told to carry it over, so every storage.InitStorage() call that reads it
# fails as if the file never existed.
COPY --from=builder /app/config/ /app/config/

EXPOSE 8082
ENV GO_PROFILE=prod
ENTRYPOINT ["/app/server"]
