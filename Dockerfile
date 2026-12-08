FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go mod download \
 && CGO_ENABLED=0 go build -p=4 -ldflags="-s -w" -o /out/ingestd ./cmd/ingestd \
 && CGO_ENABLED=0 go build -p=4 -ldflags="-s -w" -o /out/consumerd ./cmd/consumerd

FROM scratch
COPY --from=build /out/ingestd /ingestd
COPY --from=build /out/consumerd /consumerd
# Чистый scratch не содержит ни CA, ни localtime; не нужно и не ждём.
ENTRYPOINT ["/ingestd"]
