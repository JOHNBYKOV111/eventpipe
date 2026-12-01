# syntax=docker/dockerfile:1

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/ingestd ./cmd/ingestd \
 && CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/consumerd ./cmd/consumerd

FROM scratch
COPY --from=build /out/ingestd /ingestd
COPY --from=build /out/consumerd /consumerd
# Чистый scratch не содержит ни CA, ни localtime; не нужно и не ждём.
ENTRYPOINT ["/ingestd"]
