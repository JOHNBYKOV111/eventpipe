.PHONY: build test lint run up down proto tidy

build:
	go build -o bin/ingestd ./cmd/ingestd
	go build -o bin/consumerd ./cmd/consumerd

test:
	go test -race -count=1 ./...

lint:
	golangci-lint run

run: build
	./bin/ingestd -config configs/config.example.yaml

up:
	docker compose -f docker-compose.yml -f deploy/docker/observability.yaml --profile chaos up -d
	docker compose ps

down:
	docker compose -f docker-compose.yml -f deploy/docker/observability.yaml --profile chaos down -v

proto:
	protoc --proto_path=proto --proto_path=/usr/include \
		--go_out=. --go_opt=module=github.com/johnbykov1989/eventpipe \
		--go-grpc_out=. --go-grpc_opt=module=github.com/johnbykov1989/eventpipe \
		proto/eventpipe/v1/eventpipe.proto

tidy:
	go mod tidy
