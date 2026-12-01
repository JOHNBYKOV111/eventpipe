# eventpipe

Ingest-пайплайн: gRPC-инвест → Kafka → консьюмер → Postgres/Redis (v1).

- Дефолты v1: grpc_port 50051, metrics_port 9090, topic events, 6 партиций.
- Стек и схема: docs/eventpipe-architecture.txt
- Правила разработки: AGENTS.md (real-only, TDD, один пункт = один вечер).

    make build   # bin/ingestd + bin/consumerd
    make test    # go test -race ./...
    make lint    # golangci-lint run
    make up      # docker compose --profile chaos up -d
