.PHONY: build run test lint redis-up redis-down dragonfly-up dragonfly-down compare

build:
	GO111MODULE=on go build -o bin/bench ./cmd/bench

run:
	./bin/bench

redis-up:
	docker compose -f docker/redis/docker-compose.yml up -d

redis-down:
	docker compose -f docker/redis/docker-compose.yml down -v

db-up: redis-up dragonfly-up

db-down: redis-down dragonfly-down

dragonfly-up:
	docker compose -f docker/dragonfly/docker-compose.yml up -d

dragonfly-down:
	docker compose -f docker/dragonfly/docker-compose.yml down -v

compare: build
	./bin/bench compare --redis-host 127.0.0.1 --redis-port 6379 --dragonfly-host 127.0.0.1 --dragonfly-port 6380 --requests 200000


