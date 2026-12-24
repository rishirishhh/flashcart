.PHONY: up down test sqlc
up:
	docker compose up --build -d

down:
	docker compose down

test:
	go test ./...

sqlc:
	sqlc generate
	sqlc vet
