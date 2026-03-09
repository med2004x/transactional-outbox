build:
	go build -mod=vendor -o dist/transactional-outbox ./src/cmd/api

test:
	go test ./...

run:
	go run ./src/cmd/api

up:
	docker compose up --build

down:
	docker compose down -v
