.PHONY: build test lint run deploy

build:
	CGO_ENABLED=0 go build -o bin/alert-engine .

test:
	go test -race ./...

lint:
	test -z "$$(gofmt -l .)"
	golangci-lint run

# Loads .env (gitignored) and runs locally with the DB in ./data.
run:
	set -a; . ./.env; set +a; go run . serve

deploy:
	fly deploy
