.PHONY: run build test deps

deps:
	go mod tidy

build:
	go build -o alert-scheduler ./...

run:
	go run ./main.go

test:
	go test -v -race ./...
