.PHONY: up down token submit list fmt

up:
	docker compose up --build

down:
	docker compose down

token:
	go run ./cmd/token -subject developer

submit:
	go run ./cmd/taskctl submit -payload '{"type":"echo","value":"hello from taskqueue"}'

list:
	go run ./cmd/taskctl list

fmt:
	gofmt -w $$(find cmd internal -name '*.go')
