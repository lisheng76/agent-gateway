.PHONY: build test run clean
build:
	go build -o bin/gateway ./cmd/gateway
test:
	go test -race ./...
run: build
	GATEWAY_TOKEN=devtoken ./bin/gateway -config config.example.json
clean:
	rm -rf bin workspaces/_tasks workspaces/sessions
