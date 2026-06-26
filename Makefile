SERVICES := asset-registry

BIN := bin

.PHONY: build run-% test tidy clean

build:
	@mkdir -p $(BIN)
	@for svc in $(SERVICES); do \
		echo "  build $$svc"; \
		go build -o $(BIN)/$$svc ./cmd/$$svc; \
	done

run-%:
	go run ./cmd/$*

test:
	go test ./...

tidy:
	go mod tidy

clean:
	rm -rf $(BIN)
