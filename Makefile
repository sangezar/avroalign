.DEFAULT_GOAL := help

GO ?= go
BIN_DIR := bin
BINARY := avroalign
CGO_ENABLED ?= 0

.PHONY: help build clean

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "Available targets:\n"} /^[a-zA-Z0-9_.-]+:.*?##/ { printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

build: ## Build linux/amd64 binary into bin/avroalign
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=$(CGO_ENABLED) GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags "-s -w" -o $(BIN_DIR)/$(BINARY) .

clean: ## Remove build artifacts
	@rm -rf $(BIN_DIR)


