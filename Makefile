APP ?= gateway-service
GOCACHE ?= $(CURDIR)/.gocache
PROTO_INC ?= $(shell go env GOPATH)/pkg/mod/github.com/go-kratos/kratos/v2@v2.9.2/third_party

.PHONY: proto test run tidy

proto:
	protoc --proto_path=. --proto_path=$(PROTO_INC) --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. --go-http_out=paths=source_relative:. api/account/v1/account.proto api/market/v1/market.proto api/feed/v1/feed.proto api/trade/v1/trade.proto api/common/v1/errors.proto

test:
	GOCACHE=$(GOCACHE) go test ./...

run:
	GOCACHE=$(GOCACHE) go run ./cmd/$(APP)

tidy:
	GOCACHE=$(GOCACHE) go mod tidy
