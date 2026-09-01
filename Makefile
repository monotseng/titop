VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: build release test vet fmt

build:
	go build -buildvcs=false -o bin/titop ./cmd/titop

release:
	mkdir -p release
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -buildvcs=false -trimpath -ldflags='-s -w -X main.version=$(VERSION)' -o release/titop-linux-arm64 ./cmd/titop
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -buildvcs=false -trimpath -ldflags='-s -w -X main.version=$(VERSION)' -o release/titop-linux-amd64 ./cmd/titop
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -buildvcs=false -trimpath -ldflags='-s -w -X main.version=$(VERSION)' -o release/titop-darwin-arm64 ./cmd/titop
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 go build -buildvcs=false -trimpath -ldflags='-s -w -X main.version=$(VERSION)' -o release/titop-darwin-amd64 ./cmd/titop
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -buildvcs=false -trimpath -ldflags='-s -w -X main.version=$(VERSION)' -o release/titop-windows-amd64.exe ./cmd/titop
	cd release && sha256sum titop-* > checksums.txt

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal
