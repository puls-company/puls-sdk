.PHONY: generate-go vet-go test-go fmt-go check-go check

generate-go:
	protoc \
		-I proto/puls/subject/v1 \
		--go_out=go/proto --go_opt=paths=source_relative \
		--go-grpc_out=go/proto --go-grpc_opt=paths=source_relative \
		proto/puls/subject/v1/subjects.proto

fmt-go:
	@unformatted=$$(cd go && gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted Go files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

vet-go:
	cd go && go vet ./...

test-go:
	cd go && go test -race -count=1 ./...

check-go: fmt-go vet-go test-go
	@if (cd go && go list -deps ./... | grep -q 'puls-computer'); then \
		echo "ERROR: Go SDK must not import private puls-computer packages"; \
		exit 1; \
	fi

check: check-go
