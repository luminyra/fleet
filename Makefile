# Build each module against its pinned dependencies.
export GOWORK := off

.PHONY: build binaries fmt-check tidy fix test sdk-check integration check postgres

build: binaries

binaries:
	mkdir -p "bin"
	go build -o "bin/fleet" ./cmd/fleet
	go build -o "bin/keel" github.com/luminyra/keel/cmd/keel

fmt-check:
	@files=$$(gofmt -l cmd internal) || exit 1; if [ -n "$$files" ]; then printf '%s\n' "$$files"; exit 1; fi

tidy:
	go mod tidy -diff

fix:
	@out=$$(go fix -diff ./...) || exit 1; if [ -n "$$out" ]; then printf '%s\n' "$$out"; exit 1; fi

test:
	go vet ./...
	go test -race -shuffle=on -count=1 ./...

sdk-check:
	@files=$$(gofmt -l sdk/go) || exit 1; if [ -n "$$files" ]; then printf '%s\n' "$$files"; exit 1; fi
	cd sdk/go && go mod tidy -diff && go vet ./...
	@out=$$(cd sdk/go && go fix -diff ./...) || exit 1; if [ -n "$$out" ]; then printf '%s\n' "$$out"; exit 1; fi
	cd sdk/go && go test -race -shuffle=on -count=1 ./...

integration: build
	KEEL_BIN="$(CURDIR)/bin/keel" go test -race -count=1 -tags integration ./internal/api ./internal/cluster
	node "test/system.mjs"
	node "test/cluster.mjs"

check: fmt-check tidy fix test sdk-check integration

postgres: build
	sh "scripts/postgres.sh"
