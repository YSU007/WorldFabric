GO ?= go
GO_TEST_TIMEOUT ?= 20m

.PHONY: verify test race vet demo fuzz bench
verify: test race vet

test:
	$(GO) test -timeout=$(GO_TEST_TIMEOUT) ./...

race:
	$(GO) test -timeout=$(GO_TEST_TIMEOUT) -race ./...

vet:
	$(GO) vet ./...

demo:
	$(GO) run ./cmd/worldd
	$(GO) run ./examples/mmo_world
	$(GO) run ./examples/slg_world

fuzz:
	$(GO) test ./engine/movement -run='^$$' -fuzz=FuzzBarriersAgreeWithExactEdges -fuzztime=10s -parallel=2
	$(GO) test ./engine/spatial -run='^$$' -fuzz=FuzzGridQuery -fuzztime=10s -parallel=2
	$(GO) test ./engine/partition -run='^$$' -fuzz=FuzzFixedCoverage -fuzztime=10s -parallel=2
	$(GO) test ./engine/partition -run='^$$' -fuzz=FuzzPartitionSplitMerge -fuzztime=10s -parallel=2
	$(GO) test ./internal/meshreplica -run='^$$' -fuzz=FuzzFeedAndCacheConverge -fuzztime=10s -parallel=2
	$(GO) test ./internal/authority -run='^$$' -fuzz=FuzzHandoffHistory -fuzztime=10s -parallel=2

bench:
	$(GO) test -p=1 ./engine/... ./internal/meshnode ./internal/authority -cpu=1 -run='^$$' -bench=. -benchmem -benchtime=300ms -count=3

NPM ?= npm
STUDIO_WEB := web/studio
STUDIO_LISTEN ?= 127.0.0.1:8090

.PHONY: studio studio-dev studio-build studio-test studio-e2e
studio: studio-build
	$(STUDIO_WEB)/.build/studiod -listen "$(STUDIO_LISTEN)" -sandbox -scenario mmo-seamless

studio-dev:
	GO="$(GO)" NPM="$(NPM)" sh tools/studio-dev.sh

studio-build:
	$(NPM) --prefix $(STUDIO_WEB) ci
	$(NPM) --prefix $(STUDIO_WEB) run build
	mkdir -p $(STUDIO_WEB)/.build
	$(GO) build -o $(STUDIO_WEB)/.build/studiod ./cmd/studiod

studio-test:
	$(GO) test ./engine/spatial ./management/... ./internal/studio/...
	$(NPM) --prefix $(STUDIO_WEB) run test

studio-e2e:
	$(NPM) --prefix $(STUDIO_WEB) run e2e

.PHONY: studio-mesh
studio-mesh: studio-build
	GO="$(GO)" sh deployments/studio/local-mesh.sh
