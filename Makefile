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
