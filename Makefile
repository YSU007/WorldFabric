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
	@if command -v etcd >/dev/null 2>&1; then \
		$(MAKE) studio-chaos-binaries && exec $(STUDIO_WEB)/.build/studiod -listen "$(STUDIO_LISTEN)" -sandbox -chaos-binaries "$(STUDIO_CHAOS_BINS)"; \
	else \
		echo "Live World Sandbox needs etcd on PATH. Starting the local Playground."; \
		exec $(STUDIO_WEB)/.build/studiod -listen "$(STUDIO_LISTEN)" -sandbox -scenario mmo-seamless; \
	fi

studio-dev:
	GO="$(GO)" NPM="$(NPM)" sh tools/studio-dev.sh

studio-build:
	$(NPM) --prefix $(STUDIO_WEB) ci
	$(NPM) --prefix $(STUDIO_WEB) run build
	mkdir -p $(STUDIO_WEB)/.build
	$(GO) build -trimpath -o $(STUDIO_WEB)/.build/studiod ./cmd/studiod

studio-test:
	python3 tools/studio_architecture.py --go "$(GO)"
	$(GO) test ./engine/spatial ./management/... ./scenario/... ./internal/studio/...
	$(NPM) --prefix $(STUDIO_WEB) run test

studio-e2e: studio-build
	$(NPM) --prefix $(STUDIO_WEB) run e2e

.PHONY: studio-mesh
studio-mesh: studio-build
	GO="$(GO)" sh deployments/studio/local-mesh.sh

.PHONY: studio-mesh-e2e
studio-mesh-e2e: studio-build
	GO="$(GO)" WF_STUDIO_MESH_E2E=1 $(NPM) --prefix $(STUDIO_WEB) run e2e

.PHONY: studio-ephemeral-mesh-e2e
studio-ephemeral-mesh-e2e: studio-build
	WF_STUDIO_EPHEMERAL_MESH=1 $(GO) test -count=1 -timeout=4m ./tests/distributed -run '^TestMeshProcessesRecoverAfterWorkerRestart$$' -v

.PHONY: studio-committed-tiles-e2e
studio-committed-tiles-e2e: studio-build
	WF_STUDIO_COMMITTED_TILES_E2E=1 $(GO) test -count=1 -timeout=4m ./tests/distributed -run '^TestCommittedSpatialTiles' -v

.PHONY: studio-ghost-hotspots-e2e
studio-ghost-hotspots-e2e: studio-build
	@set -eu; \
	config_file=$$(mktemp); \
	trap 'rm -f "$$config_file"' EXIT; \
	python3 -c 'import json, sys; cfg = json.load(sys.stdin); cfg.update(boundary_ghost_margin=22, cache_max_age=800_000_000, scoped_work_index=True, revisioned_work_index=True); json.dump(cfg, sys.stdout)' < deployments/mesh/config.json > "$$config_file"; \
	GO="$(GO)" WF_STUDIO_MESH_E2E=1 WF_STUDIO_MESH_CONFIG="$$config_file" WF_STUDIO_BOUNDARY_GHOST_E2E=1 $(NPM) --prefix $(STUDIO_WEB) run e2e -- --grep 'ranks actual Worker-owned boundary Ghost strips'
	WF_STUDIO_REGIONAL_REPLICA_E2E=1 $(GO) test -count=1 -timeout=4m ./tests/distributed -run '^TestSupplierReplicaLeasesFollowNativeGatewayObservers$$' -v

.PHONY: studio-custom-profile-e2e
studio-custom-profile-e2e: studio-build
	WF_STUDIO_CUSTOM_PROFILE_E2E=1 $(NPM) --prefix $(STUDIO_WEB) run e2e

.PHONY: studio-worker-recovery-e2e
studio-worker-recovery-e2e: studio-build
	WF_STUDIO_WORKER_RECOVERY=1 $(GO) test -count=1 -timeout=4m ./tests/distributed -run '^TestStudioBrowserResumesAfterWorkerRestart$$' -v

.PHONY: studio-optimized-handoff-e2e
studio-optimized-handoff-e2e: studio-build
	WF_STUDIO_HANDOFF_BROWSER=1 $(GO) test -count=1 -timeout=4m ./tests/distributed -run '^(TestStagedGeometrySplitMergeSurvivesLostPublicationACK|TestStudioReportsFailedReadyAndDurableCommandRetry|TestStudioObservesRejectedActivationAndTargetRecovery|TestReadyHandoffFinishesAfterSourceLeaseExpires|TestStudioManagementCapturesBatchedSpatialMovement|TestNativeSLGDeadlinePagedProjectionAndTargetFinalizeWithCatchup|TestNativeStickyMotionPagesMarkerDeltaCrossRecoverAndOffload|TestNativeGuardedStickyMotionPagesCaptureCrossing)$$' -v
	WF_STUDIO_HANDOFF_BROWSER=1 $(GO) test -count=1 -timeout=4m ./tests/distributed -run '^TestBatchMotionHandoffPeerFaults$$/^lost-batch-activation-notice$$' -v

.PHONY: studio-trace-clock-e2e
studio-trace-clock-e2e: studio-build
	GO="$(GO)" NPM="$(NPM)" sh tools/studio-trace-clock-e2e.sh

.PHONY: studio-trace-retention-e2e
studio-trace-retention-e2e: studio-build
	GO="$(GO)" NPM="$(NPM)" sh tools/studio-trace-retention-e2e.sh

STUDIO_CHAOS_BINS := $(STUDIO_WEB)/.build/chaos

.PHONY: studio-chaos-binaries studio-chaos studio-chaos-test
studio-chaos-binaries:
	mkdir -p -m 700 "$(STUDIO_CHAOS_BINS)"
	install -m 700 "$$(command -v etcd)" "$(STUDIO_CHAOS_BINS)/etcd"
	$(GO) build -o "$(STUDIO_CHAOS_BINS)/" ./cmd/worldd ./cmd/coordinatord ./cmd/gatewayd

studio-chaos: studio-build studio-chaos-binaries
	$(STUDIO_WEB)/.build/studiod -listen "$(STUDIO_LISTEN)" -sandbox -scenario mmo-seamless -chaos-binaries "$(STUDIO_CHAOS_BINS)"

studio-chaos-test: studio-chaos-binaries
	WF_STUDIO_CHAOS_BINARIES="$(CURDIR)/$(STUDIO_CHAOS_BINS)" $(GO) test -race -count=1 ./scenario/sandbox ./internal/studio

.PHONY: studio-chaos-e2e
studio-chaos-e2e: studio-build studio-chaos-binaries
	GO="$(GO)" WF_STUDIO_CHAOS_E2E=1 WF_STUDIO_CHAOS_BINARIES="$(CURDIR)/$(STUDIO_CHAOS_BINS)" $(NPM) --prefix $(STUDIO_WEB) run e2e

.PHONY: studio-benchmark
studio-benchmark:
	$(GO) run ./cmd/wfctl benchmark run

.PHONY: studio-production-e2e
studio-production-e2e: studio-build
	GO="$(GO)" NPM="$(NPM)" sh tools/studio-production-e2e.sh

.PHONY: studio-remote-e2e
studio-remote-e2e: studio-build
	GO="$(GO)" sh tools/studio-remote-e2e.sh

.PHONY: studio-production-clusters-e2e
studio-production-clusters-e2e: studio-build
	WF_STUDIO_MULTI_CLUSTER_BROWSER=1 $(GO) test -count=1 -timeout=4m ./tests/distributed -run '^TestProductionStudioSeparatesTwoDurableClusters$$' -v

.PHONY: studio-production-control-e2e
studio-production-control-e2e: studio-build
	WF_STUDIO_ADMISSION_BROWSER=1 WF_STUDIO_RETIREMENT_BROWSER=1 WF_STUDIO_DRAIN_BROWSER=1 WF_STUDIO_OFFLOAD_BROWSER=1 WF_STUDIO_ENTITY_DESPAWN_BROWSER=1 WF_STUDIO_RETARGET_BROWSER=1 WF_STUDIO_TOPOLOGY_APPLY_BROWSER=1 WF_STUDIO_PRODUCTION_CONTROL=1 $(GO) test -count=1 -timeout=5m ./tests/distributed -run '^Test(ProductionManagementCancelsDurableTopologyBeforeAuthorityChanges|ProductionManagementExecutesScopedStickyAuthorityOffload|ProductionManagementDrainsAWorkerThroughDurableStagedMerge|ProductionManagementReservesAnExactWorkerPlacement|ProductionManagementRetiresOnlyDetachedUnassignedWorkers|ProductionManagementDespawnsAnExactDurableEntity|ProductionManagementPublishesAuthorizedDurableTopology|ProductionManagementPublishesStickyGeometryWithoutMovingAuthority|StagedGeometrySplitRetargetsAfterTargetLeaseExpires)$$' -v

WF_STUDIO_BENCH_ENTITIES ?= 1000
WF_STUDIO_BENCH_MOVERS ?= 100
WF_STUDIO_BENCH_EXPANDED ?= 0
WF_STUDIO_STABILITY_SECONDS ?= 600

.PHONY: studio-stability
studio-stability:
	WF_STUDIO_STABILITY_SECONDS="$(WF_STUDIO_STABILITY_SECONDS)" $(GO) test -race -count=1 -timeout=35m ./internal/studio -run '^TestStudioObservationStability$$' -v

WF_STUDIO_BROWSER_STABILITY_SECONDS ?= 600

.PHONY: studio-browser-stability
studio-browser-stability: studio-build
	mkdir -p $(STUDIO_WEB)/.build
	$(GO) build -o $(STUDIO_WEB)/.build/studiod ./cmd/studiod
	WF_STUDIO_BROWSER_STABILITY=1 WF_STUDIO_BROWSER_STABILITY_SECONDS="$(WF_STUDIO_BROWSER_STABILITY_SECONDS)" $(NPM) --prefix $(STUDIO_WEB) run e2e

# Use the same browser, fixture and renderer as the detailed viewport benchmark.
.PHONY: studio-hierarchical-benchmark
studio-hierarchical-benchmark: export WF_STUDIO_BENCH_GLOBAL_TILES = 1
studio-hierarchical-benchmark: studio-browser-benchmark

# Explicit high-resource experiment. Keep the same bounds and 256-tile observation budget.
.PHONY: studio-ten-million-world-benchmark
studio-ten-million-world-benchmark: export WF_STUDIO_BENCH_TEN_MILLION = 1
studio-ten-million-world-benchmark: WF_STUDIO_BENCH_ENTITIES = 10000000
studio-ten-million-world-benchmark: WF_STUDIO_BENCH_MOVERS = 0
studio-ten-million-world-benchmark: studio-hierarchical-benchmark

.PHONY: studio-browser-benchmark
studio-browser-benchmark: studio-build
	$(GO) build -o $(STUDIO_WEB)/.build/wfctl ./cmd/wfctl
	WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_PROFILE_BROWSER=1 WF_STUDIO_BENCH_ENTITIES="$(WF_STUDIO_BENCH_ENTITIES)" WF_STUDIO_BENCH_MOVERS="$(WF_STUDIO_BENCH_MOVERS)" WF_STUDIO_BENCH_EXPANDED="$(WF_STUDIO_BENCH_EXPANDED)" WF_STUDIO_BENCH_WIDE="$(WF_STUDIO_BENCH_WIDE)" WF_STUDIO_BENCH_LAYOUT="$(WF_STUDIO_BENCH_LAYOUT)" $(NPM) --prefix $(STUDIO_WEB) run e2e

.PHONY: studio-live-world-e2e studio-ux-e2e
studio-live-world-e2e: studio-build studio-chaos-binaries
	GO="$(GO)" WF_STUDIO_LIVE_WORLD_E2E=1 WF_STUDIO_CHAOS_BINARIES="$(CURDIR)/$(STUDIO_CHAOS_BINS)" $(NPM) --prefix $(STUDIO_WEB) run e2e

studio-ux-e2e: studio-build studio-chaos-binaries
	GO="$(GO)" WF_STUDIO_UX_E2E=1 WF_STUDIO_CHAOS_BINARIES="$(CURDIR)/$(STUDIO_CHAOS_BINS)" $(NPM) --prefix $(STUDIO_WEB) run e2e

.PHONY: studio-live-world-test studio-live-world-benchmark
studio-live-world-test: studio-chaos-binaries
	WF_STUDIO_CHAOS_BINARIES="$(CURDIR)/$(STUDIO_CHAOS_BINS)" WF_LIVE_WORLD_STORAGE_E2E=1 $(GO) test -race -count=1 -timeout=5m ./scenario/sandbox -run '^Test(Managed)?LiveWorld'
	$(GO) test -race ./internal/studio -run 'Test.*LiveWorld'

WF_LIVE_WORLD_PLAYERS ?= 1000
studio-live-world-benchmark: studio-chaos-binaries
	WF_STUDIO_CHAOS_BINARIES="$(CURDIR)/$(STUDIO_CHAOS_BINS)" WF_LIVE_WORLD_PLAYERS="$(WF_LIVE_WORLD_PLAYERS)" $(GO) test -v -count=1 -timeout=105m ./scenario/sandbox -run '^TestManagedLiveWorldCapacity$$'
