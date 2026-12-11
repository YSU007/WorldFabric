import { defineConfig } from '@playwright/test'

function localTestPort(setting: string, fallback: number) {
  const port = Number(process.env[setting] ?? fallback)
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Invalid ' + setting + ' port.')
  return port
}

const sandboxPort = localTestPort('WF_STUDIO_SANDBOX_PORT', 8097)
const attachedPort = localTestPort('WF_STUDIO_ATTACHED_PORT', 8098)
const runtimePort = localTestPort('WF_STUDIO_RUNTIME_PORT', 8099)
const sandbox = 'http://127.0.0.1:' + sandboxPort
const attached = 'http://127.0.0.1:' + attachedPort
const runtime = 'http://127.0.0.1:' + runtimePort
const mesh = 'http://127.0.0.1:8100'
const committedTiles = process.env.WF_STUDIO_COMMITTED_TILES_ORIGIN
const ephemeralMesh = process.env.WF_STUDIO_EPHEMERAL_ORIGIN
const worldPopulation = process.env.WF_STUDIO_WORLD_POPULATION_ORIGIN
const meshDebugObservers = process.env.WF_STUDIO_MESH_DEBUG_ORIGIN
const regionalReplica = process.env.WF_STUDIO_REGIONAL_REPLICA_ORIGIN
const workerRecovery = process.env.WF_STUDIO_WORKER_RECOVERY_ORIGIN
const optimizedHandoff = process.env.WF_STUDIO_HANDOFF_ORIGIN
const meshOnly = process.env.WF_STUDIO_MESH_E2E === '1'
const traceRetention = process.env.WF_STUDIO_TRACE_RETENTION_E2E === '1'
const traceClock = process.env.WF_STUDIO_TRACE_CLOCK_ORIGIN
const uxOnly = process.env.WF_STUDIO_UX_E2E === '1'
const liveWorldOnly = uxOnly || process.env.WF_STUDIO_LIVE_WORLD_E2E === '1'
const chaosOnly = liveWorldOnly || process.env.WF_STUDIO_CHAOS_E2E === '1'
const chaosPort = Number(process.env.WF_STUDIO_CHAOS_PORT ?? '8097')
if (chaosOnly && (!Number.isInteger(chaosPort) || chaosPort < 1 || chaosPort > 65535)) {
  throw new Error('Invalid isolated Chaos Lab browser test port.')
}
const chaos = 'http://127.0.0.1:' + chaosPort
const production = process.env.WF_STUDIO_PRODUCTION_ORIGIN
const worldRoster = process.env.WF_STUDIO_WORLD_ROSTER_BROWSER === '1'
const multiCluster = process.env.WF_STUDIO_MULTI_CLUSTER_BROWSER === '1'
const productionControl = process.env.WF_STUDIO_PRODUCTION_CONTROL === '1'
const browserBenchmark = process.env.WF_STUDIO_BROWSER_BENCHMARK === '1'
const globalTilesBenchmark = browserBenchmark && process.env.WF_STUDIO_BENCH_GLOBAL_TILES === '1'
const benchmarkEntities = process.env.WF_STUDIO_BENCH_ENTITIES ?? '1000'
const tenMillionBenchmark = globalTilesBenchmark && benchmarkEntities === '10000000' && process.env.WF_STUDIO_BENCH_TEN_MILLION === '1'
const benchmarkOptions = globalTilesBenchmark ? ' -spatial-tiles' +
  (benchmarkEntities === '1000000' ? ' -allow-million-entities' : tenMillionBenchmark ? ' -allow-ten-million-entities' : '') : ''
const benchmarkStartupMs = tenMillionBenchmark ? 300_000 : 60_000
const browserStability = process.env.WF_STUDIO_BROWSER_STABILITY === '1'
const metalRenderer = (browserBenchmark && process.env.WF_STUDIO_BENCH_GPU === 'metal') ||
  (browserStability && process.env.WF_STUDIO_STABILITY_GPU === 'metal') || process.env.WF_STUDIO_GPU_TIMING_E2E === '1'
if (metalRenderer && process.platform !== 'darwin') throw new Error('The Metal rendering test requires macOS.')
const customProfile = process.env.WF_STUDIO_CUSTOM_PROFILE_E2E === '1'
const largeMesh = process.env.WF_STUDIO_LARGE_MESH_ORIGIN
const largeCoordinates = process.env.WF_STUDIO_LARGE_COORDINATE_E2E === '1'
const exampleMapSize = Number(process.env.WF_STUDIO_EXAMPLE_MAP_SIZE ?? 0)
if (!Number.isInteger(exampleMapSize) || exampleMapSize < 0 || (exampleMapSize && (!largeCoordinates || exampleMapSize < 64 || exampleMapSize > 1_000_000))) {
  throw new Error('WF_STUDIO_EXAMPLE_MAP_SIZE requires the large-coordinate suite and a side from 64 to 1000000.')
}
const beaconStudio = 'http://127.0.0.1:8124'
const beaconRuntime = 'http://127.0.0.1:8123'
const benchmarkStudio = 'http://127.0.0.1:8103'
const benchmarkRuntime = 'http://127.0.0.1:8110'

export default defineConfig({
  testDir: './tests',
  ...(traceClock ? { testMatch: 'trace-clock.spec.ts' } : browserBenchmark ? { testMatch: globalTilesBenchmark ? 'spatial-benchmark.spec.ts' : 'render-benchmark.spec.ts' } : browserStability ? { testMatch: 'stability.spec.ts' } : optimizedHandoff ? { testMatch: 'optimized-handoff.spec.ts' } : committedTiles ? { testMatch: 'committed-spatial-tiles.spec.ts' } : ephemeralMesh ? { testMatch: 'ephemeral-mesh.spec.ts' } : worldPopulation ? { testMatch: 'world-population.spec.ts' } : meshDebugObservers ? { testMatch: 'mesh-debug-observers.spec.ts' } : regionalReplica ? { testMatch: 'regional-replica.spec.ts' } : workerRecovery ? { testMatch: 'worker-recovery.spec.ts' } : meshOnly ? { testMatch: traceRetention ? 'trace-retention.spec.ts' : 'mesh.spec.ts' } : chaosOnly ? { testMatch: uxOnly ? 'ux-workspace.spec.ts' : liveWorldOnly ? 'live-world.spec.ts' : 'chaos.spec.ts' } : production ? { testMatch: productionControl ? 'administration.spec.ts' : worldRoster ? 'production-world-roster.spec.ts' : multiCluster ? 'production-clusters.spec.ts' : 'production.spec.ts' } : customProfile ? { testMatch: 'custom-profile.spec.ts' } : largeMesh ? { testMatch: 'large-coordinate-mesh.spec.ts' } : largeCoordinates ? { testMatch: 'large-coordinate.spec.ts' } : { testIgnore: ['**/large-coordinate-mesh.spec.ts', '**/large-coordinate.spec.ts', '**/custom-profile.spec.ts', '**/mesh.spec.ts', '**/trace-retention.spec.ts', '**/trace-clock.spec.ts', '**/worker-recovery.spec.ts', '**/regional-replica.spec.ts', '**/mesh-debug-observers.spec.ts', '**/world-population.spec.ts', '**/ephemeral-mesh.spec.ts', '**/committed-spatial-tiles.spec.ts', '**/optimized-handoff.spec.ts', '**/chaos.spec.ts', '**/live-world.spec.ts', '**/ux-workspace.spec.ts', '**/production.spec.ts', '**/production-clusters.spec.ts', '**/production-world-roster.spec.ts', '**/administration.spec.ts', '**/render-benchmark.spec.ts', '**/spatial-benchmark.spec.ts', '**/stability.spec.ts'] }),
  fullyParallel: false,
  use: {
    baseURL: browserBenchmark ? benchmarkStudio : traceClock ?? optimizedHandoff ?? committedTiles ?? ephemeralMesh ?? worldPopulation ?? meshDebugObservers ?? regionalReplica ?? workerRecovery ?? production ?? largeMesh ?? (meshOnly ? mesh : chaosOnly ? chaos : customProfile ? beaconStudio : largeCoordinates ? attached : sandbox),
    viewport: { width: 1440, height: 920 },
    launchOptions: { args: metalRenderer ? ['--enable-gpu', '--use-angle=metal'] :
      ['--use-gl=angle', '--use-angle=swiftshader', '--enable-unsafe-swiftshader'] },
    trace: browserBenchmark || browserStability ? 'off' : 'retain-on-failure',
  },
  webServer: browserBenchmark ? [
    {
      command: 'web/studio/.build/wfctl benchmark serve -entities "$WF_STUDIO_BENCH_ENTITIES" -movers "$WF_STUDIO_BENCH_MOVERS" -layout "$WF_STUDIO_BENCH_LAYOUT" -seed 1' + benchmarkOptions,
      cwd: '../..', url: benchmarkRuntime + '/management/v1/capabilities', timeout: benchmarkStartupMs,
      env: { WF_STUDIO_BENCH_ENTITIES: benchmarkEntities,
        WF_STUDIO_BENCH_MOVERS: process.env.WF_STUDIO_BENCH_MOVERS ?? '100',
        WF_STUDIO_BENCH_LAYOUT: process.env.WF_STUDIO_BENCH_LAYOUT ?? '' },
      gracefulShutdown: { signal: 'SIGTERM', timeout: 5000 },
    },
    {
      command: 'web/studio/.build/studiod -listen 127.0.0.1:8103 -runtime ' + benchmarkRuntime,
      cwd: '../..', url: benchmarkStudio + '/studio/v1/capabilities', timeout: benchmarkStartupMs,
      gracefulShutdown: { signal: 'SIGTERM', timeout: 5000 },
    },
  ] : browserStability ? {
    command: 'web/studio/.build/studiod -listen 127.0.0.1:' + sandboxPort + ' -sandbox',
    cwd: '../..', url: sandbox + '/studio/v1/capabilities',
    gracefulShutdown: { signal: 'SIGTERM', timeout: 5000 },
  } : traceClock || optimizedHandoff || committedTiles || ephemeralMesh || worldPopulation || meshDebugObservers || regionalReplica || workerRecovery || production || largeMesh ? undefined : meshOnly ? {
    command: 'sh deployments/studio/local-mesh.sh',
    cwd: '../..', url: mesh + '/studio/v1/capabilities',
    env: { STUDIO_MESH_PORT: '8100', WF_STUDIO_MANAGEMENT_TRACES: '1', WF_STUDIO_MANAGEMENT_MOTION: '1', WF_STUDIO_MESH_NPC: 'false' },
    gracefulShutdown: { signal: 'SIGTERM', timeout: 5000 },
  } : chaosOnly ? {
    command: 'go run ./cmd/studiod -listen 127.0.0.1:' + chaosPort + ' -sandbox' + (liveWorldOnly ? '' : ' -scenario mmo-seamless') + ' -chaos-binaries "$WF_STUDIO_CHAOS_BINARIES"' + (process.env.WF_STUDIO_CHAOS_AUDIT ? ' -chaos-audit-file "$WF_STUDIO_CHAOS_AUDIT"' : ''),
    cwd: '../..', url: chaos + '/studio/v1/capabilities',
    gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
  } : customProfile ? [
    {
      command: 'go run ./examples/beacon_profile',
      cwd: '../..', url: beaconRuntime + '/management/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
    },
    {
      command: 'go run ./cmd/studiod -listen 127.0.0.1:8124 -runtime ' + beaconRuntime,
      cwd: '../..', url: beaconStudio + '/studio/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
    },
  ] : [
    ...(!largeCoordinates ? [{
      command: 'go run ./cmd/studiod -listen 127.0.0.1:' + sandboxPort + ' -sandbox -scenario-catalog scenario/standard/testdata/project-catalog.json',
      cwd: '../..', url: sandbox + '/studio/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM' as const, timeout: 3000 },
    }] : []),
    {
      command: 'go run ./cmd/worldd -management-listen 127.0.0.1:' + runtimePort + (exampleMapSize ? ' -example-map-size ' + exampleMapSize : largeCoordinates ? ' -example-large-map' : ''),
      cwd: '../..', url: runtime + '/management/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
    },
    {
      command: 'go run ./cmd/studiod -listen 127.0.0.1:' + attachedPort + ' -runtime ' + runtime,
      cwd: '../..', url: attached + '/studio/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
    },
  ],
})
