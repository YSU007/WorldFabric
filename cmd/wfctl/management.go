package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	v1 "distributed_world_engine/management/v1"
)

type managementOptions struct {
	connection                                                                             managementhttp.ClientSettings
	timeout                                                                                time.Duration
	maxAge                                                                                 time.Duration
	world                                                                                  string
	space                                                                                  string
	entity                                                                                 uint64
	observer                                                                               uint64
	compareObservers                                                                       string
	debugEventObserver, playerEventObserver                                                uint64
	observerRequest                                                                        string
	chunkGrid                                                                              string
	committedTiles, groupTileKinds, groupRegionalAuthority, groupRegionalTimers, allSpaces bool
	tileKind, tileAuthority, tilePopulation                                                string
	tileRegion                                                                             string
	tileZoom                                                                               float64
	tileRegionLimit, tileRegionOffset, tileRegionTopology                                  uint64
	tileLevel, tileX, tileY, tileWidth, tileHeight                                         uint
	receipt                                                                                string
	receiptOperation                                                                       string
	trace                                                                                  string
	eventType                                                                              string
	worker                                                                                 string
	cell                                                                                   string
	command                                                                                string
	migration                                                                              string
	correlation                                                                            string
	timer                                                                                  string
	eventOperation, eventOperationID                                                       string
	generation                                                                             string
	after                                                                                  uint64
	dropped                                                                                uint64
	pageSize                                                                               int
	pages, tileFrames                                                                      int
	instance                                                                               string
	control                                                                                v1.ControlRequest
	topologyPlanFile, topologyConfirmFile                                                  string
	topologyApply                                                                          v1.TopologyApplyRequest
	retarget                                                                               topologyRetargetOptions
	offload                                                                                offloadOptions
	admission                                                                              admissionOptions
	retirementWorker, confirmRetirementWorker, retirementRequestID                         string
	drain                                                                                  v1.NodeDrainRequest
	drainConfirm                                                                           string
	drainSourceWorker, drainSourceCell, drainTargetWorker, drainTargetCell                 string
	despawn                                                                                despawnOptions
	traceCapture                                                                           v1.TraceCaptureRequest
	traceCaptureWorker, traceCaptureConfirm                                                string
}

type topologyRetargetOptions struct {
	changeID, failed, replacement                            string
	confirmedChangeID, confirmedFailed, confirmedReplacement string
}

func (o topologyRetargetOptions) request() v1.TopologyRetargetRequest {
	return v1.TopologyRetargetRequest{
		TopologyRetargetTarget: v1.TopologyRetargetTarget{ChangeID: o.changeID,
			FailedWorker: foundation.NodeID(o.failed), ReplacementWorker: foundation.NodeID(o.replacement)},
		Confirm: v1.TopologyRetargetTarget{ChangeID: o.confirmedChangeID,
			FailedWorker: foundation.NodeID(o.confirmedFailed), ReplacementWorker: foundation.NodeID(o.confirmedReplacement)},
	}
}

type admissionOptions struct {
	requestID, worker, cell, zone           string
	confirmWorker, confirmCell, confirmZone string
}

func (o admissionOptions) request() v1.NodeAdmissionRequest {
	return v1.NodeAdmissionRequest{
		NodeAdmissionTarget: v1.NodeAdmissionTarget{WorkerID: foundation.NodeID(o.worker), CellID: foundation.CellID(o.cell), Zone: o.zone},
		RequestID:           o.requestID,
		Confirm:             v1.NodeAdmissionTarget{WorkerID: foundation.NodeID(o.confirmWorker), CellID: foundation.CellID(o.confirmCell), Zone: o.confirmZone},
	}
}

type despawnOptions struct {
	requestID, worker, cell, confirm string
	epoch, version                   uint64
}

func (o despawnOptions) request(entity uint64) v1.EntityDespawnRequest {
	target := v1.EntityDespawnTarget{
		EntityID: foundation.EntityID(entity), Worker: foundation.NodeID(o.worker), Cell: foundation.CellID(o.cell),
		ExpectedEpoch: foundation.Epoch(o.epoch), ExpectedVersion: foundation.Version(o.version),
	}
	request := v1.EntityDespawnRequest{EntityDespawnTarget: target, RequestID: o.requestID}
	if o.confirm == fmt.Sprintf("%d/%s/%s/%d/%d", entity, o.worker, o.cell, o.epoch, o.version) {
		request.Confirm = target
	}
	return request
}

type offloadOptions struct {
	migration, worker, cell, confirmWorker, confirmCell string
	epoch, confirmEntity, confirmEpoch                  uint64
}

func (o offloadOptions) request(entity uint64) v1.AuthorityOffloadRequest {
	return v1.AuthorityOffloadRequest{
		AuthorityOffloadTarget: v1.AuthorityOffloadTarget{
			EntityID: foundation.EntityID(entity), SourceEpoch: foundation.Epoch(o.epoch),
			TargetWorker: foundation.NodeID(o.worker), TargetCell: foundation.CellID(o.cell),
		},
		MigrationID: o.migration,
		Confirm: v1.AuthorityOffloadTarget{
			EntityID: foundation.EntityID(o.confirmEntity), SourceEpoch: foundation.Epoch(o.confirmEpoch),
			TargetWorker: foundation.NodeID(o.confirmWorker), TargetCell: foundation.CellID(o.confirmCell),
		},
	}
}

func managementRun(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	name, rest := args[0], args[1:]
	var subcommand string
	switch name {
	case "worlds":
		subcommand = "list"
		if len(rest) != 0 && slices.Contains([]string{"overview", "tiles", "observe"}, rest[0]) {
			subcommand = rest[0]
		}
	case "observers":
		subcommand = "list"
		if len(rest) != 0 && (rest[0] == "inspect" || rest[0] == "compare" || rest[0] == "density" || rest[0] == "player-density" || rest[0] == "player" ||
			observerMutation(rest[0]) || playerObserverMutation(rest[0]) != "") {
			subcommand = rest[0]
		}
	case "workers":
		subcommand = "list"
	case "entities", "traces":
		subcommand = "inspect"
	case "chunks":
		subcommand = "inspect"
		if len(rest) != 0 && rest[0] == "population" {
			subcommand = rest[0]
		}
	case "events":
		subcommand = "watch"
	case "admin":
		if len(rest) == 0 || !slices.Contains([]string{v1.CancelTopologyAction, v1.TopologyApplyAction, v1.TopologyRetargetAction, v1.AuthorityOffloadAction, v1.NodeAdmissionAction, v1.NodeRetirementAction, v1.NodeDrainAction, v1.EntityDespawnAction, v1.TraceCaptureAction}, rest[0]) {
			fmt.Fprintln(stderr, "Usage: wfctl admin <cancel-topology|apply-topology|retarget-topology|offload-authority|admit-worker|retire-worker|drain-worker|despawn-entity|start-trace-capture> [options]")
			return 2
		}
		subcommand = rest[0]
	}
	if name == "diagnostics" && len(rest) != 0 && rest[0] == "report" {
		subcommand = "report"
	}
	if name == "traces" && len(rest) != 0 && rest[0] == "search" {
		subcommand = "search"
	}
	if name == "entities" && len(rest) != 0 && rest[0] == "receipt" {
		subcommand = "receipt"
	}
	if subcommand != "" {
		if len(rest) == 0 || rest[0] != subcommand {
			fmt.Fprintf(stderr, "Usage: wfctl %s %s [options]\n", name, subcommand)
			return 2
		}
		rest = rest[1:]
	}
	flags := flag.NewFlagSet(strings.TrimSpace("wfctl "+name+" "+subcommand), flag.ContinueOnError)
	flags.SetOutput(stderr)
	var options managementOptions
	options.bind(flags, name, subcommand)
	if err := flags.Parse(rest); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	var observerCommand v1.DebugObserverCommand
	var playerObserverCommand v1.PlayerObserverCommand
	if action := playerObserverMutation(subcommand); name == "observers" && action != "" {
		if options.instance == "" || options.world == "" || options.space == "" || options.observerRequest == "" {
			fmt.Fprintln(stderr, "Player Observer control requires -instance, -world, -space and -request")
			return 2
		}
		command, err := readPlayerObserverCommand(options.observerRequest, action)
		if err != nil {
			fmt.Fprintln(stderr, "read the Player Observer command:", err)
			return 2
		}
		playerObserverCommand = command
	}
	if name == "observers" && subcommand == "player" && options.entity == 0 {
		fmt.Fprintln(stderr, "Player Observer inspection requires -entity with a nonzero ID")
		return 2
	}
	var comparedObservers []uint64
	if name == "observers" && observerMutation(subcommand) {
		if options.instance == "" || options.world == "" || options.space == "" || options.observerRequest == "" {
			fmt.Fprintln(stderr, "observer control requires -instance, -world, -space and -request")
			return 2
		}
		command, err := readObserverCommand(options.observerRequest, subcommand)
		if err != nil {
			fmt.Fprintln(stderr, "read the Observer command:", err)
			return 2
		}
		observerCommand = command
	}
	if name == "observers" && subcommand == "compare" {
		var err error
		comparedObservers, err = observerComparisonIDs(options.compareObservers)
		if err != nil {
			fmt.Fprintln(stderr, "observer comparison requires -ids with two to four different decimal IDs")
			return 2
		}
	}
	if name == "observers" && subcommand == "inspect" && options.observer == 0 {
		fmt.Fprintln(stderr, "observer inspection requires -observer with a nonzero ID")
		return 2
	}
	if flags.NArg() != 0 || options.timeout <= 0 || options.timeout > 2*time.Minute ||
		subcommand == "report" && (options.maxAge < time.Millisecond || options.maxAge > 10*time.Minute) ||
		name == "entities" && (options.entity == 0 || subcommand == "receipt" && (options.receipt == "" || !v1.ReceiptOperation(options.receiptOperation).Valid())) ||
		name == "traces" && subcommand == "inspect" && options.trace == "" ||
		subcommand == "search" && options.generation == "" && (options.after != 0 || options.dropped != 0) ||
		name == "worlds" && subcommand == "observe" && (options.tileFrames < 1 || options.tileFrames > 1000) ||
		name == "events" && (options.pages < 0 || options.pages > 1000 || options.generation == "" && (options.after != 0 || options.dropped != 0)) {
		fmt.Fprintln(stderr, "invalid management options")
		return 2
	}
	if options.allSpaces && (options.space != "" || options.worker != "" || options.committedTiles ||
		options.tileKind != "" || options.tilePopulation != "" || options.tileAuthority != "" || options.groupTileKinds || options.groupRegionalAuthority || options.groupRegionalTimers) {
		fmt.Fprintln(stderr, "all-space overview requires a World and uses its independent Space count samples")
		return 2
	}
	if name == "worlds" && subcommand == "tiles" {
		if (options.tileRegion == "" && (options.tileRegionLimit != v1.MaxTilePage || options.tileRegionOffset != 0 || options.tileRegionTopology != 0)) ||
			(options.tileRegion != "" && (options.tileX != 0 || options.tileY != 0 || options.tileWidth != 1 || options.tileHeight != 1)) {
			fmt.Fprintln(stderr, "use coordinate page options with -bounds, or select tiles by coordinate and size")
			return 2
		}
	}
	var grid foundation.GridCoord
	if name == "chunks" {
		x, y, found := strings.Cut(options.chunkGrid, ",")
		var xErr, yErr error
		grid.X, xErr = strconv.ParseInt(x, 10, 64)
		grid.Y, yErr = strconv.ParseInt(y, 10, 64)
		if !found || xErr != nil || yErr != nil || !grid.Valid() {
			fmt.Fprintln(stderr, "chunk inspection requires explicit -grid x,y coordinates")
			return 2
		}
	}
	if name == "admin" {
		if options.world == "" || options.space == "" || options.instance == "" {
			fmt.Fprintln(stderr, "control requires an explicit World, Space and instance")
			return 2
		}
		switch subcommand {
		case v1.CancelTopologyAction:
			if options.control.Validate() != nil {
				fmt.Fprintln(stderr, "topology cancel requires a change ID and matching confirmation")
				return 2
			}
		case v1.TopologyApplyAction:
			plan, err := readTopologyApplyFile(options.topologyPlanFile)
			if err != nil {
				fmt.Fprintln(stderr, "read the topology plan:", err)
				return 2
			}
			confirmation, err := readTopologyApplyFile(options.topologyConfirmFile)
			if err != nil {
				fmt.Fprintln(stderr, "read the topology confirmation:", err)
				return 2
			}
			options.topologyApply = v1.TopologyApplyRequest{Plan: plan, Confirm: confirmation}
			if err := options.topologyApply.Validate(); err != nil {
				fmt.Fprintln(stderr, "topology apply requires an exact confirmation of the entire reviewed plan")
				return 2
			}
		case v1.TopologyRetargetAction:
			if options.retarget.request().Validate() != nil {
				fmt.Fprintln(stderr, "retarget requires exact topology change and Worker confirmations")
				return 2
			}
		case v1.AuthorityOffloadAction:
			if options.offload.request(options.entity).Validate() != nil {
				fmt.Fprintln(stderr, "offload requires an explicit migration ID, entity, source Epoch and destination with matching confirmation")
				return 2
			}
		case v1.EntityDespawnAction:
			if options.despawn.request(options.entity).Validate() != nil {
				fmt.Fprintln(stderr, "despawn requires an exact entity/worker/cell/epoch/version confirmation")
				return 2
			}
		case v1.TraceCaptureAction:
			capture := &options.traceCapture
			capture.Worker = foundation.NodeID(options.traceCaptureWorker)
			if options.traceCaptureConfirm == fmt.Sprintf("%s/%d", capture.Worker, capture.DurationSeconds) {
				capture.Confirm = capture.TraceCaptureTarget
			}
			if capture.Validate() != nil {
				fmt.Fprintln(stderr, "trace capture requires an exact worker/duration-seconds confirmation and a request ID")
				return 2
			}
		case v1.NodeAdmissionAction:
			if options.admission.request().Validate() != nil {
				fmt.Fprintln(stderr, "worker admission requires a request ID and exact Worker, Cell and Zone confirmation")
				return 2
			}
		case v1.NodeRetirementAction:
			if options.retirement().Validate() != nil {
				fmt.Fprintln(stderr, "worker retirement requires a request ID and exact Worker confirmation")
				return 2
			}
		case v1.NodeDrainAction:
			drain := &options.drain
			drain.SourceWorker, drain.SourceCell = foundation.NodeID(options.drainSourceWorker), foundation.CellID(options.drainSourceCell)
			drain.TargetWorker, drain.TargetCell = foundation.NodeID(options.drainTargetWorker), foundation.CellID(options.drainTargetCell)
			exact := fmt.Sprintf("%d/%s/%s/%s/%s", drain.ExpectedVersion, drain.SourceWorker, drain.SourceCell, drain.TargetWorker, drain.TargetCell)
			if options.drainConfirm == exact {
				drain.Confirm = drain.NodeDrainTarget
			}
			if drain.Validate() != nil {
				fmt.Fprintln(stderr, "drain requires an exact version/source-worker/source-cell/target-worker/target-cell confirmation")
				return 2
			}
		}
	}
	client, closeClient, err := options.connection.Connect()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	defer closeClient()
	request, cancel := context.WithTimeout(ctx, options.timeout)
	defer cancel()
	caps, err := client.Capabilities(request)
	if err != nil {
		return failResult(stderr, err)
	}
	if options.instance != "" && options.instance != caps.InstanceID {
		return failResult(stderr, v1.ErrNotFound)
	}
	// A finite query stays on the discovered instance. An unpinned watch
	// follows source generations so it can report Worker restarts.
	if name != "events" || options.instance != "" {
		client = client.WithInstance(caps.InstanceID)
	}
	switch name {
	case "capabilities":
		return printJSON(stdout, stderr, caps)
	case "worlds":
		if subcommand == "list" {
			return printJSON(stdout, stderr, []v1.Capabilities{caps})
		}
	}
	if options.allSpaces {
		if options.world != "" && foundation.WorldID(options.world) != caps.WorldID {
			return failResult(stderr, v1.ErrNotFound)
		}
		if !slices.Contains(caps.Queries, v1.WorldOverviewQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		result, err := client.WorldOverview(request, caps.WorldID)
		if err != nil {
			return failResult(stderr, err)
		}
		return printJSON(stdout, stderr, result)
	}

	world, space, err := managementScope(caps, options)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	var result any
	switch name {
	case "observers":
		var observerRegion *foundation.Bounds
		if options.tileRegion != "" {
			bounds, boundsErr := v1.ParseTileRegionBounds(options.tileRegion)
			if boundsErr != nil {
				return failResult(stderr, boundsErr)
			}
			if !slices.Contains(caps.Queries, v1.ObserverDensityRegionQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			observerRegion = &bounds
		}
		if subcommand == "player-density" {
			if !slices.Contains(caps.Queries, v1.PlayerObserverDensityQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			if observerRegion == nil {
				result, err = client.PlayerObserverDensity(request, world, space)
			} else {
				result, err = client.PlayerObserverDensityInRegion(request, world, space, *observerRegion)
			}
			break
		}
		if subcommand == "player" {
			if !slices.Contains(caps.Queries, v1.PlayerObserverQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			result, err = client.PlayerObserver(request, world, space, foundation.EntityID(options.entity))
			break
		}
		if playerObserverCommand.Action != "" {
			if !slices.Contains(caps.Control, v1.PlayerObserverControlAction) {
				return failResult(stderr, v1.ErrForbidden)
			}
			if playerObserverCommand.RequestID != "" && !caps.PlayerObserverRequestRetries {
				return failResult(stderr, v1.ErrUnsupported)
			}
			result, err = client.ManagePlayerObserver(request, v1.ControlScope{
				InstanceID: caps.InstanceID, WorldID: world, SpaceID: space,
			}, playerObserverCommand)
			break
		}
		if !slices.Contains(caps.Queries, v1.DebugObserversQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if subcommand == "list" && options.entity != 0 && !slices.Contains(caps.Queries, v1.DebugObserverTargetQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if subcommand == "compare" && !slices.Contains(caps.Queries, v1.DebugObserverComparisonQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if subcommand == "density" && !slices.Contains(caps.Queries, v1.DebugObserverDensityQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if observerCommand.Action != "" {
			if !slices.Contains(caps.Control, v1.DebugObserverControlAction) {
				return failResult(stderr, v1.ErrForbidden)
			}
			result, err = client.ManageDebugObserver(request, v1.ControlScope{
				InstanceID: caps.InstanceID, WorldID: world, SpaceID: space,
			}, observerCommand)
		} else {
			result, err = client.DebugObservers(request, v1.DebugObserverQuery{
				World: world, Space: space, Observer: options.observer, Target: foundation.EntityID(options.entity),
				Compare: comparedObservers, Density: subcommand == "density", Region: observerRegion,
			})
		}
	case "worlds":
		if options.groupRegionalTimers {
			if !slices.Contains(caps.Queries, v1.SpatialRegionTimerCountsQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			options.committedTiles = true
		}
		if options.groupRegionalAuthority {
			if subcommand == "observe" || !slices.Contains(caps.Queries, v1.SpatialRegionAuthorityCountsQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			options.committedTiles = true
		}
		if options.tilePopulation != "" {
			var capability string
			switch options.tilePopulation {
			case v1.TileScheduledMovers:
				capability = v1.SpatialTileMoversQuery
			case v1.TileScheduledPositionMovers:
				capability = v1.SpatialTilePlanMoversQuery
			case v1.TileCommittedPositionMovers:
				capability = v1.CommittedSpatialTilePlanMoversQuery
				options.committedTiles = true
			case v1.TileCommittedMovers:
				capability = v1.CommittedSpatialTileMoversQuery
				options.committedTiles = true
			default:
				return failResult(stderr, v1.ErrBadQuery)
			}
			if !slices.Contains(caps.Queries, capability) {
				return failResult(stderr, v1.ErrUnsupported)
			}
		}
		if options.tileAuthority != "" {
			if options.worker != "" || options.tileKind != "" {
				return failResult(stderr, v1.ErrBadQuery)
			}
			if !slices.Contains(caps.Queries, v1.AuthoritySpatialTilesQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
		}
		if options.committedTiles && !slices.Contains(caps.Queries, v1.CommittedSpatialTilesQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if !options.committedTiles && options.tileAuthority == "" && !slices.Contains(caps.Queries, v1.SpatialTilesQuery) && !slices.Contains(caps.Queries, v1.WorkerSpatialTilesQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if options.tileKind != "" {
			query := v1.SpatialTileKindsQuery
			if options.committedTiles {
				query = v1.CommittedSpatialTileKindsQuery
			}
			if !slices.Contains(caps.Queries, query) {
				return failResult(stderr, v1.ErrUnsupported)
			}
		}
		if options.groupTileKinds {
			query := v1.SpatialTileKindCountsQuery
			if options.committedTiles {
				query = v1.CommittedSpatialTileKindCountsQuery
			}
			if !slices.Contains(caps.Queries, query) {
				return failResult(stderr, v1.ErrUnsupported)
			}
		}
		q := v1.TileQuery{Population: options.tilePopulation, World: world, Space: space, Worker: foundation.NodeID(options.worker), GroupKind: options.groupTileKinds,
			GroupAuthority: options.groupRegionalAuthority, RegionalAuthority: options.groupRegionalAuthority, GroupTimers: options.groupRegionalTimers, Committed: options.committedTiles || options.tileAuthority != "", AuthorityNode: foundation.NodeID(options.tileAuthority), Kind: options.tileKind, Width: 1, Height: 1}
		if subcommand == "tiles" || subcommand == "observe" {
			if options.tileLevel > v1.MaxTileLevel || max(options.tileX, options.tileY, options.tileWidth, options.tileHeight) > 1<<v1.MaxTileLevel {
				return failResult(stderr, v1.ErrBadQuery)
			}
			q.Level, q.X, q.Y = uint8(options.tileLevel), uint16(options.tileX), uint16(options.tileY)
			q.Width, q.Height = uint16(options.tileWidth), uint16(options.tileHeight)
		}
		if subcommand == "observe" {
			if !slices.Contains(caps.Queries, v1.SpatialTileStreamQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			if err := observeTiles(request, client, q, options.tileFrames, stdout); err != nil {
				return failResult(stderr, err)
			}
			return 0
		}
		if options.tileZoom != 0 {
			if options.tileRegion == "" {
				return failResult(stderr, v1.ErrBadQuery)
			}
			if !slices.Contains(caps.Queries, v1.SpatialTileZoomQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
		}
		if options.tileRegion != "" {
			if !slices.Contains(caps.Queries, v1.SpatialTileRegionQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			if options.tileRegionLimit > v1.MaxTilePage || options.tileRegionOffset >= 1<<(2*v1.MaxTileLevel) {
				return failResult(stderr, v1.ErrBudget)
			}
			bounds, boundsErr := v1.ParseTileRegionBounds(options.tileRegion)
			if boundsErr != nil {
				return failResult(stderr, boundsErr)
			}
			result, err = client.SpatialTileRegion(request, v1.TileRegionQuery{World: world, Space: space,
				Worker: q.Worker, AuthorityNode: q.AuthorityNode, Committed: q.Committed, Kind: q.Kind, GroupKind: q.GroupKind, GroupAuthority: q.GroupAuthority, RegionalAuthority: q.RegionalAuthority, GroupTimers: q.GroupTimers, Population: q.Population, Level: q.Level, Zoom: options.tileZoom, Bounds: bounds,
				Limit: uint16(options.tileRegionLimit), Offset: uint32(options.tileRegionOffset), Topology: options.tileRegionTopology})
			break
		}
		result, err = client.SpatialTiles(request, q)
	case "entities":
		id := foundation.EntityID(options.entity)
		if subcommand == "receipt" {
			operation := v1.ReceiptOperation(options.receiptOperation)
			if operation != "" && !slices.Contains(caps.Queries, v1.OperationReceiptQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			result, err = client.OperationReceipt(request, world, space, id, operation, options.receipt)
		} else {
			result, err = client.Entity(request, world, space, id)
		}
	case "chunks":
		if subcommand == "population" {
			if !slices.Contains(caps.Queries, v1.ChunkPopulationQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			result, err = client.ChunkPopulation(request, world, space, grid)
		} else {
			if !slices.Contains(caps.Queries, v1.ChunkQuery) {
				return failResult(stderr, v1.ErrUnsupported)
			}
			result, err = client.InspectChunk(request, world, space, grid)
		}
	case "workers":
		topology, lookupErr := client.Topology(request, world, space)
		if lookupErr == nil && topology.Nodes[0].Role != "worker" && topology.Nodes[0].Role != "standby" {
			lookupErr = v1.ErrUnsupported
		}
		result, err = topology, lookupErr
	case "admin":
		if !slices.Contains(caps.Control, subcommand) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		target := v1.ControlScope{InstanceID: options.instance, WorldID: world, SpaceID: space}
		switch subcommand {
		case v1.AuthorityOffloadAction:
			receipt, controlErr := client.AuthorityOffload(request, target, options.offload.request(options.entity))
			if controlErr == nil && receipt.Outcome == "aborted" {
				_ = printJSON(stdout, stderr, receipt)
				fmt.Fprintln(stderr, "authority offload aborted")
				return 1
			}
			result, err = receipt, controlErr
		case v1.TopologyApplyAction:
			result, err = client.TopologyApply(request, target, options.topologyApply)
		case v1.TopologyRetargetAction:
			result, err = client.TopologyRetarget(request, target, options.retarget.request())
		case v1.NodeAdmissionAction:
			result, err = client.NodeAdmission(request, target, options.admission.request())
		case v1.NodeRetirementAction:
			result, err = client.NodeRetirement(request, target, options.retirement())
		case v1.NodeDrainAction:
			result, err = client.NodeDrain(request, target, options.drain)
		case v1.EntityDespawnAction:
			result, err = client.EntityDespawn(request, target, options.despawn.request(options.entity))
		case v1.TraceCaptureAction:
			result, err = client.TraceCapture(request, target, options.traceCapture)
		default:
			result, err = client.Control(request, target, options.control)
		}
	case "diagnostics":
		if subcommand == "report" {
			result, err = collectDiagnosticReport(request, client, caps, world, space, options.maxAge)
		} else {
			result, err = client.Diagnostics(request, world, space)
		}
	case "traces":
		if subcommand == "inspect" {
			result, err = client.Trace(request, v1.TraceQuery{World: world, Space: space, TraceID: options.trace})
			break
		}
		if !slices.Contains(caps.Queries, v1.TraceAssociationQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		query, err := v1.ParseTraceAssociationQuery(options.eventQueryParams(world, space))
		if err != nil {
			fmt.Fprintln(stderr, "trace search requires one exact command, migration, correlation or entity filter and a valid cursor")
			return 2
		}
		page, err := client.TraceAssociations(request, query)
		if err != nil {
			return failResult(stderr, err)
		}
		return printJSON(stdout, stderr, page)
	case "events":
		if options.debugEventObserver != 0 && !slices.Contains(caps.Queries, v1.DebugObserverEventQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if options.playerEventObserver != 0 && !slices.Contains(caps.Queries, v1.PlayerObserverEventQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if options.timer != "" && !slices.Contains(caps.Queries, v1.TimerEventQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		if options.eventOperationID != "" && !slices.Contains(caps.Queries, v1.OperationEventQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		err = options.watch(request, client, world, space, stdout)
		if err != nil {
			return failResult(stderr, err)
		}
		return 0
	}
	if err != nil {
		return failResult(stderr, err)
	}
	return printJSON(stdout, stderr, result)
}

func (o *managementOptions) retirement() v1.NodeRetirementRequest {
	return v1.NodeRetirementRequest{WorkerID: foundation.NodeID(o.retirementWorker),
		Confirm: foundation.NodeID(o.confirmRetirementWorker), RequestID: o.retirementRequestID}
}

func (o *managementOptions) bind(flags *flag.FlagSet, name, subcommand string) {
	defaultTimeout := 5 * time.Second
	if name == "events" {
		defaultTimeout = 30 * time.Second
	}
	flags.StringVar(&o.connection.Origin, "runtime", "http://127.0.0.1:8099", "Management API origin")
	flags.StringVar(&o.connection.TokenFile, "token-file", "", "file containing the Management bearer credential")
	flags.StringVar(&o.connection.CAFile, "ca-file", "", "PEM Management TLS trust roots")
	flags.StringVar(&o.connection.CertFile, "client-cert-file", "", "PEM Management mTLS client certificate")
	flags.StringVar(&o.connection.KeyFile, "client-key-file", "", "PEM Management mTLS client key")
	flags.DurationVar(&o.timeout, "timeout", defaultTimeout, "overall request timeout")
	if subcommand == "report" {
		flags.DurationVar(&o.maxAge, "max-age", 30*time.Second, "maximum age of a fresh metric sample")
	}
	flags.StringVar(&o.instance, "instance", "", "expected Runtime instance ID")
	if name != "capabilities" && (name != "worlds" || subcommand != "list") {
		flags.StringVar(&o.world, "world", "", "World ID reported by the endpoint")
		flags.StringVar(&o.space, "space", "", "Space ID (required when multiple Spaces are advertised)")
	}
	if subcommand == v1.CancelTopologyAction {
		o.control.Action = subcommand
		flags.StringVar(&o.control.Change, "change-id", "", "existing durable topology change ID")
		flags.StringVar(&o.control.Confirm, "confirm-change-id", "", "repeat the exact topology change ID to confirm cancellation")
	}
	if subcommand == v1.TopologyApplyAction {
		flags.StringVar(&o.topologyPlanFile, "plan", "", "JSON file containing the scoped topology plan")
		flags.StringVar(&o.topologyConfirmFile, "confirm-plan", "", "reviewed JSON plan with the same assignments and topology version")
	}
	if subcommand == v1.TopologyRetargetAction {
		flags.StringVar(&o.retarget.changeID, "change-id", "", "existing durable topology change ID")
		flags.StringVar(&o.retarget.failed, "failed-worker", "", "failed destination Worker")
		flags.StringVar(&o.retarget.replacement, "replacement-worker", "", "live replacement Worker in the same Cell")
		flags.StringVar(&o.retarget.confirmedChangeID, "confirm-change-id", "", "repeat the topology change ID")
		flags.StringVar(&o.retarget.confirmedFailed, "confirm-failed-worker", "", "repeat the failed Worker")
		flags.StringVar(&o.retarget.confirmedReplacement, "confirm-replacement-worker", "", "repeat the replacement Worker")
	}
	if subcommand == v1.NodeAdmissionAction {
		admission := &o.admission
		flags.StringVar(&admission.requestID, "request-id", "", "unique admission audit label")
		flags.StringVar(&admission.worker, "worker", "", "new Worker identity")
		flags.StringVar(&admission.cell, "cell", "", "Cell reserved for the Worker")
		flags.StringVar(&admission.zone, "zone", "", "optional failure domain")
		flags.StringVar(&admission.confirmWorker, "confirm-worker", "", "repeat the Worker identity")
		flags.StringVar(&admission.confirmCell, "confirm-cell", "", "repeat the Cell identity")
		flags.StringVar(&admission.confirmZone, "confirm-zone", "", "repeat the optional failure domain")
	}
	if subcommand == v1.NodeRetirementAction {
		flags.StringVar(&o.retirementRequestID, "request-id", "", "unique retirement audit label")
		flags.StringVar(&o.retirementWorker, "worker", "", "detached and unassigned Worker identity")
		flags.StringVar(&o.confirmRetirementWorker, "confirm-worker", "", "repeat the Worker identity to confirm permanent retirement")
	}
	if subcommand == v1.NodeDrainAction {
		drain := &o.drain
		flags.StringVar(&drain.RequestID, "request-id", "", "unique drain request label")
		flags.Uint64Var(&drain.ExpectedVersion, "expected-version", 0, "current confirmed topology version")
		flags.StringVar(&o.drainSourceWorker, "source-worker", "", "Worker whose Cell will retire")
		flags.StringVar(&o.drainSourceCell, "source-cell", "", "active Cell to retire")
		flags.StringVar(&o.drainTargetWorker, "target-worker", "", "neighbor Worker to retain")
		flags.StringVar(&o.drainTargetCell, "target-cell", "", "neighbor Cell to retain")
		flags.StringVar(&o.drainConfirm, "confirm", "", "repeat version/source-worker/source-cell/target-worker/target-cell")
	}
	if subcommand == v1.TraceCaptureAction {
		flags.StringVar(&o.traceCapture.RequestID, "request-id", "", "unique trace capture request ID")
		flags.StringVar(&o.traceCaptureWorker, "worker", "", "Worker to capture")
		flags.IntVar(&o.traceCapture.DurationSeconds, "duration-seconds", 0, "capture duration (5 to 60 seconds)")
		flags.StringVar(&o.traceCaptureConfirm, "confirm", "", "repeat worker/duration-seconds")
	}
	if subcommand == v1.EntityDespawnAction {
		flags.StringVar(&o.despawn.requestID, "request-id", "", "unique entity removal request ID")
		flags.StringVar(&o.despawn.worker, "worker", "", "current authority Worker")
		flags.StringVar(&o.despawn.cell, "cell", "", "current authority Cell")
		flags.Uint64Var(&o.despawn.epoch, "expected-epoch", 0, "current authority Epoch")
		flags.Uint64Var(&o.despawn.version, "expected-version", 0, "current entity state version")
		flags.StringVar(&o.despawn.confirm, "confirm", "", "repeat entity/worker/cell/epoch/version")
	}
	if subcommand == v1.AuthorityOffloadAction {
		flags.StringVar(&o.offload.migration, "migration-id", "", "unique authority offload request ID")
		flags.Uint64Var(&o.offload.epoch, "source-epoch", 0, "expected current authority epoch")
		flags.StringVar(&o.offload.worker, "target-worker", "", "assigned target Worker")
		flags.StringVar(&o.offload.cell, "target-cell", "", "assigned target Cell")
		flags.Uint64Var(&o.offload.confirmEntity, "confirm-entity", 0, "repeat the entity ID")
		flags.Uint64Var(&o.offload.confirmEpoch, "confirm-source-epoch", 0, "repeat the expected authority epoch")
		flags.StringVar(&o.offload.confirmWorker, "confirm-target-worker", "", "repeat the destination Worker")
		flags.StringVar(&o.offload.confirmCell, "confirm-target-cell", "", "repeat the destination Cell")
	}
	if name == "observers" && subcommand == "player" {
		flags.Uint64Var(&o.entity, "entity", 0, "player entity ID")
	}
	if name == "observers" && (subcommand == "density" || subcommand == "player-density") {
		flags.StringVar(&o.tileRegion, "bounds", "", "filter retained centers to min-x,min-y,max-x,max-y in world units")
	}
	if name == "observers" && subcommand == "list" {
		flags.Uint64Var(&o.entity, "entity", 0, "list debug observers anchored to this entity")
	}
	if name == "observers" && (observerMutation(subcommand) || playerObserverMutation(subcommand) != "") {
		flags.StringVar(&o.observerRequest, "request", "", "JSON Observer management command for the exact selected scope")
	}
	if name == "observers" && subcommand == "inspect" {
		flags.Uint64Var(&o.observer, "observer", 0, "Debug Observer ID")
	}
	if name == "observers" && subcommand == "compare" {
		flags.StringVar(&o.compareObservers, "ids", "", "two to four distinct Debug Observer IDs, separated by commas")
	}
	if name == "worlds" && subcommand != "list" {
		flags.StringVar(&o.worker, "worker", "", "read the named Worker projection")
		flags.StringVar(&o.tileAuthority, "authority", "", "count durable entities with this committed authority node")
		flags.BoolVar(&o.committedTiles, "committed", false, "read the canonical durable storage snapshot")
		flags.StringVar(&o.tileKind, "kind", "", "read exactly one indexed entity kind")
		flags.StringVar(&o.tilePopulation, "population", "", "read scheduled or committed velocity/position mover populations when enabled")
		flags.BoolVar(&o.groupTileKinds, "group-kinds", false, "report the indexed kind distribution for a finite tile query")
		if subcommand != "observe" {
			flags.BoolVar(&o.groupRegionalAuthority, "group-region-authority", false, "report committed authority counts within the returned tile window")
			flags.BoolVar(&o.groupRegionalTimers, "group-region-timers", false, "count pending durable timers within the returned tile window")
		}
	}
	if name == "worlds" && subcommand == "overview" {
		flags.BoolVar(&o.allSpaces, "all-spaces", false, "summarize independent authoritative samples across the selected World")
	}
	if name == "worlds" && subcommand == "observe" {
		flags.IntVar(&o.tileFrames, "frames", 2, "number of tile frames to write (1–1000)")
	}
	if name == "worlds" && (subcommand == "tiles" || subcommand == "observe") {
		flags.UintVar(&o.tileLevel, "level", 0, "tile hierarchy level")
		flags.UintVar(&o.tileX, "tile-x", 0, "first tile X")
		flags.UintVar(&o.tileY, "tile-y", 0, "first tile Y")
		flags.UintVar(&o.tileWidth, "tiles-wide", 1, "number of tile columns")
		flags.UintVar(&o.tileHeight, "tiles-high", 1, "number of tile rows")
	}
	if name == "worlds" && subcommand == "tiles" {
		flags.StringVar(&o.tileRegion, "bounds", "", "world region as min-x,min-y,max-x,max-y")
		flags.Float64Var(&o.tileZoom, "zoom", 0, "choose a region tile level using CSS pixels per world unit instead of -level")
		flags.Uint64Var(&o.tileRegionLimit, "tile-limit", v1.MaxTilePage, "maximum tiles in one coordinate page")
		flags.Uint64Var(&o.tileRegionOffset, "tile-offset", 0, "next tile ordinal returned by the previous coordinate page")
		flags.Uint64Var(&o.tileRegionTopology, "tile-topology", 0, "topology version from the first coordinate page")
	}
	if name == "chunks" {
		flags.StringVar(&o.chunkGrid, "grid", "", "signed Chunk coordinates x,y")
	}
	if name == "entities" || name == "events" || subcommand == "search" || subcommand == v1.AuthorityOffloadAction || subcommand == v1.EntityDespawnAction {
		flags.Uint64Var(&o.entity, "entity", 0, "entity ID")
	}
	if subcommand == "receipt" {
		flags.StringVar(&o.receipt, "command", "", "durable command or operation ID")
		flags.StringVar(&o.receiptOperation, "operation", "", "receipt namespace (schedule or plan, default game command)")
	}
	if name == "events" || name == "traces" && subcommand == "inspect" {
		flags.StringVar(&o.trace, "trace", "", "trace ID")
	}
	if name == "events" {
		flags.StringVar(&o.eventType, "type", "", "native event type")
		flags.StringVar(&o.cell, "cell", "", "exact event Cell (including related Cells)")
		flags.StringVar(&o.timer, "timer", "", "exact native event Timer ID")
		flags.StringVar(&o.eventOperation, "operation", "", "native event operation namespace (schedule or plan)")
		flags.StringVar(&o.eventOperationID, "operation-id", "", "exact native event operation ID")
		flags.IntVar(&o.pages, "pages", 0, "stop after this many pages (zero watches until cancelled or timed out)")
	}
	if name == "events" {
		flags.Uint64Var(&o.debugEventObserver, "debug-observer", 0, "restrict native events to this Debug Observer ID")
		flags.Uint64Var(&o.playerEventObserver, "player-observer", 0, "exact Player Observer entity ID for native history")
	}
	if name == "events" || subcommand == "search" {
		flags.StringVar(&o.worker, "worker", "", "native event source ID")
		flags.StringVar(&o.command, "command", "", "associated command ID")
		flags.StringVar(&o.migration, "migration", "", "associated migration ID")
		flags.StringVar(&o.correlation, "correlation", "", "exact native event correlation ID")
		flags.StringVar(&o.generation, "generation", "", "event cursor generation")
		flags.Uint64Var(&o.after, "after", 0, "last consumed source sequence")
		flags.Uint64Var(&o.dropped, "dropped", 0, "last consumed source loss count")
		flags.IntVar(&o.pageSize, "page-size", v1.MaxEventPage, "maximum events per page")
	}
}

func managementScope(caps v1.Capabilities, options managementOptions) (foundation.WorldID, foundation.SpaceID, error) {
	if options.world != "" && options.world != string(caps.WorldID) {
		return "", "", errors.New("the requested World is outside the endpoint scope")
	}
	if options.space == "" && len(caps.Spaces) == 1 {
		return caps.WorldID, caps.Spaces[0].ID, nil
	}
	for _, space := range caps.Spaces {
		if options.space == string(space.ID) {
			return caps.WorldID, space.ID, nil
		}
	}
	return "", "", errors.New("select a Space advertised by the management endpoint")
}

func (o managementOptions) eventQueryParams(world foundation.WorldID, space foundation.SpaceID) url.Values {
	values := url.Values{
		"world": {string(world)}, "space": {string(space)}, "type": {o.eventType}, "worker": {o.worker}, "cell": {o.cell},
		"migration": {o.migration}, "correlation": {o.correlation}, "command": {o.command}, "trace": {o.trace},
		"timer": {o.timer}, "operation": {o.eventOperation}, "operationId": {o.eventOperationID}, "limit": {strconv.Itoa(o.pageSize)},
	}
	if o.entity != 0 {
		values.Set("entity", strconv.FormatUint(o.entity, 10))
	}
	if o.debugEventObserver != 0 {
		values.Set("debugObserver", strconv.FormatUint(o.debugEventObserver, 10))
	}
	if o.playerEventObserver != 0 {
		values.Set("playerObserver", strconv.FormatUint(o.playerEventObserver, 10))
	}
	if o.generation != "" {
		values.Set("generation", o.generation)
		values.Set("after", strconv.FormatUint(o.after, 10))
		values.Set("dropped", strconv.FormatUint(o.dropped, 10))
	}
	return values
}

func (o managementOptions) watch(ctx context.Context, client *v1.Client, world foundation.WorldID, space foundation.SpaceID, stdout io.Writer) error {
	query, err := v1.ParseEventQuery(o.eventQueryParams(world, space))
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(stdout)
	reached := errors.New("requested event page count reached")
	pages := 0
	backoff := 100 * time.Millisecond
	for {
		err := client.WatchEvents(ctx, query, func(page v1.EventPage) error {
			if err := encoder.Encode(page); err != nil {
				return err
			}
			query.After = page.Next
			pages++
			backoff = 100 * time.Millisecond
			if o.pages != 0 && pages >= o.pages {
				return reached
			}
			return nil
		})
		if errors.Is(err, reached) {
			return nil
		}
		if !errors.Is(err, io.EOF) && !errors.Is(err, v1.ErrUnavailable) && !errors.Is(err, v1.ErrRateLimited) {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			backoff = min(2*backoff, time.Second)
		}
	}
}

func observeTiles(ctx context.Context, client *v1.Client, query v1.TileQuery, count int, stdout io.Writer) error {
	encoder := json.NewEncoder(stdout)
	finished := errors.New("requested tile frame count reached")
	err := client.WatchSpatialTiles(ctx, query, func(frame v1.SpatialTileFrame, _ v1.SpatialTilePage) error {
		if err := encoder.Encode(frame); err != nil {
			return err
		}
		count--
		if count == 0 {
			return finished
		}
		return nil
	})
	if errors.Is(err, finished) {
		return nil
	}
	return err
}
