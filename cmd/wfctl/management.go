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
	connection                                                             managementhttp.ClientSettings
	timeout                                                                time.Duration
	maxAge                                                                 time.Duration
	world                                                                  string
	space                                                                  string
	entity                                                                 uint64
	chunkGrid                                                              string
	receipt                                                                string
	receiptOperation                                                       string
	trace                                                                  string
	eventType                                                              string
	worker                                                                 string
	cell                                                                   string
	command                                                                string
	migration                                                              string
	correlation                                                            string
	timer                                                                  string
	eventOperation, eventOperationID                                       string
	generation                                                             string
	after                                                                  uint64
	dropped                                                                uint64
	pageSize                                                               int
	pages                                                                  int
	instance                                                               string
	control                                                                v1.ControlRequest
	topologyPlanFile, topologyConfirmFile                                  string
	topologyApply                                                          v1.TopologyApplyRequest
	retarget                                                               topologyRetargetOptions
	offload                                                                offloadOptions
	admission                                                              admissionOptions
	retirementWorker, confirmRetirementWorker, retirementRequestID         string
	drain                                                                  v1.NodeDrainRequest
	drainConfirm                                                           string
	drainSourceWorker, drainSourceCell, drainTargetWorker, drainTargetCell string
	despawn                                                                despawnOptions
	traceCapture                                                           v1.TraceCaptureRequest
	traceCaptureWorker, traceCaptureConfirm                                string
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
	case "worlds", "workers":
		subcommand = "list"
	case "entities", "traces", "chunks":
		subcommand = "inspect"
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
	if flags.NArg() != 0 || options.timeout <= 0 || options.timeout > 2*time.Minute ||
		subcommand == "report" && (options.maxAge < time.Millisecond || options.maxAge > 10*time.Minute) ||
		name == "entities" && (options.entity == 0 || subcommand == "receipt" && (options.receipt == "" || !v1.ReceiptOperation(options.receiptOperation).Valid())) ||
		name == "traces" && subcommand == "inspect" && options.trace == "" ||
		subcommand == "search" && options.generation == "" && (options.after != 0 || options.dropped != 0) ||
		name == "events" && (options.pages < 0 || options.pages > 1000 || options.generation == "" && (options.after != 0 || options.dropped != 0)) {
		fmt.Fprintln(stderr, "invalid management options")
		return 2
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
		return printJSON(stdout, stderr, []v1.Capabilities{caps})
	}
	world, space, err := managementScope(caps, options)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	var result any
	switch name {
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
		if !slices.Contains(caps.Queries, v1.ChunkQuery) {
			return failResult(stderr, v1.ErrUnsupported)
		}
		result, err = client.InspectChunk(request, world, space, grid)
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
	if name != "capabilities" && name != "worlds" {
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
