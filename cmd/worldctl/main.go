// Command worldctl provides durable world recovery and journal commands.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/transporttls"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, output, diagnostics io.Writer) error {
	const usage = "usage: worldctl (journal | reserve-entity-ids | inspect-migration | inspect-operations | inspect-placement | inspect-receipts) -world WORLD -space SPACE -store URL[,URL]"
	if len(args) == 0 {
		return errors.New(usage)
	}
	subcommand := args[0]
	flags := flag.NewFlagSet("worldctl "+subcommand, flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	world := flags.String("world", "", "durable world ID")
	space := flags.String("space", "", "durable space ID")
	endpoints := flags.String("store", "", "comma-separated authority endpoints")
	timeout := flags.Duration("timeout", 30*time.Second, "operation deadline")
	var storeTLS transporttls.Client
	storeTLS.BindStore(flags)
	var after authority.JournalCursor
	var cursorMode bool
	var afterEntity, floor, id uint64
	var migrationID string
	var compact bool
	var operationIDs []string
	var receiptSelections []authority.ReceiptSelection
	switch subcommand {
	case "inspect-operations", "inspect-placement", "inspect-migration", "reserve-entity-ids":
		flags.BoolVar(&compact, "sticky-motion-pages", false, "use an existing compact motion page namespace")
	}
	switch subcommand {
	case "journal":
		flags.Int64Var(&after.Revision, "after", 0, "last successfully consumed KV revision")
		flags.BoolVar(&cursorMode, "cursor-mode", false, "enable receipt cursors within a KV revision")
		flags.Uint64Var(&afterEntity, "after-entity", 0, "entity ID of the last consumed receipt")
		flags.StringVar(&after.ID, "after-id", "", "command ID of the last consumed receipt")
	case "reserve-entity-ids":
		flags.Uint64Var(&floor, "floor", 0, "greatest ID issued before disaster recovery")
	case "inspect-migration":
		flags.Uint64Var(&id, "entity", 0, "entity ID in decimal")
		flags.StringVar(&migrationID, "migration", "", "exact migration ID")
	case "inspect-placement":
		flags.Uint64Var(&id, "entity", 0, "entity ID in decimal")
	case "inspect-operations":
		flags.Uint64Var(&id, "entity", 0, "entity ID in decimal")
		flags.Func("operation", "exact command ID (repeatable)", func(value string) error {
			if len(operationIDs) == authority.MaxInspectedOperations {
				return fmt.Errorf("operation inspection supports up to %d command IDs", authority.MaxInspectedOperations)
			}
			operationIDs = append(operationIDs, value)
			return nil
		})
	case "inspect-receipts":
		flags.Func("receipt", "exact ENTITY:OPERATION_ID (repeatable)", func(value string) error {
			if len(receiptSelections) == authority.MaxInspectedOperations {
				return fmt.Errorf("receipt inspection supports up to %d selections", authority.MaxInspectedOperations)
			}
			entityID, operationID, separated := strings.Cut(value, ":")
			parsed, err := strconv.ParseUint(entityID, 10, 64)
			if !separated || err != nil || parsed == 0 || operationID == "" {
				return errors.New("receipt selection must be ENTITY:OPERATION_ID")
			}
			receiptSelections = append(receiptSelections, authority.ReceiptSelection{Entity: foundation.EntityID(parsed), ID: operationID})
			return nil
		})
	default:
		return errors.New(usage)
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	var entitySet, commandSet bool
	flags.Visit(func(option *flag.Flag) {
		switch option.Name {
		case "after-entity":
			entitySet = true
		case "after-id":
			commandSet = true
		}
	})
	partialCursor := entitySet || commandSet
	invalidCursor := partialCursor && (!cursorMode || !entitySet || !commandSet || after.Revision == 0 || afterEntity == 0 || after.ID == "")
	after.Entity = foundation.EntityID(afterEntity)
	if flags.NArg() != 0 || *world == "" || *space == "" || after.Revision < 0 || invalidCursor || *timeout <= 0 ||
		(subcommand == "reserve-entity-ids" && floor == 0) ||
		(subcommand == "inspect-migration" && (id == 0 || migrationID == "")) ||
		(subcommand == "inspect-operations" && (id == 0 || len(operationIDs) == 0)) ||
		(subcommand == "inspect-receipts" && len(receiptSelections) == 0) ||
		(subcommand == "inspect-placement" && id == 0) {
		return errors.New("invalid worldctl arguments")
	}
	storeEndpoints := strings.Split(*endpoints, ",")
	storeClient, err := storeTLS.AuthorityHTTP(nil, storeEndpoints)
	if err != nil {
		return err
	}
	if storeClient != nil {
		defer storeClient.CloseIdleConnections()
	}
	kv, err := authoritykv.NewEtcd(storeEndpoints, storeClient)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	namespace := authority.Namespace(foundation.WorldID(*world), foundation.SpaceID(*space))
	var store *authority.Store
	if compact {
		store, err = authority.OpenExistingMotionPageTopology(ctx, kv, namespace)
	} else {
		store, err = authority.New(kv, namespace)
	}
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(output)
	switch subcommand {
	case "inspect-placement":
		record, placement, err := store.GetActivePlacement(ctx, foundation.EntityID(id))
		if err != nil {
			return err
		}
		return encoder.Encode(struct {
			Entity           foundation.EntityID `json:"entity"`
			OwnerNode        foundation.NodeID   `json:"owner_node"`
			OwnerCell        foundation.CellID   `json:"owner_cell"`
			Epoch            foundation.Epoch    `json:"epoch"`
			RecordRevision   int64               `json:"record_revision"`
			Deleted          bool                `json:"deleted"`
			SpatialCell      foundation.CellID   `json:"spatial_cell,omitempty"`
			GeometryVersion  uint64              `json:"geometry_version,omitempty"`
			TopologyRevision int64               `json:"topology_revision,omitempty"`
		}{
			Entity: record.Authority.Entity, OwnerNode: record.Authority.Node, OwnerCell: record.Authority.Cell,
			Epoch: record.Authority.Epoch, RecordRevision: record.Revision, Deleted: record.Deleted,
			SpatialCell: placement.Cell, GeometryVersion: placement.GeometryVersion, TopologyRevision: placement.TopologyRevision,
		})
	case "inspect-operations":
		status, err := store.InspectOperations(ctx, foundation.EntityID(id), operationIDs)
		if err != nil {
			return err
		}
		return encoder.Encode(status)
	case "inspect-receipts":
		status, err := store.InspectReceipts(ctx, receiptSelections)
		if err != nil {
			return err
		}
		return encoder.Encode(struct {
			World string `json:"world"`
			Space string `json:"space"`
			authority.ReceiptInspection
		}{World: *world, Space: *space, ReceiptInspection: status})
	case "inspect-migration":
		status, err := store.InspectMigration(ctx, foundation.EntityID(id), migrationID)
		if err != nil {
			return err
		}
		return encoder.Encode(status)
	case "reserve-entity-ids":
		reserved, err := store.RaiseEntityIDFloor(ctx, foundation.EntityID(floor))
		if err != nil {
			return err
		}
		return encoder.Encode(struct {
			Floor foundation.EntityID `json:"entity_id_floor"`
		}{Floor: reserved})
	}
	visit := func(entry authority.JournalEntry) error { return encoder.Encode(entry) }
	if cursorMode {
		last, err := store.ReplayJournalFrom(ctx, after, visit)
		if err != nil {
			position, _ := json.Marshal(last) // A cursor contains only a revision, entity and command ID.
			return fmt.Errorf("journal stopped after cursor %s: %w", position, err)
		}
		return nil
	}
	last, err := store.ReplayJournal(ctx, after.Revision, visit)
	if err != nil {
		return fmt.Errorf("journal stopped after revision %d: %w", last, err)
	}
	return nil
}
