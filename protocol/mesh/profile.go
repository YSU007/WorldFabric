package mesh

import (
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

type Discovery struct {
	Topology Topology `json:"topology"`
	Members  []Member `json:"members"`
}

type EntityRequest struct {
	ID foundation.EntityID `json:"id"`
}

type SystemView struct {
	View    entity.View        `json:"view"`
	Version foundation.Version `json:"version"`
}

type RoutedSystemCommand struct {
	Authority Authority      `json:"authority"`
	Fencing   string         `json:"fencing"`
	Command   entity.Command `json:"command"`
}
