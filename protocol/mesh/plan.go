package mesh

import "distributed_world_engine/engine/simulation"

type RoutedPlan struct {
	Authority Authority       `json:"authority"`
	Fencing   string          `json:"fencing"`
	Plan      simulation.Plan `json:"plan"`
}
