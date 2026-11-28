package mesh

import "distributed_world_engine/engine/entity"

const (
	ConditionedSourcePath      = "/internal/v3/profile/conditioned/source"
	ConditionedApplyPath       = "/internal/v3/profile/conditioned/apply"
	RoutedConditionedApplyPath = "/internal/v3/profile/conditioned/routed"
	ConditionedUnsupportedCode = "conditioned_settlement_unsupported"
)

type ConditionedSource struct {
	View   entity.View       `json:"view"`
	Anchor entity.ReadAnchor `json:"anchor"`
}

type ConditionedRequest struct {
	ID        string                    `json:"id"`
	Condition entity.ConditionedCommand `json:"condition"`
}

type RoutedConditionedRequest struct {
	Authority Authority          `json:"authority"`
	Fencing   string             `json:"fencing"`
	Request   ConditionedRequest `json:"request"`
}

type ConditionedSettlement struct {
	Settled bool `json:"settled"`
}
