package entity

import (
	"errors"
	"strconv"
)

var (
	ErrInvalidPublicUint = errors.New("public component is not a decimal uint64")
	ErrZeroPublicUint    = errors.New("public component is zero")
)

// PublicUintCondition restricts an operation to the entity kind and public
// decimal uint64 component expected by the calling profile.
type PublicUintCondition struct {
	Kind    string `json:"kind"`
	Key     string `json:"key"`
	NonZero bool   `json:"non_zero"`
}

func (c PublicUintCondition) Validate() error {
	if c.Kind == "" || len(c.Kind) > 128 || c.Key == "" || len(c.Key) > 128 {
		return ErrInvalid
	}
	return nil
}

func (c PublicUintCondition) Check(snapshot Snapshot) error {
	if snapshot.Kind != c.Kind {
		return ErrNotFound
	}
	component := snapshot.Components[c.Key]
	if !component.Public {
		return ErrInvalidPublicUint
	}
	value, err := strconv.ParseUint(string(component.Data), 10, 64)
	if err != nil {
		return ErrInvalidPublicUint
	}
	if c.NonZero && value == 0 {
		return ErrZeroPublicUint
	}
	return nil
}
