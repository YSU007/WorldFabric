package load

import (
	"context"
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/world"
)

const MaxObservers = 32

// ObserverWork reports actual cursor frames and validated changes during a
// single phase. Reset frames contribute their initial Enter records.
type ObserverWork struct {
	Observers int `json:"observers"`
	Radius    int `json:"radius"`
	Pulls     int `json:"pulls"`
	Enters    int `json:"enters"`
	Updates   int `json:"updates"`
	Leaves    int `json:"leaves"`
}

type loadObserver struct {
	cursor *world.Observer
	anchor foundation.EntityID
	region interest.Region
	seen   map[foundation.EntityID]foundation.Version
}

func (c Config) observerRadius() int {
	if c.AOIRadius == 0 {
		return 24
	}
	return c.AOIRadius
}

func openObservers(sample sampleWorld, config Config) ([]loadObserver, error) {
	group := make([]loadObserver, 0, config.Observers)
	for index := range config.Observers {
		id := foundation.EntityID(1 + index*(config.Entities-1)/max(1, config.Observers-1))
		position, found := sample.space.Snapshot(id)
		if !found {
			closeObservers(group)
			return nil, errors.New("benchmark cursor has no actual anchor entity")
		}
		region, err := interest.Circle(position.Position, float64(config.observerRadius()))
		if err != nil {
			closeObservers(group)
			return nil, err
		}
		cursor, err := sample.space.NewCellObserver("bench-cell")
		if err != nil {
			closeObservers(group)
			return nil, err
		}
		group = append(group, loadObserver{cursor: cursor, anchor: id, region: region})
	}
	return group, nil
}

func closeObservers(group []loadObserver) {
	for _, observer := range group {
		observer.cursor.Close()
	}
}

func observeRuntime(ctx context.Context, config Config, group []loadObserver) (ObserverWork, error) {
	result := ObserverWork{Observers: len(group), Radius: config.observerRadius()}
	ticker := time.NewTicker(time.Duration(config.IntervalMS) * time.Millisecond)
	defer ticker.Stop()
	visible := func(entity.View) bool { return true }
	for {
		for i := range group {
			if ctx.Err() != nil {
				return result, nil
			}
			observer := &group[i]
			initial := observer.seen == nil
			var frame interest.Frame
			var err error
			if initial {
				frame, err = observer.cursor.Resync(observer.region, visible)
			} else {
				frame, err = observer.cursor.Pull(observer.region, visible)
			}
			if err != nil {
				return result, err
			}
			if err := observer.checkFrame(frame, initial, &result); err != nil {
				return result, err
			}
			result.Pulls++
		}
		select {
		case <-ctx.Done():
			return result, nil
		case <-ticker.C:
		}
	}
}

func (o *loadObserver) checkFrame(frame interest.Frame, initial bool, stats *ObserverWork) error {
	if frame.Reset != initial {
		return errors.New("runtime observer baseline changed during measurement")
	}
	if initial {
		o.seen = make(map[foundation.EntityID]foundation.Version, len(frame.Changes))
	}
	for _, change := range frame.Changes {
		prior, present := o.seen[change.ID]
		switch change.Kind {
		case interest.Enter, interest.Update:
			if change.ID == 0 || change.Version <= prior || change.View == nil ||
				change.View.ID != change.ID || change.View.Version != change.Version ||
				!o.region.Contains(change.View.Position) || (change.Kind == interest.Update) != present {
				return fmt.Errorf("invalid observer upsert for entity %d", change.ID)
			}
			o.seen[change.ID] = change.Version
			if present {
				stats.Updates++
			} else {
				stats.Enters++
			}
		case interest.Leave:
			if !present || change.View != nil || change.Version != prior {
				return fmt.Errorf("invalid observer leave for entity %d", change.ID)
			}
			delete(o.seen, change.ID)
			stats.Leaves++
		default:
			return errors.New("unknown runtime observer change")
		}
	}
	if initial && o.seen[o.anchor] == 0 {
		return errors.New("observer baseline omitted its actual anchor")
	}
	return nil
}
