package windowtail

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

var cst = time.FixedZone("CST", 8*3600)

// ErrInvalidConfig is returned when window or limit is not positive.
var ErrInvalidConfig = errors.New("windowtail: invalid config")

// Event is a timestamped payload stored under a key.
type Event struct {
	TS      time.Time
	Payload string
}

// Clock supplies the current time for window trimming.
type Clock interface {
	Now() time.Time
}

type beijingClock struct{}

func (beijingClock) Now() time.Time {
	return time.Now().In(cst)
}

// Store keeps a sliding window of events per key.
type Store struct {
	mu     sync.Mutex
	window time.Duration
	limit  int
	clock  Clock
	data   map[string][]Event
}

// New creates a Store with the Beijing-time clock.
func New(window time.Duration, limit int) (*Store, error) {
	return NewWithClock(window, limit, beijingClock{})
}

// NewWithClock creates a Store that reads time from clock.
func NewWithClock(window time.Duration, limit int, clock Clock) (*Store, error) {
	if window <= 0 || limit <= 0 {
		return nil, ErrInvalidConfig
	}
	if clock == nil {
		clock = beijingClock{}
	}
	return &Store{
		window: window,
		limit:  limit,
		clock:  clock,
		data:   make(map[string][]Event),
	}, nil
}

// Append records ev under key, then trims by window and limit.
func (s *Store) Append(ctx context.Context, key string, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = append(s.data[key], ev)
	s.trim(key)
	return nil
}

// Tail returns a copy of the current window for key. The returned slice is
// freshly allocated, so mutating it (or holding it across later calls) cannot
// leak back into the store or into slices returned by other Tail calls.
func (s *Store) Tail(ctx context.Context, key string) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trim(key)
	src := s.data[key]
	out := make([]Event, len(src))
	copy(out, src)
	return out, nil
}

// Keys returns a lexicographically sorted copy of keys that still have events.
func (s *Store) Keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key := range s.data {
		s.trim(key)
	}
	out := make([]string, 0, len(s.data))
	for key := range s.data {
		out = append(out, key)
	}
	sort.Strings(out)
	copied := make([]string, len(out))
	copy(copied, out)
	return copied
}

func (s *Store) trim(key string) {
	evs := s.data[key]
	if len(evs) == 0 {
		delete(s.data, key)
		return
	}
	sort.SliceStable(evs, func(i, j int) bool {
		return evs[i].TS.Before(evs[j].TS)
	})
	cutoff := s.clock.Now().Add(-s.window)
	kept := make([]Event, 0, len(evs))
	for _, ev := range evs {
		if !ev.TS.Before(cutoff) {
			kept = append(kept, ev)
		}
	}
	if len(kept) > s.limit {
		kept = kept[len(kept)-s.limit:]
	}
	if len(kept) == 0 {
		delete(s.data, key)
		return
	}
	out := make([]Event, len(kept))
	copy(out, kept)
	s.data[key] = out
}
