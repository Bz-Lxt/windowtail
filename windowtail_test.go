package windowtail

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLimitKeepsLatest(t *testing.T) {
	s, err := New(2*time.Second, 3)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	base := time.Now().In(cst)
	for i := 0; i < 4; i++ {
		ev := Event{TS: base.Add(time.Duration(i) * 100 * time.Millisecond), Payload: string(rune('a' + i))}
		if err := s.Append(ctx, "dev", ev); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Tail(ctx, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("len=%d want 3", len(got))
	}
	if got[0].Payload != "b" || got[1].Payload != "c" || got[2].Payload != "d" {
		t.Fatalf("got payloads %q %q %q want b c d", got[0].Payload, got[1].Payload, got[2].Payload)
	}
}

func TestExpiredEventDropped(t *testing.T) {
	s, err := New(2*time.Second, 3)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Now().In(cst)
	if err := s.Append(ctx, "dev", Event{TS: now.Add(-3 * time.Second), Payload: "old"}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Tail(ctx, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("want empty tail, got %v", got)
	}
}

func TestTailCopyIsolated(t *testing.T) {
	s, err := New(time.Minute, 8)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.Append(ctx, "k", Event{TS: time.Now().In(cst), Payload: "a"}); err != nil {
		t.Fatal(err)
	}
	first, err := s.Tail(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	_ = append(first, Event{Payload: "extra"})
	if len(first) > 0 {
		first[0].Payload = "changed"
	}
	second, err := s.Tail(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 || second[0].Payload != "a" {
		t.Fatalf("internal store changed, got %v", second)
	}
}

func TestAppendCanceled(t *testing.T) {
	s, err := New(time.Minute, 8)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = s.Append(ctx, "k", Event{TS: time.Now().In(cst), Payload: "x"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	got, tailErr := s.Tail(context.Background(), "k")
	if tailErr != nil {
		t.Fatal(tailErr)
	}
	if len(got) != 0 {
		t.Fatalf("store should stay empty, got %v", got)
	}
}

func TestNewInvalidConfig(t *testing.T) {
	_, err := New(0, 1)
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("New(0,1) want ErrInvalidConfig, got %v", err)
	}
	_, err = New(time.Second, 0)
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("New(1s,0) want ErrInvalidConfig, got %v", err)
	}
}

func TestKeysSortedCopy(t *testing.T) {
	s, err := New(time.Minute, 4)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Now().In(cst)
	if err := s.Append(ctx, "b", Event{TS: now, Payload: "1"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, "a", Event{TS: now, Payload: "2"}); err != nil {
		t.Fatal(err)
	}
	keys := s.Keys()
	if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatalf("want [a b], got %v", keys)
	}
	keys[0] = "z"
	again := s.Keys()
	if again[0] != "a" {
		t.Fatalf("Keys copy leaked, got %v", again)
	}
}

func TestTailCanceled(t *testing.T) {
	s, err := New(time.Minute, 4)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = s.Tail(ctx, "k")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}
