package windowtail_test

import (
	"context"
	"testing"
	"time"

	"github.com/Bz-Lxt/windowtail"
)

func TestListedItemsDoNotAliasAcrossCalls(t *testing.T) {
	s, err := windowtail.New(time.Minute, 8)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Now().In(time.FixedZone("CST", 8*3600))
	if err := s.Append(ctx, "k", windowtail.Event{TS: now, Payload: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, "k", windowtail.Event{TS: now.Add(time.Second), Payload: "b"}); err != nil {
		t.Fatal(err)
	}
	first, err := s.Tail(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Tail(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) < 2 {
		t.Fatalf("got %v", first)
	}
	first[0].Payload = "mutated"
	if second[0].Payload == "mutated" {
		t.Fatalf("caller edit leaked into the other listing: %v", second)
	}
}
