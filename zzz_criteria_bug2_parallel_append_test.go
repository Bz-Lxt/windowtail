package windowtail_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Bz-Lxt/windowtail"
)

func TestParallelAppendKeepsEvents(t *testing.T) {
	s, err := windowtail.New(time.Hour, 256)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Now().In(time.FixedZone("CST", 8*3600))
	const n = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			if err := s.Append(ctx, "k", windowtail.Event{
				TS:      now,
				Payload: fmt.Sprintf("p%d", i),
			}); err != nil {
				t.Errorf("append: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	got, err := s.Tail(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != n {
		t.Fatalf("len=%d want %d", len(got), n)
	}
}
