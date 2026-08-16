package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Bz-Lxt/windowtail"
)

func main() {
	store, err := windowtail.New(time.Minute, 32)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx := context.Background()
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		key, rest, ok := strings.Cut(line, " ")
		if !ok {
			fmt.Fprintln(os.Stderr, "usage: key ts payload")
			os.Exit(1)
		}
		tsRaw, payload, ok := strings.Cut(rest, " ")
		if !ok {
			fmt.Fprintln(os.Stderr, "usage: key ts payload")
			os.Exit(1)
		}
		ts, err := time.Parse(time.RFC3339, tsRaw)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := store.Append(ctx, key, windowtail.Event{TS: ts, Payload: payload}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	if err := sc.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for _, key := range store.Keys() {
		evs, err := store.Tail(ctx, key)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		for _, ev := range evs {
			fmt.Printf("%s %s %s\n", key, ev.TS.Format(time.RFC3339), ev.Payload)
		}
	}
}
