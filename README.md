# windowtail

按 key 保存最近一段时间、最多 N 条事件，写入与查询时裁剪过期项。默认时钟为北京时间。

```go
s, _ := windowtail.New(2*time.Second, 3)
_ = s.Append(ctx, "dev", windowtail.Event{TS: time.Now(), Payload: "ok"})
evs, err := s.Tail(ctx, "dev")
```

演示：`go run ./cmd/windowtail`，从 stdin 读 `key RFC3339 payload`。
