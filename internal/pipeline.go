package internal

import (
	"context"
	"fmt"
	"sync"
	"time"

	logd "github.com/Veerl1br"
	"github.com/google/uuid"
)

func parse(raw logd.RawLog) logd.LogEntry {
	var entry logd.LogEntry
	fields := make(map[string]any)
	layout := "Mon, 02 Jan 2006 15:04:05 MST"
	date := raw.Data["Date"][0]

	t, err := time.Parse(layout, date)
	if err != nil {
		fmt.Println("Ошибка парсинга:", err)
		return entry
	}

	entry.ID = uuid.New()
	entry.ReceivedAt = raw.ReceivedAt
	entry.Source = raw.Source
	entry.Level = logd.LevelInfo
	entry.Timestamp = t
	entry.Server = raw.Data["Server"][0]
	entry.Data = raw.Data
	entry.Fields = fields
	return entry
}

func ParseStage(ctx context.Context, in <-chan logd.RawLog) <-chan logd.LogEntry {
	out := make(chan logd.LogEntry)
	wg := &sync.WaitGroup{}

	for raw := range in {
		wg.Add(1)
		go func(raw logd.RawLog) {
			defer wg.Done()
			select {
			case out <- parse(raw):
			case <-ctx.Done():
				return
			}
		}(raw)
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}

func EnrichStage(ctx context.Context, in <-chan logd.LogEntry) <-chan logd.LogEntry {
	out := make(chan logd.LogEntry)

	go func() {
		defer close(out)
		for {
			select {
			case v, ok := <-in:
				if !ok {
					return
				}
				v.Fields["TEST"] = "TEST"
				out <- v
			case <-ctx.Done():
				return
			}
		}
	}()

	return out
}

func RouteStage(ctx context.Context, in <-chan logd.LogEntry) (db <-chan logd.LogEntry, alert <-chan logd.LogEntry) {
	chDB := make(chan logd.LogEntry, 256)
	chAlert := make(chan logd.LogEntry, 64)

	go func() {
		defer close(chDB)
		defer close(chAlert)
		for {
			select {
			case v, ok := <-in:
				if !ok {
					return
				}

				chDB <- v

				if v.Level == logd.LevelError || v.Level == logd.LevelFatal {
					chAlert <- v
				}

			case <-ctx.Done():
				return
			}
		}
	}()

	return chDB, chAlert
}
