package main

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"log"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type SourceType string

const (
	SourceHTTP SourceType = "http"
	SourceFile SourceType = "file"
	SourceTCP  SourceType = "tcp"
	SourceUDP  SourceType = "udp"
)

type RawLog struct {
	Data       http.Header
	Source     SourceType
	ReceivedAt time.Time
	RemoteAddr string
}

type Level string

const (
	LevelDebug Level = "debug"
	LevelInfo  Level = "info"
	LevelWarn  Level = "warn"
	LevelError Level = "error"
	LevelFatal Level = "fatal"
)

type LogEntry struct {
	ID         uuid.UUID
	Timestamp  time.Time
	Level      Level
	Fields     map[string]any
	Service    string
	Server     string
	Env        string
	ReceivedAt time.Time
	Source     SourceType
	Data       http.Header
}

func parse(raw RawLog) LogEntry {
	var entry LogEntry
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
	entry.Level = LevelInfo
	entry.Timestamp = t
	entry.Server = raw.Data["Server"][0]
	entry.Data = raw.Data
	entry.Fields = fields
	return entry
}

func parseStage(ctx context.Context, in <-chan RawLog) <-chan LogEntry {
	out := make(chan LogEntry)
	wg := &sync.WaitGroup{}

	for raw := range in {
		wg.Add(1)
		go func(raw RawLog) {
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

func enrichStage(ctx context.Context, in <-chan LogEntry) <-chan LogEntry {
	out := make(chan LogEntry)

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

func routeStage(ctx context.Context, in <-chan LogEntry) (db <-chan LogEntry, alert <-chan LogEntry) {
	chDB := make(chan LogEntry, 256)
	chAlert := make(chan LogEntry, 64)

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

				if v.Level == LevelError || v.Level == LevelFatal {
					chAlert <- v
				}

			case <-ctx.Done():
				return
			}
		}
	}()

	return chDB, chAlert
}

func fanIn(ctx context.Context, chans ...<-chan RawLog) chan RawLog {
	result := make(chan RawLog)
	var wg sync.WaitGroup
	for _, v := range chans {
		wg.Add(1)
		go func(v <-chan RawLog) {
			defer wg.Done()

			select {
			case value, ok := <-v:
				if !ok {
					return
				}
				result <- value
			case <-ctx.Done():
				return
			}
		}(v)
	}

	go func() {
		wg.Wait()
		close(result)
	}()

	return result
}

type DBWiriter struct {
	in   <-chan LogEntry
	pool *pgxpool.Pool
}

func NewDBWiriter(ch <-chan LogEntry, pool *pgxpool.Pool) *DBWiriter {
	return &DBWiriter{
		in:   ch,
		pool: pool,
	}
}

func (w *DBWiriter) Run(ctx context.Context) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	batch := make([]LogEntry, 0, 200)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		w.insertBatch(ctx, batch)
		batch = batch[:0]
	}

	for {
		select {
		case entry, ok := <-w.in:
			if !ok {
				flush()
				return nil
			}
			batch = append(batch, entry)
			flush()
		case <-ticker.C:
			flush()
		case <-ctx.Done():
			flush()
			return ctx.Err()
		}
	}
}

func (w *DBWiriter) insertBatch(ctx context.Context, batch []LogEntry) {
	c, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	_, err := w.pool.CopyFrom(c,
		pgx.Identifier{"log_entries"},
		[]string{"id", "timestamp", "level", "service", "fields"},
		pgx.CopyFromSlice(len(batch), func(i int) ([]any, error) {
			e := batch[i]
			return []any{e.ID, e.Timestamp, e.Level, e.Service, e.Fields}, nil
		}),
	)

	if err != nil {
		log.Fatalf(err.Error())
		return
	}
}

func main() {
	resp, err := http.Head("https://www.google.com")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()
	fmt.Println(resp)
	rawLog := RawLog{
		Data:       resp.Header,
		Source:     SourceHTTP,
		ReceivedAt: time.Now(),
		RemoteAddr: resp.Request.RemoteAddr,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch1 := make(chan RawLog)
	ch2 := make(chan RawLog)
	ch3 := make(chan RawLog)

	go func() {
		ch1 <- rawLog
		ch2 <- rawLog
		ch3 <- rawLog
	}()

	ch := fanIn(ctx, ch1, ch2, ch3)

	parse := parseStage(ctx, ch)
	er := enrichStage(ctx, parse)

	db, a := routeStage(ctx, er)
	for v := range a {
		fmt.Println(v)
	}

	config := "postgresql://verl1br:root@localhost:5432/logd"
	pool, err := pgxpool.New(ctx, config)
	if err != nil {
		log.Fatal("new db")
		return
	}
	defer pool.Close()

	writer := NewDBWiriter(db, pool)
	fmt.Println(writer.in)
	wr := make(chan int)

	go func() {
		if err := writer.Run(ctx); err != nil {
			log.Fatal("db")
			wr <- 1
			return
		}
		wr <- 1
	}()

	<-wr
}
