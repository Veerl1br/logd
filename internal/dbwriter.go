package internal

import (
	"context"
	"log"
	"time"

	logd "github.com/Veerl1br"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type DBWiriter struct {
	in   <-chan logd.LogEntry
	pool *pgxpool.Pool
}

func NewDBWiriter(ch <-chan logd.LogEntry, pool *pgxpool.Pool) *DBWiriter {
	return &DBWiriter{
		in:   ch,
		pool: pool,
	}
}

func (w *DBWiriter) Run(ctx context.Context) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	batch := make([]logd.LogEntry, 0, 200)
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

func (w *DBWiriter) insertBatch(ctx context.Context, batch []logd.LogEntry) {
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
