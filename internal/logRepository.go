package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type LogRepository struct {
	pool *pgxpool.Pool
}

func NewLogRepository(pool *pgxpool.Pool) *LogRepository {
	return &LogRepository{
		pool: pool,
	}
}

func (w *LogRepository) Get(ctx context.Context, red *redis.Client) []string {
	rows, err := w.pool.Query(ctx, "SELECT level FROM log_entries WHERE level=$1", "info")
	if err != nil {
		fmt.Println(err)
		return nil
	}
	defer rows.Close()

	result, err := pgx.CollectRows(rows, pgx.RowTo[string])

	data, err := json.Marshal(result) // []LogEntry → []byte
	if err != nil {
		fmt.Println(err)
		return nil
	}

	err = red.Set(ctx, "logs", data, 5*time.Minute).Err()
	if err != nil {
		fmt.Println(err)
	}
	return result
}
