package internal

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type LogRepository struct {
	pool *pgxpool.Pool
}

func NewLogRepository(pool *pgxpool.Pool) *LogRepository {
	return &LogRepository{
		pool: pool,
	}
}

func (w *LogRepository) Get(ctx context.Context) []string {
	rows, err := w.pool.Query(ctx, "SELECT level FROM log_entries WHERE level=$1", "info")
	if err != nil {
		fmt.Println(err)
		return nil
	}

	result, err := pgx.CollectRows(rows, pgx.RowTo[string])

	defer rows.Close()
	return result
}
