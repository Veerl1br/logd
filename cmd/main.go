package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	logd "github.com/Veerl1br"
	internal "github.com/Veerl1br/internal"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	config := "postgresql://verl1br:root@localhost:5432/logd"
	pool, err := pgxpool.New(ctx, config)
	if err != nil {
		fmt.Println("new db")
		cancel()
		return
	}
	ticker := time.NewTicker(5 * time.Second)

	logRepo := internal.NewLogRepository(pool)

	cfg := internal.Config{
		Addr:        "localhost:6380",
		Password:    "root",
		User:        "verl1br",
		DB:          0,
		MaxRetries:  5,
		DialTimeout: 10 * time.Second,
		Timeout:     5 * time.Second,
	}

	red, err := internal.NewClient(ctx, cfg)
	if err != nil {
		panic(err)
	}

	var requestGroup singleflight.Group

	go func() {
		for {
			select {
			case <-ticker.C:

				resp, err := http.Head("https://www.google.com")
				if err != nil {
					fmt.Println(err)
					cancel()
					pool.Close()
					return
				}

				fmt.Println(resp)
				rawLog := logd.RawLog{
					Data:       resp.Header,
					Source:     logd.SourceHTTP,
					ReceivedAt: time.Now(),
					RemoteAddr: resp.Request.RemoteAddr,
				}

				ch1 := make(chan logd.RawLog)
				ch2 := make(chan logd.RawLog)
				ch3 := make(chan logd.RawLog)

				generator := func() {
					ch1 <- rawLog
					ch2 <- rawLog
					ch3 <- rawLog
				}

				go func() {
					generator()

					close(ch1)
					close(ch2)
					close(ch3)
				}()

				ch := internal.FanIn(ctx, ch1, ch2, ch3)
				parse := internal.ParseStage(ctx, ch)
				er := internal.EnrichStage(ctx, parse)
				db, alert := internal.RouteStage(ctx, er)
				writer := internal.NewDBWriter(db, pool)

				wg := &sync.WaitGroup{}
				wg.Add(2)
				go func() {
					for v := range alert {
						fmt.Println(v)
					}
					wg.Done()
				}()

				go func() {
					if err := writer.Run(ctx); err != nil {
						fmt.Println(err)

						return
					}
					wg.Done()
				}()

				wg.Wait()
				resp.Body.Close()
			}
		}
	}()

	// тут будет просто получение из базы данных определенные логи
	http.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		var services []string

		val, err := red.Get(context.Background(), "logs").Bytes()
		if err == redis.Nil {
			v, _, _ := requestGroup.Do("bitbucket", func() (interface{}, error) {
				return logRepo.Get(r.Context(), red), nil
			})
			services = v.([]string)
		} else if err != nil {
			fmt.Printf("failed to get value, error: %v\n", err)
		}

		err = json.Unmarshal(val, &services)

		for _, v := range services {
			fmt.Fprintf(w, v)
		}
	})

	fmt.Println("Server starting on :9000...")
	http.ListenAndServe(":9000", nil)
	cancel()
	pool.Close()
}
